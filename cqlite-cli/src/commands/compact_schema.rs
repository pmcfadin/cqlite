//! Which table of a `--schema` file `compact` writes (issue #4753).
//!
//! Never by position. A table is used when the `SerializationHeader` of every input agrees with it
//! (key types and order, column names, types and staticness) and the input directory does not name
//! another one. Cassandra records no table name in `Statistics.db`, so when several tables agree,
//! only Cassandra's own directory layout, `<keyspace>/<table>-<32 hex id>/`, picks one. Anything
//! else is refused before a byte is written (no heuristics, #28).

use anyhow::{bail, Context, Result};
use cqlite_core::parser::header::ColumnInfo;
use cqlite_core::parser::statistics::SSTableStatistics;
use cqlite_core::schema::cql_parser::{
    classify_statement, parse_create_table, split_cql_statements, StatementType,
};
use cqlite_core::schema::{ClusteringOrder, CqlType, TableSchema};
use cqlite_core::storage::sstable::generation::{list_generations, Scope, TocPolicy};
use std::path::Path;
use std::sync::Arc;

/// Every `CREATE TABLE` of a CQL schema file in file order, each with the file-level keyspace
/// (`CREATE KEYSPACE` / `USE`) in force where it is unqualified, and the number that did not parse.
pub(crate) fn cql_tables(content: &str) -> (Vec<TableSchema>, usize) {
    let mut file_keyspace: Option<String> = None;
    let mut tables = Vec::new();
    let mut unparsed = 0;
    for stmt in split_cql_statements(content) {
        match classify_statement(&stmt) {
            StatementType::Other(ref kind) if kind == "use" => {
                let name = stmt
                    .trim()
                    .strip_prefix("USE")
                    .or_else(|| stmt.trim().strip_prefix("use"))
                    .unwrap_or("")
                    .trim()
                    .trim_end_matches(';')
                    .trim()
                    .to_string();
                if !name.is_empty() {
                    file_keyspace = Some(name);
                }
            }
            StatementType::Other(ref kind) if kind == "create" => {
                let lower = stmt.to_ascii_lowercase();
                if lower.contains("create keyspace") {
                    // `to_ascii_lowercase()` preserves byte length, so `pos` is a valid offset
                    // into `stmt` (#4196 round 13).
                    let after = if let Some(pos) = lower.find("exists") {
                        &stmt[pos + 6..]
                    } else if let Some(pos) = lower.find("keyspace") {
                        &stmt[pos + 8..]
                    } else {
                        ""
                    };
                    let name = after
                        .trim()
                        .split(|c: char| c.is_whitespace() || c == '{' || c == ';')
                        .next()
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    if !name.is_empty() {
                        file_keyspace = Some(name);
                    }
                }
            }
            StatementType::CreateTable => match parse_create_table(&stmt) {
                Ok((_, mut table)) => {
                    let unset = table.keyspace.is_empty()
                        || table.keyspace == "unknown"
                        || table.keyspace == "default";
                    if let (true, Some(keyspace)) = (unset, &file_keyspace) {
                        table.keyspace = keyspace.clone();
                    }
                    tables.push(table);
                }
                Err(_) => unparsed += 1,
            },
            _ => {}
        }
    }
    (tables, unparsed)
}

/// The tables of a `--schema` file: every `CREATE TABLE` of a CQL file, or the one of a JSON file.
fn declared_tables(schema_path: &Path) -> Result<(Vec<TableSchema>, usize)> {
    let extension = schema_path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_lowercase();
    if !matches!(extension.as_str(), "cql" | "sql" | "") {
        let table = crate::commands::schema_load::load_schema_file_with_status(
            schema_path,
            false,
            None,
            false,
        )?;
        return Ok((vec![table], 0));
    }
    let content = std::fs::read_to_string(schema_path)
        .with_context(|| format!("Failed to read schema file: {}", schema_path.display()))?;
    let (tables, unparsed) = cql_tables(&content);
    if tables.is_empty() {
        bail!(
            "No CREATE TABLE statement found in {}",
            schema_path.display()
        );
    }
    Ok((tables, unparsed))
}

/// The table and keyspace Cassandra's layout gives `dir`: `<keyspace>/<table>-<32 hex>`, also from
/// that directory's `snapshots/<tag>` and `backups`. `None` for any other directory.
fn directory_identity(dir: &Path) -> Option<(String, Option<String>)> {
    let dir = dir.canonicalize().ok()?;
    let name = |p: &Path| p.file_name()?.to_str().map(str::to_string);
    let mut table_dir = dir.as_path();
    if name(table_dir).as_deref() == Some("backups") {
        table_dir = table_dir.parent()?;
    } else if table_dir.parent().and_then(name).as_deref() == Some("snapshots") {
        table_dir = table_dir.parent()?.parent()?;
    }
    let full = name(table_dir)?;
    let (table, id) = full.rsplit_once('-')?;
    (id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| (table.to_string(), table_dir.parent().and_then(name)))
}

/// `frozen<>` matters only outermost (nested types are always frozen), `varchar` is `text`, and a
/// UDT is compared by its unqualified name.
fn normalize(parsed: CqlType, nested: bool) -> CqlType {
    let inner = |t: Box<CqlType>| Box::new(normalize(*t, true));
    match parsed {
        CqlType::Frozen(t) => match normalize(*t, true) {
            t if nested || matches!(t, CqlType::Tuple(_) | CqlType::Vector(..)) => t,
            t => CqlType::Frozen(Box::new(t)),
        },
        CqlType::Varchar => CqlType::Text,
        CqlType::List(t) => CqlType::List(inner(t)),
        CqlType::Set(t) => CqlType::Set(inner(t)),
        CqlType::Map(k, v) => CqlType::Map(inner(k), inner(v)),
        CqlType::Tuple(ts) => CqlType::Tuple(ts.into_iter().map(|t| normalize(t, true)).collect()),
        CqlType::Vector(t, n) => CqlType::Vector(inner(t), n),
        CqlType::Custom(name) => {
            let name = name.strip_prefix("udt:").unwrap_or(&name);
            CqlType::Custom(name.rsplit('.').next().unwrap_or(name).to_lowercase())
        }
        other => other,
    }
}

fn udt_names<'a>(parsed: &'a CqlType, out: &mut Vec<&'a str>) {
    match parsed {
        CqlType::Custom(name) => out.push(name),
        CqlType::Frozen(t) | CqlType::List(t) | CqlType::Set(t) | CqlType::Vector(t, _) => {
            udt_names(t, out)
        }
        CqlType::Map(k, v) => {
            udt_names(k, out);
            udt_names(v, out);
        }
        CqlType::Tuple(ts) => ts.iter().for_each(|t| udt_names(t, out)),
        _ => {}
    }
}

/// A header type holding a UDT stays in Cassandra's marshal spelling. Compare its frozenness, its
/// outer kind, and the UDT names (hex in the marshal).
fn udt_marshal_agrees(marshal: &str, declared: &CqlType) -> bool {
    let class = |s: &str| {
        let head = s.split('(').next().unwrap_or(s);
        head.rsplit('.').next().unwrap_or(head).to_string()
    };
    let argument = |s: &str| s.split_once('(').map(|(_, rest)| rest.to_string());
    let mut held = marshal.to_string();
    if class(&held) == "ReversedType" {
        held = argument(&held).unwrap_or_default();
    }
    let held_frozen = class(&held) == "FrozenType";
    if held_frozen {
        held = argument(&held).unwrap_or_default();
    }
    let (declared, declared_frozen) = match declared {
        CqlType::Frozen(t) => (t.as_ref(), true),
        t => (t, false),
    };
    let kind_agrees = match declared {
        CqlType::List(_) => class(&held) == "ListType",
        CqlType::Set(_) => class(&held) == "SetType",
        CqlType::Map(..) => class(&held) == "MapType",
        CqlType::Tuple(_) => class(&held) == "TupleType",
        CqlType::Vector(..) => class(&held) == "VectorType",
        CqlType::Custom(_) => class(&held) == "UserType",
        _ => false,
    };
    let mut names = Vec::new();
    udt_names(declared, &mut names);
    let lower = marshal.to_ascii_lowercase();
    held_frozen == declared_frozen
        && kind_agrees
        && !names.is_empty()
        && names.iter().all(|name| {
            let hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
            lower.contains(&format!(",{hex},"))
        })
}

fn type_agrees(held: &str, declared: &str) -> bool {
    let Ok(declared) = CqlType::parse(declared).map(|t| normalize(t, false)) else {
        return false;
    };
    if held.contains(".UserType(") {
        return udt_marshal_agrees(held, &declared);
    }
    let Ok(held) = CqlType::parse(held).map(|t| normalize(t, false)) else {
        return false;
    };
    // CQLite's writer spells a column whose UDT it has no definition for as `BytesType` (#929).
    let mut names = Vec::new();
    udt_names(&declared, &mut names);
    held == declared || (held == CqlType::Blob && !names.is_empty())
}

/// The header's partition key column types: a composite key is recorded as one
/// `composite<a, b>` entry.
fn partition_types(held: &[ColumnInfo]) -> Vec<&str> {
    let [only] = held else {
        return held.iter().map(|c| c.column_type.as_str()).collect();
    };
    let Some(inner) = only
        .column_type
        .strip_prefix("composite<")
        .and_then(|s| s.strip_suffix('>'))
    else {
        return vec![&only.column_type];
    };
    let (mut depth, mut start, mut parts) = (0i32, 0, Vec::new());
    for (i, c) in inner.char_indices() {
        match c {
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(inner[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(inner[start..].trim());
    parts
}

/// Why `table` is not the table an input with this header belongs to.
fn mismatches(table: &TableSchema, held: &SSTableStatistics) -> Vec<String> {
    let mut out = Vec::new();
    let mut partition: Vec<_> = table.partition_keys.iter().collect();
    partition.sort_by_key(|k| k.position);
    let mut clustering: Vec<_> = table.clustering_keys.iter().collect();
    clustering.sort_by_key(|k| k.position);

    let mut keys = |kind: &str, held: Vec<(&str, bool)>, declared: Vec<(&str, &str, bool)>| {
        if held.len() != declared.len() {
            out.push(format!(
                "{kind} key has {} column(s) in the input, {} in the schema",
                held.len(),
                declared.len()
            ));
            return;
        }
        let order = |d: bool| if d { " DESC" } else { "" };
        for ((held, held_desc), (name, data_type, descending)) in held.into_iter().zip(declared) {
            if !type_agrees(held, data_type) || held_desc != descending {
                out.push(format!(
                    "{kind} key '{name}' is {data_type}{} in the schema, {held}{} in the input",
                    order(descending),
                    order(held_desc)
                ));
            }
        }
    };
    keys(
        "partition",
        partition_types(&held.serialization_header_partition_keys)
            .into_iter()
            .map(|t| (t, false))
            .collect(),
        partition
            .iter()
            .map(|k| (k.name.as_str(), k.data_type.as_str(), false))
            .collect(),
    );
    keys(
        "clustering",
        held.serialization_header_clustering_keys
            .iter()
            .map(|c| (c.column_type.as_str(), c.clustering_reversed))
            .collect(),
        clustering
            .iter()
            .map(|k| {
                let descending = k.order == ClusteringOrder::Desc;
                (k.name.as_str(), k.data_type.as_str(), descending)
            })
            .collect(),
    );

    for h in &held.serialization_header_columns {
        let is_key = partition.iter().any(|k| k.name == h.name)
            || clustering.iter().any(|k| k.name == h.name);
        match table.columns.iter().find(|c| c.name == h.name) {
            Some(c) if !is_key && c.is_static == h.is_static => {
                if !type_agrees(&h.column_type, &c.data_type) {
                    out.push(format!(
                        "column '{}' is {} in the schema, {} in the input",
                        h.name, c.data_type, h.column_type
                    ));
                }
            }
            // A static column the schema no longer has is re-added from the header (#850).
            None if h.is_static && !is_key => {}
            Some(_) => out.push(format!(
                "column '{}' is {} in the input but not in the schema",
                h.name,
                if h.is_static { "static" } else { "regular" }
            )),
            None => out.push(format!("column '{}' is not in the schema", h.name)),
        }
    }
    out
}

/// The `Statistics.db` of every input, through the generation module's trusted accessor.
fn input_headers(
    input_dir: &Path,
    inputs: &[std::path::PathBuf],
) -> Result<Vec<(String, Arc<SSTableStatistics>)>> {
    let listing = list_generations(input_dir, &Scope::Live, TocPolicy::Refuse)
        .map_err(|e| anyhow::anyhow!("cannot read {}: {e}", input_dir.display()))?;
    listing
        .live
        .iter()
        .filter(|g| {
            g.component_path("Data.db")
                .is_some_and(|p| inputs.iter().any(|i| i == p))
        })
        .map(|g| {
            let stats = g.trusted_metadata().map_err(|e| {
                anyhow::anyhow!(
                    "cannot check {} against the schema, its Statistics.db is not usable: {e}",
                    g.base_name()
                )
            })?;
            if stats.serialization_header_partition_keys.is_empty() {
                bail!(
                    "cannot check {} against the schema: Statistics.db has no serialization header",
                    g.base_name()
                );
            }
            Ok((g.base_name(), stats))
        })
        .collect()
}

/// The table of `schema_path` that the inputs belong to; an error names the candidates and why
/// none, or more than one, can be used.
pub(crate) fn select_compaction_table(
    schema_path: &Path,
    input_dir: &Path,
    inputs: &[std::path::PathBuf],
) -> Result<TableSchema> {
    let (tables, unparsed) = declared_tables(schema_path)?;
    let headers = input_headers(input_dir, inputs)?;
    let label = |t: &TableSchema| format!("{}.{}", t.keyspace, t.table);
    let file = schema_path.display();
    let dir = input_dir.display();

    let mut fitting = Vec::new();
    let mut rejected = Vec::new();
    for table in tables {
        let why = headers.iter().find_map(|(input, stats)| {
            let why = mismatches(&table, stats);
            (!why.is_empty()).then(|| format!("{input}: {}", why.join(", ")))
        });
        match why {
            Some(why) => rejected.push(format!("{} ({why})", label(&table))),
            None => fitting.push(table),
        }
    }
    let skipped = if unparsed > 0 {
        format!(" ({unparsed} CREATE TABLE statement(s) in the file did not parse)")
    } else {
        String::new()
    };
    if fitting.is_empty() {
        bail!(
            "no table in {file} matches the inputs in {dir}: {}{skipped}",
            rejected.join("; ")
        );
    }

    let identity = directory_identity(input_dir);
    if let Some((named, keyspace)) = &identity {
        let fit: Vec<String> = fitting.iter().map(&label).collect();
        fitting.retain(|t| t.table.eq_ignore_ascii_case(named));
        if fitting.is_empty() {
            bail!(
                "the input directory {dir} names table '{named}', but the inputs' serialization \
                 headers fit only {} in {file}{}",
                fit.join(", "),
                if rejected.is_empty() {
                    String::new()
                } else {
                    format!("; not fitting: {}", rejected.join("; "))
                }
            );
        }
        // The keyspace directory only separates same-named tables; a copied table directory has an
        // arbitrary parent.
        let in_keyspace = |t: &TableSchema| {
            keyspace
                .as_deref()
                .is_some_and(|k| t.keyspace.eq_ignore_ascii_case(k))
        };
        if fitting.len() > 1 && fitting.iter().any(in_keyspace) {
            fitting.retain(in_keyspace);
        }
    } else if unparsed > 0 {
        bail!(
            "cannot tell which table in {file} the inputs in {dir} belong to{skipped}; pass a \
             schema file that declares only the inputs' table"
        );
    }

    if fitting.len() > 1 {
        let names: Vec<String> = fitting.iter().map(&label).collect();
        bail!(
            "more than one table in {file} fits the inputs in {dir}: {}. Compact them from their \
             Cassandra directory (<keyspace>/<table>-<id>/) or pass a schema file that declares \
             only the inputs' table",
            names.join(", ")
        );
    }
    fitting
        .pop()
        .with_context(|| format!("no table in {file} matches the inputs in {dir}"))
}
