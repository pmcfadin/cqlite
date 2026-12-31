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
/// (`CREATE KEYSPACE` / `USE`) in force where it is unqualified, and the names of those that did
/// not parse.
pub(crate) fn cql_tables(content: &str) -> (Vec<(TableSchema, String)>, Vec<String>) {
    let mut file_keyspace: Option<String> = None;
    let mut tables = Vec::new();
    let mut unparsed = Vec::new();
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
                    let name = cassandra_name(&stmt, &table.table);
                    tables.push((table, name));
                }
                Err(_) => unparsed.push(statement_table(&stmt)),
            },
            _ => {}
        }
    }
    (tables, unparsed)
}

/// The name Cassandra gives the table: unquoted identifiers fold to lowercase.
fn cassandra_name(statement: &str, table: &str) -> String {
    let spelled = statement_table(statement);
    if spelled
        .rsplit('.')
        .next()
        .is_some_and(|t| t.starts_with('"'))
    {
        table.to_string()
    } else {
        table.to_ascii_lowercase()
    }
}

/// The table name a `CREATE TABLE` statement spells, for one that did not parse.
fn statement_table(statement: &str) -> String {
    statement
        .split(|c: char| c.is_whitespace() || c == '(')
        .filter(|word| !word.is_empty())
        .skip(2)
        .find(|word| !["if", "not", "exists"].contains(&word.to_ascii_lowercase().as_str()))
        .unwrap_or("?")
        .to_string()
}

/// What a `--schema` file declares.
struct Declared {
    tables: Vec<(TableSchema, String)>,
    unparsed: Vec<String>,
    /// Unqualified, lowercase names of its `CREATE TYPE` statements; a JSON schema has none.
    types: Vec<String>,
}

/// The unqualified names of the `CREATE TYPE` statements of a CQL file.
fn declared_types(content: &str) -> Vec<String> {
    split_cql_statements(content)
        .iter()
        .filter(|s| matches!(classify_statement(s), StatementType::CreateType))
        .map(|s| {
            let name = statement_table(s);
            let name = name.rsplit('.').next().unwrap_or(&name);
            name.trim_matches(['"', ';']).to_lowercase()
        })
        .collect()
}

/// The tables of a `--schema` file: every `CREATE TABLE` of a CQL file, or the one of a JSON file.
fn declared_tables(schema_path: &Path) -> Result<Declared> {
    let extension = schema_path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_lowercase();
    if !is_cql(&extension) {
        let table = crate::commands::schema_load::load_schema_file_with_status(
            schema_path,
            false,
            None,
            false,
        )?;
        let name = table.table.clone();
        return Ok(Declared {
            tables: vec![(table, name)],
            unparsed: Vec::new(),
            types: Vec::new(),
        });
    }
    let content = std::fs::read_to_string(schema_path)
        .with_context(|| format!("Failed to read schema file: {}", schema_path.display()))?;
    let (tables, unparsed) = cql_tables(&content);
    if tables.is_empty() {
        bail!(
            "No CREATE TABLE statement found in {}{}",
            schema_path.display(),
            skipped_note(&unparsed)
        );
    }
    Ok(Declared {
        tables: deduplicated(tables)?,
        unparsed,
        types: declared_types(&content),
    })
}

fn is_cql(extension: &str) -> bool {
    matches!(extension.to_ascii_lowercase().as_str(), "cql" | "sql" | "")
}

fn skipped_note(unparsed: &[String]) -> String {
    if unparsed.is_empty() {
        return String::new();
    }
    format!(
        " (CREATE TABLE statement(s) in the file that did not parse: {})",
        unparsed.join(", ")
    )
}

/// The same table declared twice identically is one candidate.
fn deduplicated(tables: Vec<(TableSchema, String)>) -> Result<Vec<(TableSchema, String)>> {
    let mut seen: Vec<(serde_json::Value, String)> = Vec::new();
    let mut out = Vec::new();
    for (table, name) in tables {
        let schema = serde_json::to_value(&table).context("cannot compare schema tables")?;
        let value = (schema, name.clone());
        if !seen.contains(&value) {
            seen.push(value);
            out.push((table, name));
        }
    }
    Ok(out)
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

/// Where a column sits: Cassandra accepts fewer type changes for a key than for a value.
#[derive(Clone, Copy, PartialEq)]
enum Role {
    PartitionKey,
    ClusteringKey,
    Value,
}

/// `ascii` widened to `text`, anywhere inside collections (`UTF8Type.isCompatibleWith`).
fn ascii_widened(held: &CqlType, declared: &CqlType) -> bool {
    use CqlType::{Ascii, Frozen, List, Map, Set, Text};
    match (held, declared) {
        (Ascii, Text) => true,
        (List(h), List(d)) | (Set(h), Set(d)) | (Frozen(h), Frozen(d)) => ascii_widened(h, d),
        (Map(hk, hv), Map(dk, dv)) => ascii_widened(hk, dk) && ascii_widened(hv, dv),
        _ => held == declared,
    }
}

/// `AbstractType.isCompatibleWith` for keys, `isValueCompatibleWith` for values (`BytesType`
/// overrides both for `ascii`/`text`), limited to the changes whose output is correct: `int` to `varint` is left out because the cells do not decode.
fn compatible(held: &CqlType, declared: &CqlType, role: Role) -> bool {
    use CqlType::{Ascii, BigInt, Blob, Text, TimeUuid, Timestamp, Uuid};
    ascii_widened(held, declared)
        || matches!((held, declared), (Ascii | Text, Blob))
        || (role == Role::Value
            && matches!(
                (held, declared),
                (TimeUuid, Uuid) | (Timestamp, BigInt) | (BigInt, Timestamp)
            ))
}

/// The declared type is the header's, or one Cassandra reads the header's cells as.
fn type_agrees(held: &str, declared: &str, role: Role, types: &[String]) -> bool {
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
    held == declared
        || (held == CqlType::Blob
            && !names.is_empty()
            && names.iter().all(|n| types.iter().any(|t| t == n)))
        || compatible(&held, &declared, role)
}

/// A UDT inside a tuple reaches here converted element by element; no schema type matches it, and
/// the header `compact` would write for one is unreadable.
fn nested_udt_note(held: &str) -> &'static str {
    if held.starts_with("tuple<") && held.contains(".UserType(") {
        " (compact cannot rewrite a UDT inside a tuple)"
    } else {
        ""
    }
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
fn mismatches(
    table: &TableSchema,
    held: &SSTableStatistics,
    types: &[String],
    json: bool,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut partition: Vec<_> = table.partition_keys.iter().collect();
    partition.sort_by_key(|k| k.position);
    let mut clustering: Vec<_> = table.clustering_keys.iter().collect();
    clustering.sort_by_key(|k| k.position);

    let mut keys = |role: Role, held: Vec<(&str, bool)>, declared: Vec<(&str, &str, bool)>| {
        let kind = if role == Role::PartitionKey {
            "partition"
        } else {
            "clustering"
        };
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
            if !type_agrees(held, data_type, role, types) || held_desc != descending {
                let note = if json && held_desc && !descending {
                    " (a JSON schema cannot declare a DESC clustering column; use a CQL CREATE \
                     TABLE with CLUSTERING ORDER BY, or the output header would say ascending)"
                } else {
                    nested_udt_note(held)
                };
                out.push(format!(
                    "{kind} key '{name}' is {data_type}{} in the schema, {held}{} in the input{note}",
                    order(descending),
                    order(held_desc)
                ));
            }
        }
    };
    keys(
        Role::PartitionKey,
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
        Role::ClusteringKey,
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
                if !type_agrees(&h.column_type, &c.data_type, Role::Value, types) {
                    out.push(format!(
                        "column '{}' is {} in the schema, {} in the input{}",
                        h.name,
                        c.data_type,
                        h.column_type,
                        nested_udt_note(&h.column_type)
                    ));
                }
            }
            // A static column the schema no longer has is re-added from the header (#850).
            None if h.is_static && !is_key => {}
            Some(_) => out.push(format!(
                "column '{}' is {} in the input but not in the schema{}",
                h.name,
                if h.is_static { "static" } else { "regular" },
                if json && h.is_static {
                    " (a JSON schema cannot declare a static column; use a CQL CREATE TABLE)"
                } else {
                    ""
                }
            )),
            None => match table
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&h.name))
            {
                Some(c) => out.push(format!(
                    "column '{}' is in the input, the schema spells it '{}' (unquoted identifiers \
                     are lowercase in Cassandra)",
                    h.name, c.name
                )),
                None => out.push(format!("column '{}' {MISSING}", h.name)),
            },
        }
    }
    out
}

const MISSING: &str = "is not in the schema";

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
    let Declared {
        tables,
        unparsed,
        types,
    } = declared_tables(schema_path)?;
    let headers = input_headers(input_dir, inputs)?;
    let json = !is_cql(
        schema_path
            .extension()
            .and_then(|s| s.to_str())
            .unwrap_or(""),
    );
    let file = schema_path.display();
    let dir = input_dir.display();

    let mut fitting = Vec::new();
    let mut rejected = Vec::new();
    for (table, name) in tables {
        let why = headers.iter().find_map(|(input, stats)| {
            let why = mismatches(&table, stats, &types, json);
            (!why.is_empty()).then(|| format!("{input}: {}", why.join(", ")))
        });
        match why {
            Some(why) => rejected.push(format!("{} ({why})", label(&table))),
            None => fitting.push((table, name)),
        }
    }
    let skipped = skipped_note(&unparsed);
    if fitting.is_empty() {
        let dropped = if rejected.iter().any(|r| r.contains(MISSING)) {
            ". If the column was dropped from the table, a CQL schema file cannot say so: use a \
             JSON schema that keeps it in `columns` and lists its drop time (microseconds) in \
             `dropped_columns`"
        } else {
            ""
        };
        bail!(
            "no table in {file} matches the inputs in {dir}: {}{skipped}{dropped}",
            rejected.join("; ")
        );
    }

    let identity = directory_identity(input_dir);
    if let Some((named, keyspace)) = &identity {
        let fit: Vec<String> = fitting.iter().map(|(t, _)| label(t)).collect();
        // Cassandra's directory keeps the table name's case.
        fitting.retain(|(_, name)| name == named);
        if fitting.is_empty() {
            bail!(
                "the input directory {dir} names table '{named}', but the inputs' serialization \
                 headers fit only {} in {file}{}{skipped}",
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
        if fitting.len() > 1 && fitting.iter().any(|(t, _)| in_keyspace(t)) {
            fitting.retain(|(t, _)| in_keyspace(t));
        }
    } else if !unparsed.is_empty() {
        bail!(
            "cannot tell which table in {file} the inputs in {dir} belong to{skipped}; pass a \
             schema file that declares only the inputs' table"
        );
    }
    if fitting.len() > 1 {
        let names: Vec<String> = fitting.iter().map(|(t, _)| label(t)).collect();
        bail!(
            "more than one table in {file} fits the inputs in {dir}: {}. Compact them from their \
             Cassandra directory (<keyspace>/<table>-<id>/) or pass a schema file that declares \
             only the inputs' table",
            names.join(", ")
        );
    }
    let (table, _) = fitting
        .pop()
        .with_context(|| format!("no table in {file} matches the inputs in {dir}"))?;
    if let Some((_, Some(keyspace))) = &identity {
        warn_other_keyspace(keyspace, &table);
    }
    Ok(table)
}

fn label(table: &TableSchema) -> String {
    format!("{}.{}", table.keyspace, table.table)
}

fn warn_other_keyspace(directory: &str, table: &TableSchema) {
    let declared = table.keyspace.as_str();
    if !matches!(declared, "" | "unknown" | "default") && !declared.eq_ignore_ascii_case(directory)
    {
        eprintln!(
            "Warning: the input directory is under keyspace '{directory}', the chosen table {} is \
             in keyspace '{declared}'",
            label(table)
        );
    }
}
