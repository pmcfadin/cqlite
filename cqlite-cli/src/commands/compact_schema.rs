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
use cqlite_core::storage::write_engine::merge::{
    fully_expired_sstables, require_one_partition_key_layout,
};
use std::path::Path;
use std::sync::Arc;

#[path = "compact_schema_comments.rs"]
mod comments;
#[path = "compact_schema_types.rs"]
mod types;
use comments::without_comments;
use types::{
    agrees, check_udt_expansion, declared_udt, held_type, holds_udt, normalize, resolve, unnamed,
    DeclaredUdt,
};

/// Every `CREATE TABLE` of a CQL schema file in file order, each with the file-level keyspace
/// (`CREATE KEYSPACE` / `USE`) in force where it is unqualified, and the names of those that did
/// not parse, and its `CREATE TYPE`s.
pub(crate) fn cql_tables(
    content: &str,
) -> (Vec<(TableSchema, String)>, Vec<String>, Vec<DeclaredUdt>) {
    let mut file_keyspace: Option<String> = None;
    let mut tables = Vec::new();
    let mut unparsed = Vec::new();
    let mut types = Vec::new();
    for stmt in split_cql_statements(content) {
        let stmt = without_comments(&stmt);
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
            StatementType::CreateType => {
                types.extend(declared_udt(&stmt, file_keyspace.as_deref()))
            }
            _ => {}
        }
    }
    (tables, unparsed, types)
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
    /// Its `CREATE TYPE` statements; a JSON schema has none.
    types: Vec<DeclaredUdt>,
    /// It has an `ALTER TYPE`, which `types` does not reflect.
    alters_types: bool,
}

fn is_alter_type(statement: &str) -> bool {
    matches!(classify_statement(statement), StatementType::Other(kind) if kind == "alter")
        && statement
            .split_whitespace()
            .collect::<Vec<_>>()
            .windows(2)
            .any(|w| w[0].eq_ignore_ascii_case("alter") && w[1].eq_ignore_ascii_case("type"))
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
            alters_types: false,
        });
    }
    let content = std::fs::read_to_string(schema_path)
        .with_context(|| format!("Failed to read schema file: {}", schema_path.display()))?;
    let (tables, unparsed, types) = cql_tables(&content);
    if tables.is_empty() {
        bail!(
            "No CREATE TABLE statement found in {}{}",
            schema_path.display(),
            skipped_note(&unparsed)
        );
    }
    for (table, _) in &tables {
        check_udt_expansion(&types, &table.keyspace)
            .map_err(|why| anyhow::anyhow!("cannot use {}: {why}", schema_path.display()))?;
    }
    Ok(Declared {
        tables: deduplicated(tables)?,
        unparsed,
        types,
        alters_types: split_cql_statements(&content)
            .iter()
            .any(|s| is_alter_type(&without_comments(s))),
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

/// Where a column sits: Cassandra accepts fewer type changes for a key than for a value.
#[derive(Clone, Copy, PartialEq)]
enum Role {
    PartitionKey,
    ClusteringKey,
    Value,
}

/// `AbstractType.isCompatibleWith` for keys, `isValueCompatibleWith` for values (`BytesType`
/// overrides both for `ascii`/`text`), limited to the changes whose output is correct: `int` to `varint` is left out because the cells do not decode.
fn compatible(held: &CqlType, declared: &CqlType, role: Role) -> bool {
    use CqlType::{Ascii, BigInt, Blob, Custom, Text, TimeUuid, Timestamp, Uuid};
    agrees(held, declared, true)
        // `LexicalUUIDType` orders unlike `UUIDType`, which a value never shows.
        || (role == Role::Value
            && *declared == Uuid
            && matches!(held, Custom(name) if name == "lexicaluuid"))
        || matches!((held, declared), (Ascii | Text, Blob))
        || (role == Role::Value
            && matches!(
                (held, declared),
                (TimeUuid, Uuid) | (Timestamp, BigInt) | (BigInt, Timestamp)
            ))
}

/// The declared type is the header's, or one Cassandra reads the header's cells as.
fn type_agrees(
    held: &str,
    declared: &str,
    role: Role,
    keyspace: &str,
    types: &[DeclaredUdt],
) -> bool {
    let Ok(declared) = CqlType::parse(declared) else {
        return false;
    };
    let declared = normalize(resolve(declared, keyspace, types, 0), false);
    let Some(held) = held_type(held, keyspace) else {
        return false;
    };
    // A key's UDT can only have had fields renamed (see core's `merge::key_types`).
    if role == Role::PartitionKey && holds_udt(&declared) {
        return unnamed(held) == unnamed(declared);
    }
    // CQLite's writer spells a column whose UDT it has no definition for as `BytesType` (#929).
    let udt = match &declared {
        CqlType::Frozen(t) => matches!(**t, CqlType::Udt(..)),
        t => matches!(t, CqlType::Udt(..)),
    };
    (held == CqlType::Blob && udt) || compatible(&held, &declared, role)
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
    types: &[DeclaredUdt],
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
            if !type_agrees(held, data_type, role, &table.keyspace, types)
                || held_desc != descending
            {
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
                if !type_agrees(
                    &h.column_type,
                    &c.data_type,
                    Role::Value,
                    &table.keyspace,
                    types,
                ) {
                    out.push(format!(
                        "column '{}' is {} in the schema, {} in the input{}",
                        h.name,
                        c.data_type,
                        h.column_type,
                        nested_udt_note(&h.column_type)
                    ));
                }
            }
            Some(c) if !is_key => {
                let kind = |s: bool| if s { "static" } else { "regular" };
                out.push(format!(
                    "column '{}' is {} in the input, {} in the schema{}",
                    h.name,
                    kind(h.is_static),
                    kind(c.is_static),
                    if json && h.is_static {
                        " (a JSON schema cannot declare a static column; use a CQL CREATE TABLE)"
                    } else {
                        ""
                    }
                ))
            }
            // A static column the schema no longer has is re-added from the header (#850).
            None if h.is_static && !is_key => {}
            Some(_) => out.push(format!(
                "column '{}' is a key in the schema, not in the input",
                h.name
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

struct InputHeader {
    data_db: std::path::PathBuf,
    name: String,
    stats: Arc<SSTableStatistics>,
}

/// The `Statistics.db` of every input, through the generation module's trusted accessor.
fn input_headers(input_dir: &Path, inputs: &[std::path::PathBuf]) -> Result<Vec<InputHeader>> {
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
            Ok(InputHeader {
                data_db: g
                    .component_path("Data.db")
                    .map(Path::to_path_buf)
                    .unwrap_or_default(),
                name: g.base_name(),
                stats,
            })
        })
        .collect()
}

/// The inputs the compaction drops whole: they are never decoded, so what they hold cannot be
/// lost. The drop needs `--major` and `--gc-before`, as in core. When every input expired, core
/// still merges the first of `inputs` (the newest), which is therefore not one of them.
fn dropped_whole(
    inputs: &[std::path::PathBuf],
    drop_before: Option<i64>,
) -> Vec<std::path::PathBuf> {
    let mut dropped = fully_expired_sstables(inputs, &[], drop_before);
    if dropped.len() == inputs.len() && !dropped.is_empty() {
        dropped.remove(0);
    }
    dropped
}

/// The table of `schema_path` that the inputs belong to; an error names the candidates and why
/// none, or more than one, can be used.
pub(crate) fn select_compaction_table(
    schema_path: &Path,
    input_dir: &Path,
    inputs: &[std::path::PathBuf],
    drop_before: Option<i64>,
) -> Result<TableSchema> {
    let Declared {
        tables,
        unparsed,
        types,
        alters_types,
    } = declared_tables(schema_path)?;
    let headers = input_headers(input_dir, inputs)?;
    let dropped = dropped_whole(inputs, drop_before);
    let mut merged = inputs.to_vec();
    merged.retain(|input| !dropped.contains(input));
    require_one_partition_key_layout(&merged)?;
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
        let why = headers
            .iter()
            .filter(|h| !dropped.contains(&h.data_db))
            .find_map(|h| {
                let why = mismatches(&table, &h.stats, &types, json);
                (!why.is_empty()).then(|| format!("{}: {}", h.name, why.join(", ")))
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
        let altered = if alters_types {
            ". ALTER TYPE statements in the schema file are not read: declare every field of a \
             type in its CREATE TYPE"
        } else {
            ""
        };
        bail!(
            "no table in {file} matches the inputs in {dir}: {}{skipped}{dropped}{altered}",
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
