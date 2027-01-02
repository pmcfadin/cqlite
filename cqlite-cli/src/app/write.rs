//! `--writable` setup: building the `WriteEngine` and applying the one-shot
//! write flags (`--mutation`, `--mutations-file`, `--flush`).

use anyhow::Result;
use cqlite_core::schema::registry::SchemaRegistry;
use cqlite_core::schema::TableSchema;
use cqlite_core::storage::write_engine::{WriteEngine, WriteEngineConfig};
use std::sync::Arc;
use tokio::sync::RwLock;

use super::is_dml_statement;
use crate::cli_types::Cli;
use crate::commands;

/// `(keyspace, table)` a mutation addresses.
type TargetTable = (String, String);

/// Issue #392: Initialize WriteEngine if write mode is enabled
pub(super) async fn init_write_engine(
    cli: &Cli,
    startup_schema_registry: &Option<Arc<RwLock<SchemaRegistry>>>,
) -> Result<Option<WriteEngine>> {
    if !cli.writable {
        return Ok(None);
    }

    let write_dir = cli
        .write_dir
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("--write-dir required with --writable"))?;

    let target_table = mutation_target_table(cli)?;

    // Get schema from startup ingestion result
    let schema = if let Some(ref registry) = *startup_schema_registry {
        schema_from_registry(registry, &target_table).await?
    } else if let Some(ref schema_path) = cli.schema {
        schema_from_file(schema_path, &target_table)?
    } else {
        return Err(anyhow::anyhow!(
            "Schema required for write operations. \
             Provide --schema to load a schema."
        ));
    };

    // #1693 flush-threshold env override, applied to the PUBLIC knob and
    // VALIDATED before it reaches the engine — an unvalidated override can
    // wedge the write path permanently (see `write_engine_config`).
    let public_config = crate::write_engine_config::resolve()?;
    let data = write_dir.join("data");
    let wal = write_dir.join("wal");
    let mut config = WriteEngineConfig::from_config(&public_config, data, wal, schema.clone());
    // #929: supply a UDT registry built from the schema file's CREATE TYPE
    // statements so a bare-name non-frozen UDT column flushes as complex
    // per-field cells instead of the single-cell fallback (roborev #1029).
    if let Some(ref schema_path) = cli.schema {
        config = config.with_udt_registry(crate::commands::write::udt_registry_from_schema_file(
            schema_path,
            &schema.keyspace,
        ));
    }
    Ok(Some(WriteEngine::new(config).map_err(|e| {
        anyhow::anyhow!("Failed to initialize WriteEngine: {}", e)
    })?))
}

/// Determine target table from mutations to select correct schema
fn mutation_target_table(cli: &Cli) -> Result<Option<TargetTable>> {
    let target_table: Option<TargetTable> = if !cli.mutation.is_empty() {
        // Peek at first --mutation to get target table
        let first: serde_json::Value = serde_json::from_str(&cli.mutation[0])
            .map_err(|e| anyhow::anyhow!("Failed to parse mutation JSON: {}", e))?;
        let table = first
            .get("table")
            .ok_or_else(|| anyhow::anyhow!("Mutation missing 'table' field"))?;
        let ks = table
            .get("keyspace")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let tbl = table
            .get("table")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        Some((ks, tbl))
    } else if let Some(ref file_path) = cli.mutations_file {
        // Peek at first line of mutations file to get target table
        use std::io::BufRead;
        let file = std::fs::File::open(file_path)
            .map_err(|e| anyhow::anyhow!("Failed to open mutations file: {}", e))?;
        let reader = std::io::BufReader::new(file);
        let mut target = None;
        for line in reader.lines() {
            let line = line.map_err(|e| anyhow::anyhow!("Failed to read mutations file: {}", e))?;
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let first: serde_json::Value = serde_json::from_str(trimmed)
                .map_err(|e| anyhow::anyhow!("Failed to parse first mutation: {}", e))?;
            let table = first
                .get("table")
                .ok_or_else(|| anyhow::anyhow!("First mutation missing 'table' field"))?;
            let ks = table
                .get("keyspace")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let tbl = table
                .get("table")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            target = Some((ks, tbl));
            break;
        }
        target
    } else {
        None
    };

    Ok(target_table)
}

/// Pick the schema from the registry startup ingestion built.
async fn schema_from_registry(
    registry: &Arc<RwLock<SchemaRegistry>>,
    target_table: &Option<TargetTable>,
) -> Result<TableSchema> {
    Ok({
        if let Some((ref ks, ref tbl)) = target_table {
            // Look up specific table schema matching mutation target
            registry
                .read()
                .await
                .get_schema(ks, tbl)
                .await
                .map_err(|e| {
                    anyhow::anyhow!(
                        "No schema found for {}.{}. Check --schema file contains this table: {}",
                        ks,
                        tbl,
                        e
                    )
                })?
        } else {
            // No mutations specified yet, fall back to first available schema
            let schemas = registry
                .read()
                .await
                .list_schemas(None)
                .await
                .map_err(|e| anyhow::anyhow!("Failed to list schemas: {}", e))?;

            schemas.into_iter().next().ok_or_else(|| {
                anyhow::anyhow!(
                    "No schema available for write operations. \
                         Provide --schema to load a schema."
                )
            })?
        }
    })
}

/// Write-only mode: parse schema directly from CQL file
fn schema_from_file(
    schema_path: &std::path::Path,
    target_table: &Option<TargetTable>,
) -> Result<TableSchema> {
    Ok({
        use cqlite_core::schema::cql_parser::{
            classify_statement, parse_create_table, split_cql_statements, StatementType,
        };
        let content = std::fs::read_to_string(schema_path)
            .map_err(|e| anyhow::anyhow!("Failed to read schema file: {}", e))?;
        let statements = split_cql_statements(&content);

        // Extract keyspace from CREATE KEYSPACE statement (simple parser)
        let mut file_keyspace: Option<String> = None;
        let mut table_schemas = Vec::new();

        for stmt in &statements {
            match classify_statement(stmt) {
                StatementType::Other(ref kind) if kind == "use" => {
                    // Extract keyspace from USE <keyspace>;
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
                    // Extract keyspace from CREATE KEYSPACE IF NOT EXISTS <name>
                    let lower = stmt.to_lowercase();
                    if lower.contains("create keyspace") {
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
                StatementType::CreateTable => {
                    if let Ok((_, mut ts)) = parse_create_table(stmt) {
                        // Apply file-level keyspace if table doesn't have one
                        if ts.keyspace.is_empty()
                            || ts.keyspace == "unknown"
                            || ts.keyspace == "default"
                        {
                            if let Some(ref ks) = file_keyspace {
                                ts.keyspace = ks.clone();
                            }
                        }
                        table_schemas.push(ts);
                    }
                }
                _ => {}
            }
        }

        // Find matching schema
        if let Some((ref ks, ref tbl)) = target_table {
            table_schemas
                .into_iter()
                .find(|ts| ts.keyspace == *ks && ts.table == *tbl)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "No schema found for {}.{} in {}",
                        ks,
                        tbl,
                        schema_path.display()
                    )
                })?
        } else {
            table_schemas.into_iter().next().ok_or_else(|| {
                anyhow::anyhow!(
                    "No CREATE TABLE statements found in {}",
                    schema_path.display()
                )
            })?
        }
    })
}

/// Handle `--mutation`, `--mutations-file` and `--flush`.
pub(super) async fn apply_write_flags(
    cli: &Cli,
    write_engine: &mut Option<WriteEngine>,
) -> Result<()> {
    // Issue #392: Handle --mutation flags
    if !cli.mutation.is_empty() {
        let engine = write_engine
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("Mutations require --writable mode"))?;

        for mutation_json in &cli.mutation {
            let result = commands::write::handle_mutation_write(engine, mutation_json).await?;
            result.display();
        }
    }

    // Issue #392: Handle --mutations-file flag
    if let Some(ref file_path) = cli.mutations_file {
        let engine = write_engine
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("Mutations file requires --writable mode"))?;

        let result = commands::write::handle_mutations_file(engine, file_path).await?;
        result.display();
    }

    // Issue #392: Handle --flush flag.
    //
    // Issue #1253: defer the flush when this same invocation also carries a DML
    // `--execute` statement. That write runs later (in the --execute block), so
    // flushing here would flush an empty memtable. The --execute DML branch
    // performs the flush itself after the write so the row reaches the SSTable.
    //
    // The DML `--execute` branch is only reached when `cli.file.is_none()`,
    // because `--file` is handled first and returns early. So only defer when
    // `--file` is absent; otherwise the standalone `--flush` must run now (the
    // deferred-to branch would never execute this invocation).
    {
        let defer_flush_to_execute = cli.file.is_none()
            && cli
                .execute
                .as_deref()
                .map(is_dml_statement)
                .unwrap_or(false);

        if cli.flush && !defer_flush_to_execute {
            if let Some(engine) = write_engine.as_mut() {
                let info = commands::write::handle_flush(engine).await?;
                commands::write::display_flush_result(info.as_ref());
            }
        }
    }

    Ok(())
}
