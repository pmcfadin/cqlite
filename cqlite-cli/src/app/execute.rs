//! `--execute`: single statement execution, its DML route, pre-flight schema
//! check and the experimental `read-sstable` fallback.

use anyhow::Result;
use cqlite_core::Database;
use std::path::PathBuf;

#[cfg(feature = "write-support")]
use super::is_dml_statement;
use crate::cli_types::Cli;
use crate::{cli, commands, config};
#[cfg(feature = "write-support")]
use cqlite_core::storage::write_engine::WriteEngine;

/// Execute the `--execute` statement.
pub(super) async fn execute_statement(
    cli: &Cli,
    query: &str,
    database: &Database,
    effective_format: cli::OutputFormat,
    output_config: &config::OutputConfig,
    #[cfg(feature = "write-support")] write_engine: &mut Option<WriteEngine>,
) -> Result<()> {
    // Route DML statements (INSERT/UPDATE/DELETE) to WriteEngine when --writable is set
    #[cfg(feature = "write-support")]
    if is_dml_statement(query) {
        return execute_dml(cli, query, write_engine).await;
    }

    // Issue #142: Experimental fallback to read-sstable for SELECT when ingestion unavailable
    // This is a temporary feature (disabled by default) that will be removed in M3
    // Check this FIRST before schema validation to avoid false negatives
    let will_use_fallback = if cli.enable_select_fallback {
        // Check if ingestion is unavailable (no schema or no data source)
        let ingestion_unavailable =
            cli.schema.is_none() || (cli.data_dir.is_none() && cli.dataset.is_none());

        // Check if query is a SELECT statement
        let is_select_query = query.trim().to_uppercase().starts_with("SELECT");

        ingestion_unavailable && is_select_query
    } else {
        false
    };

    // Issue #199: Pre-flight schema validation to fail-fast on schema/data mismatch
    // Only validate if NOT using fallback (fallback doesn't use schema)
    #[cfg(feature = "state_machine")]
    if !will_use_fallback {
        check_table_schema(query, database).await?;
    }

    // Execute the fallback if conditions are met
    if will_use_fallback {
        return read_sstable_fallback(cli, query, effective_format).await;
    }

    commands::execute_query(
        database,
        query,
        false, // explain
        false, // timing
        effective_format,
        output_config,
    )
    .await
}

/// Apply one DML statement to the write engine.
#[cfg(feature = "write-support")]
async fn execute_dml(cli: &Cli, query: &str, write_engine: &mut Option<WriteEngine>) -> Result<()> {
    let engine = write_engine.as_mut().ok_or_else(|| {
                    anyhow::anyhow!(
                        "DML statements require --writable mode. \
                         Use: cqlite --writable --write-dir <DIR> --schema <SCHEMA> --execute \"INSERT ...\""
                    )
                })?;

    engine
        .execute(query)
        .map_err(|e| anyhow::anyhow!("DML execution failed: {}", e))?;

    println!("OK");

    // Issue #1253: when `--flush` is combined with `--execute` in a
    // single invocation, the standalone `--flush` block in `app/write.rs` runs
    // BEFORE this DML executes, so it would flush an empty memtable
    // (the row would only reach the WAL, never Data.db). Flush here,
    // after the write, so the inserted row is persisted to the
    // SSTable within this one invocation.
    if cli.flush {
        let info = commands::write::handle_flush(engine).await?;
        commands::write::display_flush_result(info.as_ref());
    }

    Ok(())
}

/// Fail early when the queried table has no usable schema.
#[cfg(feature = "state_machine")]
async fn check_table_schema(query: &str, database: &Database) -> Result<()> {
    // Extract table name from query for validation
    // This uses a simple pattern match - for full parsing see query planner
    let table_name_result = extract_table_name_from_query(query);

    if let Ok(table_name) = table_name_result {
        // Check schema availability before query execution
        if !database.has_schema_for_table(&table_name).await {
            // Get detailed status for error message
            let status = database.schema_status(&table_name).await;

            match status {
                cqlite_core::SchemaStatus::Missing { reason, .. } => {
                    return Err(anyhow::anyhow!(
                                "Schema not found for table '{}'\n\n\
                                 Cause: {}\n\n\
                                 Troubleshooting:\n\
                                 1. Verify table name matches schema definition\n\
                                 2. Check that schema file was loaded correctly\n\
                                 3. Use 'read-sstable' command to inspect SSTable contents directly",
                                table_name,
                                reason
                            ));
                }
                cqlite_core::SchemaStatus::ExtractionFailed {
                    cause, suggestion, ..
                } => {
                    return Err(anyhow::anyhow!(
                        "Schema extraction failed for table '{}'\n\n\
                                 Cause: {}\n\n\
                                 Troubleshooting:\n\
                                 1. {}\n\
                                 2. Verify SSTable files are valid Cassandra 5.0 format\n\
                                 3. Check that Statistics.db contains SerializationHeader\n\
                                 4. Try regenerating SSTables from CQL schema",
                        table_name,
                        cause,
                        suggestion
                    ));
                }
                _ => {} // Schema available, continue to query execution
            }
        }
    }
    // If table name extraction fails, let query planner handle it

    Ok(())
}

/// Issue #142: run the SELECT through `read-sstable` instead of the query engine.
async fn read_sstable_fallback(
    cli: &Cli,
    query: &str,
    effective_format: cli::OutputFormat,
) -> Result<()> {
    eprintln!(
        "⚠️  Using experimental read-sstable fallback (temporary feature, disabled by default)"
    );

    // Extract table path from SELECT query using simple regex
    // Supports patterns like: SELECT * FROM /path/to/table or SELECT * FROM path/to/table
    let table_path_result = extract_table_path_from_select(query);

    match table_path_result {
        Ok(table_path) => {
            eprintln!("📂 Extracted table path: {}", table_path.display());

            // Call read-sstable command with extracted path
            return commands::read_sstable::execute_read_sstable_command(
                &table_path,
                effective_format,
                cli.limit,
                0,     // skip
                false, // keys_only
                false, // raw
                cli.verbose > 0,
                cli.quiet,
            )
            .await;
        }
        Err(e) => {
            return Err(anyhow::anyhow!(
                "SELECT fallback failed: {}. \
                             Provide schema and data-dir for full query engine support.",
                e
            ));
        }
    }
}

/// Extract table name from query for schema validation (Issue #199)
///
/// This is a simple pattern match for pre-flight validation.
/// The query planner will do full parsing during execution.
fn extract_table_name_from_query(query: &str) -> Result<String> {
    let normalized = query.trim().to_uppercase();

    // Handle SELECT statements
    if let Some(from_pos) = normalized.find("FROM") {
        let after_from = query[from_pos + 4..].trim();
        let table_name = after_from
            .split_whitespace()
            .next()
            .ok_or_else(|| anyhow::anyhow!("No table name found after FROM clause"))?;

        // Remove trailing semicolon or WHERE clause
        let cleaned = table_name
            .trim_end_matches(';')
            .split_whitespace()
            .next()
            .unwrap_or(table_name);

        // Handle qualified table names (keyspace.table) - extract just the table part
        let table_only = cleaned.split('.').last().unwrap_or(cleaned);

        return Ok(table_only.to_string());
    }

    // Handle INSERT statements
    if let Some(into_pos) = normalized.find("INTO") {
        let after_into = query[into_pos + 4..].trim();
        let table_name = after_into
            .split_whitespace()
            .next()
            .ok_or_else(|| anyhow::anyhow!("No table name found after INTO clause"))?;

        // Handle qualified table names (keyspace.table)
        let cleaned = table_name.trim_end_matches(';');
        let table_only = cleaned.split('.').last().unwrap_or(cleaned);
        return Ok(table_only.to_string());
    }

    // Handle UPDATE statements
    if let Some(update_pos) = normalized.find("UPDATE") {
        let after_update = query[update_pos + 6..].trim();
        let table_name = after_update
            .split_whitespace()
            .next()
            .ok_or_else(|| anyhow::anyhow!("No table name found after UPDATE clause"))?;

        // Handle qualified table names (keyspace.table)
        let cleaned = table_name.trim_end_matches(';');
        let table_only = cleaned.split('.').last().unwrap_or(cleaned);
        return Ok(table_only.to_string());
    }

    // Handle DELETE statements
    if normalized.find("DELETE").is_some() {
        if let Some(from_pos) = normalized.find("FROM") {
            let after_from = query[from_pos + 4..].trim();
            let table_name = after_from
                .split_whitespace()
                .next()
                .ok_or_else(|| anyhow::anyhow!("No table name found after FROM clause"))?;

            // Handle qualified table names (keyspace.table)
            let cleaned = table_name.trim_end_matches(';');
            let table_only = cleaned.split('.').last().unwrap_or(cleaned);
            return Ok(table_only.to_string());
        }
    }

    Err(anyhow::anyhow!("Unable to extract table name from query"))
}

/// Extract table path from SELECT query for fallback routing (Issue #142)
/// Supports simple patterns: SELECT * FROM /path/to/table
fn extract_table_path_from_select(query: &str) -> Result<PathBuf> {
    // Remove extra whitespace and normalize
    let normalized_query = query
        .trim()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let uppercase_query = normalized_query.to_uppercase();

    // Find FROM clause
    if let Some(from_pos) = uppercase_query.find("FROM") {
        // Extract text after FROM
        let after_from = &normalized_query[from_pos + 4..].trim();

        // Find first token after FROM (this should be the path)
        let path_token = after_from
            .split_whitespace()
            .next()
            .ok_or_else(|| anyhow::anyhow!("No table path found after FROM clause"))?;

        // Remove trailing semicolon if present
        let cleaned_path = path_token.trim_end_matches(';');

        // SECURITY: Check for directory traversal attempts before canonicalization
        // Issue #142: Defense-in-depth for temporary fallback feature
        if cleaned_path.contains("..") {
            return Err(anyhow::anyhow!(
                "Security violation: path contains '..' which could indicate directory traversal attempt: {}",
                cleaned_path
            ));
        }

        let path = PathBuf::from(cleaned_path);

        // SECURITY: Canonicalize to resolve symlinks and validate path exists
        let canonical_path = path.canonicalize().map_err(|e| {
            anyhow::anyhow!(
                "Table path does not exist or is inaccessible: {}. Ensure the path points to a valid SSTable file or directory. Error: {}",
                path.display(),
                e
            )
        })?;

        Ok(canonical_path)
    } else {
        Err(anyhow::anyhow!(
            "Invalid SELECT query: missing FROM clause. Use format: SELECT * FROM /path/to/table"
        ))
    }
}
