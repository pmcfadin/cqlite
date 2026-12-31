//! The `cqlite` program: argument handling and command dispatch.
//!
//! `src/main.rs` is a thin entry point over [`run`], so every CLI module is
//! compiled once, in this library (issue #4259 task 2.3). Events logged from
//! here carry the [`LOG_TARGET`] target, the binary's name, so log output and
//! `RUST_LOG` filters are those of the `cqlite` program.

use anyhow::Result;
use clap::Parser;
use std::path::PathBuf;
use tracing::info;

use crate::cli_types::{Cli, OutputMode};
use crate::{cli, config, error, script_executor, telemetry};

mod database;
mod execute;
#[cfg(feature = "write-support")]
mod interactive;
mod subcommands;
#[cfg(feature = "write-support")]
mod write;

/// Log target of the entry point's events (see the module documentation).
const LOG_TARGET: &str = "cqlite";

/// Run the CLI: parse the process arguments, dispatch the command and, on
/// error, print it and exit with its classified exit code.
pub async fn run() {
    // Run main logic and handle exit codes
    if let Err(e) = run_main().await {
        let exit_code = error::classify_error(&e);
        error::print_error(&e, exit_code);
        std::process::exit(exit_code.as_i32());
    }
}

/// Main CLI logic that returns Result for proper error handling
async fn run_main() -> Result<()> {
    let mut cli = Cli::parse();

    // Load configuration FIRST so the resolved observability settings
    // (CQLITE_OTEL_*/--otel-*, with file/env/flag precedence) are available
    // before we initialise telemetry and the logging subscriber.
    let config = config::Config::load(cli.config.clone(), &cli)?;

    // Initialize logging based on verbosity. Maps -v/-q exactly as the previous
    // env_logger setup did (Issue #129 hygiene preserved below).
    let log_level = match (cli.quiet, cli.verbose) {
        (true, _) => "error",
        (false, 0) => "info",
        (false, 1) => "debug",
        (false, _) => "trace",
    };

    // Initialise OpenTelemetry + the unified tracing subscriber (Issue #1033,
    // Epic #1031; ordering per issue #1702). The guard must outlive command
    // dispatch so its Drop flushes and shuts OTel down on normal exit — bind it
    // for the whole run_main scope. See `telemetry::init_telemetry` for why the
    // two init orders differ by feature.
    let _otel_guard = telemetry::init_telemetry(config.observability.to_core(), log_level)?;

    info!(target: LOG_TARGET, "Starting CQLite CLI v{}", env!("CARGO_PKG_VERSION"));

    #[cfg(feature = "state_machine")]
    check_one_shot_flags(&cli)?;

    if let Some(result) = subcommands::dispatch_file_verb(&cli, &config).await {
        return result;
    }

    // Initialize database connection
    let db_path = cli
        .database
        .clone()
        .or(config.default_database.clone())
        .unwrap_or_else(|| PathBuf::from("cqlite.db"));

    // Initialize the database engine - check for ingestion path first
    // Returns (Database, Option<SchemaRegistry>) to preserve schema info for REPL
    let (database, startup_schema_registry) =
        database::open_startup_database(&cli, &config, &db_path).await?;

    // Create output config for query execution
    let output_config = config::OutputConfig::from_cli(
        &config,
        cli.no_color,
        cli.limit,
        cli.page_size,
        cli.output.clone(),
        cli.overwrite,
    );

    // Issue #223: Determine effective output format
    // Precedence: --out (query-specific) > --format (global)
    // PRD usage example: cqlite --query "SELECT ..." --out json
    let effective_format = if let Some(out_mode) = cli.out {
        match out_mode {
            OutputMode::Table => cli::OutputFormat::Table,
            OutputMode::Json => cli::OutputFormat::Json,
            OutputMode::Csv => cli::OutputFormat::Csv,
            OutputMode::Parquet => cli::OutputFormat::Parquet,
        }
    } else {
        cli.format
    };

    // Issue #279: Validate Parquet format requires file output
    // Parquet is a binary format that cannot be meaningfully written to stdout
    if matches!(effective_format, cli::OutputFormat::Parquet) && !output_config.target.is_file() {
        return Err(anyhow::anyhow!(
            "{}",
            crate::output::OutputError::ParquetRequiresFile
        ));
    }

    #[cfg(feature = "write-support")]
    let mut write_engine = write::init_write_engine(&cli, &startup_schema_registry).await?;

    #[cfg(feature = "write-support")]
    write::apply_write_flags(&cli, &mut write_engine).await?;

    // Handle --file flag (script execution) - takes precedence over subcommands
    if let Some(ref file_path) = cli.file {
        return script_executor::execute_script_file(
            file_path,
            &database,
            &output_config,
            effective_format,
        )
        .await;
    }

    // Handle --execute flag (single statement execution) - takes precedence over subcommands
    if let Some(ref query) = cli.execute {
        return execute::execute_statement(
            &cli,
            query,
            &database,
            effective_format,
            &output_config,
            #[cfg(feature = "write-support")]
            &mut write_engine,
        )
        .await;
    }

    let command = cli.command.take();
    subcommands::dispatch_command(
        command,
        &cli,
        config,
        &db_path,
        database,
        startup_schema_registry,
        &output_config,
        effective_format,
        #[cfg(feature = "write-support")]
        &mut write_engine,
    )
    .await
}

/// Issue #231: Validate required flags for one-shot query mode
/// When --execute and --schema are provided, --data-dir (or --dataset) is required
/// Exception: DML statements (INSERT/UPDATE/DELETE) in --writable mode don't need --data-dir
#[cfg(feature = "state_machine")]
fn check_one_shot_flags(cli: &Cli) -> Result<()> {
    if cli.execute.is_some() && cli.schema.is_some() {
        if cli.data_dir.is_none() && cli.dataset.is_none() {
            let is_writable_dml =
                cli.writable && cli.execute.as_ref().map_or(false, |q| is_dml_statement(q));
            if !is_writable_dml {
                return Err(anyhow::anyhow!(
                    "Missing required flag: --data-dir\n\n\
                     One-shot query execution requires both --schema and --data-dir.\n\n\
                     Example:\n\
                     cqlite --schema schema.cql --data-dir /path/to/sstables -e 'SELECT * FROM table'"
                ));
            }
        }
    }

    Ok(())
}

/// Check if a query string is a DML statement (INSERT, UPDATE, DELETE, or BEGIN BATCH).
///
/// Delegates to `cqlite_core::cql::is_dml_statement` — see that function for
/// the canonical definition and semantics.
fn is_dml_statement(query: &str) -> bool {
    cqlite_core::cql::is_dml_statement(query)
}
