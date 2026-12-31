//! Subcommand dispatch, including the REPL and TUI entry points.

use anyhow::Result;
use cqlite_core::schema::registry::SchemaRegistry;
use cqlite_core::Database;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;
#[cfg(feature = "state_machine")]
use tracing::info;

#[cfg(feature = "state_machine")]
use super::database::create_core_config;
use super::database::OpenedDatabase;
#[cfg(feature = "write-support")]
use super::interactive::run_writable_interactive;
#[cfg(feature = "state_machine")]
use super::LOG_TARGET;
#[cfg(feature = "state_machine")]
use cqlite_core::ingestion::{ingest, IngestionConfig};
#[cfg(feature = "write-support")]
use cqlite_core::storage::write_engine::WriteEngine;

use crate::cli_types::{AdminCommands, Cli, Commands, ExportSstableArgs, MaintenanceArgs};
use crate::commands::info::execute_info_command;
use crate::{cli, commands, config, repl, tui};

/// Run a file-level verb, which needs no database. `None` for every other command.
pub(super) async fn dispatch_file_verb(cli: &Cli, config: &config::Config) -> Option<Result<()>> {
    Some(match &cli.command {
        // `verify` operates directly on an SSTable directory and needs no Database /
        // schema / write-engine, so short-circuit before any database init (epic
        // #970, issue #1000). On a failing verification the handler prints the
        // report and exits non-zero.
        Some(cmd @ Commands::Verify { .. }) => commands::verify::dispatch_verify(cmd).await,
        // File-level verbs (no Database): `salvage` (#4196) and `rebuild` (#4197) short-circuit like
        // `verify`, their cfg-gated bodies in `commands::dispatch_*`; `sweep` (#4194), `diagnose`
        // (#4204), `find` (#4205, own 0/1/2 exit codes), `explain` (#4193), `diff` (#4201, read-only).
        Some(Commands::Salvage(args)) => {
            commands::dispatch_salvage(cli.schema.as_deref(), args).await
        }
        Some(Commands::Rebuild(args)) => {
            commands::dispatch_rebuild(cli.schema.as_deref(), args).await
        }
        Some(Commands::Sweep(args)) => commands::sweep::execute_sweep_command(args).await,
        Some(Commands::Diagnose(args)) => {
            commands::dispatch_diagnose(cli.schema.as_deref(), args).await
        }
        Some(Commands::Find(args)) => commands::dispatch_find(cli.schema.as_deref(), args).await,
        Some(Commands::Explain(_)) => commands::explain::dispatch_explain(cli, config).await,
        Some(Commands::Diff(args)) => commands::diff::dispatch_diff(cli, config, args).await,
        _ => return None,
    })
}

/// Dispatch a command that runs against the opened database.
#[allow(clippy::too_many_arguments)]
pub(super) async fn dispatch_command(
    command: Option<Commands>,
    cli: &Cli,
    config: config::Config,
    db_path: &PathBuf,
    database: Database,
    startup_schema_registry: Option<Arc<RwLock<SchemaRegistry>>>,
    output_config: &config::OutputConfig,
    effective_format: cli::OutputFormat,
    #[cfg(feature = "write-support")] write_engine: &mut Option<WriteEngine>,
) -> Result<()> {
    match command {
        Some(Commands::Repl) => {
            run_repl(cli, config, db_path, database, startup_schema_registry).await
        }
        Some(Commands::Tui) => run_tui(config, db_path, database, startup_schema_registry).await,
        Some(Commands::Query {
            query,
            explain,
            timing,
        }) => {
            commands::execute_query(
                &database,
                &query,
                explain,
                timing,
                effective_format,
                &output_config,
            )
            .await
        }
        Some(Commands::Import {
            file,
            format,
            table,
            mapping: _,
            batch_size: _,
        }) => commands::import_data(&database, &file, format, Some(&table), cli.quiet).await,
        Some(Commands::Export {
            file,
            format,
            table,
            query,
            limit,
        }) => {
            commands::export_data(
                &database,
                &table,
                &file,
                format,
                query.as_deref(),
                limit,
                cli.quiet,
            )
            .await
        }
        Some(Commands::Admin { command }) => {
            commands::admin::handle_admin_command(&database, command).await
        }
        Some(Commands::Schema { command }) => {
            commands::schema::handle_schema_command(&database, command).await
        }
        Some(Commands::Bench { command }) => {
            commands::bench::handle_bench_command(&database, command).await
        }
        Some(Commands::ReadSstable {
            file,
            format,
            limit,
            skip,
            keys_only,
            raw,
            verbose,
        }) => {
            commands::read_sstable::execute_read_sstable_command(
                &file, format, limit, skip, keys_only, raw, verbose, cli.quiet,
            )
            .await
        }
        Some(Commands::ReadCommitlog {
            file,
            format,
            limit,
        }) => {
            commands::read_commitlog::execute_read_commitlog_command(
                &file, format, limit, cli.quiet,
            )
            .await
        }
        Some(Commands::Info {
            path,
            format,
            detailed,
        }) => {
            match path {
                Some(path) => {
                    execute_info_command(
                        &path,
                        detailed,
                        format,
                        false, // validate - default to false
                        cli.schema.as_deref(),
                        cli.auto_detect,
                        cli.cassandra_version.clone(),
                    )
                    .await
                }
                None => {
                    println!("📋 Displaying database information");
                    commands::admin::handle_admin_command(&database, AdminCommands::Info).await
                }
            }
        }
        // Issue #392: Write support subcommands
        Some(Commands::Maintenance(MaintenanceArgs { budget_ms })) => {
            #[cfg(feature = "write-support")]
            {
                let engine = write_engine
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("Maintenance requires --writable mode"))?;
                let report = commands::write::handle_maintenance(engine, budget_ms)?;
                commands::write::display_maintenance_report(&report);
                Ok(())
            }
            #[cfg(not(feature = "write-support"))]
            {
                let _ = budget_ms;
                Err(anyhow::anyhow!(
                    "Write support is not enabled. Build with --features write-support to enable write operations."
                ))
            }
        }
        Some(Commands::WriteStats) => {
            #[cfg(feature = "write-support")]
            {
                let engine = write_engine
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Write stats requires --writable mode"))?;
                let stats = commands::write::handle_write_stats(engine)?;
                stats.display();
                Ok(())
            }
            #[cfg(not(feature = "write-support"))]
            {
                Err(anyhow::anyhow!(
                    "Write support is not enabled. Build with --features write-support to enable write operations."
                ))
            }
        }
        Some(Commands::ExportSstable(ExportSstableArgs {
            output,
            keyspace,
            table,
            compact,
            skip_validate,
        })) => {
            #[cfg(feature = "write-support")]
            {
                let engine = write_engine
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("Export requires --writable mode"))?;
                let result = commands::write::handle_export(
                    engine,
                    &output,
                    &keyspace,
                    &table,
                    compact,
                    skip_validate,
                )
                .await?;
                result.display();
                Ok(())
            }
            #[cfg(not(feature = "write-support"))]
            {
                let _ = (output, keyspace, table, compact, skip_validate);
                Err(anyhow::anyhow!(
                    "Write support is not enabled. Build with --features write-support to enable write operations."
                ))
            }
        }
        Some(Commands::Compact(args)) => {
            #[cfg(feature = "write-support")]
            {
                let result = commands::write::handle_compact(&args).await?;
                result.display();
                Ok(())
            }
            #[cfg(not(feature = "write-support"))]
            {
                let _ = args;
                Err(anyhow::anyhow!(
                    "Write support is not enabled. Build with --features write-support to enable write operations."
                ))
            }
        }
        // Issue #705 / Epic #696 DS9: Delta-export CDC subcommand
        Some(Commands::DeltaExport(args)) => {
            #[cfg(feature = "delta-export")]
            {
                let result = commands::delta_export::handle_delta_export(&args).await?;
                result.display();
                Ok(())
            }
            #[cfg(not(feature = "delta-export"))]
            {
                let _ = args;
                Err(anyhow::anyhow!(
                    "Delta-export is not enabled in this build.\n\
                     Rebuild with: cargo build --package cqlite-cli --features delta-export"
                ))
            }
        }
        // All dispatched by the short-circuits before database init (see above).
        Some(
            Commands::Verify { .. }
            | Commands::Salvage(_)
            | Commands::Rebuild(_)
            | Commands::Sweep(_)
            | Commands::Diagnose(_)
            | Commands::Find(_)
            | Commands::Explain(_)
            | Commands::Diff(_),
        ) => {
            unreachable!("file-only verbs are dispatched before database initialization")
        }
        None => {
            // Issue #1693 (AG4): with `--writable` and no one-shot operation
            // requested, drop into an interactive writable session that flushes
            // (via `engine.close()`) on SIGINT / EOF instead of just printing
            // help and dropping the engine unflushed.
            #[cfg(feature = "write-support")]
            if cli.execute.is_none()
                && cli.file.is_none()
                && cli.mutation.is_empty()
                && cli.mutations_file.is_none()
                && !cli.flush
            {
                if let Some(engine) = write_engine.as_mut() {
                    return run_writable_interactive(engine).await;
                }
            }
            // Default to help message for now
            println!("CQLite CLI v{}", env!("CARGO_PKG_VERSION"));
            println!("Use --help for available commands");
            Ok(())
        }
    }
}

/// Database for the REPL: ingest from the config file when it names schemas and data.
#[cfg_attr(not(feature = "state_machine"), allow(unused_variables))]
async fn repl_database(
    config: &config::Config,
    database: Database,
    startup_schema_registry: Option<Arc<RwLock<SchemaRegistry>>>,
) -> Result<OpenedDatabase> {
    #[cfg(feature = "state_machine")]
    let opened = if let Some(data_directory) = config
        .data_directory
        .as_ref()
        .filter(|_| !config.schema_paths.is_empty())
    {
        info!(target: LOG_TARGET, "REPL: Running ingestion from config file");
        info!(target: LOG_TARGET,
            "REPL: Loading {} schema file(s) from config",
            config.schema_paths.len()
        );
        info!(target: LOG_TARGET,
            "REPL: Discovering SSTables in: {}",
            data_directory.display()
        );

        let ingestion_config = IngestionConfig {
            schema_paths: config.schema_paths.clone(),
            data_dir: data_directory.clone(),
            version_hint: config.cassandra_version.clone(),
            core_config: create_core_config(&config)?,
            table_directory_filter: None, // REPL doesn't filter tables
        };

        match ingest(ingestion_config).await {
            Ok(result) => {
                info!(target: LOG_TARGET,
                    "REPL ingestion complete: {} schema(s) loaded, {} SSTable(s) discovered, {} keyspace(s) found",
                    result.schema_load_result.schemas_loaded,
                    result.discovery_summary.sstables_found,
                    result.discovery_summary.keyspaces.len()
                );
                (result.database, Some(result.schema_registry))
            }
            Err(e) => {
                return Err(anyhow::anyhow!(
                            "REPL ingestion failed: {}. Check schema paths and data directory in config file.",
                            e
                        ));
            }
        }
    } else {
        // No config-based ingestion, use existing database and startup schema registry
        (database, startup_schema_registry)
    };

    #[cfg(not(feature = "state_machine"))]
    let opened = (database, startup_schema_registry);
    Ok(opened)
}

/// REPL mode (interactive with line editing and history)
async fn run_repl(
    cli: &Cli,
    config: config::Config,
    db_path: &PathBuf,
    database: Database,
    startup_schema_registry: Option<Arc<RwLock<SchemaRegistry>>>,
) -> Result<()> {
    let (database, repl_schema_registry) =
        repl_database(&config, database, startup_schema_registry).await?;

    // REPL mode (interactive with line editing and history)
    // Create REPL configuration from loaded config (not hardcoded!)
    let repl_config = repl::ReplConfig {
        mode: repl::ReplMode::Interactive,
        // Use config.repl settings with CLI flag overrides
        enable_history: config.repl.enable_history,
        enable_completion: config.repl.enable_completion,
        enable_colors: if cli.no_color {
            false
        } else {
            config.repl.enable_colors
        },
        output_format: repl::OutputFormat::Table,
        max_history_size: config.repl.max_history_size,
        page_size: cli.page_size.unwrap_or(config.repl.page_size),
        show_timing: config.repl.show_timing,
        enable_paging: config.repl.enable_paging,
        prompt: config.repl.prompt.clone(),
        prompt_continuation: config.repl.prompt_continuation.clone(),
        show_status_line: true, // Issue #242: Enable status line by default
    };

    // Initialize and run REPL engine with schema registry from startup ingestion
    let mut engine = repl::ReplEngine::with_schema_registry(
        repl_config,
        db_path,
        config,
        database,
        repl_schema_registry,
    )
    .map_err(|e| anyhow::anyhow!("Failed to initialize REPL: {}", e))?;

    // Run REPL and convert ReplError to proper exit codes
    engine.run().await.map_err(|e| {
        // Convert ReplError to anyhow::Error while preserving exit code information
        match &e {
            repl::ReplError::SchemaError(msg) => {
                anyhow::anyhow!("Schema error: {}", msg)
            }
            repl::ReplError::DataDirectoryError(msg) => {
                anyhow::anyhow!("Data directory error: {}", msg)
            }
            repl::ReplError::UnsupportedFeature(msg) => {
                anyhow::anyhow!("Unsupported feature: {}", msg)
            }
            _ => anyhow::anyhow!("REPL error: {}", e),
        }
    })
}

/// Database for the TUI: ingest from the config file when it names schemas and data.
#[cfg_attr(not(feature = "state_machine"), allow(unused_variables))]
async fn tui_database(
    config: &config::Config,
    database: Database,
    startup_schema_registry: Option<Arc<RwLock<SchemaRegistry>>>,
) -> Result<OpenedDatabase> {
    #[cfg(feature = "state_machine")]
    let opened = if let Some(data_directory) = config
        .data_directory
        .as_ref()
        .filter(|_| !config.schema_paths.is_empty())
    {
        info!(target: LOG_TARGET, "TUI: Running ingestion from config file");
        info!(target: LOG_TARGET,
            "TUI: Loading {} schema file(s) from config",
            config.schema_paths.len()
        );
        info!(target: LOG_TARGET,
            "TUI: Discovering SSTables in: {}",
            data_directory.display()
        );

        let ingestion_config = IngestionConfig {
            schema_paths: config.schema_paths.clone(),
            data_dir: data_directory.clone(),
            version_hint: config.cassandra_version.clone(),
            core_config: create_core_config(&config)?,
            table_directory_filter: None, // TUI doesn't filter tables
        };

        match ingest(ingestion_config).await {
            Ok(result) => {
                info!(target: LOG_TARGET,
                    "TUI ingestion complete: {} schema(s) loaded, {} SSTable(s) discovered, {} keyspace(s) found",
                    result.schema_load_result.schemas_loaded,
                    result.discovery_summary.sstables_found,
                    result.discovery_summary.keyspaces.len()
                );
                (result.database, Some(result.schema_registry))
            }
            Err(e) => {
                return Err(anyhow::anyhow!(
                            "TUI ingestion failed: {}. Check schema paths and data directory in config file.",
                            e
                        ));
            }
        }
    } else {
        // No config-based ingestion, use existing database and startup schema registry
        (database, startup_schema_registry)
    };

    #[cfg(not(feature = "state_machine"))]
    let opened = (database, startup_schema_registry);

    Ok(opened)
}

/// TUI mode (full-screen terminal UI)
async fn run_tui(
    config: config::Config,
    db_path: &PathBuf,
    database: Database,
    startup_schema_registry: Option<Arc<RwLock<SchemaRegistry>>>,
) -> Result<()> {
    let (database, _tui_schema_registry) =
        tui_database(&config, database, startup_schema_registry).await?;

    tui::start_tui_mode(db_path, &config, database)
        .await
        .map_err(|e| anyhow::anyhow!("TUI error: {}", e))
}
