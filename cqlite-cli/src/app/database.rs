//! Opening the database a command runs against: one-shot ingestion
//! (`--schema` with `--data-dir`/`--dataset`) or a plain `Database::open`.

use anyhow::Result;
use cqlite_core::{Config as CoreConfig, Database};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::info;

#[cfg(feature = "state_machine")]
use cqlite_core::ingestion::{ingest, IngestionConfig};
use cqlite_core::schema::registry::SchemaRegistry;

use super::LOG_TARGET;
use crate::cli_types::Cli;
use crate::{config, core_config};

/// A database plus the schema registry ingestion built, if it ran.
pub(super) type OpenedDatabase = (Database, Option<Arc<RwLock<SchemaRegistry>>>);

/// Open the database for this invocation.
#[cfg_attr(not(feature = "state_machine"), allow(unused_variables))]
pub(super) async fn open_startup_database(
    cli: &Cli,
    config: &config::Config,
    db_path: &PathBuf,
) -> Result<OpenedDatabase> {
    #[cfg(feature = "state_machine")]
    if let Some(schema) = &cli.schema {
        // One-shot ingestion path: load schema and discover SSTables
        if let Some(dataset_name) = &cli.dataset {
            info!(target: LOG_TARGET, "Using one-shot ingestion mode");
            return ingest_dataset(cli, config, schema, dataset_name).await;
        }
        if let Some(data_dir) = &cli.data_dir {
            info!(target: LOG_TARGET, "Using one-shot ingestion mode");
            return ingest_data_dir(cli, config, schema, data_dir).await;
        }
    }

    // Original Database::open() path for backward compatibility
    Ok((initialize_database(db_path, config).await?, None))
}

/// `--dataset` mode: ingest one dataset under the datasets root.
#[cfg(feature = "state_machine")]
async fn ingest_dataset(
    cli: &Cli,
    config: &config::Config,
    schema: &PathBuf,
    dataset_name: &String,
) -> Result<OpenedDatabase> {
    // SECURITY: Validate dataset name to prevent directory traversal attacks
    if dataset_name.contains("..")
        || dataset_name.contains('/')
        || dataset_name.contains('\\')
        || dataset_name.starts_with('.')
    {
        return Err(anyhow::anyhow!(
            "Invalid dataset name '{}': must not contain '..', '/', '\\', or start with '.'",
            dataset_name
        ));
    }

    // Dataset mode: use sstables directory path directly
    // The dataset structure is: datasets_root/sstables/{dataset_name}/
    // which is flat (not production keyspace/table-uuid layout)
    info!(target: LOG_TARGET, "Dataset mode: using dataset '{}'", dataset_name);

    // Get datasets root from environment variable or use default
    let datasets_root = std::env::var("CQLITE_DATASETS_ROOT")
        .ok()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("test-data/datasets"));

    info!(target: LOG_TARGET, "Using datasets root: {}", datasets_root.display());

    // For dataset mode, use the sstables/{dataset_name} directory as the data_dir
    // The DiscoveryService will scan this flat structure
    let dataset_data_dir = datasets_root.join("sstables").join(dataset_name);

    // SECURITY: Canonicalize and verify the path stays within datasets_root
    let canonical_dir = dataset_data_dir.canonicalize().map_err(|e| {
        anyhow::anyhow!(
            "Dataset '{}' not found or inaccessible: {}. Check CQLITE_DATASETS_ROOT={}",
            dataset_name,
            e,
            datasets_root.display()
        )
    })?;

    let canonical_root = datasets_root.canonicalize().map_err(|e| {
        anyhow::anyhow!(
            "Datasets root directory not found: {}. Check CQLITE_DATASETS_ROOT={}",
            e,
            datasets_root.display()
        )
    })?;

    if !canonical_dir.starts_with(&canonical_root) {
        return Err(anyhow::anyhow!(
            "Security violation: dataset path '{}' escaped datasets root directory",
            dataset_name
        ));
    }

    info!(target: LOG_TARGET, "Dataset data directory: {}", dataset_data_dir.display());

    // DATASET MODE FIX: The dataset directory IS the keyspace directory with table subdirectories
    // Use DiscoveryService, but pass the parent (sstables/) so scanner finds dataset as keyspace
    let dataset_parent = datasets_root.join("sstables");

    // Use standard ingestion with the PARENT directory and filter by dataset name
    let dataset_segment = format!("/{}/", dataset_name);
    let ingestion_config = IngestionConfig {
        schema_paths: vec![schema.clone()],
        data_dir: dataset_parent, // Scanner will find all datasets as keyspaces
        version_hint: cli.cassandra_version.clone(),
        core_config: create_core_config(&config)?,
        table_directory_filter: Some(dataset_segment), // Filter to this dataset only
    };

    // Ingest - filtering happens inside ingestion module
    Ok(match ingest(ingestion_config).await {
        Ok(result) => {
            info!(target: LOG_TARGET,
                "Dataset ingestion complete: {} schemas loaded, {} table directories from '{}'",
                result.schema_load_result.schemas_loaded,
                result.discovery_summary.table_directories.len(),
                dataset_name
            );
            (result.database, Some(result.schema_registry))
        }
        Err(e) => {
            return Err(anyhow::anyhow!("Dataset ingestion failed: {}", e));
        }
    })
}

/// Production mode: use standard ingestion with DiscoveryService (no filter)
#[cfg(feature = "state_machine")]
async fn ingest_data_dir(
    cli: &Cli,
    config: &config::Config,
    schema: &PathBuf,
    data_dir: &PathBuf,
) -> Result<OpenedDatabase> {
    let ingestion_config = IngestionConfig {
        schema_paths: vec![schema.clone()],
        data_dir: data_dir.clone(),
        version_hint: cli.cassandra_version.clone(),
        core_config: create_core_config(&config)?,
        table_directory_filter: None,
    };

    Ok(match ingest(ingestion_config).await {
        Ok(result) => {
            info!(target: LOG_TARGET,
                "Ingestion complete: {} schemas loaded, {} SSTables found",
                result.schema_load_result.schemas_loaded,
                result.discovery_summary.sstables_found
            );
            (result.database, Some(result.schema_registry))
        }
        Err(e) => {
            // Error will be classified by error.rs for proper exit codes
            return Err(anyhow::anyhow!("Ingestion failed: {}", e));
        }
    })
}

/// Initialize the database engine with proper configuration
async fn initialize_database(db_path: &PathBuf, config: &config::Config) -> Result<Database> {
    // Create the database directory if it doesn't exist
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    // Convert CLI config to core config
    let core_config = create_core_config(config)?;

    info!(target: LOG_TARGET, "Initializing database at: {}", db_path.display());

    // Open the database with the core configuration
    let database = Database::open(db_path, core_config)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to initialize database: {}", e))?;

    info!(target: LOG_TARGET, "Database initialized successfully");

    Ok(database)
}

/// Convert CLI configuration to core database configuration.
///
/// Delegates to `core_config::to_core_config` (issue #1695) so the mapping —
/// including `performance.query_timeout_ms` → `query.max_execution_time`, the
/// knob the engine enforces — lives in a module an integration test can import.
/// The binary runs this same compiled copy (issue #4259 task 2.3).
pub(super) fn create_core_config(cli_config: &config::Config) -> Result<CoreConfig> {
    core_config::to_core_config(cli_config)
}
