//! Write-Read Roundtrip Tests for CQLite M5 Write Support
//!
//! This module contains comprehensive TDD validation tests that verify
//! the writer produces files that the reader can correctly parse.
//!
//! ## Test Structure
//!
//! Tests are organized by SSTable component:
//! - `statistics.rs` - Statistics.db roundtrip
//! - `index.rs` - Index.db roundtrip
//! - `filter.rs` - Filter.db roundtrip (Bloom filter)
//! - `summary.rs` - Summary.db roundtrip
//! - `data_single.rs` - Single partition Data.db roundtrip
//! - `data_multi.rs` - Multi partition Data.db roundtrip
//! - `type_coverage.rs` - All CQL type roundtrips
//! - `edge_cases.rs` - Edge cases and boundary conditions
//!
//! ## Feature Gate
//!
//! All tests require the `write-support` feature:
//! ```bash
//! cargo test --package cqlite-core --features write-support
//! ```
//!
//! ## TDD Pattern
//!
//! Tests follow the TDD pattern:
//! 1. Start with `#[ignore]` attribute
//! 2. Remove `#[ignore]` when test passes
//! 3. Document specific bugs in comments if test fails

#![cfg(feature = "write-support")]

#[path = "write_read_roundtrip/batch_timestamps.rs"]
mod batch_timestamps;
#[path = "write_read_roundtrip/borrowed_liveness.rs"]
mod borrowed_liveness;
#[cfg(feature = "state_machine")]
#[path = "write_read_roundtrip/collection_overwrite.rs"]
mod collection_overwrite;
#[cfg(feature = "state_machine")]
#[path = "write_read_roundtrip/collection_replay.rs"]
mod collection_replay;
#[path = "write_read_roundtrip/collection_timestamps.rs"]
mod collection_timestamps;
#[path = "write_read_roundtrip/compaction_timestamps.rs"]
mod compaction_timestamps;
#[path = "write_read_roundtrip/data_multi.rs"]
mod data_multi;
#[path = "write_read_roundtrip/data_single.rs"]
mod data_single;
#[path = "write_read_roundtrip/edge_cases.rs"]
mod edge_cases;
#[path = "write_read_roundtrip/equal_timestamps.rs"]
mod equal_timestamps;
#[path = "write_read_roundtrip/filter.rs"]
mod filter;
#[path = "write_read_roundtrip/full_roundtrip.rs"]
mod full_roundtrip;
#[path = "write_read_roundtrip/index.rs"]
mod index;
#[path = "write_read_roundtrip/null_assignment.rs"]
mod null_assignment;
#[path = "write_read_roundtrip/prefix_delete.rs"]
mod prefix_delete;
#[path = "write_read_roundtrip/prefix_delete_wal.rs"]
mod prefix_delete_wal;
#[path = "write_read_roundtrip/row_liveness.rs"]
mod row_liveness;
#[path = "write_read_roundtrip/statement_strictness.rs"]
mod statement_strictness;
#[path = "write_read_roundtrip/statistics.rs"]
mod statistics;
#[path = "write_read_roundtrip/summary.rs"]
mod summary;
#[path = "write_read_roundtrip/type_coverage.rs"]
mod type_coverage;
#[path = "write_read_roundtrip/wide_partition.rs"]
mod wide_partition;

use cqlite_core::platform::Platform;
use cqlite_core::schema::{
    ClusteringColumn, ClusteringOrder, Column, KeyColumn, SchemaRegistry, SchemaRegistryConfig,
    TableSchema, UdtRegistry,
};
use cqlite_core::storage::sstable::SSTableManager;
use cqlite_core::storage::write_engine::{
    CellOperation, ClusteringKey, Mutation, PartitionKey, TableId, WriteEngine, WriteEngineConfig,
};
use cqlite_core::types::Value;
use cqlite_core::Config;
use cqlite_core::ScanRow;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

/// Create a simple test schema with partition key and two columns
pub fn create_simple_schema() -> TableSchema {
    TableSchema {
        keyspace: "test_roundtrip".to_string(),
        table: "simple".to_string(),
        partition_keys: vec![KeyColumn {
            name: "id".to_string(),
            data_type: "int".to_string(),
            position: 0,
        }],
        clustering_keys: vec![],
        columns: vec![
            Column {
                name: "id".to_string(),
                data_type: "int".to_string(),
                nullable: false,
                default: None,
                is_static: false,
            },
            Column {
                name: "name".to_string(),
                data_type: "text".to_string(),
                nullable: true,
                default: None,
                is_static: false,
            },
            Column {
                name: "value".to_string(),
                data_type: "int".to_string(),
                nullable: true,
                default: None,
                is_static: false,
            },
        ],
        comments: HashMap::new(),
        dropped_columns: HashMap::new(),
    }
}

/// Create a schema with clustering key for testing wide partitions
pub fn create_clustering_schema() -> TableSchema {
    TableSchema {
        keyspace: "test_roundtrip".to_string(),
        table: "clustered".to_string(),
        partition_keys: vec![KeyColumn {
            name: "pk".to_string(),
            data_type: "int".to_string(),
            position: 0,
        }],
        clustering_keys: vec![ClusteringColumn {
            name: "ck".to_string(),
            data_type: "text".to_string(),
            position: 0,
            order: ClusteringOrder::Asc,
        }],
        columns: vec![
            Column {
                name: "pk".to_string(),
                data_type: "int".to_string(),
                nullable: false,
                default: None,
                is_static: false,
            },
            Column {
                name: "ck".to_string(),
                data_type: "text".to_string(),
                nullable: false,
                default: None,
                is_static: false,
            },
            Column {
                name: "data".to_string(),
                data_type: "text".to_string(),
                nullable: true,
                default: None,
                is_static: false,
            },
        ],
        comments: HashMap::new(),
        dropped_columns: HashMap::new(),
    }
}

/// Create a nullable column with standard defaults
fn col(name: &str, data_type: &str) -> Column {
    Column {
        name: name.to_string(),
        data_type: data_type.to_string(),
        nullable: true,
        default: None,
        is_static: false,
    }
}

/// Create a non-nullable column (for primary key components)
fn key_col(name: &str, data_type: &str) -> Column {
    Column {
        name: name.to_string(),
        data_type: data_type.to_string(),
        nullable: false,
        default: None,
        is_static: false,
    }
}

/// Create a comprehensive schema with all supported types
pub fn create_comprehensive_schema() -> TableSchema {
    TableSchema {
        keyspace: "test_roundtrip".to_string(),
        table: "all_types".to_string(),
        partition_keys: vec![KeyColumn {
            name: "pk".to_string(),
            data_type: "int".to_string(),
            position: 0,
        }],
        clustering_keys: vec![ClusteringColumn {
            name: "ck".to_string(),
            data_type: "text".to_string(),
            position: 0,
            order: ClusteringOrder::Asc,
        }],
        columns: vec![
            key_col("pk", "int"),
            key_col("ck", "text"),
            col("text_col", "text"),
            col("int_col", "int"),
            col("bigint_col", "bigint"),
            col("boolean_col", "boolean"),
            col("timestamp_col", "timestamp"),
            col("uuid_col", "uuid"),
            col("tinyint_col", "tinyint"),
            col("smallint_col", "smallint"),
            col("float_col", "float"),
            col("double_col", "double"),
            col("blob_col", "blob"),
            col("date_col", "date"),
            col("time_col", "time"),
            col("inet_col", "inet"),
            col("varint_col", "varint"),
            col("decimal_col", "decimal"),
            col("duration_col", "duration"),
            col("tuple_col", "tuple<int, text>"),
            col("frozen_col", "frozen<list<int>>"),
        ],
        comments: HashMap::new(),
        dropped_columns: HashMap::new(),
    }
}

/// Create a simple mutation
pub fn create_simple_mutation(id: i32, name: &str, value: i32, timestamp: i64) -> Mutation {
    let table_id = TableId::new("test_roundtrip", "simple");
    let pk = PartitionKey::single("id", Value::Integer(id));
    let ops = vec![
        CellOperation::Write {
            column: "name".to_string(),
            value: Value::text(name.to_string()),
        },
        CellOperation::Write {
            column: "value".to_string(),
            value: Value::Integer(value),
        },
    ];

    Mutation::new(table_id, pk, None, ops, timestamp, None)
}

/// Create a mutation with clustering key
pub fn create_clustered_mutation(pk: i32, ck: &str, data: &str, timestamp: i64) -> Mutation {
    let table_id = TableId::new("test_roundtrip", "clustered");
    let partition_key = PartitionKey::single("pk", Value::Integer(pk));
    let clustering_key = Some(ClusteringKey::single("ck", Value::text(ck.to_string())));
    let ops = vec![CellOperation::Write {
        column: "data".to_string(),
        value: Value::text(data.to_string()),
    }];

    Mutation::new(
        table_id,
        partition_key,
        clustering_key,
        ops,
        timestamp,
        None,
    )
}

/// Create a comprehensive mutation with all supported types
pub fn create_comprehensive_mutation(pk: i32, ck: &str, timestamp: i64) -> Mutation {
    let table_id = TableId::new("test_roundtrip", "all_types");
    let partition_key = PartitionKey::single("pk", Value::Integer(pk));
    let clustering_key = Some(ClusteringKey::single("ck", Value::text(ck.to_string())));

    let ops = vec![
        CellOperation::Write {
            column: "text_col".to_string(),
            value: Value::text(format!("Text for {}-{}", pk, ck)),
        },
        CellOperation::Write {
            column: "int_col".to_string(),
            value: Value::Integer(pk * 100),
        },
        CellOperation::Write {
            column: "bigint_col".to_string(),
            value: Value::BigInt((pk as i64) * 1_000_000),
        },
        CellOperation::Write {
            column: "boolean_col".to_string(),
            value: Value::Boolean(pk % 2 == 0),
        },
        CellOperation::Write {
            column: "timestamp_col".to_string(),
            value: Value::Timestamp(timestamp),
        },
        CellOperation::Write {
            column: "uuid_col".to_string(),
            value: Value::Uuid(*uuid::Uuid::new_v4().as_bytes()),
        },
        CellOperation::Write {
            column: "tinyint_col".to_string(),
            value: Value::TinyInt((pk % 128) as i8),
        },
        CellOperation::Write {
            column: "smallint_col".to_string(),
            value: Value::SmallInt((pk * 10) as i16),
        },
        CellOperation::Write {
            column: "float_col".to_string(),
            value: Value::Float32(pk as f32 * 1.5),
        },
        CellOperation::Write {
            column: "double_col".to_string(),
            value: Value::Float(pk as f64 * 2.5),
        },
        CellOperation::Write {
            column: "blob_col".to_string(),
            value: Value::blob(vec![0xDE, 0xAD, (pk & 0xFF) as u8]),
        },
        CellOperation::Write {
            column: "date_col".to_string(),
            value: Value::Date(19723 + pk),
        },
        CellOperation::Write {
            column: "time_col".to_string(),
            value: Value::Time(43_200_000_000_000 + pk as i64),
        },
        CellOperation::Write {
            column: "inet_col".to_string(),
            value: Value::inet(vec![192, 168, 1, (pk & 0xFF) as u8]),
        },
        CellOperation::Write {
            column: "varint_col".to_string(),
            value: Value::varint(vec![(pk & 0xFF) as u8]),
        },
        CellOperation::Write {
            column: "decimal_col".to_string(),
            value: Value::Decimal {
                scale: 2,
                unscaled: vec![(pk & 0xFF) as u8],
            },
        },
        CellOperation::Write {
            column: "duration_col".to_string(),
            value: Value::Duration {
                months: pk,
                days: pk * 2,
                nanos: pk as i64 * 1_000_000_000,
            },
        },
        CellOperation::Write {
            column: "tuple_col".to_string(),
            value: Value::Tuple(vec![
                Value::Integer(pk),
                Value::text(format!("tuple_{}", pk)),
            ]),
        },
        CellOperation::Write {
            column: "frozen_col".to_string(),
            value: Value::Frozen(Box::new(Value::List(vec![
                Value::Integer(pk),
                Value::Integer(pk * 2),
            ]))),
        },
    ];

    Mutation::new(
        table_id,
        partition_key,
        clustering_key,
        ops,
        timestamp,
        None,
    )
}

/// Helper to create write engine with temp directories
pub fn create_test_engine(
    temp_dir: &TempDir,
    schema: TableSchema,
) -> cqlite_core::error::Result<WriteEngine> {
    let config = WriteEngineConfig::new(
        temp_dir.path().join("data"),
        temp_dir.path().join("wal"),
        schema,
    );
    WriteEngine::new(config)
}

/// Create a write engine that carries a [`UdtRegistry`], so the writer can
/// resolve a `frozen<udt>` / bare-UDT column's `data_type` to the
/// `UserType(...)` marshal Apache Cassandra writes into the
/// SerializationHeader (issues #929/#1020; #4158 for why the writer needs it
/// as much as the reader does).
///
/// Without a registry the writer has no field names or field types for a UDT
/// name, so it can only advertise the column as an opaque `BytesType` — it must
/// never fabricate a definition, and it must never fabricate the impossible
/// `FrozenType(BytesType)`. A test that expects the Cassandra header spelling
/// must therefore supply the definition on the WRITE side too.
pub fn create_test_engine_with_udt_registry(
    temp_dir: &TempDir,
    schema: TableSchema,
    registry: UdtRegistry,
) -> cqlite_core::error::Result<WriteEngine> {
    let config = WriteEngineConfig::new(
        temp_dir.path().join("data"),
        temp_dir.path().join("wal"),
        schema,
    )
    .with_udt_registry(registry);
    WriteEngine::new(config)
}

/// Helper to write and flush a single value with a [`UdtRegistry`] attached to
/// the WRITE side, so the writer can resolve a `frozen<udt>` column's
/// `data_type` to the `UserType(...)` marshal Cassandra writes (#4158).
pub async fn write_single_value_with_registry(
    temp_dir: &TempDir,
    schema: &TableSchema,
    col_name: &str,
    value: Value,
    registry: UdtRegistry,
) -> cqlite_core::storage::sstable::writer::SSTableInfo {
    let mut engine = create_test_engine_with_udt_registry(temp_dir, schema.clone(), registry)
        .expect("Engine creation should succeed");

    let table_id = TableId::new(&schema.keyspace, &schema.table);
    let pk = PartitionKey::single("pk", Value::Integer(1));
    let ops = vec![CellOperation::Write {
        column: col_name.to_string(),
        value,
    }];
    let mutation = Mutation::new(table_id, pk, None, ops, 1000000, None);

    engine
        .write_async(mutation)
        .await
        .expect("Write should succeed");

    engine
        .flush()
        .await
        .expect("Flush should succeed")
        .expect("Should return SSTableInfo")
}

/// Assert the flushed SSTable's `Statistics.db` carries `expected` verbatim in
/// its SerializationHeader. `expected` must always be a byte string derived from
/// Apache Cassandra (a Cassandra-written header or Cassandra's own writer
/// source), never from CQLite's output — a CQLite-written + CQLite-read
/// round-trip is invariant to a uniform header defect (#3042).
pub fn assert_statistics_header_contains(
    info: &cqlite_core::storage::sstable::writer::SSTableInfo,
    expected: &str,
) {
    let stats_path = info.data_path.with_file_name(
        info.data_path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("Data.db file name")
            .replace("Data.db", "Statistics.db"),
    );
    let bytes = std::fs::read(&stats_path).expect("Statistics.db should be readable");
    let hay = String::from_utf8_lossy(&bytes);
    assert!(
        hay.contains(expected),
        "Statistics.db at {} does not carry the Cassandra marshal spelling.\n\
         expected substring: {}\n\
         FrozenType occurrences found: {:?}",
        stats_path.display(),
        expected,
        hay.match_indices("FrozenType(")
            .map(|(i, _)| hay[i..].chars().take(160).collect::<String>())
            .collect::<Vec<_>>()
    );
}

/// Helper to verify a file exists and is non-empty
pub fn assert_file_exists_and_nonempty(path: &Path, component: &str) {
    assert!(
        path.exists(),
        "{} should exist at {}",
        component,
        path.display()
    );
    let metadata = std::fs::metadata(path).expect("Should read file metadata");
    assert!(
        metadata.len() > 0,
        "{} should be non-empty (got {} bytes)",
        component,
        metadata.len()
    );
}

/// Helper to read file contents
pub fn read_file_bytes(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap_or_else(|_| panic!("Should read file: {}", path.display()))
}

/// Read back the raw row value from a flushed SSTable.
///
/// Opens SSTableManager on the data directory, scans the table,
/// and returns the raw Value for the first (and only) row.
/// Panics if the scan returns anything other than exactly 1 row.
pub async fn read_back_raw_row(temp_dir: &TempDir, schema: &TableSchema) -> ScanRow {
    let mut rows = read_back_all_rows(temp_dir, schema).await;
    assert_eq!(
        rows.len(),
        1,
        "Expected exactly 1 row in {}.{}, got {}",
        schema.keyspace,
        schema.table,
        rows.len()
    );
    rows.remove(0)
}

/// Read back all raw row values from a flushed SSTable.
///
/// Opens SSTableManager on the data directory, scans the table,
/// and returns the raw Value for every row found.
/// Useful when testing multi-row partitions (e.g., clustering key tests).
pub async fn read_back_all_rows(temp_dir: &TempDir, schema: &TableSchema) -> Vec<ScanRow> {
    let data_dir = temp_dir.path().join("data");
    let config = Config::default();
    let platform = Arc::new(
        Platform::new(&config)
            .await
            .expect("Platform::new should succeed in test environment"),
    );

    let manager = SSTableManager::new(
        &data_dir,
        &config,
        platform,
        #[cfg(feature = "state_machine")]
        None,
    )
    .await
    .expect("SSTableManager should load written SSTables");

    let table_id =
        cqlite_core::types::TableId::from(format!("{}.{}", schema.keyspace, schema.table).as_str());
    let results = manager
        .scan(&table_id, None, None, None, Some(schema))
        .await
        .expect("Scan should succeed");

    results.into_iter().map(|(_key, value)| value).collect()
}

/// Read back all raw row values from a flushed SSTable with a pre-populated UDT registry.
///
/// This variant creates a `SchemaRegistry` populated with the supplied `udt_registry` and
/// passes it to `SSTableManager::new` so that the reader receives UDT type definitions
/// before the first scan.  Used by tests that write `frozen<name>` columns where the
/// concrete UDT must be resolved from the registry (Issue #502).
#[cfg(feature = "state_machine")]
pub async fn read_back_all_rows_with_udt_registry(
    temp_dir: &TempDir,
    schema: &TableSchema,
    udt_registry: UdtRegistry,
) -> Vec<ScanRow> {
    use tokio::sync::RwLock;

    let data_dir = temp_dir.path().join("data");
    let config = Config::default();
    let platform = Arc::new(
        Platform::new(&config)
            .await
            .expect("Platform::new should succeed in test environment"),
    );

    // Build a SchemaRegistry seeded with the caller-supplied UDT definitions.
    let schema_registry = SchemaRegistry::new(
        SchemaRegistryConfig::default(),
        platform.clone(),
        config.clone(),
    )
    .await
    .expect("SchemaRegistry::new should succeed in test environment");

    // Register each UDT from the supplied registry into the schema registry.
    {
        let all_udts: Vec<cqlite_core::types::UdtTypeDef> = {
            // UdtRegistry does not expose an iterator, so we snapshot via clone.
            let tmp = udt_registry.clone();
            // Collect by draining our local copy's list_udt_names across all keyspaces.
            // We reach keyspaces through a known-keyspace list derived from the schema.
            let keyspace = schema.keyspace.as_str();
            tmp.list_udt_names(keyspace)
                .into_iter()
                .filter_map(|name| tmp.get_udt(keyspace, name).cloned())
                .collect()
        };
        for udt_def in all_udts {
            schema_registry
                .register_udt(udt_def)
                .await
                .expect("register_udt should succeed");
        }
    }

    let schema_registry_arc = Arc::new(RwLock::new(schema_registry));

    let manager = SSTableManager::new(&data_dir, &config, platform, Some(schema_registry_arc))
        .await
        .expect("SSTableManager should load written SSTables");

    let table_id =
        cqlite_core::types::TableId::from(format!("{}.{}", schema.keyspace, schema.table).as_str());
    let results = manager
        .scan(&table_id, None, None, None, Some(schema))
        .await
        .expect("Scan should succeed");

    results.into_iter().map(|(_key, value)| value).collect()
}

/// Read back a single column value from a flushed SSTable with a pre-populated UDT registry.
///
/// Convenience wrapper around `read_back_all_rows_with_udt_registry`.
#[cfg(feature = "state_machine")]
pub async fn read_back_column_with_udt_registry(
    temp_dir: &TempDir,
    schema: &TableSchema,
    col_name: &str,
    udt_registry: UdtRegistry,
) -> Value {
    let rows = read_back_all_rows_with_udt_registry(temp_dir, schema, udt_registry).await;
    assert_eq!(
        rows.len(),
        1,
        "Expected exactly 1 row in {}.{}, got {}",
        schema.keyspace,
        schema.table,
        rows.len()
    );
    let row_value = rows.into_iter().next().unwrap();

    match &row_value {
        // Issue #1334: the scan carries rows as `ScanRow::Row` keyed by `Arc<str>`.
        ScanRow::Row(entries) => {
            for (name, value) in entries {
                if name.as_ref() == col_name {
                    return value.clone();
                }
            }
            panic!(
                "Column '{}' not found in row. Available columns: {:?}",
                col_name,
                entries.iter().map(|(k, _)| k.as_ref()).collect::<Vec<_>>()
            );
        }
        other => panic!(
            "Expected Row row for column '{}', got {:?}",
            col_name, other
        ),
    }
}

/// Read back a single column value from a flushed SSTable.
///
/// Opens SSTableManager on the data directory, scans the table,
/// and extracts the named column from the first (and only) row.
/// The row is expected to be Value::Map(Vec<(Text(col_name), value)>).
/// Panics if the row is not a Map (use `read_back_raw_row` for types
/// where the reader may return a non-Map value).
pub async fn read_back_column(temp_dir: &TempDir, schema: &TableSchema, col_name: &str) -> Value {
    let row_value = read_back_raw_row(temp_dir, schema).await;

    // Issue #1334: the scan carries a row as `ScanRow::Row(Vec<(Arc<str>, value)>)`.
    match &row_value {
        ScanRow::Row(entries) => {
            for (name, value) in entries {
                if name.as_ref() == col_name {
                    return value.clone();
                }
            }
            panic!(
                "Column '{}' not found in row. Available columns: {:?}",
                col_name,
                entries.iter().map(|(k, _)| k.as_ref()).collect::<Vec<_>>()
            );
        }
        other => panic!(
            "Expected row to be ScanRow::Row, got {:?}",
            std::mem::discriminant(other)
        ),
    }
}
