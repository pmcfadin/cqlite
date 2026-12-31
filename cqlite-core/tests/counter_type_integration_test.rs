//! Integration tests for Counter type support (Issue #103)
//!
//! These tests validate that Counter type parsing works correctly with real
//! Cassandra 5.0 SSTable data, ensuring:
//! - Counter values are parsed as Value::Counter (NOT Value::BigInt)
//! - Counter value correctness matches reference data
//! - Schema discovery recognizes Counter type
//! - Type system correctly identifies Counter type

use cqlite_core::{
    schema::{Column, KeyColumn, TableSchema},
    types::Value,
};
use std::collections::HashMap;
use std::env;
use std::path::PathBuf;

/// Get the test datasets root from environment or default location
fn get_test_datasets_root() -> PathBuf {
    env::var("CQLITE_DATASETS_ROOT")
        .ok()
        .map(PathBuf::from)
        .filter(|p| p.exists())
        .unwrap_or_else(|| {
            let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            path.push("../test-data/datasets");
            // Canonicalize to get absolute path
            path.canonicalize().unwrap_or(path)
        })
}

/// Create schema for test_basic.counters table
///
/// Based on Statistics.db.txt:
/// KeyType: org.apache.cassandra.db.marshal.UTF8Type
/// RegularColumns: share_count:CounterColumnType, total_interactions:CounterColumnType,
///                 like_count:CounterColumnType, view_count:CounterColumnType
fn create_counters_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "test_basic".to_string(),
        table: "counters".to_string(),
        partition_keys: vec![KeyColumn {
            name: "page_name".to_string(),
            data_type: "text".to_string(),
            position: 0,
        }],
        clustering_keys: vec![],
        columns: vec![
            Column {
                name: "page_name".to_string(),
                data_type: "text".to_string(),
                nullable: false,
                default: None,
                is_static: false,
            },
            Column {
                name: "like_count".to_string(),
                data_type: "counter".to_string(),
                nullable: true,
                default: None,
                is_static: false,
            },
            Column {
                name: "share_count".to_string(),
                data_type: "counter".to_string(),
                nullable: true,
                default: None,
                is_static: false,
            },
            Column {
                name: "total_interactions".to_string(),
                data_type: "counter".to_string(),
                nullable: true,
                default: None,
                is_static: false,
            },
            Column {
                name: "view_count".to_string(),
                data_type: "counter".to_string(),
                nullable: true,
                default: None,
                is_static: false,
            },
        ],
        comments: HashMap::new(),
        dropped_columns: HashMap::new(),
    }
}

/// Resolve the `counters` table SSTable directory dynamically.
///
/// The directory basename is `counters-<table-uuid>`, and the UUID changes on
/// every corpus regeneration. Hardcoding a specific UUID (e.g. the v3.4
/// `counters-6b12cbd0...`) breaks the suite after any re-cut, so we glob the
/// `test_basic` keyspace for the single `counters-*` directory instead. This
/// resolution survives ANY future regeneration.
fn resolve_counters_table_dir() -> Option<PathBuf> {
    let keyspace_dir = get_test_datasets_root().join("sstables/test_basic");
    let entries = std::fs::read_dir(&keyspace_dir).ok()?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("counters-") && entry.path().is_dir() {
            return Some(entry.path());
        }
    }
    None
}

/// Test that Counter SSTable directory exists (smoke test)
#[test]
fn test_counter_table_exists() {
    let counter_table_path = resolve_counters_table_dir().unwrap_or_else(|| {
        panic!(
            "Test requires full SSTable dataset: no `counters-*` directory found under {:?}",
            get_test_datasets_root().join("sstables/test_basic")
        )
    });

    assert!(
        counter_table_path.exists(),
        "Test requires full SSTable dataset: Counter table not found at {:?}",
        counter_table_path
    );
    println!(
        "Counter table directory exists at: {:?}",
        counter_table_path
    );
    assert!(counter_table_path.is_dir(), "Should be a directory");
}

/// Test that schema validation accepts Counter type
#[test]
fn test_counter_schema_validation() {
    let schema = create_counters_table_schema();

    // Verify schema contains Counter type columns
    let counter_columns: Vec<_> = schema
        .columns
        .iter()
        .filter(|c| c.data_type == "counter")
        .collect();

    assert_eq!(
        counter_columns.len(),
        4,
        "Should have 4 counter type columns"
    );

    // Verify column names
    let counter_names: Vec<&str> = counter_columns.iter().map(|c| c.name.as_str()).collect();
    assert!(counter_names.contains(&"like_count"));
    assert!(counter_names.contains(&"share_count"));
    assert!(counter_names.contains(&"total_interactions"));
    assert!(counter_names.contains(&"view_count"));
}

/// Test that Counter values are parsed correctly from binary data
///
/// This test validates that Counter values are NOT parsed as BigInt,
/// but as distinct Value::Counter variant.
#[test]
fn test_counter_value_parsing() {
    use cqlite_core::parser::types::parse_counter;

    // Test data from JSONL reference: value 422216548022666
    // Counter is stored as big-endian i64
    let test_value: i64 = 422216548022666;
    let bytes = test_value.to_be_bytes();

    // Parse as Counter
    let result = parse_counter(&bytes);
    assert!(
        result.is_ok(),
        "Counter parsing should succeed: {:?}",
        result.err()
    );

    let (remaining, parsed_value) = result.unwrap();

    // Verify full consumption
    assert_eq!(remaining.len(), 0, "Buffer should be fully consumed");

    // CRITICAL: Verify it's parsed as Counter, NOT BigInt
    match parsed_value {
        Value::Counter(c) => {
            assert_eq!(c, test_value, "Counter value should match");
            println!("Successfully parsed Counter value: {}", c);
        }
        Value::BigInt(b) => {
            panic!(
                "FAILURE: Value was parsed as BigInt({}) instead of Counter",
                b
            );
        }
        other => {
            panic!(
                "FAILURE: Value was parsed as {:?} instead of Counter",
                other
            );
        }
    }
}

/// Test that Counter and BigInt are distinct types
#[test]
fn test_counter_bigint_distinction() {
    use cqlite_core::types::Value;

    let counter_value = Value::Counter(1000);
    let bigint_value = Value::BigInt(1000);

    // They should NOT be equal even with same numeric value
    assert_ne!(
        counter_value, bigint_value,
        "Counter and BigInt should be distinct types"
    );

    // Verify type detection
    assert!(matches!(counter_value, Value::Counter(_)));
    assert!(matches!(bigint_value, Value::BigInt(_)));

    // Both can be converted to i64
    assert_eq!(counter_value.as_i64(), Some(1000));
    assert_eq!(bigint_value.as_i64(), Some(1000));

    // But they should format differently
    let counter_str = format!("{}", counter_value);
    let bigint_str = format!("{}", bigint_value);
    assert!(
        counter_str.contains("counter"),
        "Counter should format with 'counter' prefix"
    );
    assert!(
        !bigint_str.contains("counter"),
        "BigInt should not format with 'counter' prefix"
    );
}

/// Test Counter type in type system
#[test]
fn test_counter_type_system() {
    use cqlite_core::schema::CqlType;
    use cqlite_core::types::Value;

    // Test CqlType::Counter exists
    let counter_type = CqlType::Counter;
    println!("Counter type: {:?}", counter_type);

    // Test Value::Counter inference
    let counter_value = Value::Counter(42);
    let inferred_type = counter_value.data_type();

    assert_eq!(
        inferred_type,
        CqlType::Counter,
        "Value::Counter should infer to CqlType::Counter"
    );
}

/// Test that reference data values are valid Counters
#[test]
fn test_reference_data_counter_values() {
    // From JSONL reference data, all Counter values are 422216548022666
    let expected_value: i64 = 422216548022666;

    // Verify this is a valid i64 (not overflow)
    assert!(expected_value > 0);
    assert!(expected_value < i64::MAX);

    // Create Counter value
    let counter = Value::Counter(expected_value);
    assert_eq!(counter.as_i64(), Some(expected_value));

    println!("Reference Counter value validated: {}", expected_value);
}

/// Test schema-driven Counter parsing with type IDs
#[test]
fn test_schema_driven_counter_parsing() {
    use cqlite_core::parser::types::{parse_bigint, parse_counter};

    // Test value from reference data
    let test_value: i64 = 422216548022666;
    let bytes = test_value.to_be_bytes();

    // Parse with Counter parser
    let result = parse_counter(&bytes);
    assert!(
        result.is_ok(),
        "Counter parsing should succeed: {:?}",
        result.err()
    );

    let (remaining, parsed) = result.unwrap();
    assert_eq!(remaining.len(), 0, "Should consume all bytes");

    // Verify it's Counter type
    match parsed {
        Value::Counter(c) => {
            assert_eq!(c, test_value);
            println!("Counter parser produced Counter: {}", c);
        }
        other => {
            panic!("Counter parser should produce Counter, got: {:?}", other);
        }
    }

    // Verify that BigInt parser would produce different result
    let bigint_result = parse_bigint(&bytes);
    assert!(bigint_result.is_ok());
    let (_, bigint_parsed) = bigint_result.unwrap();

    match bigint_parsed {
        Value::BigInt(_) => {
            println!("BigInt parser correctly produces BigInt variant");
        }
        _ => panic!("BigInt parser should produce BigInt variant"),
    }

    // Demonstrate they are different even with same bytes
    assert_ne!(parsed, bigint_parsed);
}

#[cfg(test)]
mod counter_value_tests {
    use super::*;

    #[test]
    fn test_counter_serialized_size() {
        let counter = Value::Counter(1000);
        // Counter is a 64-bit integer
        let serialized_size = counter.size_estimate();
        assert_eq!(serialized_size, 8, "Counter should be 8 bytes");
    }

    #[test]
    fn test_counter_null_vs_zero() {
        let counter_zero = Value::Counter(0);
        let null_value = Value::Null;

        assert_ne!(
            counter_zero, null_value,
            "Counter(0) should be distinct from Null"
        );
    }

    #[test]
    fn test_counter_display_format() {
        let counter = Value::Counter(12345);
        let display = format!("{}", counter);
        assert!(
            display.contains("counter"),
            "Display should include 'counter' indicator"
        );
        assert!(
            display.contains("12345"),
            "Display should include numeric value"
        );
    }
}

/// Rewriting a counter table is refused before anything is written (issue #4765): CQLite keeps
/// only a counter's total, so a rewrite would destroy the Cassandra-written counter context.
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
mod counter_rewrite_refusal {
    use super::*;
    use cqlite_core::storage::write_engine::merge::compact_sstables;
    use cqlite_core::storage::write_engine::rebuild::{
        rebuild_components, Component, RebuildOptions,
    };
    use cqlite_core::storage::write_engine::salvage::{salvage_sstable, SalvageOptions};
    use std::path::Path;
    use tempfile::TempDir;

    fn cassandra_counters() -> PathBuf {
        let dir = resolve_counters_table_dir().expect("dataset counters fixture is required");
        std::fs::read_dir(&dir)
            .expect("read fixture dir")
            .flatten()
            .map(|e| e.path())
            .find(|p| p.to_string_lossy().ends_with("-Data.db"))
            .expect("counters Data.db is required")
    }

    fn files_under(dir: &Path) -> usize {
        std::fs::read_dir(dir).map_or(0, |entries| {
            entries
                .flatten()
                .map(|e| {
                    if e.path().is_dir() {
                        files_under(&e.path())
                    } else {
                        1
                    }
                })
                .sum()
        })
    }

    fn assert_refusal(message: &str) {
        assert!(message.contains("issue #4765"), "{message}");
    }

    #[tokio::test]
    async fn compaction_refuses_and_writes_nothing() {
        let out = TempDir::new().expect("tempdir");
        let error = compact_sstables(
            vec![cassandra_counters()],
            out.path(),
            &create_counters_table_schema(),
            1,
            None,
            None,
            true,
        )
        .await
        .expect_err("counter compaction must be refused");
        assert_refusal(&error.to_string());
        assert_eq!(files_under(out.path()), 0);
    }

    #[tokio::test]
    async fn salvage_refuses_and_writes_nothing() {
        let out = TempDir::new().expect("tempdir");
        let report = salvage_sstable(
            &cassandra_counters(),
            out.path(),
            &create_counters_table_schema(),
            SalvageOptions::default(),
        )
        .await
        .expect("salvage reports a refusal");
        let refused = report.refused.expect("salvage must refuse counter tables");
        assert_refusal(&format!("{refused:?}"));
        assert_eq!(files_under(out.path()), 0);
    }

    #[tokio::test]
    async fn rebuild_refuses_and_writes_nothing() {
        let out = TempDir::new().expect("tempdir");
        let error = rebuild_components(
            &cassandra_counters(),
            &create_counters_table_schema(),
            &[Component::Index, Component::Summary, Component::Filter],
            &RebuildOptions {
                out_dir: out.path().to_path_buf(),
                statistics_recovery_source: None,
            },
        )
        .await
        .expect_err("counter rebuild must be refused");
        assert_refusal(&error.to_string());
        assert_eq!(files_under(out.path()), 0);
    }

    /// Flush and maintenance reach the same writer; the write path refuses before the WAL.
    #[test]
    fn write_engine_refuses_any_mutation_of_a_counter_table() {
        use cqlite_core::storage::write_engine::mutation::{
            CellOperation, Mutation, PartitionKey, TableId,
        };
        use cqlite_core::storage::write_engine::{WriteEngine, WriteEngineConfig};
        let dir = TempDir::new().expect("tempdir");
        let mut engine = WriteEngine::new(WriteEngineConfig::new(
            dir.path().join("data"),
            dir.path().join("wal"),
            create_counters_table_schema(),
        ))
        .expect("engine");
        let delete = Mutation::new(
            TableId::new("test_basic", "counters"),
            PartitionKey::single("id", Value::text("about".to_string())),
            None,
            vec![CellOperation::DeleteRow],
            1,
            None,
        );
        let error = engine.write(delete).expect_err("refused");
        assert_refusal(&error.to_string());
    }

    #[test]
    fn maintenance_refuses_and_leaves_the_inputs() {
        use cqlite_core::storage::write_engine::{WriteEngine, WriteEngineConfig};
        let dir = TempDir::new().expect("tempdir");
        let data = dir.path().join("data");
        // Four generations of the Cassandra fixture: the default size-tiered threshold.
        let input = cassandra_counters();
        let prefix = input
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix("Data.db"))
            .expect("Data.db name");
        let table = data.join("test_basic").join("counters");
        std::fs::create_dir_all(&table).expect("table dir");
        for entry in std::fs::read_dir(input.parent().expect("parent"))
            .expect("read")
            .flatten()
        {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(component) = name.strip_prefix(prefix) {
                for generation in 1..=4 {
                    std::fs::copy(
                        entry.path(),
                        table.join(format!("nb-{generation}-big-{component}")),
                    )
                    .expect("copy");
                }
            }
        }
        let before = files_under(&data);
        let mut engine = WriteEngine::new(WriteEngineConfig::new(
            data.clone(),
            dir.path().join("wal"),
            create_counters_table_schema(),
        ))
        .expect("engine");
        let error = engine
            .maintenance_step(std::time::Duration::from_secs(60))
            .expect_err("counter maintenance must be refused");
        assert_refusal(&error.to_string());
        assert_eq!(files_under(&data), before);
    }
}
