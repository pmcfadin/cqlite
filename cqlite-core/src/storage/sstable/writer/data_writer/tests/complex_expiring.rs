//! Expiring complex columns. #4740: an element borrows the row's timestamp as Cassandra does
//! (`db/rows/Cell.java` `Serializer.serialize`).

use super::super::*;
use super::support::*;
use crate::schema::{Column, KeyColumn, TableSchema};
use crate::storage::write_engine::mutation::{CellOperation, PartitionKey, TableId};
use std::collections::HashMap;

/// `test-data/fixtures/issue_4740/expiring_elements`: a row with non-expiring liveness at 100 and
/// two map elements at 100 with TTL 315360000, written by Cassandra 5.0.8.
const CASSANDRA: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../test-data/fixtures/issue_4740/expiring_elements/sstables/nb-1-big-Data.db"
));

#[test]
fn expiring_elements_are_cassandras_bytes() {
    // Cassandra's `EncodingStats` for that file (`sstablemetadata`).
    let (ttl, expires_at) = (315_360_000u32, 2_114_068_560i32);
    let mut stats = create_test_stats();
    stats.min_timestamp = 100;
    stats.min_ttl = ttl as i32;
    stats.min_local_deletion_time = expires_at;
    let writer = DataWriter::new(stats);
    let column = Column {
        data_type: "map<int,text>".to_string(),
        ..set_column("m")
    };
    let value = Value::Map(vec![
        (Value::Integer(1), Value::text("a".to_string())),
        (Value::Integer(2), Value::text("b".to_string())),
    ]);
    let mut buf = Vec::new();

    writer
        .write_complex_column(
            &mut buf,
            &column,
            &value,
            100,
            100,
            Some(ttl),
            expires_at - ttl as i32,
        )
        .expect("write map");

    // The map is the row's last column: the cell count and both cells end Cassandra's file,
    // before its end-of-partition byte.
    let cells = &CASSANDRA[CASSANDRA.len() - 22..CASSANDRA.len() - 1];
    assert_eq!(
        cells[..2],
        [2, 0x0A],
        "count, IS_EXPIRING|USE_ROW_TIMESTAMP"
    );
    assert!(buf.ends_with(cells), "wrote {buf:02x?}, not {cells:02x?}");
}

#[test]
fn test_write_with_ttl_complex_column() {
    // WriteWithTtl on a complex column should use complex format, not simple cell
    let schema = TableSchema {
        keyspace: "test_ks".to_string(),
        table: "test_table".to_string(),
        partition_keys: vec![KeyColumn {
            name: "id".to_string(),
            data_type: "int".to_string(),
            position: 0,
        }],
        clustering_keys: vec![],
        columns: vec![Column {
            name: "tags".to_string(),
            data_type: "set<text>".to_string(),
            nullable: true,
            default: None,
            is_static: false,
        }],
        comments: HashMap::new(),
        dropped_columns: HashMap::new(),
    };

    let stats = create_test_stats();
    let mut writer = DataWriter::new(stats);

    let table_id = TableId::new("test_ks", "test_table");
    let pk = PartitionKey::single("id", Value::Integer(1));
    let mutation = Mutation::new(
        table_id,
        pk,
        None,
        vec![CellOperation::WriteWithTtl {
            column: "tags".to_string(),
            value: Value::Set(vec![
                Value::text("a".to_string()),
                Value::text("b".to_string()),
            ]),
            ttl_seconds: 3600,
            local_deletion_time: None,
        }],
        1001000,
        None,
    );

    // Should succeed without error — complex format should be used
    writer.write_row(&mutation, &schema).unwrap();

    let bytes = writer.finish().unwrap();
    assert!(!bytes.is_empty());

    // Should have HAS_COMPLEX_DELETION flag
    let flags = bytes[0];
    assert_eq!(
        flags & ROW_HAS_COMPLEX_DELETION,
        ROW_HAS_COMPLEX_DELETION,
        "WriteWithTtl on SET should set HAS_COMPLEX_DELETION"
    );
}

#[test]
fn test_set_complex_column_with_ttl() {
    // SET with TTL should write IS_EXPIRING flag per cell, not USE_ROW_TIMESTAMP.
    // Uses structural parsing to read cell flags at their exact byte positions,
    // avoiding false positives from time-derived LDT bytes that can equal 0x02.
    let stats = create_test_stats();
    let writer = DataWriter::new(stats);

    let column = Column {
        name: "tags".to_string(),
        data_type: "set<text>".to_string(),
        nullable: true,
        default: None,
        is_static: false,
    };

    let value = Value::Set(vec![
        Value::text("alpha".to_string()),
        Value::text("beta".to_string()),
    ]);

    let mut buf = Vec::new();
    writer
        .write_complex_column(
            &mut buf,
            &column,
            &value,
            1001000,
            i64::MIN,
            Some(3600),
            TEST_NOW_SECONDS,
        )
        .unwrap();

    // Parse cell flags structurally so wall-clock LDT bytes in the header and
    // per-cell TTL fields cannot be misidentified as flag bytes.
    let cell_flags = parse_complex_cell_flags(&buf);
    let expected_flags = CELL_IS_EXPIRING | CELL_HAS_EMPTY_VALUE; // 0x06

    assert_eq!(
        cell_flags.len(),
        2,
        "SET with 2 elements should produce 2 cells"
    );
    assert!(
        cell_flags.iter().all(|&f| f == expected_flags),
        "SET with TTL: all cells should have IS_EXPIRING | HAS_EMPTY_VALUE (0x06), got: {:?}",
        cell_flags
    );

    // Confirm absence of USE_ROW_TIMESTAMP on all cells
    assert!(
        cell_flags
            .iter()
            .all(|&f| (f & CELL_USE_ROW_TIMESTAMP) == 0),
        "SET with TTL should NOT have USE_ROW_TIMESTAMP on any cell, got: {:?}",
        cell_flags
    );
}

#[test]
fn test_map_complex_column_with_ttl() {
    // MAP with TTL should write IS_EXPIRING flag per cell.
    // Uses structural parsing to read cell flags at their exact byte positions,
    // avoiding false positives from time-derived LDT bytes that can equal 0x02.
    let stats = create_test_stats();
    let writer = DataWriter::new(stats);

    let column = Column {
        name: "props".to_string(),
        data_type: "map<text, int>".to_string(),
        nullable: true,
        default: None,
        is_static: false,
    };

    let value = Value::Map(vec![(Value::text("key1".to_string()), Value::Integer(100))]);

    let mut buf = Vec::new();
    writer
        .write_complex_column(
            &mut buf,
            &column,
            &value,
            1001000,
            i64::MIN,
            Some(7200),
            TEST_NOW_SECONDS,
        )
        .unwrap();

    // Parse cell flags structurally so wall-clock LDT bytes cannot be
    // misidentified as IS_EXPIRING (0x02) flag bytes.
    let cell_flags = parse_complex_cell_flags(&buf);

    assert_eq!(
        cell_flags.len(),
        1,
        "MAP with 1 entry should produce 1 cell"
    );
    assert_eq!(
        cell_flags[0] & CELL_IS_EXPIRING,
        CELL_IS_EXPIRING,
        "MAP with TTL: cell should have IS_EXPIRING flag set, got flags byte: 0x{:02X}",
        cell_flags[0]
    );
    assert_eq!(
        cell_flags[0] & CELL_HAS_EMPTY_VALUE,
        0,
        "MAP with TTL: cell should NOT have HAS_EMPTY_VALUE, got flags byte: 0x{:02X}",
        cell_flags[0]
    );
}
