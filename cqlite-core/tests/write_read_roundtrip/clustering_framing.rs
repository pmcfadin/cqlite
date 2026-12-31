//! Clustering values are framed as Cassandra frames them (issues #4778, #4779, #4782).
//!
//! Every reference is Cassandra 5.0.8 output (`test-data/fixtures/issue_4778/`), and the writer
//! assertions compare `Data.db` and `Index.db` bytes: CQLite reading its own output back cannot
//! see a framing error that its reader shares.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use cqlite_core::platform::Platform;
use cqlite_core::schema::{parse_cql_schema, TableSchema};
use cqlite_core::storage::sstable::reader::SSTableReader;
use cqlite_core::storage::write_engine::merge::compact_sstables_with_registry;
use cqlite_core::storage::write_engine::mutation::{
    CellOperation, ClusteringKey, Mutation, PartitionKey, TableId,
};
use cqlite_core::storage::write_engine::{WriteEngine, WriteEngineConfig};
use cqlite_core::types::Value;
use cqlite_core::Config;
use tempfile::TempDir;

/// Committed fixture: fail closed when a file is missing.
fn fixture(case: &str, file: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test-data/fixtures/issue_4778")
        .join(case)
        .join(file);
    assert!(
        path.is_file(),
        "missing committed fixture {}",
        path.display()
    );
    path
}

fn schema(case: &str) -> TableSchema {
    let cql = std::fs::read_to_string(fixture(case, "schema.cql")).expect("schema.cql");
    parse_cql_schema(cql.trim().trim_end_matches(';')).expect("parse schema")
}

/// The fixture's components in a `<keyspace>/<table>-<id>/` directory, which is where the reader
/// takes the keyspace from.
fn table_dir(case: &str) -> (TempDir, PathBuf) {
    let root = TempDir::new().expect("tempdir");
    let dir = root.path().join("ro/t-11111111111111111111111111111111");
    std::fs::create_dir_all(&dir).expect("table dir");
    let source = fixture(case, "schema.cql");
    for entry in std::fs::read_dir(source.parent().expect("case dir")).expect("list fixture") {
        let entry = entry.expect("entry");
        let name = entry.file_name();
        if name.to_string_lossy().starts_with("nb-") {
            std::fs::copy(entry.path(), dir.join(name)).expect("copy component");
        }
    }
    let data = dir.join("nb-2-big-Data.db");
    (root, data)
}

fn assert_same_components(case: &str, data_db: &Path) {
    for component in ["Data.db", "Index.db"] {
        let expected = std::fs::read(fixture(case, &format!("nb-2-big-{component}")))
            .expect("fixture component");
        let name = data_db.file_name().expect("name").to_string_lossy();
        let actual = std::fs::read(data_db.with_file_name(name.replace("Data.db", component)))
            .expect("written component");
        assert_eq!(
            actual, expected,
            "{case}: {component} differs from Cassandra's"
        );
    }
}

/// Compaction reads every row and range bound Cassandra wrote and writes the same bytes: every
/// clustering type, both orders, empty values (also after the first row of a partition), and
/// `tinyint` / `smallint` partition keys.
#[tokio::test]
async fn compaction_reproduces_cassandra_clustering_bytes() {
    for case in [
        "all_asc",
        "all_desc",
        "insert_asc",
        "insert_desc",
        "range_asc",
        "range_desc",
        "pk_tinyint",
        "pk_smallint",
    ] {
        let (_root, input) = table_dir(case);
        let out = TempDir::new().expect("tempdir");
        let report = compact_sstables_with_registry(
            vec![input],
            out.path(),
            &schema(case),
            1,
            None,
            None,
            true,
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("{case}: compaction failed: {e}"));
        assert_same_components(case, &report.output.data_path);
    }
}

/// #4782: a row whose clustering is empty, after the first of its partition, is a row.
#[tokio::test]
async fn scan_reads_rows_with_empty_clustering_values() {
    let config = Config::default();
    let platform = Arc::new(Platform::new(&config).await.expect("platform"));
    // Rows written by Cassandra: the base row plus one per further value of each column.
    // (`sstabledump` 5.0.8 cannot dump these two: it throws on the empty `boolean`.)
    for case in ["all_asc", "all_desc"] {
        let (_root, data) = table_dir(case);
        let reader = SSTableReader::open(&data, &config, platform.clone())
            .await
            .expect("open");
        let schema = schema(case);
        let table_id = cqlite_core::TableId::new("ro.t");
        let rows = reader
            .scan(&table_id, None, None, None, Some(&schema))
            .await
            .unwrap_or_else(|e| panic!("{case}: scan failed: {e}"));
        assert_eq!(rows.len(), 48, "{case}");
    }
}

fn frozen(value: Value) -> Value {
    Value::Frozen(Box::new(value))
}

fn text(s: &str) -> Value {
    Value::text(s.to_string())
}

fn bytes(b: &[u8]) -> Value {
    Value::Blob(b.to_vec().into())
}

fn decimal(scale: i32, unscaled: &[u8]) -> Value {
    Value::Decimal {
        scale,
        unscaled: unscaled.to_vec().into(),
    }
}

fn uuid(s: &str) -> Value {
    Value::Uuid(*uuid::Uuid::parse_str(s).expect("uuid").as_bytes())
}

/// The values of clustering column `c00`..`c21` in `insert_*`; the first of each is the base
/// row's, the rest are one further row each. Fixed-width empty values are absent: a mutation
/// cannot express them.
fn column_values() -> Vec<Vec<Value>> {
    let t = "50554d6e-29bb-11e5-b345-feff819cdc9f";
    let smallints =
        |v: &[i16]| frozen(Value::List(v.iter().map(|n| Value::SmallInt(*n)).collect()));
    let tinyints = |v: &[i8]| frozen(Value::Set(v.iter().map(|n| Value::TinyInt(*n)).collect()));
    let map = |v: &[(&str, i32)]| {
        frozen(Value::Map(
            v.iter()
                .map(|(k, n)| (text(k), Value::Integer(*n)))
                .collect(),
        ))
    };
    let tuple = |a: Value, b: &str| frozen(Value::Tuple(vec![a, text(b)]));
    let inet = |b: &[u8]| Value::Inet(b.to_vec().into());
    let mut loopback = [0u8; 16];
    loopback[15] = 1;
    vec![
        [1, -3, 5].map(Value::TinyInt).to_vec(),
        [1, -2, 300].map(Value::SmallInt).to_vec(),
        [true, false].map(Value::Boolean).to_vec(),
        [1, -7].map(Value::Integer).to_vec(),
        [1, -5].map(Value::BigInt).to_vec(),
        [1.0, -1.5].map(Value::Float32).to_vec(),
        [1.0, -1.5].map(Value::Float).to_vec(),
        vec![
            decimal(0, &[1]),
            decimal(2, &[0xfb, 0x1e]),
            decimal(-10, &[1]),
        ],
        [&[1][..], &[0xff, 0x7f], &[0x00, 0x80]]
            .map(|b| Value::Varint(b.to_vec().into()))
            .to_vec(),
        vec![text("m"), text(""), text("héllo")],
        vec![text("m"), text(""), text("ab")],
        vec![bytes(&[1]), bytes(&[]), bytes(&[0xff])],
        [0, -3652, 19724].map(Value::Date).to_vec(),
        [43_200_000_000_000, 0, 82_800_000_000_000]
            .map(Value::Time)
            .to_vec(),
        [1, -1].map(Value::Timestamp).to_vec(),
        vec![uuid(t), uuid("00000000-0000-4000-8000-000000000000")],
        vec![
            uuid(t),
            uuid("00000000-0000-1000-8000-000000000001"),
            uuid("ffffffff-0000-1000-7fff-ffffffffffff"),
        ],
        vec![inet(&[1, 2, 3, 4]), inet(&loopback), inet(&[255, 0, 0, 1])],
        vec![
            tuple(Value::TinyInt(1), "m"),
            tuple(Value::TinyInt(-1), "a"),
            tuple(Value::Null, "a"),
        ],
        vec![smallints(&[1]), smallints(&[-3, 2]), smallints(&[])],
        vec![tinyints(&[1]), tinyints(&[-1, 5]), tinyints(&[])],
        vec![map(&[("m", 1)]), map(&[("a", 2)]), map(&[])],
    ]
}

fn mutation(clustering: Vec<Value>, index: i32) -> Mutation {
    let columns = clustering
        .into_iter()
        .enumerate()
        .map(|(i, v)| (format!("c{i:02}"), v))
        .collect();
    Mutation::new(
        TableId::new("ro", "t"),
        PartitionKey::single("pk", Value::Integer(1)),
        Some(ClusteringKey::new(columns)),
        vec![CellOperation::Write {
            column: "v".to_string(),
            value: Value::Integer(index),
        }],
        1000 + i64::from(index),
        None,
    )
}

fn engine(dir: &Path, schema: TableSchema) -> WriteEngine {
    WriteEngine::new(WriteEngineConfig::new(
        dir.join("data"),
        dir.join("wal"),
        schema,
    ))
    .expect("engine")
}

/// Each row's `[header][clustering values]` bytes and its `v`, in file order.
///
/// `Data.db` cannot be compared whole: `CQLSSTableWriter` and CQLite delta-encode timestamps from
/// different baselines. A row here is `flags, prefix, row_size, body`, and its body ends with the
/// `v` cell (`0x08`, int).
fn rows_in(data: &[u8]) -> Vec<(Vec<u8>, u8)> {
    // Partition header: u16 key length, the int key, a 12-byte live deletion time.
    let mut start = 2 + 4 + 12;
    let mut rows = Vec::new();
    for end in start + 5..data.len() {
        let cell = &data[end - 5..end];
        if cell[..4] != [8, 0, 0, 0] || !matches!(data[end], 0x24 | 0x01) {
            continue;
        }
        let row = &data[start..end];
        let size_at = (1..row.len() - 7)
            .rev()
            .find(|&at| usize::from(row[at]) == row.len() - at - 1)
            .expect("row size byte");
        rows.push((row[1..size_at].to_vec(), cell[4]));
        start = end;
    }
    rows
}

/// The `INSERT` path (memtable order, then flush) frames and orders rows as Cassandra does.
#[tokio::test]
async fn flush_reproduces_cassandra_clustering_bytes() {
    let columns = column_values();
    let base: Vec<Value> = columns.iter().map(|v| v[0].clone()).collect();
    let mut rows = vec![base.clone()];
    for (i, values) in columns.iter().enumerate() {
        for value in &values[1..] {
            let mut row = base.clone();
            row[i] = value.clone();
            rows.push(row);
        }
    }
    for case in ["insert_asc", "insert_desc"] {
        let dir = TempDir::new().expect("tempdir");
        let mut engine = engine(dir.path(), schema(case));
        for (index, row) in rows.iter().enumerate().rev() {
            engine
                .write(mutation(row.clone(), index as i32))
                .unwrap_or_else(|e| panic!("{case}: row {index}: {e}"));
        }
        let info = engine.flush().await.expect("flush").expect("an sstable");
        let expected = rows_in(&std::fs::read(fixture(case, "nb-2-big-Data.db")).expect("fixture"));
        assert_eq!(expected.len(), rows.len(), "{case}: fixture rows");
        let actual = rows_in(&std::fs::read(&info.data_path).expect("flushed Data.db"));
        assert_eq!(actual, expected, "{case}");
    }
}

/// #4778: `tinyint` and `smallint` PARTITION keys were already right, and stay so.
#[tokio::test]
async fn flush_reproduces_cassandra_narrow_partition_keys() {
    for (case, key, header_len) in [
        ("pk_tinyint", Value::TinyInt(-3), 3),
        ("pk_smallint", Value::SmallInt(300), 4),
    ] {
        let dir = TempDir::new().expect("tempdir");
        let mut engine = engine(dir.path(), schema(case));
        engine
            .write(Mutation::new(
                TableId::new("ro", "t"),
                PartitionKey::single("pk", key),
                None,
                vec![CellOperation::Write {
                    column: "v".to_string(),
                    value: Value::Integer(3),
                }],
                1000,
                None,
            ))
            .expect("write");
        let info = engine.flush().await.expect("flush").expect("an sstable");
        let expected = std::fs::read(fixture(case, "nb-2-big-Data.db")).expect("fixture");
        let actual = std::fs::read(&info.data_path).expect("flushed Data.db");
        // The key length and key bytes.
        assert_eq!(actual[..header_len], expected[..header_len], "{case}");
    }
}

/// #4779: a clustering value flush could not encode is refused before the WAL, so it cannot
/// block the writes around it.
#[tokio::test]
async fn unwritable_clustering_value_is_refused_before_the_wal() {
    let columns = column_values();
    let base: Vec<Value> = columns.iter().map(|v| v[0].clone()).collect();
    let dir = TempDir::new().expect("tempdir");
    let mut engine = engine(dir.path(), schema("insert_asc"));
    engine.write(mutation(base.clone(), 0)).expect("good write");
    for bad in [Value::Integer(1), Value::Null] {
        let mut row = base.clone();
        row[0] = bad;
        engine
            .write(mutation(row, 1))
            .expect_err("a tinyint clustering column takes neither");
    }
    let info = engine.flush().await.expect("flush").expect("an sstable");
    assert!(info.data_path.is_file());
}
