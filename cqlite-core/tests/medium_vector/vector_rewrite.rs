//! Rewriting vector columns writes `VectorType` bytes, not list bytes (issue #4764).
//!
//! Every input is Cassandra 5.0.8 output (`test-data/fixtures/issue_4764/`), and every assertion
//! compares `Data.db` bytes: CQLite reading its own output back cannot see this defect.

use std::path::{Path, PathBuf};

use cqlite_core::schema::{parse_cql_schema, CqlType, TableSchema, UdtRegistry};
use cqlite_core::storage::sstable::writer::SSTableWriter;
use cqlite_core::storage::write_engine::merge::compact_sstables_with_registry;
use cqlite_core::storage::write_engine::mutation::{
    CellOperation, ClusteringKey, DecoratedKey, Mutation, PartitionKey, TableId,
};
use cqlite_core::types::{UdtTypeDef, Value};
use tempfile::TempDir;

/// Committed fixture: fail closed when a file is missing.
fn fixture(case: &str, file: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test-data/fixtures/issue_4764")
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
    let table = cql
        .lines()
        .find(|l| l.starts_with("CREATE TABLE"))
        .expect("CREATE TABLE line");
    parse_cql_schema(table.trim_end_matches(';')).expect("parse schema")
}

fn registry() -> UdtRegistry {
    let mut registry = UdtRegistry::new();
    registry.register_udt(
        UdtTypeDef::new("ro".to_string(), "uv".to_string())
            .with_field("a".to_string(), CqlType::Int, true)
            .with_field(
                "v".to_string(),
                CqlType::Vector(Box::new(CqlType::Float), 2),
                true,
            )
            .with_field("t".to_string(), CqlType::Text, true),
    );
    registry
}

async fn compact(case: &str) -> (Vec<u8>, Vec<u8>) {
    let input = fixture(case, "nb-2-big-Data.db");
    let out = TempDir::new().expect("tempdir");
    let report = compact_sstables_with_registry(
        vec![input.clone()],
        out.path(),
        &schema(case),
        1,
        None,
        None,
        true,
        Some(&registry()),
    )
    .await
    .expect("compaction");
    (
        std::fs::read(input).expect("input Data.db"),
        std::fs::read(report.output.data_path).expect("output Data.db"),
    )
}

/// Single-cell columns (static, top-level, and frozen inside list, set, map, tuple and UDT).
/// The fixture's set holds negative floats, whose `VectorType` order is not byte order.
#[tokio::test]
async fn single_cell_vectors_compact_byte_identically() {
    let (input, output) = compact("single_cell").await;
    assert_eq!(output, input, "Data.db differs from Cassandra's");
}

/// Multi-cell list, map, set and UDT. The writer's row header differs from Cassandra's for any
/// multi-cell row (it writes a column subset instead of `HAS_ALL_COLUMNS`), so everything from
/// the first column on is compared.
#[tokio::test]
async fn multi_cell_vector_values_compact_byte_identically() {
    let (input, output) = compact("multi_cell").await;
    let shared = input
        .iter()
        .rev()
        .zip(output.iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    assert!(
        input.len() - shared <= 40,
        "cell bytes differ from Cassandra's: only the last {shared} of {} bytes match",
        input.len()
    );
}

/// CQLite cannot read non-float vectors, so compaction refuses them and writes nothing.
#[tokio::test]
async fn unreadable_vector_elements_refuse_compaction() {
    let out = TempDir::new().expect("tempdir");
    let error = compact_sstables_with_registry(
        vec![fixture("other_elements", "nb-2-big-Data.db")],
        out.path(),
        &schema("other_elements"),
        1,
        None,
        None,
        true,
        None,
    )
    .await
    .expect_err("non-float vectors are not decodable");
    assert!(error.to_string().contains("vector element type"), "{error}");
    assert!(!out
        .path()
        .join("ro/other_elements/nb-1-big-Data.db")
        .exists());
}

fn vector(items: impl IntoIterator<Item = Value>) -> Value {
    Value::List(items.into_iter().collect())
}

fn floats(values: &[f32]) -> Value {
    vector(values.iter().map(|v| Value::Float32(*v)))
}

/// The writer encodes fixed-length, variable-length and nested elements as `VectorType` does:
/// the same row written through the public writer equals Cassandra's file.
#[tokio::test]
async fn writer_encodes_every_element_type_as_cassandra_does() {
    let text = |s: &str| Value::text(s.to_string());
    let varint = |bytes: &[u8]| Value::varint(bytes.to_vec());
    let ints = |v: &[i32]| Value::List(v.iter().map(|i| Value::Integer(*i)).collect());
    let uuid = [
        0x50, 0x55, 0x4d, 0x6e, 0x29, 0xbb, 0x11, 0xe5, 0xb3, 0x45, 0xfe, 0xff, 0x81, 0x9c, 0xdc,
        0x9f,
    ];
    let columns = [
        ("vi", vector([Value::Integer(1), Value::Integer(-2)])),
        ("vb", vector([Value::BigInt(3), Value::BigInt(-4)])),
        ("vd", vector([Value::Float(1.5), Value::Float(-2.5)])),
        ("vt", vector([text("a"), text("héllo")])),
        ("vv", vector([varint(&[0x01]), varint(&[0xfe, 0xd4])])),
        ("vu", vector([Value::Uuid(uuid)])),
        ("vn", vector([floats(&[1.0, -2.0]), floats(&[3.0, 4.0])])),
        ("vl", vector([ints(&[1]), ints(&[-2, 3])])),
    ];

    // The write timestamp is the one thing not fixed by the fixture's statements.
    let dump =
        std::fs::read_to_string(fixture("other_elements", "sstabledump.json")).expect("dump");
    let fraction: i64 = dump
        .split("\"liveness_info\" : { \"tstamp\" : \"1970-01-01T00:00:00.")
        .nth(1)
        .and_then(|rest| rest.get(..6))
        .expect("tstamp")
        .parse()
        .expect("microseconds");

    let schema = schema("other_elements");
    let mutation = Mutation::new(
        TableId::new("ro", "other_elements"),
        PartitionKey::single("pk", Value::Integer(1)),
        Some(ClusteringKey::single("ck", Value::Integer(1))),
        columns
            .into_iter()
            .map(|(column, value)| CellOperation::Write {
                column: column.to_string(),
                value,
            })
            .collect(),
        fraction,
        None,
    );
    let out = TempDir::new().expect("tempdir");
    let mut writer = SSTableWriter::new(out.path().to_path_buf(), 1, &schema).expect("writer");
    let key = DecoratedKey::from_key_bytes(1i32.to_be_bytes().to_vec()).expect("key");
    writer.write_partition(key, vec![mutation]).expect("write");
    let info = writer.finish().await.expect("finish");

    // Row header deltas depend on each file's own `Statistics.db` baselines, so compare from the
    // first cell (`vb`: flags, then the two packed bigints) to the end of the file.
    let cells = |path: PathBuf| {
        let bytes = std::fs::read(path).expect("Data.db");
        let first = [0x08, 0, 0, 0, 0, 0, 0, 0, 3];
        let at = bytes
            .windows(first.len())
            .position(|w| w == first)
            .expect("first cell");
        bytes[at..].to_vec()
    };
    assert_eq!(
        cells(info.data_path),
        cells(fixture("other_elements", "nb-2-big-Data.db"))
    );
}

/// A value that does not match the declared vector is an error, never another encoding.
#[test]
fn writer_refuses_a_value_that_is_not_the_declared_vector() {
    for wrong in [
        vector([Value::Integer(1)]),
        vector([Value::Integer(1), Value::BigInt(2)]),
        Value::text("[1, 2]".to_string()),
    ] {
        let mutation = Mutation::new(
            TableId::new("ro", "other_elements"),
            PartitionKey::single("pk", Value::Integer(1)),
            Some(ClusteringKey::single("ck", Value::Integer(1))),
            vec![CellOperation::Write {
                column: "vi".to_string(),
                value: wrong.clone(),
            }],
            1,
            None,
        );
        let out = TempDir::new().expect("tempdir");
        let mut writer = SSTableWriter::new(out.path().to_path_buf(), 1, &schema("other_elements"))
            .expect("writer");
        let key = DecoratedKey::from_key_bytes(1i32.to_be_bytes().to_vec()).expect("key");
        let error = writer
            .write_partition(key, vec![mutation])
            .expect_err("mismatch must be refused");
        assert!(error.to_string().contains("#4764"), "{wrong:?}: {error}");
    }
}

/// The WriteEngine (CLI `--mutation`, CQL writes, bindings) refuses the value before the WAL, so
/// a bad vector cannot poison every later flush.
#[test]
fn write_engine_refuses_a_wrong_dimension_before_the_wal() {
    use cqlite_core::storage::write_engine::{WriteEngine, WriteEngineConfig};
    let dir = TempDir::new().expect("tempdir");
    let mut engine = WriteEngine::new(WriteEngineConfig::new(
        dir.path().join("data"),
        dir.path().join("wal"),
        schema("other_elements"),
    ))
    .expect("engine");
    let mutation = |items: Vec<Value>| {
        Mutation::new(
            TableId::new("ro", "other_elements"),
            PartitionKey::single("pk", Value::Integer(1)),
            Some(ClusteringKey::single("ck", Value::Integer(1))),
            vec![CellOperation::Write {
                column: "vi".to_string(),
                value: Value::List(items),
            }],
            1,
            None,
        )
    };
    let error = engine
        .write(mutation(vec![Value::Integer(1)]))
        .expect_err("refused");
    assert!(error.to_string().contains("#4764"), "{error}");
    engine
        .write(mutation(vec![Value::Integer(1), Value::Integer(2)]))
        .expect("a matching vector is accepted");
}
