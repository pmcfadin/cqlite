//! Issue #4754: no caller can write a row or a range bound with an incomplete clustering.
//!
//! Cassandra 5.0.8 `db/ClusteringPrefix.java` `Clustering.Serializer` writes a row's clustering
//! with no count, so a row holds every clustering column; a range bound carries its own count.

#![cfg(all(feature = "write-support", feature = "state_machine"))]

use std::path::Path;

use cqlite_core::schema::TableSchema;
use cqlite_core::storage::sstable::writer::SSTableWriter;
use cqlite_core::storage::write_engine::merge::{KWayMerger, MergeStep};
use cqlite_core::storage::write_engine::mutation::{
    CellOperation, ClusteringBound, ClusteringKey, Mutation, PartitionKey, RangeTombstone, TableId,
};
use cqlite_core::storage::write_engine::{WriteAheadLog, WriteEngine, WriteEngineConfig};
use cqlite_core::types::Value;
use tempfile::TempDir;

const DDL: &str = "CREATE TABLE ro.two (pk int, a int, b int, v text, s text static, \
     PRIMARY KEY (pk, a, b)) WITH CLUSTERING ORDER BY (a ASC, b DESC)";
/// A table without static columns.
const PLAIN_DDL: &str =
    "CREATE TABLE ro.two (pk int, a int, b int, v text, PRIMARY KEY (pk, a, b)) \
     WITH CLUSTERING ORDER BY (a ASC, b DESC)";

fn schema(ddl: &str) -> TableSchema {
    let mut schema = cqlite_core::schema::cql_parser::parse_cql_schema(ddl).expect("parse DDL");
    schema.keyspace = "ro".to_string();
    schema
}

fn open(dir: &Path, schema: &TableSchema) -> cqlite_core::Result<WriteEngine> {
    WriteEngine::new(WriteEngineConfig::new(
        dir.join("data"),
        dir.join("wal"),
        schema.clone(),
    ))
}

fn key(columns: &[(&str, i32)]) -> ClusteringKey {
    ClusteringKey::new(
        columns
            .iter()
            .map(|(n, v)| (n.to_string(), Value::Integer(*v)))
            .collect(),
    )
}

fn mutation(clustering: Option<ClusteringKey>, operations: Vec<CellOperation>) -> Mutation {
    Mutation::new(
        TableId::new("ro", "two"),
        PartitionKey::new(vec![("pk".to_string(), Value::Integer(1))]),
        clustering,
        operations,
        100,
        None,
    )
}

fn range(start: &[(&str, i32)], end: &[(&str, i32)]) -> Mutation {
    let mut m = mutation(None, vec![]);
    m.range_tombstones = vec![RangeTombstone {
        start: ClusteringBound::Inclusive(key(start)),
        end: ClusteringBound::Inclusive(key(end)),
        deletion_time: 100,
        local_deletion_time: 1,
    }];
    m
}

fn write(column: &str) -> CellOperation {
    CellOperation::Write {
        column: column.to_string(),
        value: Value::text("x".to_string()),
    }
}

fn unwritable() -> Vec<(&'static str, Mutation)> {
    let partial = || Some(key(&[("a", 1)]));
    vec![
        (
            "row deletion",
            mutation(partial(), vec![CellOperation::DeleteRow]),
        ),
        ("row", mutation(partial(), vec![write("v")])),
        ("marker only", mutation(partial(), vec![])),
        ("no clustering", mutation(None, vec![write("v")])),
        (
            "wrong column",
            mutation(Some(key(&[("b", 1), ("a", 1)])), vec![write("v")]),
        ),
        ("bound not a prefix", range(&[("b", 1)], &[("b", 1)])),
        (
            "bound too long",
            range(&[("a", 1), ("b", 1), ("c", 1)], &[("a", 1)]),
        ),
        ("empty bound", range(&[], &[("a", 1)])),
    ]
}

fn writable() -> Vec<Mutation> {
    vec![
        mutation(Some(key(&[("a", 1), ("b", 1)])), vec![write("v")]),
        mutation(None, vec![write("s")]),
        range(&[("a", 2)], &[("a", 2)]),
        range(&[("a", 3), ("b", 9)], &[("a", 3)]),
    ]
}

#[tokio::test]
async fn the_engine_refuses_incomplete_clustering_before_the_wal() {
    let dir = TempDir::new().expect("tempdir");
    let schema = schema(DDL);
    let mut engine = open(dir.path(), &schema).expect("open");
    for (what, m) in unwritable() {
        assert!(engine.write(m).is_err(), "accepted: {what}");
    }
    let wal = dir.path().join("wal").join(WriteAheadLog::WAL_FILENAME);
    assert_eq!(std::fs::metadata(&wal).expect("wal").len(), 0);
    for m in writable() {
        engine.write(m).expect("valid mutation");
    }
    engine.flush().await.expect("flush").expect("an SSTable");
}

/// The writer itself, for a caller that does not go through the engine.
#[test]
fn the_sstable_writer_refuses_incomplete_clustering() {
    let schema = schema(DDL);
    let mut failures = Vec::new();
    // A range bound of no columns or a foreign name is the engine's check; the writer checks the
    // counts it serializes.
    for (what, m) in unwritable()
        .into_iter()
        .filter(|(what, _)| !["wrong column", "bound not a prefix"].contains(what))
    {
        let dir = TempDir::new().expect("tempdir");
        let mut writer = SSTableWriter::new(dir.path().to_path_buf(), 1, &schema).expect("writer");
        let key = m.decorated_key(&schema).expect("key");
        if writer.write_partition(key, vec![m]).is_ok() {
            failures.push(what);
        }
    }
    assert!(failures.is_empty(), "written: {failures:?}");

    let dir = TempDir::new().expect("tempdir");
    let mut writer = SSTableWriter::new(dir.path().to_path_buf(), 1, &schema).expect("writer");
    let mutations = writable();
    let key = mutations[0].decorated_key(&schema).expect("key");
    writer
        .write_partition(key, mutations)
        .expect("valid partition");
}

/// Without static columns, a mutation with no clustering has no static row to belong to.
#[test]
fn a_table_without_static_columns_refuses_a_row_without_clustering() {
    let schema = schema(PLAIN_DDL);
    for (what, operations) in [
        ("marker only", vec![]),
        ("row deletion", vec![CellOperation::DeleteRow]),
        ("cell", vec![write("v")]),
    ] {
        let m = mutation(None, operations);
        let dir = TempDir::new().expect("tempdir");
        let mut writer = SSTableWriter::new(dir.path().to_path_buf(), 1, &schema).expect("writer");
        let key = m.decorated_key(&schema).expect("key");
        assert!(
            writer.write_partition(key, vec![m]).is_err(),
            "written: {what}"
        );
    }
}

fn range_of(start: ClusteringBound, end: ClusteringBound) -> Mutation {
    let mut m = range(&[("a", 1)], &[("a", 1)]);
    m.range_tombstones[0].start = start;
    m.range_tombstones[0].end = end;
    m
}

/// What a new write may not hold (audit of #4761): empty ranges (Cassandra `Slice.isEmpty`),
/// null clustering values and bounds, and a static table's `DeleteRow` without clustering.
#[test]
fn the_engine_refuses_empty_ranges_nulls_and_static_row_deletes() {
    use ClusteringBound::{Exclusive, Inclusive, Top};
    let null = || ClusteringKey::new(vec![("a".to_string(), Value::Null)]);
    let dir = TempDir::new().expect("tempdir");
    let mut engine = open(dir.path(), &schema(DDL)).expect("open");
    let cases = [
        (
            "inverted range",
            range_of(Exclusive(key(&[("a", 5)])), Exclusive(key(&[("a", 1)]))),
        ),
        (
            "half-open point",
            range_of(Inclusive(key(&[("a", 1)])), Exclusive(key(&[("a", 1)]))),
        ),
        ("null bound", range_of(Exclusive(null()), Top)),
        (
            "null clustering",
            mutation(
                Some(ClusteringKey::new(vec![
                    ("a".to_string(), Value::Null),
                    ("b".to_string(), Value::Integer(1)),
                ])),
                vec![write("v")],
            ),
        ),
        (
            "static DeleteRow",
            mutation(None, vec![CellOperation::DeleteRow]),
        ),
        (
            "static row tombstone",
            mutation(None, vec![write("s")]).with_row_tombstone(100, 1),
        ),
    ];
    for (what, m) in cases {
        assert!(engine.write(m).is_err(), "accepted: {what}");
    }
    let wal = dir.path().join("wal").join(WriteAheadLog::WAL_FILENAME);
    assert_eq!(std::fs::metadata(&wal).expect("wal").len(), 0);
}

#[test]
fn a_misnamed_clustering_column_is_named_in_the_refusal() {
    let dir = TempDir::new().expect("tempdir");
    let mut engine = open(dir.path(), &schema(DDL)).expect("open");
    let m = mutation(Some(key(&[("a", 1), ("ck", 1)])), vec![write("v")]);
    let error = engine.write(m).expect_err("refused").to_string();
    assert!(error.contains("'ck'") && error.contains("'b'"), "{error}");
}

/// A lone empty range would be written as an unpaired marker; the writer drops it.
#[tokio::test]
async fn the_writer_drops_a_lone_empty_range() {
    use ClusteringBound::Exclusive;
    let schema = schema(PLAIN_DDL);
    let dir = TempDir::new().expect("tempdir");
    let mut writer = SSTableWriter::new(dir.path().to_path_buf(), 1, &schema).expect("writer");
    let row = mutation(Some(key(&[("a", 3), ("b", 1)])), vec![write("v")]);
    let mut empty = range_of(Exclusive(key(&[("a", 5)])), Exclusive(key(&[("a", 1)])));
    empty.range_tombstones[0].deletion_time = 200;
    let partition = vec![empty, row];
    let token = partition[0].decorated_key(&schema).expect("key");
    writer.write_partition(token, partition).expect("write");
    let data = writer.finish().await.expect("finish").data_path;
    let mut merger = KWayMerger::new(vec![data], &schema).expect("merger");
    let mut seen = Vec::new();
    while let MergeStep::Partition { rows, .. } = merger.step().expect("step") {
        seen.push(format!("{rows:?}"));
    }
    let seen = seen.join("\n");
    assert!(!seen.contains("Exclusive"), "{seen}");
}

/// Only corrupt input holds a null bound; compaction must not write it on.
#[test]
fn the_writer_refuses_a_null_range_bound() {
    let schema = schema(PLAIN_DDL);
    let dir = TempDir::new().expect("tempdir");
    let mut writer = SSTableWriter::new(dir.path().to_path_buf(), 1, &schema).expect("writer");
    let null = ClusteringKey::new(vec![("a".to_string(), Value::Null)]);
    let m = range_of(ClusteringBound::Exclusive(null), ClusteringBound::Top);
    let key = m.decorated_key(&schema).expect("key");
    let error = writer.write_partition(key, vec![m]).expect_err("refused");
    assert!(
        error.to_string().contains("null clustering bound"),
        "{error}"
    );
}

/// A record written now replays to what flushing it directly writes: its marker mode, `Derive`
/// included, is unchanged (audit of #4761: no row or newer liveness appears on replay).
#[tokio::test]
async fn replaying_a_new_record_writes_what_a_direct_flush_writes() {
    const DDL: &str = "CREATE TABLE ro.t (pk int, a int, v text, w text, s text static, \
         m map<text,text>, PRIMARY KEY (pk, a))";
    let table = cqlite_core::schema::cql_parser::parse_cql_schema(DDL).expect("DDL");
    let schema = TableSchema {
        keyspace: "ro".to_string(),
        ..table
    };
    let ck = r#"{"columns":[["a",{"Integer":1}]]}"#;
    let range = r#"{"start":{"Inclusive":{"columns":[["a",{"Integer":1}]]}},"end":{"Inclusive":{"columns":[["a",{"Integer":1}]]}},"deletion_time":150,"local_deletion_time":1700000000}"#;
    let parttomb = r#"{"deletion_time":150,"local_deletion_time":1700000000}"#;
    let write = |c: &str| format!(r#"{{"Write":{{"column":"{c}","value":{{"Text":"x"}}}}}}"#);
    let delete = |c: &str| format!(r#"{{"Delete":{{"column":"{c}"}}}}"#);
    let element = r#"{"ComplexDeletion":{"column":"m","marked_for_delete_at":150,"local_deletion_time":1700000000}},{"WriteComplexElement":{"column":"m","cell_path":[107],"value":null,"timestamp_micros":200,"ttl_seconds":null,"is_deleted":true,"local_deletion_time":1700000000}}"#;
    let mutation = |ops: String, clustering: &str, ranges: &str, partition: &str| -> Mutation {
        serde_json::from_str(&format!(
            r#"{{"table":{{"keyspace":"ro","table":"t"}},"partition_key":{{"columns":[["pk",{{"Integer":1}}]]}},"clustering_key":{clustering},"operations":[{ops}],"timestamp_micros":200,"ttl_seconds":null,"partition_tombstone":{partition},"range_tombstones":[{ranges}]}}"#
        ))
        .expect("mutation JSON")
    };
    let mut timed = mutation(format!("{},{}", write("v"), delete("w")), ck, "", "null");
    timed.cell_write_timestamps = Some([("v".to_string(), 100)].into_iter().collect());
    let c2 = r#"{"columns":[["a",{"Integer":2}]]}"#;
    let cases = [
        (
            "static write, regular delete",
            mutation(format!("{},{}", write("s"), delete("v")), ck, "", "null"),
        ),
        (
            "element deletes",
            mutation(element.to_string(), ck, "", "null"),
        ),
        ("timed write, delete", timed),
        ("row and range", mutation(String::new(), c2, range, "null")),
        (
            "row and partition",
            mutation(String::new(), c2, "", parttomb),
        ),
        (
            "static write, range",
            mutation(write("s"), "null", range, "null"),
        ),
        ("static delete", mutation(delete("s"), "null", "", "null")),
        (
            "write, delete",
            mutation(format!("{},{}", write("v"), delete("w")), ck, "", "null"),
        ),
    ];
    let mut failures = Vec::new();
    for (name, m) in cases {
        let mut written = Vec::new();
        for replay in [false, true] {
            let dir = TempDir::new().expect("tempdir");
            let mut engine = open(dir.path(), &schema).expect("open");
            engine.write(m.clone()).expect("write");
            if replay {
                drop(engine);
                engine = open(dir.path(), &schema).expect("replay");
            }
            let data = engine
                .flush()
                .await
                .expect("flush")
                .expect("SSTable")
                .data_path;
            let mut merger = KWayMerger::new(vec![data], &schema).expect("merger");
            let mut seen = Vec::new();
            while let MergeStep::Partition { rows, .. } = merger.step().expect("step") {
                seen.push(format!("{rows:?}"));
            }
            written.push(seen);
        }
        if written[0] != written[1] {
            failures.push(format!("{name}:\n {:?}\n {:?}", written[0], written[1]));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
