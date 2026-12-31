//! Issue #4754: no caller can write a row or a range bound with an incomplete clustering, and a
//! WAL written before the fix still replays.
//!
//! Cassandra 5.0.8 `db/ClusteringPrefix.java` `Clustering.Serializer` writes a row's clustering
//! with no count, so a row holds every clustering column; a range bound carries its own count.

#![cfg(all(feature = "write-support", feature = "state_machine"))]

use std::path::Path;

#[cfg(feature = "cli-helpers")]
use cqlite_core::config::ReadPathMode;
use cqlite_core::schema::TableSchema;
use cqlite_core::storage::sstable::writer::SSTableWriter;
use cqlite_core::storage::write_engine::mutation::{
    CellOperation, ClusteringBound, ClusteringKey, Mutation, PartitionKey, RangeTombstone, TableId,
};
use cqlite_core::storage::write_engine::{WriteAheadLog, WriteEngine, WriteEngineConfig};
use cqlite_core::types::Value;
use tempfile::TempDir;

const DDL: &str = "CREATE TABLE ro.two (pk int, a int, b int, v text, s text static, \
     PRIMARY KEY (pk, a, b)) WITH CLUSTERING ORDER BY (a ASC, b DESC)";
/// The schema of the recorded WALs below (no static column).
const WAL_DDL: &str = "CREATE TABLE ro.two (pk int, a int, b int, v text, PRIMARY KEY (pk, a, b)) \
     WITH CLUSTERING ORDER BY (a ASC, b DESC)";

/// WAL bytes written by the build BEFORE this fix: rows (1,1), (1,3), (2,1), (2,3) at 100, then
/// `DELETE .. WHERE a=1` and `DELETE .. WHERE a=2 AND b>2` at 200.
const OLD_PREFIX_DELETES: &str = "a60000006936f7290200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010200000000000000010000000000000061020000000100000001000000000000006202000000010000000100000000000000000000000100000000000000760600000001000000000000007864000000000000000000000000000000000000000001640000000000000000000b0143514c4d41524bf1a6000000b8f0ab560200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010200000000000000010000000000000061020000000100000001000000000000006202000000030000000100000000000000000000000100000000000000760600000001000000000000007964000000000000000000000000000000000000000001640000000000000000000b0143514c4d41524bf1a6000000ac340e390200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010200000000000000010000000000000061020000000200000001000000000000006202000000010000000100000000000000000000000100000000000000760600000001000000000000007a64000000000000000000000000000000000000000001640000000000000000000b0143514c4d41524bf1a6000000cb9260d40200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010200000000000000010000000000000061020000000200000001000000000000006202000000030000000100000000000000000000000100000000000000760600000001000000000000007764000000000000000000000000000000000000000001640000000000000000000b0143514c4d41524bf16e000000ebbc88fd0200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000101000000000000000100000000000000610200000001000000010000000000000003000000c8000000000000000000000000000000000001a608366b000093000000e5a35b270200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001010000000000000001000000000000006102000000020000000000000000000000c80000000000000000000100000000000000010000000100000000000000010000000000000062020000000200000003000000c800000000000000a608366b000000";
/// The same build: row (2,1), then `DELETE .. WHERE b=1`, which names no prefix.
const OLD_UNPREFIXED_DELETE: &str = "a6000000ac340e390200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010200000000000000010000000000000061020000000200000001000000000000006202000000010000000100000000000000000000000100000000000000760600000001000000000000007a64000000000000000000000000000000000000000001640000000000000000000b0143514c4d41524bf16e0000005e10d27d0200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000101000000000000000100000000000000620200000001000000010000000000000003000000c8000000000000000000000000000000000001a608366b0000";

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
    let schema = schema(WAL_DDL);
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

fn replay_dir(hex: &str) -> TempDir {
    let dir = TempDir::new().expect("tempdir");
    std::fs::create_dir_all(dir.path().join("wal")).expect("wal dir");
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
        .collect();
    std::fs::write(
        dir.path().join("wal").join(WriteAheadLog::WAL_FILENAME),
        bytes,
    )
    .expect("wal");
    dir
}

#[cfg(feature = "cli-helpers")]
async fn selected(dir: &Path, mode: ReadPathMode) -> Vec<(i32, i32)> {
    let schema_path = dir.join("schema.cql");
    std::fs::write(&schema_path, WAL_DDL).expect("schema file");
    let mut core_config = cqlite_core::Config::default();
    core_config.query.forced_read_path = Some(mode);
    let db = cqlite_core::ingestion::ingest(cqlite_core::ingestion::IngestionConfig {
        schema_paths: vec![schema_path],
        data_dir: dir.join("data"),
        version_hint: None,
        core_config,
        table_directory_filter: None,
    })
    .await
    .expect("ingest")
    .database;
    let result = db
        .execute("SELECT * FROM ro.two WHERE pk = 1")
        .await
        .expect("SELECT");
    result
        .rows
        .iter()
        .map(|r| match (r.values.get("a"), r.values.get("b")) {
            (Some(Value::Integer(a)), Some(Value::Integer(b))) => (*a, *b),
            other => panic!("{other:?} in {r:?}"),
        })
        .collect()
}

#[cfg(feature = "cli-helpers")]
#[tokio::test]
async fn a_wal_holding_prefix_deletes_replays_as_range_deletes() {
    let dir = replay_dir(OLD_PREFIX_DELETES);
    let mut engine = open(dir.path(), &schema(WAL_DDL)).expect("replay");
    engine.flush().await.expect("flush").expect("an SSTable");
    // a=1 is gone whole; in a=2, `b > 2` deletes (2,3) and keeps (2,1).
    for mode in [ReadPathMode::Auto, ReadPathMode::Full] {
        assert_eq!(selected(dir.path(), mode).await, [(2, 1)], "{mode:?}");
    }
}

#[test]
fn an_unreadable_wal_record_fails_the_open_and_keeps_the_log() {
    let dir = replay_dir(OLD_UNPREFIXED_DELETE);
    let wal = dir.path().join("wal").join(WriteAheadLog::WAL_FILENAME);
    let before = std::fs::read(&wal).expect("wal");
    let error = match open(dir.path(), &schema(WAL_DDL)) {
        Ok(_) => panic!("open must fail"),
        Err(e) => e.to_string(),
    };
    assert!(error.contains("Cannot replay the WAL"), "{error}");
    assert_eq!(std::fs::read(&wal).expect("wal"), before);
}
