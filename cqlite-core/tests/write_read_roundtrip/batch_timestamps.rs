//! Issue #4752: a `BATCH` has one timestamp (Cassandra 5.0.8
//! `cql3/statements/BatchStatement.java`: `attrs.getTimestamp(batchTimestamp, ..)`), and every
//! tombstone of a batched `DELETE` carries it.

#![cfg(all(
    feature = "write-support",
    feature = "state_machine",
    feature = "cli-helpers"
))]

use std::collections::BTreeSet;

use cqlite_core::ingestion::{ingest, IngestionConfig};
use cqlite_core::storage::write_engine::merge::{KWayMerger, MergeStep, RowData};
use cqlite_core::types::Value;

use super::row_liveness::{Table, DDL};

/// `(pk, ck, v)` of every clustered row `SELECT` returns for partitions 1 to 4.
async fn selected(t: &Table) -> BTreeSet<(i32, i32, Option<String>)> {
    let data = t.dir.path().join("data");
    let schema = data.join("schema.cql");
    std::fs::write(&schema, DDL).expect("schema file");
    let db = ingest(IngestionConfig {
        schema_paths: vec![schema],
        data_dir: data,
        version_hint: None,
        core_config: cqlite_core::Config::default(),
        table_directory_filter: None,
    })
    .await
    .expect("ingest")
    .database;
    let mut out = BTreeSet::new();
    for pk in 1..=4 {
        let result = db
            .execute(&format!("SELECT * FROM liv.t WHERE pk = {pk}"))
            .await
            .expect("SELECT");
        for r in &result.rows {
            let Some(Value::Integer(ck)) = r.values.get("ck") else {
                continue;
            };
            let v = match r.values.get("v") {
                Some(Value::Text(t)) => Some(String::from_utf8_lossy(t).into_owned()),
                None | Some(Value::Null) => None,
                other => panic!("v {other:?}"),
            };
            out.insert((pk, *ck, v));
        }
    }
    out
}

fn rows(want: &[(i32, i32, Option<&str>)]) -> BTreeSet<(i32, i32, Option<String>)> {
    want.iter()
        .map(|(p, c, v)| (*p, *c, v.map(str::to_string)))
        .collect()
}

/// Partition, row, range and cell deletes, one partition each.
const DELETES: &str = "BEGIN BATCH USING TIMESTAMP 100 \
     DELETE FROM liv.t WHERE pk = 1; \
     DELETE FROM liv.t WHERE pk = 2 AND ck = 1; \
     DELETE FROM liv.t WHERE pk = 3 AND ck > 0; \
     DELETE v, s, m FROM liv.t WHERE pk = 4 AND ck = 1; \
     APPLY BATCH";

fn inserts(ts: i64, v: &str) -> Vec<String> {
    (1..=4)
        .map(|pk| {
            format!(
                "INSERT INTO liv.t (pk, ck, v, w) VALUES ({pk}, 1, '{v}', 1) USING TIMESTAMP {ts}"
            )
        })
        .collect()
}

#[tokio::test]
async fn every_batched_tombstone_carries_the_batch_timestamp() {
    let older = inserts(50, "old");
    let newer = inserts(200, "newer");
    let older: Vec<&str> = older.iter().map(String::as_str).collect();
    let newer: Vec<&str> = newer.iter().map(String::as_str).collect();
    let kept = rows(&[
        (1, 1, Some("newer")),
        (2, 1, Some("newer")),
        (3, 1, Some("newer")),
        (4, 1, Some("newer")),
    ]);

    for (replay, compact) in [(false, false), (true, false), (false, true)] {
        let mut t = Table::new();
        t.exec(&older).exec(&[DELETES]);
        if replay {
            t.crash_and_replay();
        }
        t.flush().await;
        // The deletes remove the older data.
        assert_eq!(selected(&t).await, rows(&[(4, 1, None)]), "replay={replay}");
        t.exec(&newer).flush().await;
        if compact {
            let out = t.compact().await;
            for input in &t.flushed {
                std::fs::remove_file(input).expect("retire input");
            }
            let dir = input_dir(&t);
            for entry in std::fs::read_dir(out.parent().expect("dir")).expect("outputs") {
                let entry = entry.expect("entry");
                std::fs::copy(entry.path(), dir.join(entry.file_name())).expect("publish");
            }
        }
        // They do not remove data written after the batch timestamp.
        assert_eq!(
            selected(&t).await,
            kept,
            "replay={replay} compact={compact}"
        );
    }
}

fn input_dir(t: &Table) -> std::path::PathBuf {
    t.flushed[0].parent().expect("dir").to_path_buf()
}

#[tokio::test]
async fn an_untimed_batch_uses_one_timestamp() {
    let mut t = Table::new();
    t.exec(&["BEGIN BATCH \
         INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'a'); \
         UPDATE liv.t SET v = 'b' WHERE pk = 1 AND ck = 2; \
         DELETE v FROM liv.t WHERE pk = 1 AND ck = 3; \
         DELETE FROM liv.t WHERE pk = 1 AND ck = 4; \
         DELETE FROM liv.t WHERE pk = 1 AND ck > 10; \
         APPLY BATCH"])
        .flush()
        .await;
    let mut merger = KWayMerger::new(t.flushed.clone(), &t.schema).expect("merger");
    let mut stamps = BTreeSet::new();
    while let MergeStep::Partition { rows, .. } = merger.step().expect("step") {
        for e in rows {
            stamps.extend(e.row_liveness.marker_timestamp);
            stamps.extend(e.row_deletion.map(|d| d.0));
            match e.row_data {
                RowData::Live { cells } => stamps.extend(
                    cells
                        .iter()
                        .filter(|c| c.column == "v")
                        .map(|c| c.timestamp),
                ),
                RowData::Tombstone { deletion_time, .. } => {
                    stamps.insert(deletion_time);
                }
            }
        }
    }
    assert_eq!(stamps.len(), 1, "{stamps:?}");
}
