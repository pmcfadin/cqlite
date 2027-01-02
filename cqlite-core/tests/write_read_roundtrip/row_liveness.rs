//! Issue #4740: primary-key liveness through the CQL write path.
//!
//! Expectations come from Cassandra 5.0.8 (tag `cassandra-5.0.8`), not from CQLite:
//!
//! - `cql3/statements/UpdateStatement.java` `addUpdateForKey`: `addPrimaryKeyLivenessInfo()`
//!   only when `type.isInsert()`; the static row never gets it.
//! - `cql3/Constants.java` `Setter.execute`: a `null` value is `params.addTombstone(column)`.
//! - `db/rows/Row.java`: a row with no live primary-key liveness and no live cell is not
//!   returned by a SELECT.
//!
//! Disk facts are read back through the public compaction reader (`KWayMerger`), visibility
//! through `Database::execute`.

#![cfg(all(feature = "write-support", feature = "state_machine"))]

use std::path::PathBuf;

use cqlite_core::schema::TableSchema;
use cqlite_core::storage::write_engine::merge::{compact_sstables, KWayMerger, MergeStep, RowData};
use cqlite_core::storage::write_engine::mutation::{
    ClusteringKey, MarkerMode, Mutation, PartitionKey, TableId,
};
use cqlite_core::storage::write_engine::{WriteEngine, WriteEngineConfig};
use cqlite_core::types::Value;
use tempfile::TempDir;

pub(super) const DDL: &str =
    "CREATE TABLE liv.t (pk int, ck int, v text, w int, m map<text, int>, f frozen<list<int>>, \
     s text static, t text static, \
     PRIMARY KEY (pk, ck))";

/// Two WAL records written by the code BEFORE #4740 (no marker information):
/// `UPDATE ... USING TIMESTAMP 1000 SET v='u' WHERE pk=1 AND ck=1` and
/// `INSERT (pk,ck,v) VALUES (1,2,'i') USING TIMESTAMP 2000`.
const PRE_4740_WAL_HEX: &str = "800000000bf5011103000000000000006c697601000000000000007401000000000000000200000000000000706b02000000010000000101000000000000000200000000000000636b020000000100000001000000000000000000000001000000000000007606000000010000000000000075e803000000000000000000000000000000000000008000000042d1f35103000000000000006c697601000000000000007401000000000000000200000000000000706b02000000010000000101000000000000000200000000000000636b020000000200000001000000000000000000000001000000000000007606000000010000000000000069d00700000000000000000000000000000000000000";

/// What one on-disk row holds: liveness `(timestamp, ttl)` and `(column, is_live, timestamp)`
/// cells.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct DiskRow {
    pub(super) ck: Option<i32>,
    pub(super) marker: Option<(i64, Option<i64>)>,
    pub(super) cells: Vec<(String, bool, i64)>,
}

pub(super) fn row(ck: i32, marker: Option<i64>, cells: &[(&str, bool, i64)]) -> DiskRow {
    DiskRow {
        ck: Some(ck),
        marker: marker.map(|ts| (ts, None)),
        cells: cells
            .iter()
            .map(|(c, live, ts)| (c.to_string(), *live, *ts))
            .collect(),
    }
}

pub(super) struct Table {
    pub(super) dir: TempDir,
    pub(super) schema: TableSchema,
    pub(super) engine: Option<WriteEngine>,
    pub(super) flushed: Vec<PathBuf>,
}

impl Table {
    pub(super) fn new() -> Self {
        Self::with_ddl(DDL)
    }

    /// A table of its own schema, in keyspace `liv`.
    pub(super) fn with_ddl(ddl: &str) -> Self {
        let mut schema = cqlite_core::schema::cql_parser::parse_cql_schema(ddl).expect("parse DDL");
        schema.keyspace = "liv".to_string();
        let mut t = Self {
            dir: TempDir::new().expect("tempdir"),
            schema,
            engine: None,
            flushed: Vec::new(),
        };
        t.open();
        t
    }

    /// Reopen after changing `schema`.
    pub(super) fn reopen(&mut self) {
        self.engine = None;
        self.open();
    }

    fn open(&mut self) {
        let config = WriteEngineConfig::new(
            self.dir.path().join("data"),
            self.dir.path().join("wal"),
            self.schema.clone(),
        );
        self.engine = Some(WriteEngine::new(config).expect("open engine"));
    }

    pub(super) fn exec(&mut self, statements: &[&str]) -> &mut Self {
        for s in statements {
            self.engine
                .as_mut()
                .expect("engine")
                .execute(s)
                .unwrap_or_else(|e| panic!("{s}: {e}"));
        }
        self
    }

    pub(super) async fn flush(&mut self) -> &mut Self {
        let info = self
            .engine
            .as_mut()
            .expect("engine")
            .flush()
            .await
            .expect("flush")
            .expect("an SSTable");
        self.flushed.push(info.data_path);
        self
    }

    /// Drop the engine without flushing and reopen it: the WAL is the only copy.
    pub(super) fn crash_and_replay(&mut self) -> &mut Self {
        self.engine = None;
        self.open();
        self
    }

    pub(super) async fn compact(&self) -> PathBuf {
        let out = self.dir.path().join("compacted");
        std::fs::create_dir_all(&out).expect("output dir");
        let report = compact_sstables(
            self.flushed.clone(),
            &out,
            &self.schema,
            100,
            None,
            None,
            false,
        )
        .await
        .expect("compact");
        report.output.data_path
    }

    pub(super) fn disk(&self, inputs: &[PathBuf]) -> Vec<DiskRow> {
        disk_rows(inputs, &self.schema)
    }
}

fn disk_rows(inputs: &[PathBuf], schema: &TableSchema) -> Vec<DiskRow> {
    let mut merger = KWayMerger::new(inputs.to_vec(), schema).expect("open merger");
    let mut out = Vec::new();
    loop {
        match merger.step().expect("merge step") {
            MergeStep::Complete => return out,
            MergeStep::Partition { rows, .. } => {
                for e in rows {
                    let ck = e.clustering_key.as_ref().map(|k| match k.columns[0].1 {
                        Value::Integer(i) => i,
                        ref other => panic!("ck {other:?}"),
                    });
                    let lv = e.row_liveness;
                    let marker = lv.has_marker.then(|| {
                        (
                            lv.marker_timestamp.expect("marker timestamp"),
                            lv.ttl_seconds.map(i64::from),
                        )
                    });
                    let mut cells: Vec<(String, bool, i64)> = match e.row_data {
                        RowData::Live { cells } => cells
                            .into_iter()
                            .filter(|c| c.column != "ck" && c.column != "pk")
                            .map(|c| {
                                let live = !matches!(c.value, Value::Tombstone(_));
                                (c.column, live, c.timestamp)
                            })
                            .collect(),
                        RowData::Tombstone { .. } => panic!("no row deletions expected"),
                    };
                    cells.sort();
                    out.push(DiskRow { ck, marker, cells });
                }
            }
        }
    }
}

const INSERT_V: &str = "INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'i') USING TIMESTAMP 1000";
const INSERT_V_LATE: &str = "INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'i') USING TIMESTAMP 3000";
const UPDATE_V: &str = "UPDATE liv.t USING TIMESTAMP 2000 SET v = 'u' WHERE pk = 1 AND ck = 1";
const DELETE_V: &str = "DELETE v FROM liv.t USING TIMESTAMP 3000 WHERE pk = 1 AND ck = 1";

/// Each script's statements and the single row Cassandra would hold for it.
fn cases() -> Vec<(&'static str, Vec<&'static str>, DiskRow)> {
    vec![
        (
            "insert",
            vec![INSERT_V],
            row(1, Some(1000), &[("v", true, 1000)]),
        ),
        ("update", vec![UPDATE_V], row(1, None, &[("v", true, 2000)])),
        (
            "insert then update",
            vec![INSERT_V, UPDATE_V],
            row(1, Some(1000), &[("v", true, 2000)]),
        ),
        (
            "update then insert",
            vec![UPDATE_V, INSERT_V_LATE],
            row(1, Some(3000), &[("v", true, 3000)]),
        ),
        (
            "update then delete",
            vec![UPDATE_V, DELETE_V],
            row(1, None, &[("v", false, 3000)]),
        ),
        (
            "insert then delete",
            vec![INSERT_V, DELETE_V],
            row(1, Some(1000), &[("v", false, 3000)]),
        ),
        (
            "update set null",
            vec!["UPDATE liv.t USING TIMESTAMP 2000 SET v = null WHERE pk = 1 AND ck = 1"],
            row(1, None, &[("v", false, 2000)]),
        ),
        (
            "primary-key-only insert",
            vec!["INSERT INTO liv.t (pk, ck) VALUES (1, 1) USING TIMESTAMP 1000"],
            row(1, Some(1000), &[]),
        ),
        (
            "insert json",
            vec![
                r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "v": "j"}' DEFAULT UNSET USING TIMESTAMP 1000"#,
            ],
            row(1, Some(1000), &[("v", true, 1000)]),
        ),
        (
            "batch insert and update",
            vec![
                "BEGIN BATCH USING TIMESTAMP 5000 \
                 INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'i'); \
                 UPDATE liv.t SET w = 7 WHERE pk = 1 AND ck = 1; \
                 APPLY BATCH",
            ],
            row(1, Some(5000), &[("v", true, 5000), ("w", true, 5000)]),
        ),
        (
            "batch of updates",
            vec![
                "BEGIN BATCH USING TIMESTAMP 5000 \
                 UPDATE liv.t SET v = 'u' WHERE pk = 1 AND ck = 1; \
                 UPDATE liv.t SET w = 7 WHERE pk = 1 AND ck = 1; \
                 APPLY BATCH",
            ],
            row(1, None, &[("v", true, 5000), ("w", true, 5000)]),
        ),
    ]
}

#[tokio::test]
async fn one_memtable_writes_cassandra_liveness() {
    let mut failures = Vec::new();
    for (name, statements, want) in cases() {
        let mut t = Table::new();
        t.exec(&statements).flush().await;
        let got = t.disk(&t.flushed);
        if got != [want] {
            failures.push(format!("{name}: {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn one_flush_per_statement_then_compaction_keeps_cassandra_liveness() {
    let mut failures = Vec::new();
    for (name, statements, want) in cases() {
        let mut t = Table::new();
        for s in &statements {
            t.exec(&[s]).flush().await;
        }
        let compacted = t.compact().await;
        let got = t.disk(&[compacted]);
        if got != [want] {
            failures.push(format!("{name}: {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn wal_replay_keeps_the_marker_decision() {
    let mut failures = Vec::new();
    for (name, statements, want) in cases() {
        let mut t = Table::new();
        t.exec(&statements).crash_and_replay().flush().await;
        let got = t.disk(&t.flushed);
        if got != [want] {
            failures.push(format!("{name}: {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn update_with_ttl_writes_an_expiring_cell_and_no_marker() {
    let mut t = Table::new();
    t.exec(&[
        "UPDATE liv.t USING TIMESTAMP 1000 AND TTL 600 SET v = 'u' WHERE pk = 1 AND ck = 1",
        "INSERT INTO liv.t (pk, ck, v) VALUES (1, 2, 'i') USING TIMESTAMP 1000 AND TTL 600",
    ])
    .flush()
    .await;
    let mut want_insert = row(2, Some(1000), &[("v", true, 1000)]);
    want_insert.marker = Some((1000, Some(600)));
    let want = [row(1, None, &[("v", true, 1000)]), want_insert];
    assert_eq!(t.disk(&t.flushed), want);
    let compacted = t.compact().await;
    assert_eq!(t.disk(&[compacted]), want);
}

#[tokio::test]
async fn static_only_writes_create_no_clustering_row() {
    for statement in [
        "UPDATE liv.t USING TIMESTAMP 1000 SET s = 'x' WHERE pk = 1",
        "INSERT INTO liv.t (pk, s) VALUES (1, 'x') USING TIMESTAMP 1000",
    ] {
        let mut t = Table::new();
        t.exec(&[statement]).flush().await;
        let rows = t.disk(&t.flushed);
        assert!(
            rows.iter().all(|r| r.ck.is_none() && r.marker.is_none()),
            "{statement}: the static row carries no liveness: {rows:?}"
        );
    }
}

#[tokio::test]
async fn pre_4740_wal_bytes_replay_with_their_old_meaning() {
    let bytes: Vec<u8> = (0..PRE_4740_WAL_HEX.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&PRE_4740_WAL_HEX[i..i + 2], 16).expect("hex"))
        .collect();
    let mut t = Table::new();
    t.engine = None;
    std::fs::write(t.dir.path().join("wal/commitlog.wal"), bytes).expect("plant WAL");
    t.open();
    t.flush().await;
    // Old records say nothing about the marker: derived from the cells, as before.
    assert_eq!(
        t.disk(&t.flushed),
        [
            row(1, Some(1000), &[("v", true, 1000)]),
            row(2, Some(2000), &[("v", true, 2000)])
        ]
    );
}

/// A marker-less row holding only a complex deletion has no cell to take a timestamp from; its
/// primary-key pseudo-cell must not put 0 into the compacted `Statistics.db`.
#[tokio::test]
async fn a_complex_deletion_only_row_does_not_shift_compacted_timestamps() {
    let mut t = Table::new();
    t.exec(&[
        UPDATE_V,
        "DELETE m FROM liv.t USING TIMESTAMP 3000 WHERE pk = 1 AND ck = 2",
    ])
    .flush()
    .await;
    let compacted = t.compact().await;
    assert_eq!(t.disk(&[compacted])[0], row(1, None, &[("v", true, 2000)]));
}

#[cfg(feature = "cli-helpers")]
mod select {
    use super::*;
    use cqlite_core::config::ReadPathMode;
    use cqlite_core::ingestion::{ingest, IngestionConfig};
    use cqlite_core::Config;
    use std::path::Path;

    /// `ck` of every row `SELECT *` returns over the SSTables under `data`.
    async fn selected(data: &Path, mode: ReadPathMode) -> Vec<i32> {
        let schema = data.join("schema.cql");
        std::fs::write(&schema, DDL).expect("schema file");
        let mut core_config = Config::default();
        core_config.query.forced_read_path = Some(mode);
        let db = ingest(IngestionConfig {
            schema_paths: vec![schema],
            data_dir: data.to_path_buf(),
            version_hint: None,
            core_config,
            table_directory_filter: None,
        })
        .await
        .expect("ingest")
        .database;
        let result = db
            .execute("SELECT * FROM liv.t WHERE pk = 1")
            .await
            .expect("SELECT");
        result
            .rows
            .iter()
            .map(|r| match r.values.get("ck") {
                Some(Value::Integer(i)) => *i,
                other => panic!("ck {other:?} in {r:?}"),
            })
            .collect()
    }

    #[tokio::test]
    async fn an_update_created_row_disappears_with_its_cells() {
        let scripts: [&[&str]; 4] = [
            &[UPDATE_V], // no marker, visible through its live cell
            &[UPDATE_V, DELETE_V],
            &[
                UPDATE_V,
                "UPDATE liv.t USING TIMESTAMP 3000 SET v = null WHERE pk = 1 AND ck = 1",
            ],
            &[INSERT_V, DELETE_V], // control: the INSERT's marker keeps the row
        ];
        let want: [&[i32]; 4] = [&[1], &[], &[], &[1]];
        let mut failures = Vec::new();
        for (script, want) in scripts.iter().zip(want) {
            for flush_each in [false, true] {
                let mut t = Table::new();
                for s in script.iter() {
                    t.exec(&[s]);
                    if flush_each {
                        t.flush().await;
                    }
                }
                if !flush_each {
                    t.flush().await;
                }
                for mode in [ReadPathMode::Auto, ReadPathMode::Full] {
                    let got = selected(&t.dir.path().join("data"), mode).await;
                    if got != want {
                        failures.push(format!(
                            "{script:?} flush_each={flush_each} {mode:?}: {got:?}"
                        ));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}

/// A stated "no marker" with no operation still writes its row deletion, on replay too.
#[tokio::test]
async fn a_row_tombstone_alone_is_not_vacuous() {
    let mut t = Table::new();
    let mutation = Mutation::new(
        TableId::new("liv", "t"),
        PartitionKey::single("pk", Value::Integer(1)),
        Some(ClusteringKey::single("ck", Value::Integer(1))),
        vec![],
        2000,
        None,
    )
    .with_row_tombstone(2000, 1_700_000_000);
    let mutation = Mutation {
        marker_mode: MarkerMode::Explicit(None),
        ..mutation
    };
    t.engine
        .as_mut()
        .expect("engine")
        .write(mutation)
        .expect("write");
    t.crash_and_replay().flush().await;

    let mut merger = KWayMerger::new(t.flushed.clone(), &t.schema).expect("open merger");
    let mut deletions = Vec::new();
    while let MergeStep::Partition { rows, .. } = merger.step().expect("merge step") {
        for e in rows {
            match e.row_data {
                RowData::Tombstone { deletion_time, .. } => deletions.push(deletion_time),
                other => panic!("expected a row deletion, got {other:?}"),
            }
        }
    }
    assert_eq!(deletions, [2000]);
}
