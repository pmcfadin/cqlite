//! Issue #4745: rewriting marker-less clustered rows must not move any timestamp.
//!
//! A row with no primary-key liveness (every `UPDATE`-created row) carries primary-key
//! pseudo-cells with timestamp 0 through the merger. They reached the statistics fold, so
//! `Statistics.db` got minTimestamp 0 while the rows were delta-encoded against the real minimum.
//!
//! Every path that turns merge entries into an SSTable is driven here: one-shot compaction,
//! policy compaction (`maintenance_step`), salvage and `rebuild` of `Statistics.db`. The oracle
//! is the inputs themselves (a rewrite that purges nothing keeps each timestamp) and the
//! statement text.

#![cfg(all(feature = "write-support", feature = "state_machine"))]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cqlite_core::platform::Platform;
use cqlite_core::schema::TableSchema;
use cqlite_core::storage::sstable::statistics_reader::StatisticsReader;
use cqlite_core::storage::write_engine::merge::{compact_sstables, KWayMerger, MergeStep, RowData};
use cqlite_core::storage::write_engine::{WriteEngine, WriteEngineConfig};
use cqlite_core::types::Value;
use tempfile::TempDir;

const T: i64 = 1_700_000_000_000_000;

fn schema() -> TableSchema {
    let mut schema = cqlite_core::schema::cql_parser::parse_cql_schema(
        "CREATE TABLE ts.t (pk int, ck int, v text, m map<text, int>, s set<int>, l list<int>, \
         PRIMARY KEY (pk, ck))",
    )
    .expect("parse DDL");
    schema.keyspace = "ts".to_string();
    schema
}

fn update(ck: i32, ts: i64) -> String {
    format!("UPDATE ts.t USING TIMESTAMP {ts} SET v = 'x' WHERE pk = 1 AND ck = {ck}")
}

fn insert(ck: i32, ts: i64) -> String {
    format!("INSERT INTO ts.t (pk, ck, v) VALUES (1, {ck}, 'x') USING TIMESTAMP {ts}")
}

/// Input SSTables, one inner vector each. Rows are disjoint, so nothing shadows anything.
fn scenarios() -> Vec<(&'static str, Vec<Vec<String>>)> {
    let delete_v = |ck: i32, ts: i64| {
        format!("DELETE v FROM ts.t USING TIMESTAMP {ts} WHERE pk = 1 AND ck = {ck}")
    };
    let delete_m = |ck: i32, ts: i64| {
        format!("DELETE m FROM ts.t USING TIMESTAMP {ts} WHERE pk = 1 AND ck = {ck}")
    };
    let delete_row = |ck: i32, ts: i64| {
        format!("DELETE FROM ts.t USING TIMESTAMP {ts} WHERE pk = 1 AND ck = {ck}")
    };
    let ttl = |ck: i32, ts: i64| {
        format!(
            "UPDATE ts.t USING TIMESTAMP {ts} AND TTL 86400 SET v = 'x' WHERE pk = 1 AND ck = {ck}"
        )
    };
    vec![
        (
            "marker-less live",
            vec![vec![update(1, T + 100)], vec![update(2, T + 200)]],
        ),
        (
            "marker-less cell tombstones",
            vec![vec![delete_v(1, T + 100)], vec![delete_v(2, T + 200)]],
        ),
        (
            "marker-less expiring",
            vec![vec![ttl(1, T + 100)], vec![ttl(2, T + 200)]],
        ),
        (
            "marker-less collection deletion only",
            vec![vec![delete_m(1, T + 100)], vec![update(2, T + 200)]],
        ),
        (
            "mixed with marked rows and a row deletion",
            vec![
                vec![update(1, T + 100), insert(2, T + 300)],
                vec![
                    delete_v(3, T + 200),
                    delete_row(4, T + 250),
                    insert(5, T + 50),
                ],
            ],
        ),
    ]
}

fn flush_inputs(dir: &Path, inputs: &[Vec<String>]) -> (WriteEngine, Vec<PathBuf>) {
    let config = WriteEngineConfig::new(dir.join("data"), dir.join("wal"), schema());
    let mut engine = WriteEngine::new(config).expect("engine");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let mut paths = Vec::new();
    for statements in inputs {
        for s in statements {
            engine.execute(s).unwrap_or_else(|e| panic!("{s}: {e}"));
        }
        let info = runtime
            .block_on(engine.flush())
            .expect("flush")
            .expect("an SSTable");
        paths.push(info.data_path);
    }
    (engine, paths)
}

/// Every timestamp the SSTables hold, tagged by what carries it.
fn timestamps(inputs: &[PathBuf]) -> BTreeSet<(i32, String, i64)> {
    let mut merger = KWayMerger::new(inputs.to_vec(), &schema()).expect("open merger");
    let mut out = BTreeSet::new();
    loop {
        match merger.step().expect("merge step") {
            MergeStep::Complete => return out,
            MergeStep::Partition { rows, .. } => {
                for e in rows {
                    let ck = match e.clustering_key.as_ref().map(|k| &k.columns[0].1) {
                        Some(Value::Integer(i)) => *i,
                        other => panic!("ck {other:?}"),
                    };
                    if let Some(ts) = e.row_liveness.marker_timestamp {
                        out.insert((ck, "marker".into(), ts));
                    }
                    if let Some((ts, _)) = e.row_deletion {
                        out.insert((ck, "row deletion".into(), ts));
                    }
                    for cd in &e.complex_deletions {
                        out.insert((
                            ck,
                            format!("{} deletion", cd.column),
                            cd.marked_for_delete_at,
                        ));
                    }
                    match e.row_data {
                        RowData::Tombstone { deletion_time, .. } => {
                            out.insert((ck, "row deletion".into(), deletion_time));
                        }
                        RowData::Live { cells } => {
                            for c in cells {
                                if c.column == "v" || c.is_complex_element {
                                    let tag = format!("{} {:?}", c.column, c.cell_path);
                                    out.insert((ck, tag, c.timestamp));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `Statistics.db` minTimestamp, maxTimestamp, min/max localDeletionTime and min/max TTL.
type Stats = (i64, Option<i64>, i64, i64, Option<i64>, Option<i64>);

fn stats(data: &Path) -> Stats {
    let path = PathBuf::from(
        data.to_str()
            .expect("utf-8")
            .replace("Data.db", "Statistics.db"),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let reader = runtime.block_on(async {
        let platform = Arc::new(
            Platform::new(&cqlite_core::Config::default())
                .await
                .expect("platform"),
        );
        StatisticsReader::open(&path, platform)
            .await
            .expect("stats")
    });
    let t = &reader.statistics().timestamp_stats;
    (
        t.min_timestamp,
        t.max_timestamp,
        t.min_deletion_time,
        t.max_deletion_time,
        t.min_ttl,
        t.max_ttl,
    )
}

/// Data.db files under `dir`.
fn data_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            out.extend(data_files(&path));
        } else if path.to_str().is_some_and(|p| p.ends_with("-Data.db")) {
            out.push(path);
        }
    }
    out.sort();
    out
}

#[test]
fn one_shot_compaction_keeps_every_timestamp_and_the_statistics_minima() {
    let mut failures = Vec::new();
    for (name, statements) in scenarios() {
        let dir = TempDir::new().expect("tempdir");
        let (_engine, inputs) = flush_inputs(dir.path(), &statements);
        let out = dir.path().join("out");
        std::fs::create_dir_all(&out).expect("out");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let output = runtime
            .block_on(compact_sstables(
                inputs.clone(),
                &out,
                &schema(),
                100,
                None,
                None,
                false,
            ))
            .expect("compact")
            .output
            .data_path;

        let want = timestamps(&inputs);
        assert!(!want.is_empty(), "{name}: vacuous");
        let got = timestamps(std::slice::from_ref(&output));
        if got != want {
            failures.push(format!("{name}: timestamps {got:?}, inputs {want:?}"));
        }
        let per_input: Vec<Stats> = inputs.iter().map(|p| stats(p)).collect();
        let got = stats(&output);
        let min_ts = per_input.iter().map(|s| s.0).min().expect("inputs");
        let max_ts = per_input.iter().filter_map(|s| s.1).max();
        if (got.0, got.1) != (min_ts, max_ts) || got.0 < T {
            failures.push(format!("{name}: stats ts {got:?}, inputs {per_input:?}"));
        }
        // An input with nothing to fold stores 0 for a minimum; it does not lower the output's.
        let ldts = per_input
            .iter()
            .flat_map(|s| [s.2, s.3])
            .filter(|l| *l != 0);
        let max_ldt = ldts.max();
        if max_ldt.is_some_and(|m| got.3 != m) {
            failures.push(format!("{name}: max LDT {got:?}, inputs {per_input:?}"));
        }
        let max_ttl = per_input.iter().filter_map(|s| s.5).max();
        if got.5 != max_ttl {
            failures.push(format!("{name}: max TTL {got:?}, inputs {per_input:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn policy_compaction_keeps_every_timestamp() {
    let dir = TempDir::new().expect("tempdir");
    // Four SSTables: the default size-tiered threshold.
    let statements = vec![
        vec![update(1, T + 100)],
        vec![update(2, T + 200), insert(3, T + 300)],
        vec![update(4, T + 400)],
        vec![update(5, T + 500)],
    ];
    let (mut engine, inputs) = flush_inputs(dir.path(), &statements);
    let want = timestamps(&inputs);
    let mut merged = Vec::new();
    while merged.is_empty() {
        let report = engine
            .maintenance_step(Duration::from_secs(30))
            .expect("maintenance");
        assert!(
            report.pending_compaction || !report.completed_merges.is_empty(),
            "no compaction ran"
        );
        merged = report.completed_merges;
    }
    let outputs = data_files(&dir.path().join("data"));
    assert_eq!(outputs.len(), 1, "{outputs:?}");
    assert_eq!(timestamps(&outputs), want);
    assert_eq!(stats(&outputs[0]).0, T + 100);
}

/// Rows without liveness that hold multi-cell operations (a set append, `= null`, `DELETE l`)
/// next to an ordinary row. `= null` and an assignment delete one microsecond before the
/// statement (`UpdateParameters.setComplexDeletionTimeForOverwrite`, 5.0.8), `DELETE` at it.
#[test]
fn compacting_marker_less_collection_rows_keeps_every_timestamp() {
    let ordinary = format!(
        "INSERT INTO ts.t (pk, ck, v, s, l) VALUES (1, 1, 'x', {{1}}, [1]) \
         USING TIMESTAMP {}",
        T + 500
    );
    let append = format!(
        "UPDATE ts.t USING TIMESTAMP {} SET s += {{2}} WHERE pk = 1 AND ck = 2",
        T + 200
    );
    let nulled = format!(
        "UPDATE ts.t USING TIMESTAMP {} SET s = null, v = null WHERE pk = 1 AND ck = 3",
        T + 300
    );
    let deleted = format!(
        "DELETE l FROM ts.t USING TIMESTAMP {} WHERE pk = 1 AND ck = 4",
        T + 400
    );
    // Four SSTables: the default size-tiered threshold.
    let statements: Vec<Vec<String>> = [ordinary, append, nulled, deleted]
        .map(|s| vec![s])
        .to_vec();

    for policy in [false, true] {
        let dir = TempDir::new().expect("tempdir");
        let (mut engine, inputs) = flush_inputs(dir.path(), &statements);
        let want = timestamps(&inputs);
        for tag in [(3, "s deletion", T + 299), (4, "l deletion", T + 400)] {
            let tag = (tag.0, tag.1.to_string(), tag.2);
            assert!(want.contains(&tag), "{tag:?} missing from {want:?}");
        }
        let min_ts = inputs.iter().map(|p| stats(p).0).min().expect("inputs");
        assert_eq!(min_ts, T + 200, "the append is the oldest write");

        let output = if policy {
            let mut merged = Vec::new();
            while merged.is_empty() {
                let report = engine
                    .maintenance_step(Duration::from_secs(30))
                    .expect("maintenance");
                assert!(
                    report.pending_compaction || !report.completed_merges.is_empty(),
                    "no compaction ran"
                );
                merged = report.completed_merges;
            }
            let outputs = data_files(&dir.path().join("data"));
            assert_eq!(outputs.len(), 1, "{outputs:?}");
            outputs[0].clone()
        } else {
            let out = dir.path().join("out");
            std::fs::create_dir_all(&out).expect("out");
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(compact_sstables(
                    inputs,
                    &out,
                    &schema(),
                    100,
                    None,
                    None,
                    false,
                ))
                .expect("compact")
                .output
                .data_path
        };
        assert_eq!(
            timestamps(std::slice::from_ref(&output)),
            want,
            "policy={policy}"
        );
        assert_eq!(stats(&output).0, min_ts, "policy={policy}");
    }
}

#[cfg(not(feature = "tombstones"))]
#[tokio::test]
async fn salvage_and_statistics_rebuild_keep_the_timestamps() {
    use cqlite_core::storage::write_engine::rebuild::{
        rebuild_components, Component, RebuildOptions,
    };
    use cqlite_core::storage::write_engine::salvage::{salvage_sstable, SalvageOptions};

    for (name, statements) in scenarios() {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path().to_path_buf();
        let inputs = tokio::task::spawn_blocking(move || flush_inputs(&root, &statements).1)
            .await
            .expect("flush inputs");
        for (i, input) in inputs.iter().enumerate() {
            let flushed = {
                let p = input.clone();
                tokio::task::spawn_blocking(move || {
                    (timestamps(std::slice::from_ref(&p)), stats(&p))
                })
                .await
                .expect("read input")
            };

            let salvage_out = dir.path().join(format!("salvage{i}"));
            let report = salvage_sstable(input, &salvage_out, &schema(), SalvageOptions::default())
                .await
                .expect("salvage");
            assert!(report.refused.is_none(), "{name}: {:?}", report.refused);

            let rebuild_out = dir.path().join(format!("rebuild{i}"));
            let report = rebuild_components(
                input,
                &schema(),
                &[Component::Statistics],
                &RebuildOptions {
                    out_dir: rebuild_out.clone(),
                    statistics_recovery_source: None,
                },
            )
            .await
            .expect("rebuild");
            assert!(report.refused.is_none(), "{name}: {:?}", report.refused);

            let salvaged = data_files(&salvage_out);
            let rebuilt = rebuild_out.join(input.file_name().expect("name"));
            let (salvaged_ts, salvaged_stats, rebuilt_stats) =
                tokio::task::spawn_blocking(move || {
                    (timestamps(&salvaged), stats(&salvaged[0]), stats(&rebuilt))
                })
                .await
                .expect("read outputs");
            assert_eq!(salvaged_ts, flushed.0, "{name}: salvage");
            for (verb, got) in [("salvage", salvaged_stats), ("rebuild", rebuilt_stats)] {
                assert_eq!(
                    (got.0, got.1),
                    (flushed.1 .0, flushed.1 .1),
                    "{name}: {verb} {got:?}"
                );
            }
        }
    }
}
