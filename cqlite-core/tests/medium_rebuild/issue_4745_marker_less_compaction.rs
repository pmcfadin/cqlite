//! Issue #4745: compacting Cassandra-written marker-less rows keeps every timestamp.
//!
//! `test_deltas.partial_updates` was written by Cassandra 5.0 and mixes `INSERT`ed rows with
//! `UPDATE`-only rows (no primary-key liveness). The expected minimum and maximum are Cassandra's
//! own, from the fixture's `sstablemetadata` output (`nb-1-big-Statistics.db.txt`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use cqlite_core::platform::Platform;
use cqlite_core::schema::TableSchema;
use cqlite_core::storage::sstable::statistics_reader::StatisticsReader;
use cqlite_core::storage::write_engine::merge::{compact_sstables, KWayMerger, MergeStep, RowData};
use tempfile::TempDir;

use crate::datasets_root;
use crate::rebuild_fixtures::{
    copy_fixture_dir, require_fixtures_strict, single_data_db, table_schema,
};

/// Cassandra's own `Minimum`/`Maximum timestamp: <date> (<micros>)` for this generation.
fn cassandra_timestamp(sstablemetadata: &str, label: &str) -> i64 {
    sstablemetadata
        .lines()
        .find(|line| line.starts_with(label))
        .and_then(|line| line.rsplit_once('(')?.1.strip_suffix(')')?.parse().ok())
        .unwrap_or_else(|| panic!("no '{label}' in the fixture's sstablemetadata output"))
}

/// `(row, what)` to timestamp, plus the number of rows without a marker.
fn timestamps(input: PathBuf, schema: &TableSchema) -> (BTreeMap<String, i64>, usize) {
    let mut merger = KWayMerger::new(vec![input], schema).expect("open merger");
    let (mut out, mut marker_less) = (BTreeMap::new(), 0);
    while let MergeStep::Partition { key, rows, .. } = merger.step().expect("merge step") {
        for e in rows {
            let row = format!("{:?}/{:?}", key.key, e.clustering_key);
            match e.row_liveness.marker_timestamp {
                Some(ts) => {
                    out.insert(format!("{row}/marker"), ts);
                }
                None => marker_less += 1,
            }
            if let RowData::Live { cells } = e.row_data {
                for c in cells.into_iter().filter(|c| c.column.starts_with("col_")) {
                    out.insert(format!("{row}/{}", c.column), c.timestamp);
                }
            }
        }
    }
    (out, marker_less)
}

#[tokio::test]
async fn compacting_cassandras_marker_less_rows_keeps_every_timestamp() {
    let (keyspace, table) = ("test_deltas", "partial_updates");
    let Ok(fixture) = datasets_root::resolve_table_generation_dir(keyspace, table) else {
        assert!(
            !require_fixtures_strict(),
            "{keyspace}.{table} is absent; {}",
            datasets_root::describe_search(keyspace, table)
        );
        eprintln!("[issue_4745] {keyspace}.{table} fixture absent; skipping");
        return;
    };
    let schema = table_schema("deltas.cql", table, keyspace);
    let temp = TempDir::new().expect("tempdir");
    let input = single_data_db(&copy_fixture_dir(&fixture, temp.path()));
    let metadata = std::fs::read_to_string(fixture.join("nb-1-big-Statistics.db.txt"))
        .expect("sstablemetadata output");
    let min = cassandra_timestamp(&metadata, "Minimum timestamp:");
    let max = cassandra_timestamp(&metadata, "Maximum timestamp:");
    let out = temp.path().join("compacted");
    std::fs::create_dir_all(&out).expect("output dir");
    let report = compact_sstables(vec![input.clone()], &out, &schema, 100, None, None, false)
        .await
        .expect("compact");
    let output = report.output.data_path;

    let stats_path = PathBuf::from(
        output
            .to_str()
            .expect("utf-8")
            .replace("Data.db", "Statistics.db"),
    );
    let platform = Arc::new(
        Platform::new(&cqlite_core::Config::default())
            .await
            .expect("platform"),
    );
    let reader = StatisticsReader::open(&stats_path, platform)
        .await
        .expect("statistics");
    let stats = &reader.statistics().timestamp_stats;
    assert_eq!((stats.min_timestamp, stats.max_timestamp), (min, Some(max)));

    let schema_out = schema.clone();
    let (want, got) = tokio::task::spawn_blocking(move || {
        (timestamps(input, &schema), timestamps(output, &schema_out))
    })
    .await
    .expect("read timestamps");
    assert!(want.1 > 0, "the fixture has UPDATE-only rows");
    assert_eq!(want.0.values().min(), Some(&min));
    assert_eq!(got, want);
}
