//! Compaction keeps every cell of Cassandra-written inputs (issues #4770, #4774, #4775, #4776).
//!
//! Each case compacts the committed `input/` SSTables and compares CQLite's output with what
//! Cassandra 5.0.8 (`nodetool compact`) wrote from the same inputs, cell by cell: value,
//! timestamp, TTL, `localDeletionTime`, every deletion and each row's liveness. The oracle is
//! `expected.dump` (`sstabledump -d`); CQLite's output is decoded by `support/raw_dump.rs`, not
//! by CQLite's reader. `node` inputs are real flushes, `writer` inputs come from
//! `CQLSSTableWriter`, whose serialization header differs.
//!
//! Fixtures and how to regenerate them: `test-data/fixtures/issue_4774/README.md`.

use std::path::{Path, PathBuf};

use cqlite_core::schema::cql_parser::parse_cql_schema;
use cqlite_core::schema::{CqlType, TableSchema, UdtRegistry};
use cqlite_core::storage::write_engine::merge::{compact_sstables_with_registry, CompactReport};
use cqlite_core::types::UdtTypeDef;
use cqlite_core::Result;

use crate::raw_dump;

/// `gc_grace_seconds` of the fixture tables: the Cassandra default, or `0` for `purge`.
fn gc_grace(table: &str) -> i64 {
    if table == "purge" {
        0
    } else {
        864_000
    }
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../test-data/fixtures/issue_4774")
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("committed fixture {}: {e}", path.display()))
}

fn data_files(dir: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("committed fixture {}: {e}", dir.display()))
        .map(|entry| entry.expect("directory entry").path())
        .filter(|p| p.to_string_lossy().ends_with("-Data.db"))
        .collect();
    out.sort();
    assert!(!out.is_empty(), "no Data.db in {}", dir.display());
    out
}

/// Compact one case's `input/` into `out`, purging as Cassandra did.
async fn compact(table: &str, origin: &str, out: &Path) -> (TableSchema, Result<CompactReport>) {
    let case = fixtures().join(table).join(origin);
    let keyspace = if origin == "node" { "nf" } else { "wr" };
    let cql = read(&case.join("schema.cql"));
    let create = cql
        .lines()
        .find(|l| l.starts_with("CREATE TABLE"))
        .expect("CREATE TABLE");
    let schema = parse_cql_schema(create.trim_end_matches(';')).expect("schema");
    let mut udts = UdtRegistry::new();
    udts.register_udt(
        UdtTypeDef::new(keyspace.to_string(), "u1".to_string())
            .with_field("a".to_string(), CqlType::Int, true)
            .with_field("b".to_string(), CqlType::Text, true),
    );
    let now = fixtures().join(table).join("now_secs");
    // `empty_value` has no expiring data and no oracle output, so no recorded time.
    let now: Option<i64> = now
        .exists()
        .then(|| read(&now).trim().parse().expect("now"));
    let report = compact_sstables_with_registry(
        data_files(&case.join("input")),
        out,
        &schema,
        1,
        now.map(|now| now - gc_grace(table)),
        now,
        true,
        Some(&udts),
    )
    .await;
    (schema, report)
}

async fn assert_matches_cassandra(table: &str, origin: &str) {
    let case = fixtures().join(table).join(origin);
    let out = tempfile::tempdir().expect("tempdir");
    let (schema, report) = compact(table, origin, out.path()).await;
    let report = report.unwrap_or_else(|e| panic!("{table}/{origin}: compaction failed: {e}"));

    let columns = raw_dump::Columns::new(
        schema
            .columns
            .iter()
            .filter(|c| {
                let key = |name: &str| *name == c.name;
                !schema.partition_keys.iter().any(|k| key(&k.name))
                    && !schema.clustering_keys.iter().any(|k| key(&k.name))
            })
            .map(|c| (c.name.clone(), c.data_type.clone(), c.is_static)),
    );
    let got = raw_dump::dump(&report.output.data_path, &columns);
    let expected = read(&case.join("expected.dump"));
    let expected: Vec<&str> = expected.lines().collect();
    assert!(!expected.is_empty());
    for (line, (want, have)) in expected.iter().zip(&got).enumerate() {
        assert_eq!(have, want, "{table}/{origin} line {}", line + 1);
    }
    assert_eq!(got.len(), expected.len(), "{table}/{origin}: line count");
    // The STATS bounds come from the cells, not from the header the cells are encoded against.
    assert_eq!(
        raw_dump::stats_bounds(&report.output.data_path),
        raw_dump::stats_bounds(&data_files(&case.join("cassandra"))[0]),
        "{table}/{origin}: STATS min/max timestamp, min/max localDeletionTime, max TTL"
    );
}

/// The decoder agrees with `sstabledump -d` on Cassandra's own output.
#[test]
fn decoder_reproduces_sstabledump_on_cassandra_output() {
    for table in ["ttl", "plain", "static", "epoch", "purge"] {
        for origin in ["node", "writer"] {
            let case = fixtures().join(table).join(origin);
            let cql = read(&case.join("schema.cql"));
            let create = cql
                .lines()
                .find(|l| l.starts_with("CREATE TABLE"))
                .expect("CREATE TABLE");
            let schema = parse_cql_schema(create.trim_end_matches(';')).expect("schema");
            let keys: Vec<&str> = schema
                .partition_keys
                .iter()
                .map(|k| k.name.as_str())
                .chain(schema.clustering_keys.iter().map(|k| k.name.as_str()))
                .collect();
            let columns = raw_dump::Columns::new(
                schema
                    .columns
                    .iter()
                    .filter(|c| !keys.contains(&c.name.as_str()))
                    .map(|c| (c.name.clone(), c.data_type.clone(), c.is_static)),
            );
            let got = raw_dump::dump(&data_files(&case.join("cassandra"))[0], &columns);
            assert_eq!(
                got.join("\n"),
                read(&case.join("expected.dump")).trim_end(),
                "{table}/{origin}"
            );
        }
    }
}

macro_rules! cases {
    ($($test:ident: $table:literal, $origin:literal;)*) => {$(
        #[tokio::test]
        async fn $test() {
            assert_matches_cassandra($table, $origin).await;
        }
    )*};
}

cases! {
    ttl_elements_node_flush: "ttl", "node";
    ttl_elements_cql_writer: "ttl", "writer";
    ttl_plain_columns_node_flush: "plain", "node";
    ttl_plain_columns_cql_writer: "plain", "writer";
    static_collections_node_flush: "static", "node";
    static_collections_cql_writer: "static", "writer";
    epoch_timestamps_node_flush: "epoch", "node";
    epoch_timestamps_cql_writer: "epoch", "writer";
    purge_keeps_markers_and_shadowed_data_node_flush: "purge", "node";
    purge_keeps_markers_and_shadowed_data_cql_writer: "purge", "writer";
}

/// An empty `int` is a value Cassandra keeps and this writer cannot emit: the compaction
/// fails rather than drop the cell.
#[tokio::test]
async fn empty_fixed_width_value_is_an_error_not_a_dropped_cell() {
    let out = tempfile::tempdir().expect("tempdir");
    let (_, report) = compact("empty_value", "node", out.path()).await;
    let error = report
        .expect_err("the cell cannot be written back")
        .to_string();
    assert!(error.contains("column 'v'"), "{error}");
}
