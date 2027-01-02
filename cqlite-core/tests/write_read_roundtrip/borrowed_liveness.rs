//! Issue #4740: what a cell may borrow from its row.
//!
//! `db/rows/Cell.java` `Serializer` sets `USE_ROW_TIMESTAMP` only on a row with liveness. A file
//! where it is set on a row without is rejected, never read with timestamp 0. Cassandra's own
//! file, where the row has one, reads as its `sstabledump` says.

#![cfg(all(feature = "write-support", feature = "cli-helpers"))]

use std::path::{Path, PathBuf};

use cqlite_core::ingestion::{ingest, IngestionConfig};
use cqlite_core::schema::cql_parser::parse_cql_schema;
use cqlite_core::storage::write_engine::merge::{KWayMerger, MergeStep, RowData};
use cqlite_core::types::Value;
use tempfile::TempDir;

use super::row_liveness::Table;

const DDL: &str = "CREATE TABLE cq4744_ttl.e (id int PRIMARY KEY, v int, m map<int,text>)";

/// The row of Cassandra's `expiring_elements` file from its flags byte through `v` and the
/// cell count of `m`: liveness at 100, `v` and both elements borrowing it.
const ROW: &[u8] = &[0x24, 0x1c, 0x12, 0x00, 0x08, 0x00, 0x00, 0x00, 0x0a, 0x02];
/// The same without `HAS_TIMESTAMP`, so `v` borrows a timestamp that is not there.
const SIMPLE_BORROWS: &[u8] = &[0x20, 0x1b, 0x12, 0x08, 0x00, 0x00, 0x00, 0x0a, 0x02];
/// Also without it, but `v` carries its own: only the elements of `m` borrow.
const ELEMENTS_BORROW: &[u8] = &[0x20, 0x1c, 0x12, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0a, 0x02];

/// `data` holding Cassandra's file with `ROW` replaced by `row`, and no checksum components.
fn patched(data: &Path, row: &[u8]) -> PathBuf {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test-data/fixtures/issue_4740/expiring_elements/sstables");
    let dir = data.join("cq4744_ttl/e-00000000000000000000000000000000");
    std::fs::create_dir_all(&dir).expect("table dir");
    for name in ["Index.db", "Filter.db", "Summary.db", "Statistics.db"] {
        let name = format!("nb-1-big-{name}");
        std::fs::copy(fixture.join(&name), dir.join(&name)).expect("copy");
    }
    let bytes = std::fs::read(fixture.join("nb-1-big-Data.db")).expect("Data.db");
    let at = bytes
        .windows(ROW.len())
        .position(|w| w == ROW)
        .expect("the row");
    let out = [&bytes[..at], row, &bytes[at + ROW.len()..]].concat();
    let path = dir.join("nb-1-big-Data.db");
    std::fs::write(&path, out).expect("write");
    path
}

#[tokio::test]
async fn a_borrowed_timestamp_on_a_row_without_one_is_an_error() {
    let mut schema = parse_cql_schema(DDL).expect("parse DDL");
    schema.keyspace = "cq4744_ttl".to_string();
    let mut failures = Vec::new();
    for (name, row) in [("simple", SIMPLE_BORROWS), ("elements", ELEMENTS_BORROW)] {
        let temp = TempDir::new().expect("tempdir");
        let data = temp.path().join("data");
        let file = patched(&data, row);

        let merged = KWayMerger::new(vec![file], &schema).and_then(|mut m| m.step().map(drop));
        match merged {
            Err(e) if e.to_string().contains("row has none") => {}
            other => failures.push(format!("{name} compaction: {other:?}")),
        }

        let selected = select(&data, DDL, "SELECT * FROM cq4744_ttl.e").await;
        match selected {
            Err(e) if e.contains("row has none") => {}
            other => failures.push(format!("{name} SELECT: {other:?}")),
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The first column of each row.
async fn select(data: &Path, ddl: &str, query: &str) -> Result<Vec<Option<Value>>, String> {
    let schema = data.join("schema.cql");
    std::fs::write(&schema, ddl).expect("schema file");
    let db = ingest(IngestionConfig {
        schema_paths: vec![schema],
        data_dir: data.to_path_buf(),
        version_hint: None,
        core_config: cqlite_core::Config::default(),
        table_directory_filter: None,
    })
    .await
    .map_err(|e| e.to_string())?
    .database;
    let result = db.execute(query).await.map_err(|e| e.to_string())?;
    Ok(result
        .rows
        .iter()
        .map(|r| r.values.values().next().cloned())
        .collect())
}

/// `WRITETIME(collection)` is its newest live element, not the row's marker.
#[tokio::test]
async fn writetime_of_a_collection_is_its_newest_element_not_the_marker() {
    const T: &str = "CREATE TABLE liv.t (pk int, ck int, v text, m map<text, int>, \
         PRIMARY KEY (pk, ck))";
    let update = |m: &str, ts| {
        format!("UPDATE liv.t USING TIMESTAMP {ts} SET m = {m} WHERE pk = 1 AND ck = 1")
    };
    let marker = "INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'i') USING TIMESTAMP 200";
    let inserted = "INSERT INTO liv.t (pk, ck, m) VALUES (1, 1, {'a': 1}) USING TIMESTAMP 100";
    let cases = [
        (
            "older elements",
            vec![marker.to_string(), update("{'a': 1}", 123)],
            123,
        ),
        ("the marker's own", vec![inserted.to_string()], 100),
        (
            "one borrowed, one newer",
            vec![inserted.to_string(), update("{'b': 2}", 150)],
            150,
        ),
    ];
    let mut failures = Vec::new();
    for (name, statements, want) in cases {
        let mut t = Table::with_ddl(T);
        for s in &statements {
            t.exec(&[s.as_str()]);
        }
        t.flush().await;
        let data = t.dir.path().join("data");
        let got = select(&data, T, "SELECT WRITETIME(m) FROM liv.t").await;
        if got != Ok(vec![Some(Value::BigInt(want))]) {
            failures.push(format!("{name}: {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Cassandra's unmodified file: each element borrows the row timestamp and carries its own TTL.
#[tokio::test]
async fn cassandras_expiring_elements_read_as_its_sstabledump_says() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test-data/fixtures/issue_4740/expiring_elements");
    let dump = std::fs::read_to_string(fixture.join("sstabledump.json")).expect("sstabledump");
    let dump: serde_json::Value = serde_json::from_str(&dump).expect("JSON");
    let row = &dump[0]["rows"][0];
    let micros = |at: &serde_json::Value| {
        chrono::DateTime::parse_from_rfc3339(at.as_str().expect("a time"))
            .expect("RFC 3339")
            .timestamp_micros()
    };
    let timestamp = micros(&row["liveness_info"]["tstamp"]);
    let want: Vec<_> = row["cells"]
        .as_array()
        .expect("cells")
        .iter()
        .filter(|c| c["name"] == "m")
        .map(|c| {
            let ttl = c["ttl"].as_u64().expect("ttl") as u32;
            let expires_at = (micros(&c["expires_at"]) / 1_000_000) as i32;
            (timestamp, Some(ttl), Some(expires_at))
        })
        .collect();
    assert_eq!(want.len(), 2, "the dump's two elements");

    let mut schema = parse_cql_schema(DDL).expect("parse DDL");
    schema.keyspace = "cq4744_ttl".to_string();
    let file = fixture.join("sstables/nb-1-big-Data.db");
    let mut merger = KWayMerger::new(vec![file], &schema).expect("open merger");
    let mut got = Vec::new();
    while let MergeStep::Partition { rows, .. } = merger.step().expect("merge step") {
        for entry in rows {
            let RowData::Live { cells } = entry.row_data else {
                panic!("a live row");
            };
            got.extend(
                cells
                    .iter()
                    .filter(|c| c.column == "m")
                    .map(|c| (c.timestamp, c.ttl, c.local_deletion_time)),
            );
        }
    }
    assert_eq!(got, want);

    let temp = TempDir::new().expect("tempdir");
    let data = temp.path().join("data");
    patched(&data, ROW); // `ROW` for `ROW`: Cassandra's bytes
    let writetime = select(&data, DDL, "SELECT WRITETIME(m) FROM cq4744_ttl.e").await;
    assert_eq!(writetime, Ok(vec![Some(Value::BigInt(timestamp))]));
}
