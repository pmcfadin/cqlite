//! Issue #4746: assigning `null` deletes the column.
//!
//! Expectations come from Cassandra 5.0.8 (tag `cassandra-5.0.8`):
//!
//! - `cql3/Constants.java` `Setter.execute`: `null` is `params.addTombstone(column)`.
//! - `cql3/Lists.java`, `Sets.java`, `Maps.java`, `UserTypes.java`: a frozen value set to `null`
//!   is a cell tombstone; a multi-cell one is a complex deletion and never a cell tombstone.
//! - `cql3/statements/UpdateStatement.java` `ParsedInsertJson.prepareInternal` adds an operation
//!   for every non-key column, static ones included; `cql3/Json.java` `DelayedColumnValue.bind`:
//!   an omitted one is `null` under `DEFAULT NULL` (the default) and unset under `DEFAULT UNSET`.
//! - `src/antlr/Parser.g` `jsonInsertStatement`: `JSON value [DEFAULT (NULL|UNSET)]
//!   [IF NOT EXISTS] [USING ...]`.

#![cfg(all(feature = "write-support", feature = "state_machine"))]

use cqlite_core::cql::mutation_parser::parse_insert_statement;
use cqlite_core::storage::write_engine::merge::{KWayMerger, MergeStep, RowData};

use super::row_liveness::{row, DiskRow, Table};

const OLD: &str = "INSERT INTO liv.t (pk, ck, v, w, f, s, t) \
     VALUES (1, 1, 'old', 5, [1], 'S', 'T') USING TIMESTAMP 100";

fn static_row(cells: &[(&str, bool, i64)]) -> DiskRow {
    let mut r = row(0, None, cells);
    r.ck = None;
    r
}

/// Run each statement after [`OLD`], in one memtable and across two flushes plus compaction.
async fn check(cases: &[(&str, &str, DiskRow, DiskRow)]) {
    let mut failures = Vec::new();
    for (name, statement, statics, regular) in cases {
        for split in [false, true] {
            let mut t = Table::new();
            t.exec(&[OLD]);
            if split {
                t.flush().await;
            }
            eprintln!("CASE {name} {split}");
            t.exec(&[statement]).flush().await;
            let got = if split {
                let out = t.compact().await;
                t.disk(&[out])
            } else {
                t.disk(&t.flushed)
            };
            let find = |ck: Option<i32>| got.iter().find(|r| r.ck == ck);
            if find(None) != Some(statics) || find(Some(1)) != Some(regular) || got.len() != 2 {
                failures.push(format!("{name} (split={split}): {got:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

fn old_statics() -> DiskRow {
    static_row(&[("s", true, 100), ("t", true, 100)])
}

#[tokio::test]
async fn values_nulls_are_cell_tombstones_and_unnamed_columns_are_untouched() {
    let nulled = row(
        1,
        Some(200),
        &[("f", false, 200), ("v", false, 200), ("w", true, 100)],
    );
    check(&[
        (
            "insert values",
            "INSERT INTO liv.t (pk, ck, v, f) VALUES (1, 1, null, null) USING TIMESTAMP 200",
            old_statics(),
            nulled,
        ),
        (
            "batch",
            "BEGIN BATCH USING TIMESTAMP 200 \
             INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, null); \
             UPDATE liv.t SET f = null WHERE pk = 1 AND ck = 1; \
             APPLY BATCH",
            old_statics(),
            row(
                1,
                Some(200),
                &[("f", false, 200), ("v", false, 200), ("w", true, 100)],
            ),
        ),
        (
            "static next to the key",
            "INSERT INTO liv.t (pk, ck, s) VALUES (1, 1, null) USING TIMESTAMP 200",
            static_row(&[("s", false, 200), ("t", true, 100)]),
            row(
                1,
                Some(200),
                &[("f", true, 100), ("v", true, 100), ("w", true, 100)],
            ),
        ),
        (
            "static only",
            "INSERT INTO liv.t (pk, s) VALUES (1, null) USING TIMESTAMP 200",
            static_row(&[("s", false, 200), ("t", true, 100)]),
            row(
                1,
                Some(100),
                &[("f", true, 100), ("v", true, 100), ("w", true, 100)],
            ),
        ),
    ])
    .await;
}

#[tokio::test]
async fn insert_json_follows_default_null_and_default_unset() {
    let all_nulled = || {
        row(
            1,
            Some(200),
            &[("f", false, 200), ("v", true, 200), ("w", false, 200)],
        )
    };
    let deleted_statics = || static_row(&[("s", false, 200), ("t", false, 200)]);
    check(&[
        (
            "json omitted is null",
            r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "v": "new"}' USING TIMESTAMP 200"#,
            deleted_statics(),
            all_nulled(),
        ),
        (
            "json DEFAULT NULL",
            r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "v": "new"}' DEFAULT NULL USING TIMESTAMP 200"#,
            deleted_statics(),
            all_nulled(),
        ),
        (
            "json DEFAULT UNSET",
            r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "w": null, "s": null}' DEFAULT UNSET USING TIMESTAMP 200"#,
            static_row(&[("s", false, 200), ("t", true, 100)]),
            row(
                1,
                Some(200),
                &[("f", true, 100), ("v", true, 100), ("w", false, 200)],
            ),
        ),
        (
            "json in a batch",
            r#"BEGIN BATCH USING TIMESTAMP 200 INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "v": null}' DEFAULT UNSET; APPLY BATCH"#,
            old_statics(),
            row(
                1,
                Some(200),
                &[("f", true, 100), ("v", false, 200), ("w", true, 100)],
            ),
        ),
    ])
    .await;
}

/// A multi-cell collection must never get a cell tombstone: writing its complex deletion is
/// issue #4739.
#[tokio::test]
async fn a_multi_cell_collection_gets_no_cell_tombstone() {
    for statement in [
        "INSERT INTO liv.t (pk, ck, m) VALUES (1, 1, null) USING TIMESTAMP 200",
        "UPDATE liv.t USING TIMESTAMP 200 SET m = null WHERE pk = 1 AND ck = 1",
        r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1}' USING TIMESTAMP 200"#,
        r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "m": null}' USING TIMESTAMP 200"#,
    ] {
        let mut t = Table::new();
        t.exec(&[statement]);
        // A statement that sets only the multi-cell column leaves nothing to flush.
        let engine = t.engine.as_mut().expect("engine");
        let Some(info) = engine.flush().await.expect("flush") else {
            continue;
        };
        let mut merger = KWayMerger::new(vec![info.data_path], &t.schema).expect("merger");
        while let MergeStep::Partition { rows, .. } = merger.step().expect("step") {
            for e in rows {
                let RowData::Live { cells } = e.row_data else {
                    panic!("{statement}: row deletion");
                };
                assert!(
                    cells.iter().all(|c| c.column != "m"),
                    "{statement}: {cells:?}"
                );
            }
        }
    }
}

/// The public parser returns a `CqlInsert`, which has nowhere to record `DEFAULT UNSET`.
#[test]
fn the_public_parser_refuses_default_unset_rather_than_dropping_it() {
    let unset = r#"INSERT INTO liv.t JSON '{"pk": 1}' DEFAULT UNSET"#;
    let err = parse_insert_statement(unset).expect_err("must not be silently ignored");
    assert!(err.to_string().contains("DEFAULT UNSET"), "{err}");

    let explicit = r#"INSERT INTO liv.t JSON '{"pk": 1}' DEFAULT NULL USING TIMESTAMP 7"#;
    let parsed = parse_insert_statement(explicit).expect("DEFAULT NULL");
    assert!(
        parsed.using.is_some(),
        "USING after DEFAULT NULL is honoured"
    );
}

#[cfg(feature = "cli-helpers")]
#[tokio::test]
async fn an_inserted_null_hides_the_value_in_an_older_sstable() {
    use cqlite_core::ingestion::{ingest, IngestionConfig};
    use cqlite_core::types::Value;

    let mut t = Table::new();
    t.exec(&[OLD]).flush().await;
    t.exec(&["INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, null) USING TIMESTAMP 200"])
        .flush()
        .await;
    let data = t.dir.path().join("data");
    let schema = data.join("schema.cql");
    std::fs::write(&schema, super::row_liveness::DDL).expect("schema file");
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
    let result = db
        .execute("SELECT * FROM liv.t WHERE pk = 1")
        .await
        .expect("SELECT");
    // Only the clustered row: CQLite also returns the static row on its own when the statics and
    // the row's newest cells are in different SSTables, with or without a null.
    let values = &result
        .rows
        .iter()
        .find(|r| r.values.contains_key("ck"))
        .expect("the clustered row")
        .values;
    assert!(
        matches!(values.get("v"), None | Some(Value::Null)),
        "{values:?}"
    );
    assert!(
        matches!(values.get("w"), Some(Value::Integer(5))),
        "{values:?}"
    );
}
