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
use cqlite_core::storage::write_engine::{WriteEngine, WriteEngineConfig};

use super::row_liveness::{row, DiskRow, Table, DDL};

const OLD: &str = "INSERT INTO liv.t (pk, ck, v, w, f, s, t) \
     VALUES (1, 1, 'old', 5, [1], 'S', 'T') USING TIMESTAMP 100";

fn static_row(cells: &[(&str, bool, i64)]) -> DiskRow {
    let mut r = row(0, None, cells);
    r.ck = None;
    r
}

/// Run each statement after [`OLD`], in one memtable and across two flushes plus compaction.
async fn check(cases: &[(&str, &str, DiskRow, DiskRow)]) {
    check_on(DDL, cases).await;
}

async fn check_on(ddl: &str, cases: &[(&str, &str, DiskRow, DiskRow)]) {
    let mut failures = Vec::new();
    for (name, statement, statics, regular) in cases {
        for split in [false, true] {
            let mut t = Table::with_ddl(ddl);
            t.exec(&[OLD]);
            if split {
                t.flush().await;
            }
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
    // Without the map: omitting a multi-cell column under DEFAULT NULL is refused until #4748.
    let no_map = DDL.replace(" m map<text, int>,", "");
    assert_ne!(no_map, DDL);
    check_on(&no_map, &[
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
    ])
    .await;
    check(&[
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

/// Cassandra deletes a whole multi-cell collection or UDT here. Writing that deletion is #4748,
/// so until then the statement is refused and nothing of it, or of its batch, is applied.
#[tokio::test]
async fn deleting_a_multi_cell_column_by_null_is_refused_and_applies_nothing() {
    const FIRST: &str = "INSERT INTO liv.t (pk, ck, v) VALUES (2, 2, 'first')";
    let explicit = [
        "INSERT INTO liv.t (pk, ck, m) VALUES (1, 1, null)".to_string(),
        "UPDATE liv.t SET v = 'x', m = null WHERE pk = 1 AND ck = 1".to_string(),
        r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "m": null}'"#.to_string(),
        r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "m": null}' DEFAULT UNSET"#.to_string(),
    ];
    let omitted = [
        r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1}'"#.to_string(),
        r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1}' DEFAULT NULL"#.to_string(),
    ];
    let mut failures = Vec::new();
    for (statement, hint) in explicit
        .iter()
        .map(|s| (s, ""))
        .chain(omitted.iter().map(|s| (s, "DEFAULT UNSET")))
    {
        let batch = format!("BEGIN BATCH {FIRST}; {statement}; APPLY BATCH");
        for statement in [statement, &batch] {
            // The memtable and, after a crash, the WAL: a fresh table each, as a flush drains both.
            for replayed in [false, true] {
                let mut t = Table::new();
                match t.engine.as_mut().expect("engine").execute(statement) {
                    Ok(_) => failures.push(format!("accepted: {statement}")),
                    Err(e) => {
                        let e = e.to_string();
                        let wanted = "deleting a non-frozen collection or UDT is not supported yet";
                        if !e.contains(wanted) || !e.contains(hint) {
                            failures.push(format!("{statement}: {e}"));
                        }
                    }
                }
                if replayed {
                    t.crash_and_replay();
                }
                let engine = t.engine.as_mut().expect("engine");
                if engine.flush().await.expect("flush").is_some() {
                    failures.push(format!("applied (replayed={replayed}): {statement}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// `DEFAULT UNSET` is the way to insert around a multi-cell column: it keeps its value.
#[tokio::test]
async fn default_unset_keeps_an_omitted_multi_cell_column() {
    const WITH_M: &str =
        "INSERT INTO liv.t (pk, ck, m) VALUES (1, 1, {'a': 1}) USING TIMESTAMP 100";
    const OMITTING: &str = r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "v": "new"}' DEFAULT UNSET USING TIMESTAMP 200"#;
    let mut got = Vec::new();
    for statements in [&[WITH_M][..], &[WITH_M, OMITTING]] {
        let mut t = Table::new();
        t.exec(statements).flush().await;
        let mut cells = t.disk(&t.flushed).remove(0).cells;
        cells.retain(|(column, ..)| column == "m");
        got.push(cells);
    }
    assert_eq!(got[0], [("m".to_string(), true, 100)]);
    assert_eq!(got[1], got[0]);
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

/// A non-frozen UDT is refused like a collection; a frozen one is still a cell tombstone.
#[test]
fn only_a_non_frozen_udt_is_refused() {
    let mut schema = cqlite_core::schema::cql_parser::parse_cql_schema(
        "CREATE TABLE liv.u (pk int PRIMARY KEY, a address, f frozen<address>)",
    )
    .expect("parse DDL");
    schema.keyspace = "liv".to_string();
    let dir = tempfile::TempDir::new().expect("tempdir");
    let config = WriteEngineConfig::new(dir.path().join("data"), dir.path().join("wal"), schema);
    let mut engine = WriteEngine::new(config).expect("open engine");
    let err = engine
        .execute("UPDATE liv.u SET a = null WHERE pk = 1")
        .expect_err("non-frozen UDT");
    assert!(
        err.to_string().contains("non-frozen collection or UDT"),
        "{err}"
    );
    engine
        .execute("UPDATE liv.u SET f = null WHERE pk = 1")
        .expect("frozen UDT");
}
