//! `WHERE <column> <op> <literal>` for every CQL type, against Cassandra (issue #4786).
//!
//! The fixture `test-data/fixtures/issue_4786` is real Cassandra 5.0.8 output (two
//! SSTables per table) and `oracle.json` is what that same Cassandra answered to
//! each WHERE clause: the matching `n` values, or a refusal. Regenerate both with
//! `test-data/scripts/generate-issue-4786-where-literals.sh`. No expected value in
//! this file is derived from CQLite.

#![cfg(all(feature = "cli-helpers", feature = "state_machine"))]

use std::collections::BTreeMap;
use std::path::PathBuf;

use cqlite_core::config::ReadPathMode;
use cqlite_core::ingestion::{ingest, IngestionConfig};
use cqlite_core::query::result::QueryRow;
use cqlite_core::{Config, Database, Value};

#[derive(serde::Deserialize)]
struct Answer {
    r#where: String,
    rows: Option<Vec<i32>>,
    error: Option<String>,
}

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../test-data/fixtures/issue_4786")
}

fn oracle() -> BTreeMap<String, Vec<Answer>> {
    let text = std::fs::read_to_string(fixture().join("oracle.json"))
        .expect("committed oracle must be readable");
    let oracle: BTreeMap<String, Vec<Answer>> =
        serde_json::from_str(&text).expect("committed oracle must parse");
    assert!(oracle.len() >= 22, "oracle lost tables: {}", oracle.len());
    oracle
}

async fn open(mode: ReadPathMode) -> Database {
    let mut core_config = Config::default();
    core_config.query.forced_read_path = Some(mode);
    ingest(IngestionConfig {
        schema_paths: vec![fixture().join("schema.cql")],
        data_dir: fixture().join("sstables"),
        version_hint: None,
        core_config,
        table_directory_filter: None,
    })
    .await
    .expect("committed fixture must ingest")
    .database
}

fn ns(rows: &[QueryRow]) -> Vec<i32> {
    let mut out: Vec<i32> = rows
        .iter()
        .map(|row| match row.values.get("n") {
            Some(Value::Integer(n)) => *n,
            other => panic!("column n must be an int, got {other:?} in {row:?}"),
        })
        .collect();
    out.sort_unstable();
    out
}

#[derive(Clone, Copy, Debug)]
enum Surface {
    Execute,
    Streaming,
}

async fn run(db: &Database, surface: Surface, sql: &str) -> Result<Vec<i32>, String> {
    match surface {
        Surface::Execute => match db.execute(sql).await {
            Ok(result) => Ok(ns(&result.rows)),
            Err(error) => Err(error.to_string()),
        },
        Surface::Streaming => {
            let mut stream = db
                .execute_streaming(sql, Default::default())
                .await
                .map_err(|e| e.to_string())?;
            let mut rows = Vec::new();
            while let Some(row) = stream.next_async().await {
                rows.push(row.map_err(|e| e.to_string())?);
            }
            Ok(ns(&rows))
        }
    }
}

/// Replay every oracle clause on one read path and report ALL disagreements.
async fn replay(mode: ReadPathMode, surface: Surface) {
    let db = open(mode).await;
    let mut wrong = Vec::new();
    let mut per_table: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    for (table, answers) in oracle() {
        assert!(!answers.is_empty(), "{table} has no clauses");
        for answer in answers {
            let sql = format!("SELECT * FROM lit4786.{table} WHERE {}", answer.r#where);
            let got = run(&db, surface, &sql).await;
            let ok = match (&answer.rows, &got) {
                (Some(want), Ok(got)) => want == got,
                (None, Err(_)) => true,
                _ => false,
            };
            let count = per_table.entry(table.clone()).or_default();
            count.1 += 1;
            if !ok {
                count.0 += 1;
                let want = answer.rows.as_ref().map_or_else(
                    || format!("refusal ({})", answer.error.as_deref().unwrap_or("?")),
                    |rows| format!("{rows:?}"),
                );
                wrong.push(format!(
                    "{table} WHERE {}: want {want}, got {got:?}",
                    answer.r#where
                ));
            }
        }
    }
    let summary: Vec<String> = per_table
        .iter()
        .map(|(table, (bad, all))| format!("{table}: {bad}/{all} wrong"))
        .collect();
    if let Ok(path) = std::env::var("CQLITE_4786_REPORT") {
        let report = format!("{}\n\n{}\n", summary.join("\n"), wrong.join("\n"));
        std::fs::write(format!("{path}.{mode:?}.{surface:?}"), report).expect("write report");
    }
    assert!(
        wrong.is_empty(),
        "{mode:?}/{surface:?}: {} clauses disagree with Cassandra\n{}\n{}",
        wrong.len(),
        summary.join("\n"),
        wrong
            .iter()
            .take(60)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[tokio::test]
async fn where_matches_cassandra_on_the_automatic_path() {
    replay(ReadPathMode::Auto, Surface::Execute).await;
}

/// The same clauses answered by a full scan plus the row filter, which must agree
/// with the targeted paths above.
#[tokio::test]
async fn where_matches_cassandra_on_the_full_scan_path() {
    replay(ReadPathMode::Full, Surface::Execute).await;
}

#[tokio::test]
async fn where_matches_cassandra_on_the_streaming_path() {
    replay(ReadPathMode::Auto, Surface::Streaming).await;
}

/// A fully restricted partition key is still a key lookup after conversion.
#[cfg(not(feature = "tombstones"))]
#[tokio::test]
async fn converted_key_literals_still_use_the_partition_lookup() {
    let db = open(ReadPathMode::Point).await;
    let mut lookups = 0;
    let mut wrong = Vec::new();
    for (table, answers) in oracle() {
        for answer in answers {
            let clause = &answer.r#where;
            let key_only = if table == "t_composite" {
                clause.starts_with("a = ") && !clause.contains("ALLOW")
            } else {
                clause.starts_with("pk = ") && !clause.contains("ALLOW")
            };
            let Some(want) = answer.rows.as_ref().filter(|_| key_only) else {
                continue;
            };
            let sql = format!("SELECT * FROM lit4786.{table} WHERE {clause}");
            lookups += 1;
            match db.execute(&sql).await {
                Ok(result) if ns(&result.rows) == *want => {}
                Ok(result) => wrong.push(format!("{sql}: {:?} != {want:?}", ns(&result.rows))),
                Err(error) => wrong.push(format!("{sql}: {error}")),
            }
        }
    }
    assert!(lookups > 500, "too few key lookups replayed: {lookups}");
    assert!(
        wrong.is_empty(),
        "{} of {lookups} key lookups failed\n{}",
        wrong.len(),
        wrong[..wrong.len().min(40)].join("\n")
    );
}

/// Prepared parameters arrive as typed values, not literals.
#[tokio::test]
async fn prepared_parameters_match_the_literal_form() {
    let db = open(ReadPathMode::Auto).await;
    // `::1` is a value of both `pk` and `v`; `10.0.0.1` is only a key.
    let inet = std::net::Ipv6Addr::LOCALHOST.octets().to_vec();
    let cases: Vec<(&str, &str, Value)> = vec![
        ("t_int", "5", Value::BigInt(5)),
        ("t_tinyint", "-1", Value::TinyInt(-1)),
        ("t_varint", "128", Value::BigInt(128)),
        ("t_varint", "-129", Value::varint(vec![0xff, 0x7f])),
        (
            "t_decimal",
            "5.50",
            Value::Decimal {
                scale: 2,
                unscaled: vec![0x02, 0x26],
            },
        ),
        ("t_float", "1.1", Value::Float32(1.1)),
        ("t_double", "1.1", Value::Float(1.1)),
        (
            "t_timestamp",
            "1700000000000",
            Value::Timestamp(1_700_000_000_000),
        ),
        (
            "t_timestamp",
            "'2023-11-14T22:13:20Z'",
            Value::text("2023-11-14 22:13:20+0000".to_string()),
        ),
        ("t_date", "'2023-11-14'", Value::Date(19675)),
        (
            "t_date",
            "'2023-11-14'",
            Value::text("2023-11-14".to_string()),
        ),
        ("t_time", "'08:12:54'", Value::Time(29_574_000_000_000)),
        ("t_inet", "'::1'", Value::inet(inet)),
        ("t_inet", "'::1'", Value::text("::1".to_string())),
    ];
    for (table, literal, param) in cases {
        for clause in ["pk = ", "v = "] {
            let allow = if clause == "pk = " {
                ""
            } else {
                " ALLOW FILTERING"
            };
            let literal_sql =
                format!("SELECT * FROM lit4786.{table} WHERE {clause}{literal}{allow}");
            let marker_sql = format!("SELECT * FROM lit4786.{table} WHERE {clause}?{allow}");
            let want = db.execute(&literal_sql).await.expect("literal form");
            assert!(!want.rows.is_empty(), "{literal_sql} must match a row");
            let got = db
                .execute_with_params(&marker_sql, std::slice::from_ref(&param))
                .await
                .unwrap_or_else(|e| panic!("{marker_sql} with {param:?}: {e}"));
            assert_eq!(ns(&got.rows), ns(&want.rows), "{marker_sql} with {param:?}");
        }
    }
    // A parameter the column cannot hold is refused, as the literal is.
    let prepared = db
        .prepare("SELECT * FROM lit4786.t_int WHERE pk = ?")
        .await
        .expect("prepare");
    for param in [
        Value::text("5".to_string()),
        Value::BigInt(1 << 40),
        Value::Boolean(true),
    ] {
        let got = prepared.execute(std::slice::from_ref(&param)).await;
        assert!(got.is_err(), "{param:?} must be refused for an int column");
    }
}

/// Text that is not part of the statement is refused, not ignored: before issue
/// #4786 `pk = 1e5` read as `pk = 1`.
#[tokio::test]
async fn trailing_input_is_refused_and_comments_are_skipped() {
    let db = open(ReadPathMode::Auto).await;
    for clause in ["pk = 5 garbage", "pk = 5 AND", "pk = 5 5", "pk = 5) "] {
        let sql = format!("SELECT * FROM lit4786.t_int WHERE {clause}");
        assert!(db.execute(&sql).await.is_err(), "{sql} must be refused");
    }
    let plain = db
        .execute("SELECT * FROM lit4786.t_int WHERE pk = 5")
        .await
        .expect("plain");
    for suffix in [
        ";",
        " -- note",
        " // note",
        " /* note */",
        " ALLOW FILTERING;",
    ] {
        let sql = format!("SELECT * FROM lit4786.t_int WHERE pk = 5{suffix}");
        let got = db
            .execute(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(ns(&got.rows), ns(&plain.rows), "{sql}");
    }
}

/// An operator that is not pushed to the scan is still applied when another one
/// is: before issue #4786 it was silently dropped.
#[tokio::test]
async fn a_predicate_that_cannot_be_pushed_down_is_still_applied() {
    let db = open(ReadPathMode::Auto).await;
    let all = db
        .execute("SELECT * FROM lit4786.t_int WHERE pk = -2147483648")
        .await
        .expect("partition");
    let total = ns(&all.rows).len();
    assert!(total > 2);
    let not_five = db
        .execute("SELECT * FROM lit4786.t_int WHERE pk = -2147483648 AND ck != 5")
        .await
        .expect("!= beside a pushed predicate");
    assert_eq!(ns(&not_five.rows).len(), total - 1);
}
