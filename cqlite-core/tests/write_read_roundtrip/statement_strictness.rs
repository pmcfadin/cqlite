//! Write statements Cassandra 5.0.8 rejects, and text it ignores (audit of #4744).
//!
//! - `cql3/statements/UpdateStatement.java` and `cql3/restrictions/StatementRestrictions.java`:
//!   an operation on a regular column needs every clustering column ("Some clustering keys are
//!   missing"), and no key column may be null.
//! - `src/antlr/Lexer.g` `COMMENT` / `MULTILINE_COMMENT` are hidden tokens.
//! - `src/antlr/Parser.g` `jsonInsertStatement`: `DEFAULT (NULL|UNSET)` comes before `USING`.

#![cfg(all(feature = "write-support", feature = "state_machine"))]

use super::row_liveness::{row, Table};

fn execute(t: &mut Table, statement: &str) -> Result<(), String> {
    t.engine
        .as_mut()
        .expect("engine")
        .execute(statement)
        .map(drop)
        .map_err(|e| e.to_string())
}

/// Statements that fail and the statements that must still be accepted.
fn check(rejected: &[&str], accepted: &[&str]) {
    let mut failures = Vec::new();
    for statement in rejected {
        if execute(&mut Table::new(), statement).is_ok() {
            failures.push(format!("accepted: {statement}"));
        }
    }
    for statement in accepted {
        if let Err(e) = execute(&mut Table::new(), statement) {
            failures.push(format!("rejected: {statement}: {e}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn regular_columns_need_the_full_clustering_key() {
    check(
        &[
            r#"INSERT INTO liv.t JSON '{"pk": 1, "s": "x", "v": null}'"#,
            "INSERT INTO liv.t (pk, s, v) VALUES (1, 'x', null)",
            "INSERT INTO liv.t (pk, v) VALUES (1, 'a')",
            "INSERT INTO liv.t (pk) VALUES (1)",
            "UPDATE liv.t SET s = 'x', v = null WHERE pk = 1",
            "UPDATE liv.t SET v = 'a' WHERE pk = 1",
            "UPDATE liv.t SET m = null WHERE pk = 1",
            "DELETE v FROM liv.t WHERE pk = 1",
            "DELETE s, v FROM liv.t WHERE pk = 1",
            "INSERT INTO liv.t (pk, ck, v) VALUES (1, null, 'a')",
            r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": null}'"#,
            "UPDATE liv.t SET v = 'a' WHERE pk = 1 AND ck = null",
            "DELETE FROM liv.t WHERE pk = null",
            "DELETE FROM liv.t WHERE pk = 1 AND ck = null",
            "DELETE FROM liv.t WHERE pk = null AND ck > 1",
            "DELETE FROM liv.t WHERE pk = 1 AND ck > null",
            "DELETE FROM liv.t WHERE pk = 1 AND ck <= null",
            "BEGIN BATCH DELETE FROM liv.t WHERE pk = null; APPLY BATCH",
            "BEGIN BATCH INSERT INTO liv.t (pk, v) VALUES (1, 'a'); APPLY BATCH",
        ],
        &[
            "INSERT INTO liv.t (pk, s) VALUES (1, 'x')",
            r#"INSERT INTO liv.t JSON '{"pk": 1, "s": "x"}'"#,
            "UPDATE liv.t SET s = null WHERE pk = 1",
            "DELETE s FROM liv.t WHERE pk = 1",
            "DELETE FROM liv.t WHERE pk = 1",
            "DELETE FROM liv.t WHERE pk = 1 AND ck > 1",
        ],
    );
}

#[test]
fn unconsumed_text_is_rejected() {
    check(
        &[
            r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1}' USING TIMESTAMP 2 DEFAULT UNSET"#,
            r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1}' DEFAULT"#,
            "INSERT INTO liv.t (pk, ck) VALUES (1, 1) nonsense",
            "INSERT INTO liv.t (pk, ck) VALUES (1, 1); DELETE FROM liv.t WHERE pk = 1",
            "INSERT INTO liv.t (pk, ck) VALUES (1, 1) /* unterminated",
            "UPDATE liv.t SET v = 'a' WHERE pk = 1 AND ck = 1 nonsense",
            "UPDATE liv.t SET v = 'a' WHERE pk = 1 AND ck = 1 USING TIMESTAMP 2",
            "DELETE FROM liv.t WHERE pk = 1 ALLOW FILTERING",
            "BEGIN BATCH DELETE FROM liv.t WHERE pk = 1; APPLY BATCH nonsense",
        ],
        &[
            "INSERT INTO liv.t (pk, ck) VALUES (1, 1);",
            "UPDATE liv.t SET v = 'a' WHERE pk = 1 AND ck = 1 ; ",
            "DELETE FROM liv.t WHERE pk = 1;\n",
            "BEGIN BATCH DELETE FROM liv.t WHERE pk = 1; APPLY BATCH;",
            // `src/antlr/Cql.g` `query`: `cqlStatement (';')* EOF`.
            "DELETE FROM liv.t WHERE pk = 1;;",
            "DELETE FROM liv.t WHERE pk = 1 ; ;\n; /* c */ ;",
            "BEGIN BATCH DELETE FROM liv.t WHERE pk = 1; APPLY BATCH; ;",
        ],
    );
}

/// A comment anywhere must not turn `DEFAULT UNSET` into `DEFAULT NULL`.
#[tokio::test]
async fn comments_are_hidden_as_in_cassandras_lexer() {
    const JSON: &str = r#"INSERT INTO liv.t JSON '{"pk": 1, "ck": 1, "v": "-- /* kept"}'"#;
    let mut failures = Vec::new();
    for statement in [
        format!("{JSON} /* c */ DEFAULT UNSET USING TIMESTAMP 200"),
        format!("{JSON} DEFAULT /* c\n d */ UNSET USING TIMESTAMP 200"),
        format!("{JSON} -- c\n DEFAULT UNSET USING TIMESTAMP 200"),
        format!("{JSON} DEFAULT UNSET // c\n USING TIMESTAMP 200 -- trailing"),
        format!("/* c */ -- d\n{JSON} DEFAULT UNSET USING/**/TIMESTAMP 200"),
        format!("BEGIN BATCH /* c */ {JSON} DEFAULT UNSET USING TIMESTAMP 200; -- d\n APPLY BATCH"),
    ] {
        let mut t = Table::new();
        if let Err(e) = execute(&mut t, &statement) {
            failures.push(format!("{statement}: {e}"));
            continue;
        }
        t.flush().await;
        let got = t.disk(&t.flushed);
        // Only the named column: nothing omitted was deleted.
        if got != [row(1, Some(200), &[("v", true, 200)])] {
            failures.push(format!("{statement}: {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The length limit applies to the statement as given, before comments are replaced.
#[test]
fn comments_do_not_get_around_the_length_limit() {
    let comment = format!("/*{}*/", "x".repeat(16 * 1024 * 1024));
    for statement in [
        format!("DELETE FROM liv.t WHERE pk = 1 {comment}"),
        format!("BEGIN BATCH DELETE FROM liv.t WHERE pk = 1; APPLY BATCH {comment}"),
    ] {
        let got = execute(&mut Table::new(), &statement);
        assert!(
            got.as_ref().is_err_and(|e| e.contains("input_length")),
            "{got:?}"
        );
    }
}

/// `cql3/statements/BatchStatement.java`: "Global TTL on the BATCH statement is not supported."
#[test]
fn a_batch_level_ttl_is_rejected_and_applies_nothing() {
    let member = "INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'a');";
    for using in ["TTL 60", "TIMESTAMP 100 AND TTL 60", "TTL 0"] {
        let mut t = Table::new();
        let statement = format!("BEGIN BATCH USING {using} {member} APPLY BATCH");
        let error = execute(&mut t, &statement).expect_err(&statement);
        assert!(error.contains("Global TTL on the BATCH"), "{error}");
        let stats = t.engine.as_ref().expect("engine").memtable_size();
        assert_eq!(stats, 0, "{statement}: applied");
    }
    check(
        &[],
        &[
            "BEGIN BATCH USING TIMESTAMP 100 INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'a'); \
             APPLY BATCH",
            "BEGIN BATCH INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'a') USING TTL 60; APPLY BATCH",
        ],
    );
}
