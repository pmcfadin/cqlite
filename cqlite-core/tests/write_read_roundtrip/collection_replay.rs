//! Replay of WAL records written before collection assignments were expanded at
//! acceptance, and the guarantee that no new record can be mistaken for one
//! (#4739).
//!
//! The fixtures were written by `main`'s engine (see their README). It logged
//! `+=` and `=` alike as a whole `Write`, so nothing in such a record says
//! whether the statement deleted: replay writes what `main` wrote, element cells
//! with `(timestamp, index)` list paths and NO deletion. The expectations are
//! what `main` flushed from the same records.

use super::collection_overwrite::{coll_schema, data_files_under, entries, static_schema, Table};
use cqlite_core::schema::TableSchema;
use cqlite_core::storage::write_engine::merge::{CellData, MergeEntry, RowData};
use cqlite_core::storage::write_engine::{
    CellOperation, Mutation, WriteAheadLog, WriteEngine, WriteEngineConfig,
};
use cqlite_core::types::Value;
use std::path::PathBuf;

const COLL_WAL: &[u8] = include_bytes!("../fixtures/issue_4739_wal/coll.wal");
const STAT_WAL: &[u8] = include_bytes!("../fixtures/issue_4739_wal/stat.wal");
const DELETES_WAL: &[u8] = include_bytes!("../fixtures/issue_4739_wal/deletes.wal");
const ROWS_WAL: &[u8] = include_bytes!("../fixtures/issue_4739_wal/rows.wal");

fn wal_file(table: &Table) -> PathBuf {
    table
        .dir
        .path()
        .join("wal")
        .join(WriteAheadLog::WAL_FILENAME)
}

/// Replace the table's WAL, as if an older version had left it, and replay it.
fn install(table: &mut Table, wal: &[u8]) {
    table.engine = None;
    std::fs::write(wal_file(table), wal).expect("install WAL");
    table.reopen();
}

fn all(table: &Table) -> Vec<MergeEntry> {
    entries(table.data_files(), &table.schema)
}

/// `column@ts:path=value`, sorted, for every collection cell of partition `pk`.
/// Compaction of all the table's SSTables is what produces them.
fn cells(table: &Table, pk: i32) -> Vec<String> {
    let mut out: Vec<String> = all(table)
        .into_iter()
        .filter(|e| e.key.key == pk.to_be_bytes())
        .filter_map(|e| match e.row_data {
            RowData::Live { cells } => Some(cells),
            RowData::Tombstone { .. } => None,
        })
        .flatten()
        .filter(|c| c.is_complex_element)
        .map(|c| describe(&c))
        .collect();
    out.sort();
    out
}

fn describe(cell: &CellData) -> String {
    let path: String = cell
        .cell_path
        .iter()
        .flatten()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("{}@{}:{path}={}", cell.column, cell.timestamp, cell.value)
}

/// The `(timestamp, index)` path `main` gave list element `index`.
fn path(timestamp_and_index: &str) -> String {
    format!("{timestamp_and_index}1dd211b20080000000000000")
}

fn deletions(table: &Table) -> Vec<(Vec<u8>, String, i64)> {
    let mut out: Vec<_> = all(table)
        .into_iter()
        .flat_map(|e| {
            let key = e.key.key.clone();
            e.complex_deletions
                .into_iter()
                .map(move |d| (key.clone(), d.column, d.marked_for_delete_at))
        })
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn an_old_wal_replays_as_main_wrote_it() {
    let mut table = Table::new(coll_schema());
    install(&mut table, COLL_WAL);
    table.flush().await;

    // pk 1: one assignment each.
    let got = cells(&table, 1);
    assert_eq!(got.len(), 4, "{got:?}");
    assert!(
        got.contains(&format!("l@100:{}=1", path("138143e8"))),
        "{got:?}"
    );
    assert!(
        got.contains(&format!("l@100:{}=2", path("138143e9"))),
        "{got:?}"
    );
    assert!(got.iter().any(|c| c.starts_with("m@100:6b=1")), "{got:?}");
    assert!(got.iter().any(|c| c.starts_with("s@100:61=")), "{got:?}");
    // pk 2: appends.
    let got = cells(&table, 2);
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(
        got.contains(&format!("l@200:{}=3", path("138147d0"))),
        "{got:?}"
    );
    assert!(got.iter().any(|c| c.starts_with("m@200:6a=2")), "{got:?}");
    assert!(got.iter().any(|c| c.starts_with("s@200:62=")), "{got:?}");
    // pk 3: assign, append, assign; the latest whole write wins.
    let got = cells(&table, 3);
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(
        got.contains(&format!("l@30:{}=30", path("1381412c"))),
        "{got:?}"
    );
    assert!(got.iter().any(|c| c.starts_with("m@30:7a=3")), "{got:?}");
    assert!(got.iter().any(|c| c.starts_with("s@30:7a=")), "{got:?}");
    // pk 4: a later column delete wins over a write.
    assert_eq!(cells(&table, 4), Vec::<String>::new());
    // pk 5: an expiring assignment; `fs` is frozen and untouched.
    let got = cells(&table, 5);
    assert_eq!(got, vec![format!("l@50:{}=9", path("138141f4"))]);

    // The only deletions are the ones a `DELETE` asked for.
    let pk4 = 4_i32.to_be_bytes().to_vec();
    assert_eq!(
        deletions(&table),
        vec![
            (pk4.clone(), "l".to_string(), 20),
            (pk4, "s".to_string(), 20)
        ]
    );
}

/// An old `+=` must not delete what was flushed before it.
#[tokio::test]
async fn an_old_append_keeps_what_was_flushed() {
    let mut table = Table::new(coll_schema());
    table.run(
        "UPDATE ro.coll USING TIMESTAMP 150 SET s += {'a'}, l += [1], m += {'k': 1} WHERE pk = 2",
    );
    table.flush().await;
    install(&mut table, COLL_WAL);
    table.flush().await;

    let got = cells(&table, 2);
    for prefix in ["m@150:6b=1", "m@200:6a=2", "s@150:61=", "s@200:62="] {
        assert!(
            got.iter().any(|c| c.starts_with(prefix)),
            "{prefix} {got:?}"
        );
    }
    assert_eq!(
        got.iter().filter(|c| c.starts_with("l@")).count(),
        2,
        "{got:?}"
    );
}

/// A crash between a flush and the WAL reset replays the records again: the
/// same paths, so no element is doubled.
#[tokio::test]
async fn replaying_an_old_wal_twice_doubles_nothing() {
    let mut once = Table::new(coll_schema());
    install(&mut once, COLL_WAL);
    once.flush().await;

    let mut twice = Table::new(coll_schema());
    install(&mut twice, COLL_WAL);
    twice.reopen();
    twice.flush().await;
    install(&mut twice, COLL_WAL);
    twice.flush().await;
    assert_eq!(twice.data_files().len(), 2);

    for pk in 1..=5 {
        assert_eq!(cells(&twice, pk), cells(&once, pk), "pk {pk}");
    }
}

/// Writes made after the upgrade, before the old records are flushed.
#[tokio::test]
async fn new_writes_apply_on_top_of_old_records() {
    for replay_again in [false, true] {
        let mut table = Table::new(coll_schema());
        install(&mut table, COLL_WAL);
        table.run("UPDATE ro.coll USING TIMESTAMP 300 SET s += {'n'}, l += [99] WHERE pk = 2");
        table.run("UPDATE ro.coll USING TIMESTAMP 300 SET s += {'n'} WHERE pk = 3");
        table.run("UPDATE ro.coll USING TIMESTAMP 300 SET s = {'new'} WHERE pk = 1");
        table.run("UPDATE ro.coll USING TIMESTAMP 300 SET s += {'n'} WHERE pk = 4");
        if replay_again {
            table.reopen();
        }
        table.flush().await;

        let sets = |pk: i32| -> Vec<String> {
            cells(&table, pk)
                .into_iter()
                .filter(|c| c.starts_with("s@"))
                .map(|c| c.split('=').next().unwrap_or_default().to_string())
                .collect()
        };
        assert_eq!(sets(1), vec!["s@300:6e6577"], "{replay_again}");
        assert_eq!(sets(2), vec!["s@200:62", "s@300:6e"], "{replay_again}");
        assert_eq!(sets(3), vec!["s@300:6e", "s@30:7a"], "{replay_again}");
        // The old `DELETE` still stands under the new element.
        assert_eq!(sets(4), vec!["s@300:6e"], "{replay_again}");
        let list = cells(&table, 2);
        assert_eq!(
            list.iter().filter(|c| c.starts_with("l@")).count(),
            2,
            "{list:?}"
        );
    }
}

/// `main` wrote a static collection as one cell, which nothing could read, so
/// there is no output of its to match: the element cells are written.
#[tokio::test]
async fn old_static_collection_records_are_written_as_elements() {
    let mut table = Table::new(static_schema());
    table.run("UPDATE ro.stat USING TIMESTAMP 150 SET s += {'a'} WHERE pk = 2");
    table.flush().await;
    install(&mut table, STAT_WAL);
    table.flush().await;

    let got = cells(&table, 1);
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(
        got.contains(&format!("l@100:{}=1", path("138143e8"))),
        "{got:?}"
    );
    let got = cells(&table, 2);
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got[0].starts_with("s@150:61="), "{got:?}");
    assert!(got[1].starts_with("s@200:62="), "{got:?}");
    assert_eq!(deletions(&table), Vec::new());
}

/// The operations of a WAL record that a replay would read as an old whole
/// write of the multi-cell columns `s`, `l`, `m`.
fn raw_whole_writes(mutation: &Mutation) -> Vec<&CellOperation> {
    let deleted = |column: &str| {
        mutation
            .operations
            .iter()
            .any(|op| matches!(op, CellOperation::ComplexDeletion { column: c, .. } if c == column))
    };
    mutation
        .operations
        .iter()
        .filter(|op| match op {
            CellOperation::Write {
                column,
                value: Value::Null,
            } => ["s", "l", "m"].contains(&column.as_str()) && !deleted(column),
            CellOperation::Write { column, .. }
            | CellOperation::WriteWithTtl { column, .. }
            | CellOperation::Delete { column, .. } => ["s", "l", "m"].contains(&column.as_str()),
            _ => false,
        })
        .collect()
}

fn logged(table: &Table) -> Vec<Mutation> {
    let wal = WriteAheadLog::open_existing(&wal_file(table)).expect("open WAL");
    wal.replay().expect("replay").mutations
}

/// Every way into the engine logs the expanded form, never a whole write, so a
/// whole write in a WAL can only be an old record.
#[tokio::test]
async fn no_entry_point_logs_a_whole_collection_write() {
    for schema in [coll_schema(), static_schema()] {
        check_entry_points(schema).await;
    }
}

async fn check_entry_points(schema: TableSchema) {
    let name = format!("ro.{}", schema.table);
    let ck = if schema.clustering_keys.is_empty() {
        ""
    } else {
        " AND ck = 1"
    };
    let statements = [
        format!("UPDATE {name} SET s = {{'a'}}, l = [1], m = {{'k': 1}} WHERE pk = 1"),
        format!("UPDATE {name} SET s += {{'b'}}, l += [2], m += {{'j': 2}} WHERE pk = 1"),
        format!("UPDATE {name} SET s = {{}}, l = null, m = null WHERE pk = 1"),
        format!("UPDATE {name} USING TTL 100 SET s = {{'t'}} WHERE pk = 1"),
        format!("INSERT INTO {name} (pk, ck, s, l) VALUES (1, 1, {{'i'}}, null)"),
        format!(r#"INSERT INTO {name} JSON '{{"pk": 1, "ck": 1, "s": ["j"], "m": null}}'"#),
        format!("DELETE s, l, m FROM {name} WHERE pk = 1{ck}"),
        format!(
            "BEGIN BATCH UPDATE {name} SET s = {{'x'}} WHERE pk = 1; \
             UPDATE {name} SET l = [3] WHERE pk = 2; APPLY BATCH"
        ),
    ];
    let statements: Vec<String> = statements
        .into_iter()
        .map(|s| {
            if schema.clustering_keys.is_empty() {
                s.replace("pk, ck,", "pk,")
                    .replace("(1, 1,", "(1,")
                    .replace(r#""ck": 1, "#, "")
            } else {
                s
            }
        })
        .collect();

    let mut table = Table::new(schema);
    for statement in &statements {
        table.run(statement);
    }
    for statement in &statements {
        let engine = table.engine();
        engine
            .execute_flushing(statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    // Hand-built whole operations, as the bindings and `--mutation` pass them.
    let template = logged(&table).swap_remove(0);
    let whole = |operations| {
        let mut mutation = template.clone();
        mutation.operations = operations;
        mutation
    };
    let column = || "s".to_string();
    let set = || Value::Set(vec![Value::text("w".to_string())]);
    let hand_built = [
        CellOperation::Write {
            column: column(),
            value: set(),
        },
        CellOperation::Write {
            column: column(),
            value: Value::Null,
        },
        CellOperation::WriteWithTtl {
            column: column(),
            value: set(),
            ttl_seconds: 100,
            local_deletion_time: None,
        },
        CellOperation::Delete {
            column: column(),
            local_deletion_time: None,
        },
    ];
    for op in hand_built {
        let engine = table.engine();
        engine.write(whole(vec![op.clone()])).expect("write");
        engine
            .write_async(whole(vec![op]))
            .await
            .expect("write_async");
    }

    let records = logged(&table);
    assert!(
        records.len() >= 2 * statements.len() + 8,
        "{}",
        records.len()
    );
    for mutation in &records {
        let raw = raw_whole_writes(mutation);
        assert!(raw.is_empty(), "{raw:?}");
    }
}

/// Cassandra refuses the whole batch while binding it, before applying any of
/// it (`cql3/statements/BatchStatement.java` `getMutations`).
#[tokio::test]
async fn a_refused_batch_applies_nothing() {
    let mut table = Table::new(coll_schema());
    let batch = "BEGIN BATCH INSERT INTO ro.coll (pk, v) VALUES (1, 'x'); \
                 UPDATE ro.coll SET s = {'a', null} WHERE pk = 2; APPLY BATCH";
    let engine = table.engine();
    assert!(engine.execute(batch).is_err());
    assert!(engine.execute_flushing(batch).await.is_err());
    assert!(logged(&table).is_empty(), "{:?}", logged(&table));
    table.flush().await;
    let files = data_files_under_or_empty(&table);
    assert!(files.is_empty(), "{files:?}");
}

fn data_files_under_or_empty(table: &Table) -> Vec<PathBuf> {
    let dir = table.dir.path().join("data").join("ro").join("coll");
    if dir.exists() {
        data_files_under(&dir)
    } else {
        Vec::new()
    }
}

/// `column@timestamp` of every collection cell of partition `pk`.
fn written(table: &Table, pk: i32) -> Vec<String> {
    cells(table, pk)
        .iter()
        .map(|c| c.split(':').next().unwrap_or_default().to_string())
        .collect()
}

fn deleted(table: &Table, pk: i32) -> Vec<String> {
    deletions(table)
        .into_iter()
        .filter(|(key, ..)| key[..] == pk.to_be_bytes())
        .map(|(_, column, at)| format!("{column}@{at}"))
        .collect()
}

fn all_three(at: i64) -> Vec<String> {
    ["l", "m", "s"].map(|c| format!("{c}@{at}")).to_vec()
}

fn scalar_values(table: &Table, pk: i32) -> Vec<Value> {
    all(table)
        .into_iter()
        .filter(|e| e.key.key == pk.to_be_bytes())
        .filter_map(|e| match e.row_data {
            RowData::Live { cells } => Some(cells),
            RowData::Tombstone { .. } => None,
        })
        .flatten()
        .filter(|c| c.column == "v")
        .map(|c| c.value)
        .collect()
}

/// Older values flushed, then the fixture's records replayed `replays` times.
async fn over_flushed(
    schema: TableSchema,
    flushed: &[String],
    wal: &[u8],
    replays: usize,
) -> Table {
    let mut table = Table::new(schema);
    for statement in flushed {
        table.run(statement);
    }
    table.flush().await;
    install(&mut table, wal);
    for _ in 1..replays {
        table.reopen();
    }
    table.flush().await;
    if replays > 1 {
        // A crash before the WAL was reset replays the same records.
        install(&mut table, wal);
        table.flush().await;
    }
    table
}

/// An explicit `DELETE` in an old WAL deletes at its own timestamp, also when a
/// later write follows it; a deletion covers cells no newer than itself
/// (`db/rows/Cells.java` `reconcile` with a complex deletion).
#[tokio::test]
async fn an_explicit_delete_in_an_old_wal_is_kept() {
    // Appends, so that the older values carry no deletion of their own.
    let flushed: Vec<String> = (1..=11)
        .map(|pk| {
            format!(
                "UPDATE ro.coll USING TIMESTAMP 5 \
                 SET s += {{'o'}}, l += [0], m += {{'o': 0}}, v = 'old' WHERE pk = {pk}"
            )
        })
        .collect();
    for replays in [1, 2] {
        let table = over_flushed(coll_schema(), &flushed, DELETES_WAL, replays).await;
        let check = |pk: i32, cells: Vec<String>, markers: Vec<String>| {
            assert_eq!(written(&table, pk), cells, "pk {pk}, {replays} replays");
            assert_eq!(deleted(&table, pk), markers, "pk {pk}, {replays} replays");
        };
        // Delete then append, delete then assign.
        check(1, all_three(30), all_three(20));
        check(2, all_three(30), all_three(20));
        // Append then delete.
        check(3, vec![], all_three(20));
        // Delete between two whole writes.
        check(4, all_three(30), all_three(20));
        check(5, all_three(30), all_three(20));
        // Equal timestamps, in both orders: the deletion wins.
        check(6, vec![], all_three(40));
        check(7, vec![], all_three(40));
        // A write older than the delete.
        check(8, vec![], all_three(50));
        // A partition delete and a column delete among appends.
        check(9, all_three(30), all_three(25));
        assert_eq!(scalar_values(&table, 9), Vec::<Value>::new());
        // `= null` was logged like `+= null`: nothing is deleted for it.
        let mut both = all_three(30);
        both.extend(all_three(5));
        both.sort();
        check(10, both, vec![]);
        // Delete, then an empty assignment.
        check(11, vec![], all_three(20));
    }
}

/// A row delete in a clustered table, with a column delete after it.
#[tokio::test]
async fn row_and_column_deletes_in_an_old_wal_are_kept() {
    let mut schema = coll_schema();
    schema.table = "wide".to_string();
    schema.clustering_keys = static_schema().clustering_keys;
    let ck = static_schema().columns.into_iter().find(|c| c.name == "ck");
    schema.columns.retain(|c| c.name != "fs");
    schema.columns.extend(ck);
    let flushed = vec!["UPDATE ro.wide USING TIMESTAMP 5 \
         SET s += {'o'}, l += [0], m += {'o': 0}, v = 'old' WHERE pk = 1 AND ck = 1"
        .to_string()];
    for replays in [1, 2] {
        let table = over_flushed(schema.clone(), &flushed, ROWS_WAL, replays).await;
        assert_eq!(written(&table, 1), all_three(30), "{replays} replays");
        assert_eq!(deleted(&table, 1), all_three(25), "{replays} replays");
        assert_eq!(scalar_values(&table, 1), Vec::<Value>::new());
    }
}

/// A later write to another column moves the row's timestamp, not the
/// collection's, for new writes and for replayed old ones.
#[tokio::test]
async fn a_later_write_to_another_column_keeps_the_element_timestamps() {
    let mut table = Table::new(coll_schema());
    install(&mut table, COLL_WAL);
    table.run(
        "INSERT INTO ro.coll (pk, s, l, m) VALUES (7, {'a'}, [1], {'k': 1}) USING TIMESTAMP 100",
    );
    for pk in [1, 2, 7] {
        table.run(&format!(
            "INSERT INTO ro.coll (pk, v) VALUES ({pk}, 'later') USING TIMESTAMP 900"
        ));
    }
    table.flush().await;

    assert_eq!(written(&table, 1), ["l@100", "l@100", "m@100", "s@100"]);
    assert_eq!(written(&table, 2), all_three(200));
    assert_eq!(written(&table, 7), all_three(100));
}

/// `insert` statements of a text value `bytes` long, one per partition.
fn batch_of(bytes: &[usize]) -> String {
    let statements: String = bytes
        .iter()
        .enumerate()
        .map(|(pk, len)| {
            let value = "x".repeat(*len);
            format!("INSERT INTO ro.coll (pk, v) VALUES ({pk}, '{value}'); ")
        })
        .collect();
    format!("BEGIN BATCH {statements}APPLY BATCH")
}

/// A batch over a size limit applies none of its statements: the memtable hard
/// limit, for one statement or for their sum, and the WAL entry limit.
#[tokio::test]
async fn a_batch_over_a_size_limit_applies_nothing() {
    let cases: [(Option<usize>, &[usize]); 3] = [
        (Some(8_192), &[10, 20_000]),
        (Some(8_192), &[3_000, 3_000, 3_000]),
        (None, &[10, 17 * 1024 * 1024]),
    ];
    for (hard_limit, bytes) in cases {
        let mut table = Table::new(coll_schema());
        if let Some(limit) = hard_limit {
            limit_memtable(&mut table, limit, limit);
        }
        let batch = batch_of(bytes);
        let engine = table.engine();
        assert!(engine.execute(&batch).is_err(), "{bytes:?}");
        assert!(engine.execute_flushing(&batch).await.is_err(), "{bytes:?}");
        assert!(logged(&table).is_empty(), "{bytes:?}");
        table.flush().await;
        let files = data_files_under_or_empty(&table);
        assert!(files.is_empty(), "{bytes:?} {files:?}");
    }
}

/// `execute_flushing` flushes between statements, so a batch larger than the
/// memtable's limit in total still applies.
#[tokio::test]
async fn a_batch_that_flushes_as_it_goes_is_not_refused() {
    let mut table = Table::new(coll_schema());
    limit_memtable(&mut table, 1_024, 8_192);
    let applied = table
        .engine()
        .execute_flushing(&batch_of(&[3_000, 3_000, 3_000]))
        .await
        .expect("each statement is flushed before the next");
    assert_eq!(applied, 3);
}

fn limit_memtable(table: &mut Table, flush_threshold: usize, hard_limit: usize) {
    table.engine = None;
    let dir = table.dir.path();
    let mut config =
        WriteEngineConfig::new(dir.join("data"), dir.join("wal"), table.schema.clone());
    config.memtable_flush_threshold = flush_threshold;
    config.memtable_hard_limit = hard_limit;
    table.engine = Some(WriteEngine::new(config).expect("engine"));
}

const EMPTIES_WAL: &[u8] = include_bytes!("../fixtures/issue_4739_wal/empties.wal");
const EMPTIES_STATIC_WAL: &[u8] = include_bytes!("../fixtures/issue_4739_wal/empties_static.wal");

/// An empty whole write in an old WAL may have been `+= {}`, which adds nothing
/// (`cql3/Sets.java` `Adder.doAdd`), so it neither removes what an earlier record
/// wrote nor stands for the column against a later one, however old that later
/// write's timestamp. A `NULL` one supersedes the earlier unflushed whole writes,
/// as the version that logged it would have flushed, and deletes nothing.
#[tokio::test]
async fn old_wal_empty_writes_add_nothing_and_null_supersedes() {
    for replays in [1, 2] {
        let mut table = Table::new(coll_schema());
        install(&mut table, EMPTIES_WAL);
        for pk in [2, 3] {
            table.run(&format!(
                "UPDATE ro.coll USING TIMESTAMP 100 SET s += {{'n'}}, l += [9] WHERE pk = {pk}"
            ));
        }
        if replays > 1 {
            table.reopen();
        }
        table.flush().await;
        assert_eq!(written(&table, 1), ["l@10", "s@10"], "{replays}");
        assert_eq!(written(&table, 2), ["l@100", "s@100"], "{replays}");
        assert_eq!(written(&table, 3), ["l@100", "s@100"], "{replays}");
        // `= {..}` at 10 then `= null` at 20; `+= x` then `= null` or `+= null`
        // are logged the same way.
        assert_eq!(written(&table, 4), Vec::<String>::new(), "{replays}");
        assert_eq!(deletions(&table), Vec::new());
    }
}

#[tokio::test]
async fn an_empty_static_write_in_an_old_wal_adds_and_removes_nothing() {
    let mut table = Table::new(static_schema());
    install(&mut table, EMPTIES_STATIC_WAL);
    table.run("UPDATE ro.stat USING TIMESTAMP 100 SET s += {'n'}, l += [9] WHERE pk = 1");
    table.flush().await;
    assert_eq!(written(&table, 1), ["l@100", "s@100"]);
    assert_eq!(written(&table, 2), ["l@10", "s@10"]);
    assert_eq!(deletions(&table), Vec::new());
}

/// #4799: a static collection an older writer stored as a simple tombstone cell
/// loses its partition in salvage, and the run goes on.
// `salvage` is compiled out under `tombstones`.
#[cfg(not(feature = "tombstones"))]
#[tokio::test]
async fn salvage_of_a_static_collection_stored_as_a_simple_tombstone() {
    use cqlite_core::schema::{ClusteringColumn, ClusteringOrder, Column, KeyColumn};
    use cqlite_core::storage::write_engine::salvage::{salvage_sstable, SalvageOptions};

    let column = |name: String, data_type: &str, is_static| Column {
        nullable: name != "pk" && name != "ck",
        name,
        data_type: data_type.to_string(),
        default: None,
        is_static,
    };
    let mut columns = vec![
        column("pk".to_string(), "int", false),
        column("ck".to_string(), "int", false),
    ];
    for (prefix, is_static) in [("", false), ("s", true)] {
        for (name, data_type) in [
            ("m", "map<text, int>"),
            ("s", "set<text>"),
            ("l", "list<int>"),
            ("u", "address"),
            ("v", "text"),
        ] {
            columns.push(column(format!("{prefix}{name}"), data_type, is_static));
        }
    }
    let schema = TableSchema {
        keyspace: "ro".to_string(),
        table: "mx".to_string(),
        partition_keys: vec![KeyColumn {
            name: "pk".to_string(),
            data_type: "int".to_string(),
            position: 0,
        }],
        clustering_keys: vec![ClusteringColumn {
            name: "ck".to_string(),
            data_type: "int".to_string(),
            position: 0,
            order: ClusteringOrder::Asc,
        }],
        columns,
        comments: Default::default(),
        dropped_columns: Default::default(),
    };
    let input = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/issue_4799_static_delete/nb-1-big-Data.db");
    let out = tempfile::TempDir::new().expect("tempdir");
    let report = salvage_sstable(&input, out.path(), &schema, SalvageOptions::default()).await;
    assert!(report.is_ok(), "salvage must not abort: {:?}", report.err());
    let Ok(report) = report else { return };
    assert_eq!(report.partitions.recovered, 2, "{:?}", report.losses);
    assert_eq!(report.losses.len(), 1, "{:?}", report.losses);
}
