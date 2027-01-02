//! Issue #4754: replaying a WAL written by `main`, which has no record trailer, and telling it
//! apart from records written now.
//!
//! The constants are `commitlog.wal` bytes written by `main` builds with `--writable`, unflushed:
//! before #4744 (no record trailer), and at 7d6cf681 (`V1_*`: a version 1 trailer on every CQL
//! `DELETE`, its bounds still in the old layout). `ROWS` is the six rows (1..=3) x (1, 3) at timestamp 100;
//! the others are single `DELETE ... USING TIMESTAMP 200 WHERE pk = 1 AND ...` statements unless
//! their test says otherwise. Frames concatenate.

#![cfg(all(feature = "write-support", feature = "cli-helpers"))]

use std::path::Path;

use cqlite_core::config::ReadPathMode;
use cqlite_core::schema::TableSchema;
use cqlite_core::storage::write_engine::{WriteAheadLog, WriteEngine, WriteEngineConfig};
use cqlite_core::types::Value;
use tempfile::TempDir;

const ROWS: &str = "93000000f390684a0200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001020000000000000001000000000000006102000000010000000100000000000000620200000001000000010000000000000000000000010000000000000076060000000300000000000000723131640000000000000000000000000000000000000000930000000dc3a29f0200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000102000000000000000100000000000000610200000001000000010000000000000062020000000300000001000000000000000000000001000000000000007606000000030000000000000072313364000000000000000000000000000000000000000093000000e09519e10200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001020000000000000001000000000000006102000000020000000100000000000000620200000001000000010000000000000000000000010000000000000076060000000300000000000000723231640000000000000000000000000000000000000000930000001ec6d3340200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001020000000000000001000000000000006102000000020000000100000000000000620200000003000000010000000000000000000000010000000000000076060000000300000000000000723233640000000000000000000000000000000000000000930000001169c9870200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000102000000000000000100000000000000610200000003000000010000000000000062020000000100000001000000000000000000000001000000000000007606000000030000000000000072333164000000000000000000000000000000000000000093000000ef3a03520200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001020000000000000001000000000000006102000000030000000100000000000000620200000003000000010000000000000000000000010000000000000076060000000300000000000000723333640000000000000000000000000000000000000000";
const PINV: &str = "ac0000005b19380d0200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001010000000000000001000000000000006102000000010000000000000000000000c8000000000000000000010000000000000001000000010000000000000001000000000000006202000000020000000100000001000000000000000100000000000000620200000001000000c800000000000000a41f366b000000";
const INV: &str = "93000000b436bc3e0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c8000000000000000000010000000000000001000000010000000000000001000000000000006102000000020000000100000001000000000000000100000000000000610200000001000000c800000000000000a41f366b000000";
const HALF: &str = "93000000de5fa28f0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c8000000000000000000010000000000000000000000010000000000000001000000000000006102000000010000000100000001000000000000000100000000000000610200000001000000c800000000000000a41f366b000000";
const BOTH_DESC: &str = "930000004b6cc4bd0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c8000000000000000000010000000000000000000000010000000000000001000000000000006102000000020000000100000001000000000000000100000000000000610200000003000000c800000000000000a41f366b000000";
const GT_DESC: &str = "7a000000426600cb0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c80000000000000000000100000000000000010000000100000000000000010000000000000061020000000100000003000000c800000000000000a41f366b000000";
const GT_ASC: &str = "7a000000426600cb0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c80000000000000000000100000000000000010000000100000000000000010000000000000061020000000100000003000000c800000000000000a41f366b000000";
const EQ_NULL: &str = "6a000000e73827810200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001010000000000000001000000000000006100000000010000000000000003000000c8000000000000000000000000000000000001a41f366b0000";
const GT_NULL: &str = "760000002e97352c0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c800000000000000000001000000000000000100000001000000000000000100000000000000610000000003000000c800000000000000a41f366b000000";
const B_ONLY: &str = "6e000000c7fadae20200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000101000000000000000100000000000000620200000001000000010000000000000003000000c8000000000000000000000000000000000001a41f366b0000";
const INS_PARTIAL: &str = "80000000475cd0f60200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010100000000000000010000000000000061020000000100000001000000000000000000000001000000000000007606000000010000000000000075c80000000000000000000000000000000000000000";
const UPD_PARTIAL: &str = "80000000475cd0f60200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010100000000000000010000000000000061020000000100000001000000000000000000000001000000000000007606000000010000000000000075c80000000000000000000000000000000000000000";
const DELV_PARTIAL: &str = "78000000b89195c10200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010100000000000000010000000000000061020000000100000001000000000000000200000001000000000000007600c8000000000000000000000000000000000001a41f366b0000";
const KEEP: &str = "94000000d17bb91b0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000002000000010200000000000000010000000000000061020000000100000001000000000000006202000000010000000100000000000000000000000100000000000000760600000004000000000000006b6565702c0100000000000000000000000000000000000000";
const PREFIXES: &str = "910000000f9b402d0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010200000000000000010000000000000061020000000100000001000000000000006202000000010000000100000000000000000000000100000000000000760600000001000000000000007864000000000000000000000000000000000000000091000000ed90d8ff0200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000102000000000000000100000000000000610200000001000000010000000000000062020000000300000001000000000000000000000001000000000000007606000000010000000000000078640000000000000000000000000000000000000000910000000c4ef6640200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000010200000000000000010000000000000061020000000200000001000000000000006202000000010000000100000000000000000000000100000000000000760600000001000000000000007864000000000000000000000000000000000000000091000000ee456eb60200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001020000000000000001000000000000006102000000020000000100000000000000620200000003000000010000000000000000000000010000000000000076060000000100000000000000786400000000000000000000000000000000000000006e000000725680620200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000101000000000000000100000000000000610200000001000000010000000000000003000000c8000000000000000000000000000000000001a41f366b000093000000ef8017ae0200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001010000000000000001000000000000006102000000020000000000000000000000c80000000000000000000100000000000000010000000100000000000000010000000000000062020000000200000003000000c800000000000000a41f366b000000";

const V1_DESC_BOTH: &str = "9e000000493ebd620200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c8000000000000000000010000000000000001000000010000000000000001000000000000006102000000010000000100000001000000000000000100000000000000610200000003000000c800000000000000b6c2386b00000000010143514c4d41524bf1";
const V1_DESC_POINT: &str = "9e0000008dc0099d0200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c8000000000000000000010000000000000000000000010000000000000001000000000000006102000000020000000000000001000000000000000100000000000000610200000002000000c800000000000000b6c2386b00000000010143514c4d41524bf1";
const V1_PREFIX_SLICE: &str = "b7000000909dffed0200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001010000000000000001000000000000006102000000010000000000000000000000c8000000000000000000010000000000000001000000010000000000000001000000000000006202000000010000000100000001000000000000000100000000000000620200000004000000c800000000000000b6c2386b00000000010143514c4d41524bf1";
const V1_PREFIX_ONE_SIDED: &str = "9e00000056ba6cf10200000000000000726f030000000000000074776f01000000000000000200000000000000706b020000000100000001010000000000000001000000000000006102000000010000000000000000000000c80000000000000000000100000000000000010000000100000000000000010000000000000062020000000100000003000000c800000000000000b6c2386b00000000010143514c4d41524bf1";
const V1_PREFIX: &str = "7900000003e2ffa90200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000101000000000000000100000000000000610200000001000000010000000000000003000000c8000000000000000000000000000000000001b6c2386b000000010143514c4d41524bf1";
const V1_ASC_ONE_SIDED: &str = "850000008af411600200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c80000000000000000000100000000000000010000000100000000000000010000000000000061020000000100000003000000c800000000000000b6c2386b00000000010143514c4d41524bf1";
const V1_DESC_GT: &str = "850000008af411600200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c80000000000000000000100000000000000010000000100000000000000010000000000000061020000000100000003000000c800000000000000b6c2386b00000000010143514c4d41524bf1";
const V1_DESC_LT: &str = "85000000a59bbbc10200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c80000000000000000000100000000000000020000000100000001000000000000000100000000000000610200000003000000c800000000000000b6c2386b00000000010143514c4d41524bf1";
const CONTRA: &str = "930000001fe6dce20200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c8000000000000000000010000000000000001000000010000000000000001000000000000006102000000030000000100000001000000000000000100000000000000610200000001000000c800000000000000b6c2386b000000";
const V1_CONTRA: &str = "9e000000bbf3e4c80200000000000000726f030000000000000074776f01000000000000000200000000000000706b0200000001000000000000000000000000c8000000000000000000010000000000000001000000010000000000000001000000000000006102000000030000000100000001000000000000000100000000000000610200000001000000c800000000000000b6c2386b00000000010143514c4d41524bf1";
const MISNAMED: &str = "960000006701a9a40200000000000000726f030000000000000074776f01000000000000000200000000000000706b02000000010000000102000000000000000200000000000000636b020000000100000001000000000000006202000000010000000100000000000000000000000100000000000000760600000005000000000000006e616d65642c0100000000000000000000000000000000000000";

fn ddl(a: &str, b: &str) -> String {
    format!(
        "CREATE TABLE ro.two (pk int, a int, b int, v text, PRIMARY KEY (pk, a, b)) \
         WITH CLUSTERING ORDER BY (a {a}, b {b})"
    )
}

fn schema(ddl: &str) -> TableSchema {
    let mut schema = cqlite_core::schema::cql_parser::parse_cql_schema(ddl).expect("parse DDL");
    schema.keyspace = "ro".to_string();
    schema
}

fn open(dir: &Path, ddl: &str) -> cqlite_core::Result<WriteEngine> {
    WriteEngine::new(WriteEngineConfig::new(
        dir.join("data"),
        dir.join("wal"),
        schema(ddl),
    ))
}

fn wal_dir(records: &[&str]) -> TempDir {
    let dir = TempDir::new().expect("tempdir");
    std::fs::create_dir_all(dir.path().join("wal")).expect("wal dir");
    let hex = records.concat();
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
        .collect();
    std::fs::write(wal_path(dir.path()), bytes).expect("wal");
    dir
}

fn wal_path(dir: &Path) -> std::path::PathBuf {
    dir.join("wal").join(WriteAheadLog::WAL_FILENAME)
}

async fn selected(dir: &Path, ddl: &str, mode: ReadPathMode) -> Vec<(i32, i32, i32)> {
    let schema_path = dir.join("schema.cql");
    std::fs::write(&schema_path, ddl).expect("schema file");
    let mut core_config = cqlite_core::Config::default();
    core_config.query.forced_read_path = Some(mode);
    let db = cqlite_core::ingestion::ingest(cqlite_core::ingestion::IngestionConfig {
        schema_paths: vec![schema_path],
        data_dir: dir.join("data"),
        version_hint: None,
        core_config,
        table_directory_filter: None,
    })
    .await
    .expect("ingest")
    .database;
    let result = db.execute("SELECT * FROM ro.two").await.expect("SELECT");
    let mut rows: Vec<_> = result
        .rows
        .iter()
        .map(
            |r| match (r.values.get("pk"), r.values.get("a"), r.values.get("b")) {
                (Some(Value::Integer(p)), Some(Value::Integer(a)), Some(Value::Integer(b))) => {
                    (*p, *a, *b)
                }
                other => panic!("{other:?} in {r:?}"),
            },
        )
        .collect();
    rows.sort_unstable();
    rows
}

/// Replay, flush and read back.
async fn replayed(dir: &TempDir, ddl: &str) -> Vec<(i32, i32, i32)> {
    let mut engine = open(dir.path(), ddl).expect("replay");
    engine.flush().await.expect("flush").expect("an SSTable");
    let got = selected(dir.path(), ddl, ReadPathMode::Auto).await;
    assert_eq!(got, selected(dir.path(), ddl, ReadPathMode::Full).await);
    got
}

fn all() -> Vec<(i32, i32, i32)> {
    (1..=3).flat_map(|a| [(1, a, 1), (1, a, 3)]).collect()
}

fn without(deleted: impl Fn(i32) -> bool) -> Vec<(i32, i32, i32)> {
    all().into_iter().filter(|r| !deleted(r.1)).collect()
}

/// `PREFIXES`: rows (1,2) x (1,3), `DELETE .. a = 1`, `DELETE .. a = 2 AND b > 2`, `b DESC`.
#[tokio::test]
async fn prefix_deletes_replay_as_range_deletes() {
    let dir = wal_dir(&[PREFIXES]);
    assert_eq!(replayed(&dir, &ddl("ASC", "DESC")).await, [(1, 2, 1)]);
}

/// `a = 1 AND b > 2 AND b < 1`, `a > 2 AND a < 1`, `a >= 1 AND a < 1` delete nothing.
#[tokio::test]
async fn empty_slices_replay_as_nothing() {
    let mut failures = Vec::new();
    for (name, record, order) in [
        ("PINV", PINV, "DESC"),
        ("INV", INV, "ASC"),
        ("HALF", HALF, "ASC"),
    ] {
        let dir = wal_dir(&[ROWS, record]);
        let got = replayed(&dir, &ddl(order, "ASC")).await;
        if got != all() {
            failures.push(format!("{name}: {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Two bounds inverted in clustering order can only be in value order.
#[tokio::test]
async fn a_two_sided_slice_of_a_desc_column_is_swapped() {
    let dir = wal_dir(&[ROWS, BOTH_DESC]);
    assert_eq!(
        replayed(&dir, &ddl("DESC", "ASC")).await,
        without(|a| a == 2)
    );
}

#[tokio::test]
async fn a_one_sided_slice_of_an_asc_column_replays() {
    let dir = wal_dir(&[ROWS, GT_ASC]);
    assert_eq!(replayed(&dir, &ddl("ASC", "ASC")).await, without(|a| a > 1));
}

fn refusal(dir: &TempDir, ddl: &str) -> String {
    let before = std::fs::read(wal_path(dir.path())).expect("wal");
    let error = match open(dir.path(), ddl) {
        Ok(_) => panic!("open must fail"),
        Err(e) => e.to_string(),
    };
    assert_eq!(std::fs::read(wal_path(dir.path())).expect("wal"), before);
    error
}

#[test]
fn records_that_cannot_be_replayed_say_which_and_why() {
    for (name, record, order, reason) in [
        ("GT_DESC", GT_DESC, "DESC", "DESC"),
        ("EQ_NULL", EQ_NULL, "ASC", "null"),
        ("GT_NULL", GT_NULL, "ASC", "null"),
        ("B_ONLY", B_ONLY, "ASC", "'b'"),
        ("INS_PARTIAL", INS_PARTIAL, "ASC", "clustering"),
        ("UPD_PARTIAL", UPD_PARTIAL, "ASC", "clustering"),
        ("DELV_PARTIAL", DELV_PARTIAL, "ASC", "clustering"),
    ] {
        let dir = wal_dir(&[ROWS, record]);
        let error = refusal(&dir, &ddl(order, "ASC"));
        // `ROWS` is one record per batched row.
        let position = format!(
            "record 7 at byte {} ({} bytes)",
            ROWS.len() / 2,
            record.len() / 2
        );
        for want in ["Cannot replay the WAL", "ro.two", "pk=1", &position, reason] {
            assert!(error.contains(want), "{name}: no '{want}' in {error}");
        }
    }
}

/// The documented recovery (`docs/write-support.md`): back up the log, remove the named frame.
#[tokio::test]
async fn removing_the_named_frame_recovers_every_other_write() {
    let dir = wal_dir(&[ROWS, B_ONLY, KEEP]);
    refusal(&dir, &ddl("ASC", "ASC"));
    let log = std::fs::read(wal_path(dir.path())).expect("wal");
    let (offset, length) = (ROWS.len() / 2, B_ONLY.len() / 2);
    let kept = [&log[..offset], &log[offset + length..]].concat();
    std::fs::write(wal_path(dir.path()), kept).expect("wal");
    let mut want = all();
    want.push((2, 1, 1));
    assert_eq!(replayed(&dir, &ddl("ASC", "ASC")).await, want);
}

/// A record written now says so, so its bounds are taken as written, `DESC` included.
#[tokio::test]
async fn a_new_range_delete_replays_as_written() {
    let ddl = ddl("DESC", "ASC");
    let dir = wal_dir(&[ROWS]);
    let mut engine = open(dir.path(), &ddl).expect("open");
    engine
        .execute("DELETE FROM ro.two USING TIMESTAMP 200 WHERE pk = 1 AND a > 1")
        .expect("delete");
    drop(engine);
    assert_eq!(replayed(&dir, &ddl).await, without(|a| a > 1));
}

/// Every `DELETE` #4744's `main` recorded, over `ROWS`. Each replays as its statement means.
#[tokio::test]
async fn version_1_deletes_of_main_replay_as_their_statements() {
    let all_of = |keep: fn(i32, i32) -> bool| -> Vec<(i32, i32, i32)> {
        all().into_iter().filter(|r| keep(r.1, r.2)).collect()
    };
    let cases = [
        (
            "desc a>1 a<3",
            V1_DESC_BOTH,
            ("DESC", "ASC"),
            all_of(|a, _| a != 2),
        ),
        (
            "desc a>=2 a<=2",
            V1_DESC_POINT,
            ("DESC", "ASC"),
            all_of(|a, _| a != 2),
        ),
        // `b` is 1 or 3, so `1 < b < 4` is 3.
        (
            "a=1 b>1 b<4",
            V1_PREFIX_SLICE,
            ("ASC", "DESC"),
            all_of(|a, b| a != 1 || b != 3),
        ),
        (
            "a=1 b>1",
            V1_PREFIX_ONE_SIDED,
            ("ASC", "ASC"),
            all_of(|a, b| a != 1 || b != 3),
        ),
        ("a=1", V1_PREFIX, ("ASC", "ASC"), all_of(|a, _| a != 1)),
        (
            "a>1",
            V1_ASC_ONE_SIDED,
            ("ASC", "ASC"),
            all_of(|a, _| a == 1),
        ),
    ];
    let mut failures = Vec::new();
    for (name, record, (a, b), want) in cases {
        let dir = wal_dir(&[ROWS, record]);
        if let Err(e) = open(dir.path(), &ddl(a, b)).map(drop) {
            failures.push(format!("{name}: {e}"));
            continue;
        }
        let got = replayed(&dir, &ddl(a, b)).await;
        if got != want {
            failures.push(format!("{name}: {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A `DESC` range that could be read either way, whichever `main` wrote it.
#[test]
fn ambiguous_desc_ranges_of_main_are_refused() {
    for (name, record) in [
        ("V1_DESC_GT", V1_DESC_GT),
        ("V1_DESC_LT", V1_DESC_LT),
        ("CONTRA", CONTRA),
        ("V1_CONTRA", V1_CONTRA),
    ] {
        let dir = wal_dir(&[ROWS, record]);
        let error = refusal(&dir, &ddl("DESC", "ASC"));
        assert!(error.contains("DESC column 'a'"), "{name}: {error}");
    }
}

/// `--mutation` named the first clustering column `ck`; `main` stored the value by position.
#[tokio::test]
async fn an_old_record_with_a_misnamed_column_replays_by_position() {
    let dir = wal_dir(&[MISNAMED]);
    assert_eq!(replayed(&dir, &ddl("ASC", "ASC")).await, [(1, 1, 1)]);
}

/// Runs the commands `docs/write-support.md` gives, twice, on a log with two bad records.
#[cfg(unix)]
#[tokio::test]
async fn the_documented_recovery_removes_two_bad_records_and_keeps_the_original() {
    let docs = concat!(env!("CARGO_MANIFEST_DIR"), "/../docs/write-support.md");
    let docs = std::fs::read_to_string(docs).expect("docs");
    let script = docs
        .split_once("<!-- wal-recovery")
        .and_then(|(_, rest)| rest.split_once("```bash\n"))
        .and_then(|(_, rest)| rest.split_once("```"))
        .expect("the recovery commands")
        .0;

    let dir = wal_dir(&[ROWS, B_ONLY, KEEP, INS_PARTIAL]);
    let original = std::fs::read(wal_path(dir.path())).expect("wal");
    let schema = ddl("ASC", "ASC");
    for _ in 0..2 {
        let error = refusal(&dir, &schema);
        let number_after = |marker: &str| -> u64 {
            let rest = error.split_once(marker).expect(marker).1;
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            digits.parse().expect("a number")
        };
        let (offset, length) = (number_after(" at byte "), number_after(" ("));
        let script = script
            .replace("<write-dir>", &dir.path().display().to_string())
            .replace("OFFSET", &offset.to_string())
            .replace("LENGTH", &length.to_string());
        let status = std::process::Command::new("sh")
            .arg("-c")
            .arg(&script)
            .status()
            .expect("sh");
        assert!(status.success(), "{script}");
    }
    let kept = wal_path(dir.path()).with_file_name("commitlog.wal.orig");
    assert_eq!(std::fs::read(kept).expect("original"), original);
    let mut want = all();
    want.push((2, 1, 1));
    assert_eq!(replayed(&dir, &schema).await, want);
}

/// A refused record fails the open only after a corrupt tail is preserved aside (#4748).
#[test]
fn a_corrupt_tail_is_preserved_before_a_record_is_refused() {
    let dir = wal_dir(&[ROWS, B_ONLY, KEEP]);
    let mut log = std::fs::read(wal_path(dir.path())).expect("wal");
    *log.last_mut().expect("a byte") ^= 1;
    std::fs::write(wal_path(dir.path()), &log).expect("wal");

    let schema = ddl("ASC", "ASC");
    let error = open(dir.path(), &schema).map(drop).expect_err("refused");
    assert!(
        error.to_string().contains("Cannot replay the WAL"),
        "{error}"
    );

    let preserved: Vec<_> = std::fs::read_dir(dir.path().join("wal"))
        .expect("wal dir")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.to_string_lossy().contains(".corrupt."))
        .collect();
    assert_eq!(preserved.len(), 1, "{preserved:?}");
    assert_eq!(std::fs::read(&preserved[0]).expect("copy"), log);
    let kept = std::fs::read(wal_path(dir.path())).expect("wal");
    assert_eq!(kept, log[..(ROWS.len() + B_ONLY.len()) / 2]);
}

/// A log written by a11e9073 (#4748), with collection writes and deletes, flushes to the bytes
/// a11e9073 itself flushes from it. `tests/fixtures/issue_4754_wal/make.sh` writes both files.
#[tokio::test]
async fn a_log_of_a11e9073_flushes_to_the_same_bytes() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/issue_4754_wal");
    let read = |name: &str| {
        std::fs::read(fixture.join(name))
            .unwrap_or_else(|e| panic!("{name}: {e}; run {}/make.sh", fixture.display()))
    };
    let dir = TempDir::new().expect("tempdir");
    std::fs::create_dir_all(dir.path().join("wal")).expect("wal dir");
    std::fs::write(wal_path(dir.path()), read("commitlog.wal")).expect("wal");
    let ddl = String::from_utf8(read("schema.cql")).expect("utf-8");

    let mut engine = open(dir.path(), ddl.trim().trim_end_matches(';')).expect("replay");
    assert!(engine.wal_recovery().is_clean());
    let flushed = engine.flush().await.expect("flush").expect("an SSTable");
    assert_eq!(
        std::fs::read(flushed.data_path).expect("Data.db"),
        read("a11e9073-Data.db")
    );
}
