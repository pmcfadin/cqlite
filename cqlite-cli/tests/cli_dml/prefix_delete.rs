//! Issue #4754: `DELETE` by clustering prefix and slice, through the `cqlite` binary.
//!
//! Expectations come from Cassandra 5.0.8:
//!
//! - `cql3/statements/DeleteStatement.java` `addUpdateForKey`: no columns and a clustering prefix
//!   shorter than the table's is a range tombstone over that prefix.
//! - `cql3/statements/ModificationStatement.java` `addUpdates`/`createSlices`: a slice
//!   restriction is a range tombstone per slice; an empty slice writes nothing.
//! - `cql3/restrictions/ClusteringColumnRestrictions.java`: restrictions follow the clustering
//!   order without gaps, and nothing may follow a slice.
//! - `cql3/restrictions/StatementRestrictions.java`: no non-key column in `WHERE`, no specific
//!   columns under a range, no clustering restriction when only static columns are deleted.
//!
//! With `CQLITE_SSTABLEDUMP` set to Cassandra 5.0.8's `sstabledump`, every SSTable written is also
//! read with it. Unset, no Java tool is started.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

use super::run_write_cli;

/// `(pk, a, b, c)`.
type Row = (i64, i64, i64, i64);

struct Table {
    dir: TempDir,
    schema: PathBuf,
    /// Clustering directions of `a`, `b`, `c`.
    order: &'static str,
}

const ASC: &str = "a ASC, b ASC, c ASC";
const DESC: &str = "a DESC, b ASC, c DESC";

impl Table {
    fn new(order: &'static str) -> Self {
        let dir = TempDir::new().expect("tempdir");
        let schema = dir.path().join("schema.cql");
        std::fs::write(
            &schema,
            format!(
                "CREATE TABLE ro.t (pk int, a int, b int, c int, v text, s text static, \
                 PRIMARY KEY (pk, a, b, c)) WITH CLUSTERING ORDER BY ({order});"
            ),
        )
        .expect("schema");
        Self { dir, schema, order }
    }

    fn write_dir(&self) -> PathBuf {
        self.dir.path().join("w")
    }

    /// Run one `--writable` invocation; `Err` carries what it printed.
    fn cli(&self, extra: &[&str]) -> Result<(), String> {
        let write_dir = self.write_dir();
        let mut args = vec![
            "--writable",
            "--write-dir",
            write_dir.to_str().expect("utf-8"),
            "--schema",
            self.schema.to_str().expect("utf-8"),
        ];
        args.extend_from_slice(extra);
        let out = run_write_cli(&args);
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            ))
        }
    }

    fn execute(&self, statement: &str, flush: bool) {
        let mut args = vec!["--execute", statement];
        if flush {
            args.push("--flush");
        }
        self.cli(&args)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }

    /// The 27 rows of partition 1 and one row of partition 2, all at timestamp 100.
    fn seed(&self, flush: bool) {
        let mut batch = String::from("BEGIN BATCH USING TIMESTAMP 100 ");
        for (pk, a, b, c) in all_rows() {
            batch.push_str(&format!(
                "INSERT INTO ro.t (pk, a, b, c, v) VALUES ({pk}, {a}, {b}, {c}, 'x'); "
            ));
        }
        batch.push_str("INSERT INTO ro.t (pk, s) VALUES (1, 'S'); APPLY BATCH");
        self.execute(&batch, flush);
    }

    fn data_files(&self) -> Vec<PathBuf> {
        data_files(&self.write_dir().join("data"))
    }

    fn selected(&self, data_dir: &Path) -> BTreeSet<Row> {
        let out = run_write_cli(&[
            "--data-dir",
            data_dir.to_str().expect("utf-8"),
            "--schema",
            self.schema.to_str().expect("utf-8"),
            "--out",
            "json",
            "--execute",
            "SELECT * FROM ro.t",
        ]);
        assert!(
            out.status.success(),
            "SELECT: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).expect("JSON rows");
        rows.iter()
            // A static-only result row has no clustering values.
            .filter_map(|r| {
                Some((
                    r["pk"].as_i64()?,
                    r["a"].as_i64()?,
                    r["b"].as_i64()?,
                    r["c"].as_i64()?,
                ))
            })
            .collect()
    }

    /// One-shot compaction of everything flushed; returns a data directory holding the output.
    fn compacted(&self) -> PathBuf {
        let inputs = self.data_files()[0]
            .parent()
            .expect("table dir")
            .to_path_buf();
        let out = self.dir.path().join("compacted");
        let status = run_write_cli(&[
            "compact",
            inputs.to_str().expect("utf-8"),
            "--output",
            out.to_str().expect("utf-8"),
            "--schema",
            self.schema.to_str().expect("utf-8"),
        ]);
        assert!(
            status.status.success(),
            "compact: {}",
            String::from_utf8_lossy(&status.stderr)
        );
        out
    }
}

fn all_rows() -> BTreeSet<Row> {
    let mut out: BTreeSet<Row> = (1..=3)
        .flat_map(|a| (1..=3).flat_map(move |b| (1..=3).map(move |c| (1, a, b, c))))
        .collect();
    out.insert((2, 1, 1, 1));
    out
}

fn data_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(data_files(&path));
        } else if path.to_str().is_some_and(|p| p.ends_with("-Data.db")) {
            out.push(path);
        }
    }
    out.sort();
    out
}

/// `sstabledump`'s JSON for every SSTable under `dir`, or nothing without `CQLITE_SSTABLEDUMP`.
fn sstabledump(dir: &Path) -> Vec<String> {
    let Some(tool) = std::env::var_os("CQLITE_SSTABLEDUMP") else {
        return Vec::new();
    };
    data_files(dir)
        .iter()
        .map(|file| {
            let out = Command::new(&tool).arg(file).output().expect("sstabledump");
            let text = String::from_utf8_lossy(&out.stdout).into_owned();
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(
                out.status.success() && !err.contains("Exception") && !text.contains("Exception"),
                "sstabledump {}: {err}{text}",
                file.display()
            );
            // Drop the JVM warnings ahead of the document.
            let start = text.find('[').unwrap_or(0);
            text[start..]
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect()
        })
        .collect()
}

/// One `WHERE` clause after `pk = 1 AND` and the rows Cassandra deletes, as a predicate.
type Shape = (&'static str, fn(i64, i64, i64) -> bool);

const SHAPES: &[Shape] = &[
    ("a = 1", |a, _, _| a == 1),
    ("a = 2 AND b = 2", |a, b, _| a == 2 && b == 2),
    ("a = 2 AND b = 2 AND c = 2", |a, b, c| {
        (a, b, c) == (2, 2, 2)
    }),
    ("a > 1", |a, _, _| a > 1),
    ("a >= 2", |a, _, _| a >= 2),
    ("a < 2", |a, _, _| a < 2),
    ("a <= 2", |a, _, _| a <= 2),
    ("a > 1 AND a < 3", |a, _, _| a == 2),
    ("a = 1 AND b > 2", |a, b, _| a == 1 && b > 2),
    ("a = 2 AND b <= 2", |a, b, _| a == 2 && b <= 2),
    ("a = 1 AND b >= 2 AND b < 3", |a, b, _| a == 1 && b == 2),
    ("a = 2 AND b = 2 AND c < 3", |a, b, c| {
        a == 2 && b == 2 && c < 3
    }),
    ("a = 3 AND b = 1 AND c >= 2", |a, b, c| {
        a == 3 && b == 1 && c >= 2
    }),
    // An empty slice deletes nothing.
    ("a = 1 AND b > 2 AND b < 1", |_, _, _| false),
];

fn delete(clause: &str) -> String {
    format!("DELETE FROM ro.t USING TIMESTAMP 200 WHERE pk = 1 AND {clause}")
}

fn survivors(deleted: fn(i64, i64, i64) -> bool) -> BTreeSet<Row> {
    all_rows()
        .into_iter()
        .filter(|&(pk, a, b, c)| pk != 1 || !deleted(a, b, c))
        .collect()
}

/// The delete in its own SSTable, then compacted.
#[test]
fn a_delete_in_its_own_sstable_removes_exactly_the_matching_rows() {
    let mut failures = Vec::new();
    for order in [ASC, DESC] {
        for &(clause, deleted) in SHAPES {
            let t = Table::new(order);
            t.seed(true);
            t.execute(&delete(clause), true);
            sstabledump(&t.write_dir());
            let want = survivors(deleted);
            let got = t.selected(&t.write_dir().join("data"));
            if got != want {
                failures.push(format!("{} {clause}: {} rows", t.order, got.len()));
                continue;
            }
            if t.data_files().len() > 1 {
                let out = t.compacted();
                sstabledump(&out);
                let got = t.selected(&out);
                if got != want {
                    failures.push(format!(
                        "{} {clause} compacted: {} rows",
                        t.order,
                        got.len()
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The rows and the delete in one memtable, rebuilt from the WAL by a second process.
#[test]
fn a_delete_replayed_from_the_wal_shadows_rows_of_the_same_memtable() {
    let mut failures = Vec::new();
    for order in [ASC, DESC] {
        for &(clause, deleted) in SHAPES {
            let t = Table::new(order);
            t.seed(false);
            t.execute(&delete(clause), false);
            t.cli(&["--flush"])
                .unwrap_or_else(|e| panic!("{clause}: {e}"));
            sstabledump(&t.write_dir());
            let got = t.selected(&t.write_dir().join("data"));
            if got != survivors(deleted) {
                failures.push(format!("{} {clause}: {} rows", t.order, got.len()));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Overlapping ranges of one memtable must not produce nested markers, and a `BATCH` delete
/// carries the batch timestamp.
#[test]
fn overlapping_and_batched_deletes_stay_readable() {
    let t = Table::new(ASC);
    t.seed(true);
    t.execute(
        "BEGIN BATCH USING TIMESTAMP 200 \
         DELETE FROM ro.t WHERE pk = 1 AND a = 1; \
         DELETE FROM ro.t WHERE pk = 1 AND a = 1 AND b = 2; \
         DELETE FROM ro.t WHERE pk = 1 AND a >= 1 AND a < 2; \
         DELETE FROM ro.t WHERE pk = 1 AND a = 3 AND b > 1; \
         APPLY BATCH",
        false,
    );
    t.execute(&delete("a = 1 AND b > 2").replace("200", "300"), true);
    // Written after every delete: it survives.
    t.execute(
        "INSERT INTO ro.t (pk, a, b, c, v) VALUES (1, 1, 2, 2, 'new') USING TIMESTAMP 400",
        true,
    );
    let mut want = survivors(|a, b, _| a == 1 || (a == 3 && b > 1));
    want.insert((1, 1, 2, 2));
    sstabledump(&t.write_dir());
    assert_eq!(t.selected(&t.write_dir().join("data")), want);
    let out = t.compacted();
    sstabledump(&out);
    assert_eq!(t.selected(&out), want);
}

/// A prefix delete is the range tombstone Cassandra writes: inclusive on both sides of the prefix.
#[test]
fn a_prefix_delete_dumps_as_cassandras_range_tombstone() {
    let t = Table::new(ASC);
    t.execute(&delete("a = 1"), true);
    let Some(dump) = sstabledump(&t.write_dir()).into_iter().next() else {
        return;
    };
    for bound in ["\"start\"", "\"end\""] {
        let want = format!(
            "\"type\":\"range_tombstone_bound\",{bound}:{{\"type\":\"inclusive\",\"clustering\":[1,\"*\",\"*\"]"
        );
        assert!(dump.contains(&want), "{dump}");
    }
}

#[test]
fn shapes_cassandra_rejects_are_refused_and_write_nothing() {
    let mut failures = Vec::new();
    for statement in [
        "DELETE FROM ro.t WHERE pk = 1 AND b = 1",
        "DELETE FROM ro.t WHERE pk = 1 AND a = 1 AND c = 1",
        "DELETE FROM ro.t WHERE pk = 1 AND b > 1",
        "DELETE FROM ro.t WHERE pk = 1 AND a > 1 AND b = 1",
        "DELETE FROM ro.t WHERE pk = 1 AND a > 1 AND a > 2",
        "DELETE FROM ro.t WHERE pk = 1 AND a = 1 AND a = 2",
        "DELETE FROM ro.t WHERE pk = 1 AND a = 1 AND a > 2",
        "DELETE FROM ro.t WHERE pk = 1 AND v = 'x'",
        "DELETE FROM ro.t WHERE pk = 1 AND nope = 1",
        "DELETE v FROM ro.t WHERE pk = 1 AND a = 1",
        "DELETE v FROM ro.t WHERE pk = 1 AND a > 1",
        "DELETE s FROM ro.t WHERE pk = 1 AND a = 1",
        "DELETE s FROM ro.t WHERE pk = 1 AND a > 1",
        "UPDATE ro.t SET v = 'y' WHERE pk = 1 AND a = 1 AND b = 1 AND c = 1 AND v = 'x'",
        // Valid in Cassandra, not supported here.
        "DELETE FROM ro.t WHERE pk = 1 AND a IN (1, 2)",
        "DELETE FROM ro.t WHERE pk = 1 AND (a, b) > (1, 2)",
    ] {
        let t = Table::new(ASC);
        if t.cli(&["--execute", statement]).is_ok() {
            failures.push(statement);
            continue;
        }
        t.cli(&["--flush"]).expect("flush");
        assert_eq!(t.data_files(), Vec::<PathBuf>::new(), "{statement}");
    }
    assert!(failures.is_empty(), "accepted: {failures:#?}");
}

/// No clustering restriction: the whole partition, statics included.
#[test]
fn a_delete_by_partition_key_removes_the_partition() {
    let t = Table::new(ASC);
    t.seed(true);
    t.execute("DELETE FROM ro.t USING TIMESTAMP 200 WHERE pk = 1", true);
    sstabledump(&t.write_dir());
    assert_eq!(
        t.selected(&t.write_dir().join("data")),
        BTreeSet::from([(2, 1, 1, 1)])
    );
}

/// A main build wrote `tests/fixtures/null_range_bound` from `--mutation` with the bound
/// `a > null`, which no reader accepts. Neither compaction nor salvage writes it on.
#[test]
fn a_null_range_bound_in_the_input_is_not_written_on() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/null_range_bound");
    let dir = TempDir::new().expect("tempdir");
    let table = dir.path().join("ro/t");
    std::fs::create_dir_all(&table).expect("table dir");
    for entry in std::fs::read_dir(&fixture).expect("fixture") {
        let from = entry.expect("entry").path();
        let name = from.file_name().expect("name");
        if name != "schema.cql" {
            std::fs::copy(&from, table.join(name)).expect("copy");
        }
    }
    assert_eq!(data_files(&table).len(), 1, "fixture Data.db");
    let schema = fixture.join("schema.cql");
    let schema = schema.to_str().expect("utf-8");
    let table = table.to_str().expect("utf-8");
    let run = |args: &[&str]| {
        let out = run_write_cli(args);
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.success(), text)
    };

    let compacted = dir.path().join("compacted");
    let (ok, text) = run(&[
        "compact",
        table,
        "--output",
        compacted.to_str().expect("utf-8"),
        "--schema",
        schema,
    ]);
    assert!(!ok && text.contains("null clustering bound"), "{text}");

    let salvaged = dir.path().join("salvaged");
    let (_, text) = run(&[
        "--schema",
        schema,
        "salvage",
        table,
        "--out",
        salvaged.to_str().expect("utf-8"),
        "--out-format",
        "json",
    ]);
    assert!(text.contains("null clustering bound"), "{text}");
    assert_eq!(data_files(&salvaged), Vec::<PathBuf>::new(), "{text}");
}
