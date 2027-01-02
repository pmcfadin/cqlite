//! `cqlite compact` table selection on Cassandra 5.0.8-written inputs: marshal types, the type
//! changes Cassandra reads compatibly, and what a refusal says (issue #4753). Drives the compiled
//! binary; fixtures in `test-data/fixtures/issue_4753/` (see its REGEN-NOTES.md).

#![cfg(feature = "write-support")]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use tempfile::TempDir;

const VARINT: &str =
    "CREATE TABLE ro.t (pk varint, ck int, v varint, l list<varint>, PRIMARY KEY (pk, ck));";
const DATETYPE: &str = "CREATE TABLE ro.t (pk int, ck int, v timestamp, PRIMARY KEY (pk, ck));";

/// The `compat` fixture's table; `changes` replaces declared column types.
fn compat(table: &str, changes: &[(&str, &str)]) -> String {
    let columns = [
        ("pk", "ascii"),
        ("ck", "ascii"),
        ("a", "ascii"),
        ("b", "text"),
        ("u", "timeuuid"),
        ("ts", "timestamp"),
        ("n", "bigint"),
        ("l", "list<ascii>"),
        ("s", "set<ascii>"),
        ("m", "map<ascii, ascii>"),
        ("fl", "frozen<list<ascii>>"),
    ]
    .map(|(name, held)| {
        let declared = changes.iter().find(|c| c.0 == name).map_or(held, |c| c.1);
        format!("{name} {declared}")
    });
    format!(
        "CREATE TABLE ro.{table} ({}, PRIMARY KEY (pk, ck));",
        columns.join(", ")
    )
}

pub(super) fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test-data/fixtures/issue_4753")
        .join(name)
}

pub(super) fn inputs(name: &str) -> PathBuf {
    let dir = fixture("sstables").join(name);
    assert!(
        dir.join("nb-2-big-Data.db").is_file(),
        "committed fixture missing: {}",
        dir.display()
    );
    dir
}

/// A copy of the fixture's components in `<root>/<relative>`.
pub(super) fn copied(root: &Path, name: &str, relative: &str) -> PathBuf {
    let dir = root.join(relative);
    std::fs::create_dir_all(&dir).expect("mkdir");
    for entry in std::fs::read_dir(inputs(name)).expect("fixture dir") {
        let entry = entry.expect("entry");
        std::fs::copy(entry.path(), dir.join(entry.file_name())).expect("copy");
    }
    dir
}

fn cqlite(args: &[&std::ffi::OsStr]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_cqlite"))
        .args(args)
        .output()
        .expect("spawn cqlite")
}

pub(super) fn compact(input: &Path, out: &Path, schema_name: &str, schema: &str) -> Output {
    let schema_path = out.with_file_name(schema_name);
    std::fs::write(&schema_path, schema).expect("write schema");
    cqlite(&[
        "compact".as_ref(),
        input.as_ref(),
        "--output".as_ref(),
        out.as_ref(),
        "--schema".as_ref(),
        schema_path.as_ref(),
    ])
}

pub(super) fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn data_dbs(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read_dir").flatten() {
        let path = entry.path();
        if path.is_dir() {
            data_dbs(&path, found);
        } else if path.to_string_lossy().ends_with("-Data.db") {
            found.push(path);
        }
    }
}

/// The rows of the one SSTable under `dir`, read with `schema`.
pub(super) fn rows(dir: &Path, schema: &Path) -> serde_json::Value {
    let mut found = Vec::new();
    data_dbs(dir, &mut found);
    assert_eq!(found.len(), 1, "{found:?}");
    let o = cqlite(&[
        "--schema".as_ref(),
        schema.as_ref(),
        "read-sstable".as_ref(),
        found[0].as_ref(),
        "--format".as_ref(),
        "json".as_ref(),
    ]);
    assert!(o.status.success(), "{}", text(&o));
    let stdout = String::from_utf8_lossy(&o.stdout);
    let start = stdout.find(['[', '{']).expect("json output");
    let mut rows: serde_json::Value = serde_json::from_str(&stdout[start..]).expect("parse rows");
    // `table_id` comes from the directory the file sits in, not from its bytes.
    for row in rows.as_array_mut().expect("row array") {
        row.as_object_mut().expect("row").remove("table_id");
    }
    rows
}

/// Compaction succeeds, writes `ro/<table>`, and the output reads back as the input does under
/// the same schema.
#[track_caller]
pub(super) fn assert_compacts(
    tmp: &Path,
    input: &Path,
    table: &str,
    name: &str,
    schema: &str,
) -> String {
    let out = tmp.join(format!("out-{name}"));
    let o = compact(input, &out, name, schema);
    let message = text(&o);
    assert!(o.status.success(), "{name}: {message}");
    let written = out.join("ro").join(table);
    assert!(written.is_dir(), "{name}: expected ro/{table}: {message}");
    let single = out.with_file_name(format!("read-{name}"));
    let body = if name.ends_with(".json") {
        schema.to_string()
    } else {
        // `read-sstable` takes one table; `schema` may declare several.
        let start = schema
            .find(&format!("CREATE TABLE ro.{table} ("))
            .expect("table in schema");
        let end = start + schema[start..].find(';').expect("statement end");
        schema[start..=end].to_string()
    };
    std::fs::write(&single, body).expect("write read schema");
    assert_eq!(rows(input, &single), rows(&written, &single), "{name}");
    message
}

#[track_caller]
pub(super) fn assert_refused(tmp: &Path, input: &Path, name: &str, schema: &str, needles: &[&str]) {
    let out = tmp.join(format!("out-{name}"));
    let o = compact(input, &out, name, schema);
    let message = text(&o);
    assert!(!o.status.success(), "{name} must be refused: {message}");
    assert!(!out.exists(), "{name} must write nothing: {message}");
    for needle in needles {
        assert!(
            message.contains(needle),
            "{name} lacks {needle:?}: {message}"
        );
    }
}

#[test]
fn varint_columns_are_varint_and_not_int() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs("varint");
    assert_compacts(tmp.path(), &input, "t", "varint.cql", VARINT);
    let int = "CREATE TABLE ro.other (pk varint, ck int, v int, l list<varint>, \
               PRIMARY KEY (pk, ck));";
    let both = format!("{int}\n{VARINT}\n");
    assert_compacts(tmp.path(), &input, "t", "both.cql", &both);
    assert_refused(tmp.path(), &input, "int.cql", int, &["ro.other", "'v'"]);
}

#[test]
fn the_legacy_date_type_is_a_timestamp() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs("datetype");
    assert_compacts(tmp.path(), &input, "t", "datetype.cql", DATETYPE);
    let date = "CREATE TABLE ro.t (pk int, ck int, v date, PRIMARY KEY (pk, ck));";
    assert_refused(tmp.path(), &input, "date.cql", date, &["'v'"]);
}

#[test]
fn type_changes_cassandra_reads_compatibly_are_accepted() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs("compat");
    assert_compacts(tmp.path(), &input, "t", "exact.cql", &compat("t", &[]));
    let widened = compat(
        "t",
        &[
            ("pk", "text"),
            ("ck", "text"),
            ("a", "text"),
            ("u", "uuid"),
            ("l", "list<text>"),
            ("s", "set<text>"),
            ("m", "map<text, text>"),
            ("fl", "frozen<list<text>>"),
        ],
    );
    assert_compacts(tmp.path(), &input, "t", "widened.cql", &widened);
    // The same bytes under a type that renders them differently: only success is compared.
    for (column, declared) in [
        ("b", "blob"),
        ("a", "blob"),
        ("ts", "bigint"),
        ("n", "timestamp"),
    ] {
        let out = tmp.path().join(format!("out-{column}"));
        let o = compact(
            &input,
            &out,
            "bytes.cql",
            &compat("t", &[(column, declared)]),
        );
        assert!(o.status.success(), "{column} as {declared}: {}", text(&o));
    }
}

/// The header names no table: an input written before a column was widened looks exactly like a
/// table that still has the narrower type, so only the directory may decide.
#[test]
fn several_fitting_tables_are_refused_unless_the_directory_names_one() {
    let tmp = TempDir::new().expect("tmp");
    let exact = compat("t", &[]);
    let widened = compat("w", &[("a", "text")]);
    let other = compat("x", &[("u", "uuid")]);
    for (name, first, second, names) in [
        ("exact-first", &exact, &widened, ["ro.t", "ro.w"]),
        ("exact-last", &widened, &exact, ["ro.w", "ro.t"]),
        ("compatible", &widened, &other, ["ro.w", "ro.x"]),
        ("compatible-swapped", &other, &widened, ["ro.x", "ro.w"]),
    ] {
        let schema = format!("{first}\n{second}\n");
        let cql = format!("{name}.cql");
        let needles = [names[0], names[1], "more than one"];
        assert_refused(tmp.path(), &inputs("compat"), &cql, &schema, &needles);
    }
    let id = "0123456789abcdef0123456789abcdef";
    let input = copied(tmp.path(), "compat", &format!("ro/w-{id}"));
    for (name, schema) in [
        ("w-after.cql", format!("{exact}\n{widened}\n")),
        ("w-before.cql", format!("{widened}\n{exact}\n")),
    ] {
        assert_compacts(tmp.path(), &input, "w", name, &schema);
    }
}

#[test]
fn a_type_change_cassandra_cannot_read_is_refused() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs("compat");
    for (name, column, declared) in [
        // `text` is not valid `ascii`, and neither a `timeuuid` as `int` nor a list as `blob`
        // reads the header's cells.
        ("narrow.cql", "b", "ascii"),
        ("uuid.cql", "u", "int"),
        ("list-as-blob.cql", "l", "blob"),
    ] {
        let needle = format!("'{column}'");
        assert_refused(
            tmp.path(),
            &input,
            name,
            &compat("t", &[(column, declared)]),
            &[&needle],
        );
    }
    // `int` to `varint` is value compatible in Cassandra, but the 4-byte cells do not decode.
    let varint = "CREATE TABLE ro.t (pk int, ck int, v text, w varint, PRIMARY KEY (pk, ck));";
    assert_refused(
        tmp.path(),
        &inputs("drop"),
        "int-varint.cql",
        varint,
        &["'w'"],
    );
}

#[test]
fn a_dropped_column_refusal_points_to_a_json_schema() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs("drop");
    let cql = "CREATE TABLE ro.t (pk int, ck int, v text, PRIMARY KEY (pk, ck));";
    assert_refused(
        tmp.path(),
        &input,
        "drop.cql",
        cql,
        &["'w'", "dropped_columns", "JSON schema"],
    );
    let json = std::fs::read_to_string(fixture("drop.json")).expect("drop.json");
    let out = tmp.path().join("out-json");
    let o = compact(&input, &out, "drop.json", &json);
    assert!(o.status.success(), "{}", text(&o));
}

#[test]
fn a_json_schema_cannot_declare_a_descending_key_and_says_so() {
    let tmp = TempDir::new().expect("tmp");
    let json = r#"{"keyspace":"ro","table":"t","columns":{
        "pk":{"type":"int","kind":"PartitionKey"},
        "ck":{"type":"int","kind":"ClusteringColumn"},
        "v":{"type":"text","kind":"Regular"}}}"#;
    assert_refused(
        tmp.path(),
        &inputs("desc"),
        "desc.json",
        json,
        &["'ck'", "DESC", "JSON schema cannot", "CLUSTERING ORDER BY"],
    );
}

#[test]
fn a_udt_inside_a_tuple_is_refused_with_the_reason() {
    let tmp = TempDir::new().expect("tmp");
    let cql = "CREATE TYPE ro.addr (street text, n int);\n\
               CREATE TABLE ro.t (pk int, ck int, v frozen<tuple<int, addr>>, \
               PRIMARY KEY (pk, ck));";
    assert_refused(
        tmp.path(),
        &inputs("udt"),
        "udt.cql",
        cql,
        &["'v'", "cannot rewrite a UDT inside a tuple"],
    );
}

#[test]
fn one_table_declared_twice_is_one_candidate() {
    let tmp = TempDir::new().expect("tmp");
    let twice = format!("{VARINT}\n{VARINT}\n");
    assert_compacts(tmp.path(), &inputs("varint"), "t", "twice.cql", &twice);
}

#[test]
fn the_directory_name_tells_quoted_and_unquoted_tables_apart() {
    let tmp = TempDir::new().expect("tmp");
    let quoted = DATETYPE.replace("ro.t ", "ro.\"T\" ");
    let id = "0123456789abcdef0123456789abcdef";
    for (order, both) in [
        format!("{DATETYPE}\n{quoted}\n"),
        format!("{quoted}\n{DATETYPE}\n"),
    ]
    .iter()
    .enumerate()
    {
        for (relative, table) in [("a/ro/t", "t"), ("b/ro/T", "T")] {
            let relative = format!("{order}/{relative}-{id}");
            let input = copied(tmp.path(), "datetype", &relative);
            let out = tmp.path().join(format!("out-{order}-{table}"));
            let o = compact(&input, &out, "case.cql", both);
            assert!(o.status.success(), "{table}: {}", text(&o));
            assert!(out.join("ro").join(table).is_dir(), "{table}: {}", text(&o));
        }
    }
}

#[test]
fn a_table_of_another_case_is_not_the_directorys_table() {
    let tmp = TempDir::new().expect("tmp");
    let id = "0123456789abcdef0123456789abcdef";
    let input = copied(tmp.path(), "datetype", &format!("ro/t-{id}"));
    let quoted = DATETYPE.replace("ro.t ", "ro.\"T\" ");
    let unfit = DATETYPE.replace("v timestamp", "v date");
    for (name, schema) in [
        ("unfit-first.cql", format!("{unfit}\n{quoted}\n")),
        ("unfit-last.cql", format!("{quoted}\n{unfit}\n")),
    ] {
        let needles = ["names table 't'", "ro.T"];
        assert_refused(tmp.path(), &input, name, &schema, &needles);
    }
    // Unquoted, Cassandra folds the name to lowercase, so `ro.T` is the directory's `t`.
    let out = tmp.path().join("out-unquoted");
    let unquoted = DATETYPE.replace("ro.t ", "ro.T ");
    let o = compact(&input, &out, "unquoted.cql", &unquoted);
    assert!(o.status.success(), "{}", text(&o));
    assert!(out.join("ro/t").is_dir(), "{}", text(&o));
}

#[test]
fn an_unparsable_table_is_named_in_the_refusal() {
    let tmp = TempDir::new().expect("tmp");
    let schema = format!("CREATE TABLE ro.broken (pk int PRIMARY KEY, v int,, );\n{VARINT}\n");
    assert_refused(
        tmp.path(),
        &inputs("varint"),
        "broken.cql",
        &schema,
        &["ro.broken", "did not parse"],
    );
}

#[test]
fn a_directory_of_another_keyspace_warns() {
    let tmp = TempDir::new().expect("tmp");
    let id = "0123456789abcdef0123456789abcdef";
    let input = copied(tmp.path(), "datetype", &format!("elsewhere/t-{id}"));
    let message = assert_compacts(tmp.path(), &input, "t", "ks.cql", DATETYPE);
    assert!(
        message.contains("Warning") && message.contains("'elsewhere'") && message.contains("'ro'"),
        "{message}"
    );
}

#[test]
fn rebuilding_statistics_without_one_to_compare_warns() {
    let tmp = TempDir::new().expect("tmp");
    let id = "0123456789abcdef0123456789abcdef";
    let input = copied(tmp.path(), "datetype", &format!("ro/t-{id}"));
    std::fs::remove_file(input.join("nb-2-big-Statistics.db")).expect("remove");
    std::fs::remove_file(input.join("nb-2-big-TOC.txt")).expect("remove");
    let schema = tmp.path().join("schema.cql");
    std::fs::write(&schema, DATETYPE).expect("write schema");
    let out = tmp.path().join("out");
    let o = cqlite(&[
        "--schema".as_ref(),
        schema.as_ref(),
        "rebuild".as_ref(),
        input.as_ref(),
        "--out".as_ref(),
        out.as_ref(),
        "--components".as_ref(),
        "statistics".as_ref(),
    ]);
    let message = text(&o);
    assert!(o.status.success(), "{message}");
    assert!(message.contains("cannot be detected"), "{message}");
}
