//! `cqlite compact` picks the schema of the table the inputs belong to, or refuses (issue #4753).
//! It never takes a table by its position in the `--schema` file, and a column the inputs hold
//! never vanishes. Drives the compiled binary.

#![cfg(feature = "write-support")]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use cqlite_core::schema::{ClusteringColumn, ClusteringOrder, Column, KeyColumn, TableSchema};
use cqlite_core::storage::write_engine::{
    CellOperation, ClusteringKey, Mutation, PartitionKey, PartitionTombstone, TableId, WriteEngine,
    WriteEngineConfig,
};
use cqlite_core::types::Value;
use tempfile::TempDir;

const HEX: &str = "0123456789abcdef0123456789abcdef";
const T: &str = "CREATE TABLE ro.t (pk int, ck int, v text, PRIMARY KEY (pk, ck));";
const OTHER: &str = "CREATE TABLE ro.other (pk int, ck int, x text, PRIMARY KEY (pk, ck));";
const TWIN: &str = "CREATE TABLE ro.twin (pk int, ck int, v text, PRIMARY KEY (pk, ck));";

fn column(name: &str, data_type: &str) -> Column {
    Column {
        name: name.to_string(),
        data_type: data_type.to_string(),
        nullable: true,
        default: None,
        is_static: false,
    }
}

/// `ro.t (pk int, ck int, v text)`.
fn writer_schema() -> TableSchema {
    TableSchema {
        keyspace: "ro".to_string(),
        table: "t".to_string(),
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
        columns: vec![
            column("pk", "int"),
            column("ck", "int"),
            column("v", "text"),
        ],
        comments: HashMap::new(),
        dropped_columns: HashMap::new(),
    }
}

/// Two generations of `ro.t`, one row each, flat in `<root>/<relative>`.
fn inputs(root: &Path, relative: &str) -> PathBuf {
    inputs_with(root, relative, &writer_schema(), |generation| {
        Value::text(format!("value-{generation}"))
    })
}

/// [`inputs`] written with another type of `v`.
fn inputs_with(
    root: &Path,
    relative: &str,
    schema: &TableSchema,
    value: impl Fn(i32) -> Value,
) -> PathBuf {
    inputs_writing(root, relative, schema, "v", value)
}

/// [`inputs_with`] whose one written column is `name`.
fn inputs_writing(
    root: &Path,
    relative: &str,
    schema: &TableSchema,
    name: &str,
    value: impl Fn(i32) -> Value,
) -> PathBuf {
    let dir = root.join(relative);
    std::fs::create_dir_all(&dir).expect("mkdir inputs");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    for generation in 1..=2 {
        let data = root.join(format!("flush{generation}"));
        let wal = root.join(format!("wal{generation}"));
        let config = WriteEngineConfig::new(data.clone(), wal, schema.clone());
        let mut engine = WriteEngine::new(config).expect("engine");
        engine
            .write(Mutation::new(
                TableId::new("ro", "t"),
                PartitionKey::single("pk", Value::Integer(generation)),
                Some(ClusteringKey::single("ck", Value::Integer(1))),
                vec![CellOperation::Write {
                    column: name.to_string(),
                    value: value(generation),
                }],
                i64::from(generation),
                None,
            ))
            .expect("write");
        rt.block_on(engine.flush()).expect("flush").expect("info");
        rt.block_on(engine.close()).expect("close");
        for entry in std::fs::read_dir(data.join("ro").join("t"))
            .expect("flushed dir")
            .flatten()
        {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(rest) = name.strip_prefix("nb-1-big-") {
                std::fs::rename(
                    entry.path(),
                    dir.join(format!("nb-{generation}-big-{rest}")),
                )
                .expect("move component");
            }
        }
    }
    dir
}

fn compact(input: &Path, out: &Path, schema_name: &str, schema: &str) -> Output {
    let schema_path = out.with_file_name(schema_name);
    std::fs::write(&schema_path, schema).expect("write schema");
    Command::new(env!("CARGO_BIN_EXE_cqlite"))
        .arg("compact")
        .arg(input)
        .arg("--output")
        .arg(out)
        .arg("--schema")
        .arg(&schema_path)
        .args(["--generation", "1"])
        .output()
        .expect("spawn cqlite")
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn data_db(out: &Path, keyspace: &str, table: &str) -> Vec<u8> {
    let path = out.join(keyspace).join(table).join("nb-1-big-Data.db");
    std::fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// The bytes a single-table schema file produces: the reference every multi-table run must match.
fn reference(tmp: &Path, input: &Path) -> Vec<u8> {
    let out = tmp.join("reference");
    let o = compact(input, &out, "reference.cql", T);
    assert!(o.status.success(), "{}", text(&o));
    let bytes = data_db(&out, "ro", "t");
    assert!(
        bytes.windows(7).any(|w| w == b"value-1") && bytes.windows(7).any(|w| w == b"value-2"),
        "the reference output must hold both values"
    );
    bytes
}

#[track_caller]
fn assert_selects_t(tmp: &Path, input: &Path, name: &str, schema: &str, expected: &[u8]) {
    let out = tmp.join(format!("out-{name}"));
    let o = compact(input, &out, name, schema);
    assert!(o.status.success(), "{name}: {}", text(&o));
    assert_eq!(data_db(&out, "ro", "t"), expected, "{name}");
}

#[track_caller]
fn assert_refused(tmp: &Path, input: &Path, name: &str, schema: &str, needles: &[&str]) {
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
fn the_right_table_is_used_wherever_it_sits_in_the_file() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs(tmp.path(), "data/ro/t");
    let expected = reference(tmp.path(), &input);
    for (name, schema) in [
        ("second.cql", format!("{OTHER}\n{T}\n")),
        ("first.cql", format!("{T}\n{OTHER}\n")),
        (
            "unqualified.cql",
            "CREATE KEYSPACE ro WITH replication = {'class':'SimpleStrategy'};\n\
             CREATE TABLE other (pk int, ck int, x text, PRIMARY KEY (pk, ck));\n\
             CREATE TABLE t (pk int, ck int, v text, PRIMARY KEY (pk, ck));\n"
                .to_string(),
        ),
        (
            "use.cql",
            "USE ro;\n\
             CREATE TABLE other (pk int, ck int, x text, PRIMARY KEY (pk, ck));\n\
             CREATE TABLE t (pk int, ck int, v text, PRIMARY KEY (pk, ck));\n"
                .to_string(),
        ),
        // A column added after the inputs were written is ordinary schema evolution.
        (
            "added.cql",
            "CREATE TABLE ro.t (pk int, ck int, v text, added int, PRIMARY KEY (pk, ck));"
                .to_string(),
        ),
    ] {
        if name == "added.cql" {
            let out = tmp.path().join("out-added");
            let o = compact(&input, &out, name, &schema);
            assert!(o.status.success(), "{}", text(&o));
        } else {
            assert_selects_t(tmp.path(), &input, name, &schema, &expected);
        }
    }
}

#[test]
fn a_file_without_a_matching_table_is_refused() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs(tmp.path(), "data/ro/t");
    assert_refused(tmp.path(), &input, "wrong.cql", OTHER, &["ro.other", "'v'"]);
    let unqualified = "CREATE TABLE other (pk int, ck int, x text, PRIMARY KEY (pk, ck));";
    assert_refused(
        tmp.path(),
        &input,
        "unq.cql",
        unqualified,
        &["other", "'v'"],
    );
    let json = r#"{"keyspace":"ro","table":"other","columns":{
        "pk":{"type":"int","kind":"PartitionKey"},
        "ck":{"type":"int","kind":"ClusteringColumn"},
        "x":{"type":"text","kind":"Regular"}}}"#;
    assert_refused(tmp.path(), &input, "wrong.json", json, &["ro.other", "'v'"]);
}

#[test]
fn a_matching_json_schema_file_is_accepted() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs(tmp.path(), "data/ro/t");
    let expected = reference(tmp.path(), &input);
    let json = r#"{"keyspace":"ro","table":"t","columns":{
        "pk":{"type":"int","kind":"PartitionKey"},
        "ck":{"type":"int","kind":"ClusteringColumn"},
        "v":{"type":"text","kind":"Regular"}}}"#;
    assert_selects_t(tmp.path(), &input, "right.json", json, &expected);
}

#[test]
fn types_that_contradict_the_serialization_header_are_refused() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs(tmp.path(), "data/ro/t");
    for (name, schema, needle) in [
        (
            "column.cql",
            "CREATE TABLE ro.t (pk int, ck int, v int, PRIMARY KEY (pk, ck));",
            "'v'",
        ),
        (
            "partition.cql",
            "CREATE TABLE ro.t (pk text, ck int, v text, PRIMARY KEY (pk, ck));",
            "partition key",
        ),
        (
            "clustering.cql",
            "CREATE TABLE ro.t (pk int, ck bigint, v text, PRIMARY KEY (pk, ck));",
            "clustering",
        ),
        (
            "order.cql",
            "CREATE TABLE ro.t (pk int, ck int, v text, PRIMARY KEY (pk, ck)) \
             WITH CLUSTERING ORDER BY (ck DESC);",
            "clustering",
        ),
        (
            "static.cql",
            "CREATE TABLE ro.t (pk int, ck int, v text static, PRIMARY KEY (pk, ck));",
            "'v'",
        ),
        (
            "counts.cql",
            "CREATE TABLE ro.t (pk int, v text, ck int, PRIMARY KEY (pk));",
            "clustering",
        ),
    ] {
        assert_refused(tmp.path(), &input, name, schema, &[needle]);
    }
}

#[test]
fn several_fitting_tables_need_a_directory_that_names_one() {
    let tmp = TempDir::new().expect("tmp");
    let plain = inputs(tmp.path(), "plain");
    let both = format!("{TWIN}\n{T}\n");
    assert_refused(tmp.path(), &plain, "both.cql", &both, &["ro.twin", "ro.t"]);

    let cassandra = tmp.path().join(format!("data/ro/t-{HEX}"));
    std::fs::create_dir_all(cassandra.parent().expect("parent")).expect("mkdir");
    std::fs::rename(&plain, &cassandra).expect("rename");
    let expected = reference(tmp.path(), &cassandra);
    assert_selects_t(tmp.path(), &cassandra, "named.cql", &both, &expected);
    // The same identity from a snapshot of that table.
    let snapshot = cassandra.join("snapshots").join("s1");
    std::fs::create_dir_all(&snapshot).expect("mkdir snapshot");
    for entry in std::fs::read_dir(&cassandra).expect("read").flatten() {
        if entry.path().is_file() {
            std::fs::copy(entry.path(), snapshot.join(entry.file_name())).expect("copy");
        }
    }
    assert_selects_t(tmp.path(), &snapshot, "snapshot.cql", &both, &expected);

    // Two keyspaces declare `t`; the keyspace directory picks one.
    let keyspaces = "CREATE TABLE zz.t (pk int, ck int, v text, PRIMARY KEY (pk, ck));\n\
                     CREATE TABLE ro.t (pk int, ck int, v text, PRIMARY KEY (pk, ck));\n";
    assert_selects_t(tmp.path(), &cassandra, "ks.cql", keyspaces, &expected);
}

#[test]
fn a_directory_name_that_contradicts_the_fitting_table_is_refused() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs(tmp.path(), &format!("data/ro/elsewhere-{HEX}"));
    assert_refused(tmp.path(), &input, "t.cql", T, &["elsewhere", "ro.t"]);
}

/// The committed `deltas.cql` declares nine tables, `partial_updates` last but one; three of them
/// share its columns or not. The fixture's own directory names the table.
#[test]
fn committed_deltas_schema_writes_partial_updates_under_its_own_name() {
    let table = "partial_updates";
    let root = crate::datasets_root::sstables_root_for_table("test_deltas", table)
        .expect("test_deltas/partial_updates fixture (fetch-datasets.sh)");
    let input = std::fs::read_dir(root.join("test_deltas"))
        .expect("keyspace dir")
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("partial_updates-"))
                && p.join("nb-1-big-Data.db").is_file()
        })
        .expect("partial_updates generation with Data.db");
    let schema = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../test-data/schemas/deltas.cql"),
    )
    .expect("deltas.cql");

    let tmp = TempDir::new().expect("tmp");
    let out = tmp.path().join("out");
    let o = compact(&input, &out, "deltas.cql", &schema);
    assert!(o.status.success(), "{}", text(&o));
    assert!(!data_db(&out, "test_deltas", table).is_empty());

    // A plain copy of the same files has no identity, and `cell_tombstones` has the same columns.
    let plain = tmp.path().join("copy");
    std::fs::create_dir_all(&plain).expect("mkdir");
    for entry in std::fs::read_dir(&input).expect("read").flatten() {
        std::fs::copy(entry.path(), plain.join(entry.file_name())).expect("copy");
    }
    assert_refused(
        tmp.path(),
        &plain,
        "plain.cql",
        &schema,
        &["test_deltas.cell_tombstones", "test_deltas.partial_updates"],
    );
}

/// Cassandra-written inputs with a composite partition key and with a DESC clustering column,
/// each out of a multi-table schema file where it is not the first table.
#[test]
fn committed_multi_table_schemas_accept_cassandra_written_inputs() {
    for (keyspace, table, schema) in [
        ("test_basic", "multi_partition_table", "basic-types.cql"),
        ("test_timeseries", "app_metrics", "time-series.cql"),
    ] {
        let root = crate::datasets_root::sstables_root_for_table(keyspace, table)
            .unwrap_or_else(|| panic!("{keyspace}.{table} fixture (fetch-datasets.sh)"));
        let input = std::fs::read_dir(root.join(keyspace))
            .expect("keyspace dir")
            .flatten()
            .map(|e| e.path())
            .find(|p| {
                p.file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with(&format!("{table}-")))
                    && p.join("nb-1-big-Data.db").is_file()
            })
            .expect("generation with Data.db");
        let content = std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../test-data/schemas")
                .join(schema),
        )
        .expect("schema file");
        let tmp = TempDir::new().expect("tmp");
        let out = tmp.path().join("out");
        let o = compact(&input, &out, schema, &content);
        assert!(o.status.success(), "{table}: {}", text(&o));
        assert!(!data_db(&out, keyspace, table).is_empty());
    }
}

/// The same silent drop in the other verbs that write: `salvage` published fewer cells and
/// reported no losses, `rebuild --components statistics` wrote a header Cassandra rejects.
#[test]
fn salvage_and_rebuild_refuse_a_schema_that_lacks_an_input_column() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs(tmp.path(), &format!("data/ro/t-{HEX}"));
    let schema = tmp.path().join("missing.cql");
    std::fs::write(
        &schema,
        "CREATE TABLE ro.t (pk int, ck int, other text, PRIMARY KEY (pk, ck));",
    )
    .expect("write schema");
    for (verb, extra) in [
        ("salvage", &[][..]),
        ("rebuild", &["--components", "statistics"][..]),
    ] {
        let out = tmp.path().join(format!("out-{verb}"));
        let o = Command::new(env!("CARGO_BIN_EXE_cqlite"))
            .arg("--schema")
            .arg(&schema)
            .arg(verb)
            .arg(&input)
            .arg("--out")
            .arg(&out)
            .args(extra)
            .output()
            .expect("spawn cqlite");
        let message = text(&o);
        assert!(!o.status.success(), "{verb}: {message}");
        assert!(message.contains("'v' (regular)"), "{verb}: {message}");
        // Nothing is damaged, so nothing sends the user to `verify`.
        assert!(!message.contains("verify --mode"), "{verb}: {message}");
        assert!(message.contains("dropped_columns"), "{verb}: {message}");
        let written = walk(&out)
            .into_iter()
            .filter(|p| p.to_string_lossy().ends_with(".db"))
            .count();
        assert_eq!(written, 0, "{verb} must write no component: {message}");
    }
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .flat_map(|e| {
            let p = e.path();
            if p.is_dir() {
                walk(&p)
            } else {
                vec![p]
            }
        })
        .collect()
}

/// A `BytesType` column stands for a UDT the writer had no definition of (#929), so only a type
/// the schema file declares with `CREATE TYPE` may stand on it: a typo is not one.
#[test]
fn an_undeclared_type_name_does_not_fit_a_blob_column() {
    let tmp = TempDir::new().expect("tmp");
    let mut schema = writer_schema();
    schema.columns[2] = column("v", "blob");
    let input = inputs_with(tmp.path(), "data/ro/t", &schema, |_| {
        Value::Blob(vec![0, 0, 0, 4, 0, 0, 0, 7].into())
    });
    let typo = "CREATE TABLE ro.t (pk int, ck int, v texxt, PRIMARY KEY (pk, ck));";
    assert_refused(tmp.path(), &input, "typo.cql", typo, &["'v'", "texxt"]);
    let declared = "CREATE TYPE ro.addr (n int);\n\
                    CREATE TABLE ro.t (pk int, ck int, v frozen<addr>, PRIMARY KEY (pk, ck));";
    let out = tmp.path().join("out-declared");
    let o = compact(&input, &out, "declared.cql", declared);
    assert!(o.status.success(), "{}", text(&o));
}

#[test]
fn a_refusal_names_the_column_spelling_and_the_unparsed_table() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs(tmp.path(), "data/ro/t");
    let upper = "CREATE TABLE ro.t (pk int, ck int, \"V\" text, PRIMARY KEY (pk, ck));";
    let needles = ["'v'", "spells it 'V'"];
    assert_refused(tmp.path(), &input, "upper.cql", upper, &needles);
    let fixed = "CREATE TABLE ro.t (pk int, ck int, v text static, PRIMARY KEY (pk, ck));";
    let needles = ["'v' is regular in the input, static in the schema"];
    assert_refused(tmp.path(), &input, "staticness.cql", fixed, &needles);
    let broken = "CREATE TABLE ro.broken (pk int PRIMARY KEY, v map<);";
    let needles = ["did not parse", "ro.broken"];
    assert_refused(tmp.path(), &input, "broken.cql", broken, &needles);
}

/// `--major` drops a fully expired input whole, so the columns only it holds cannot be lost.
#[test]
fn a_fully_expired_inputs_columns_do_not_veto_a_major_compaction() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs(tmp.path(), "data/ro/t");
    let mut wider = writer_schema();
    wider.columns.push(column("gone", "text"));
    let data = tmp.path().join("expired");
    let config = WriteEngineConfig::new(data.clone(), tmp.path().join("wal3"), wider);
    let mut engine = WriteEngine::new(config).expect("engine");
    let key = PartitionKey::single("pk", Value::Integer(9));
    // Older than every live write, or dropping it could bring shadowed data back.
    let mut deletion = Mutation::new(TableId::new("ro", "t"), key, None, vec![], 0, None);
    deletion.partition_tombstone = Some(PartitionTombstone {
        deletion_time: 0,
        local_deletion_time: 1,
    });
    engine.write(deletion).expect("write");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(engine.flush()).expect("flush").expect("info");
    rt.block_on(engine.close()).expect("close");
    for entry in std::fs::read_dir(data.join("ro").join("t"))
        .expect("flushed dir")
        .flatten()
    {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(rest) = name.strip_prefix("nb-1-big-") {
            std::fs::rename(entry.path(), input.join(format!("nb-3-big-{rest}")))
                .expect("move component");
        }
    }

    // Without `--major` nothing is dropped, so the column still counts.
    assert_refused(tmp.path(), &input, "minor.cql", T, &["'gone'"]);
    let out = tmp.path().join("out-major");
    let schema_path = tmp.path().join("major.cql");
    std::fs::write(&schema_path, T).expect("write schema");
    let o = Command::new(env!("CARGO_BIN_EXE_cqlite"))
        .arg("compact")
        .arg(&input)
        .arg("--output")
        .arg(&out)
        .arg("--schema")
        .arg(&schema_path)
        .args(["--generation", "1", "--major", "--gc-before", "2000000000"])
        .output()
        .expect("spawn cqlite");
    assert!(o.status.success(), "{}", text(&o));
}

/// One generation of `dir` holding only a partition deletion long past `--gc-before`.
fn expired_input(root: &Path, dir: &Path, schema: TableSchema, generation: i32) {
    let data = root.join(format!("expired{generation}"));
    let wal = root.join(format!("expired-wal{generation}"));
    let config = WriteEngineConfig::new(data.clone(), wal, schema);
    let mut engine = WriteEngine::new(config).expect("engine");
    let key = PartitionKey::single("pk", Value::Integer(generation));
    let mut deletion = Mutation::new(TableId::new("ro", "t"), key, None, vec![], 0, None);
    deletion.partition_tombstone = Some(PartitionTombstone {
        deletion_time: 0,
        local_deletion_time: 1,
    });
    engine.write(deletion).expect("write");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(engine.flush()).expect("flush").expect("info");
    rt.block_on(engine.close()).expect("close");
    for entry in std::fs::read_dir(data.join("ro").join("t"))
        .expect("flushed dir")
        .flatten()
    {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(rest) = name.strip_prefix("nb-1-big-") {
            std::fs::rename(
                entry.path(),
                dir.join(format!("nb-{generation}-big-{rest}")),
            )
            .expect("move component");
        }
    }
}

/// When every input expired, core still merges the newest, so only its columns must fit.
#[test]
fn only_the_newest_of_all_expired_inputs_must_fit_a_major_compaction() {
    let tmp = TempDir::new().expect("tmp");
    let mut wider = writer_schema();
    wider.columns.push(column("gone", "text"));
    for (name, older, newer, succeeds) in [
        ("older", wider.clone(), writer_schema(), true),
        ("newer", writer_schema(), wider.clone(), false),
    ] {
        let root = tmp.path().join(name);
        let input = root.join("data/ro/t");
        std::fs::create_dir_all(&input).expect("mkdir inputs");
        expired_input(&root, &input, older, 1);
        expired_input(&root, &input, newer, 2);
        let out = root.join("out");
        let schema_path = root.join("t.cql");
        std::fs::write(&schema_path, T).expect("write schema");
        let o = Command::new(env!("CARGO_BIN_EXE_cqlite"))
            .arg("compact")
            .arg(&input)
            .arg("--output")
            .arg(&out)
            .arg("--schema")
            .arg(&schema_path)
            .args(["--generation", "3", "--major", "--gc-before", "2000000000"])
            .output()
            .expect("spawn cqlite");
        assert_eq!(o.status.success(), succeeds, "{name}: {}", text(&o));
        if !succeeds {
            assert!(text(&o).contains("'gone'"), "{}", text(&o));
        }
    }
}

/// Cassandra stores an unquoted `userId` as `userid`; a quoted name keeps its case.
#[test]
fn unquoted_names_fold_and_quoted_names_keep_their_case() {
    let tmp = TempDir::new().expect("tmp");
    for (name, stored, declared) in [
        ("folded", "userid", "userId"),
        ("quoted", "userId", "\"userId\""),
    ] {
        let root = tmp.path().join(name);
        let mut written = writer_schema();
        written.columns[2] = column(stored, "text");
        let input = inputs_writing(&root, "data/ro/t", &written, stored, |generation| {
            Value::text(format!("value-{generation}"))
        });
        let schema = format!(
            "CREATE TABLE RO.T (Pk int, CK int, {declared} text, PRIMARY KEY (pK, ck)) \
             WITH CLUSTERING ORDER BY (Ck ASC);"
        );
        let out = root.join("out");
        let o = compact(&input, &out, "t.cql", &schema);
        assert!(o.status.success(), "{name}: {}", text(&o));
        // Published under Cassandra's names, and the column's values are there.
        let data = out.join("ro/t/nb-1-big-Data.db");
        let bytes = std::fs::read(&data).expect("output under ro/t");
        for value in ["value-1", "value-2"] {
            assert!(
                bytes.windows(value.len()).any(|w| w == value.as_bytes()),
                "{name}: {value} is gone"
            );
        }
    }
}
