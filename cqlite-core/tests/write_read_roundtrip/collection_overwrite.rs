//! Assigning a whole non-frozen collection deletes what was there (#4739), and
//! later element writes in the same memtable keep it (#4741).
//!
//! Every expectation is Cassandra's, not CQLite's output, at `cassandra-5.0.8`:
//!
//! * `cql3/{Lists,Sets,Maps}.java` `Setter.execute` and `cql3/UserTypes.java`
//!   `Setter.execute`: a multi-cell column is deleted
//!   (`setComplexDeletionTimeForOverwrite`) and then the new cells are added,
//!   for an empty collection and for `null` too.
//! * `cql3/UpdateParameters.java` `setComplexDeletionTimeForOverwrite`:
//!   `markedForDeleteAt` is the write timestamp MINUS ONE.
//! * `cql3/Sets.java` `Adder` (and `Lists.java` `Appender`, `Maps.java`
//!   `Putter`): an append adds cells and no deletion.
//! * A complex deletion removes the cells with `timestamp <= markedForDeleteAt`.
//!
//! A non-frozen UDT follows the same rule; CQL text has no UDT literal here, so
//! it is written through `Mutation`.
//!
//! The marker's timestamp is observed through `SELECT`: after an overwrite at
//! `T`, an element written at `T - 1` is gone and one written at `T` survives.

use cqlite_core::platform::Platform;
use cqlite_core::schema::{Column, KeyColumn, TableSchema};
use cqlite_core::storage::sstable::SSTableManager;
use cqlite_core::storage::write_engine::merge::{
    compact_sstables_with_registry, CellData, MergeEntry, MergeStep, RowData,
};
use cqlite_core::storage::write_engine::{
    CellOperation, KWayMerger, Mutation, PartitionKey, TableId, WriteEngine, WriteEngineConfig,
};
use cqlite_core::types::Value;
use cqlite_core::{Config, ScanRow};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const KS: &str = "ro";
const T: i64 = 1_700_000_000_000_200;

pub(super) fn column(name: &str, data_type: &str, is_static: bool) -> Column {
    Column {
        name: name.to_string(),
        data_type: data_type.to_string(),
        nullable: name != "pk" && name != "ck",
        default: None,
        is_static,
    }
}

pub(super) fn schema(table: &str, columns: Vec<Column>, clustered: bool) -> TableSchema {
    let mut all = vec![column("pk", "int", false)];
    if clustered {
        all.push(column("ck", "int", false));
    }
    all.extend(columns);
    TableSchema {
        keyspace: KS.to_string(),
        table: table.to_string(),
        partition_keys: vec![KeyColumn {
            name: "pk".to_string(),
            data_type: "int".to_string(),
            position: 0,
        }],
        clustering_keys: clustered
            .then(|| cqlite_core::schema::ClusteringColumn {
                name: "ck".to_string(),
                data_type: "int".to_string(),
                position: 0,
                order: cqlite_core::schema::ClusteringOrder::Asc,
            })
            .into_iter()
            .collect(),
        columns: all,
        comments: HashMap::new(),
        dropped_columns: HashMap::new(),
    }
}

pub(super) fn coll_schema() -> TableSchema {
    schema(
        "coll",
        vec![
            column("s", "set<text>", false),
            column("l", "list<int>", false),
            column("m", "map<text, int>", false),
            column("fs", "frozen<set<text>>", false),
            column("v", "text", false),
        ],
        false,
    )
}

pub(super) fn static_schema() -> TableSchema {
    schema(
        "stat",
        vec![
            column("s", "set<text>", true),
            column("l", "list<int>", true),
            column("m", "map<text, int>", true),
            column("v", "text", false),
        ],
        true,
    )
}

pub(super) struct Table {
    pub(super) dir: TempDir,
    pub(super) schema: TableSchema,
    pub(super) engine: Option<WriteEngine>,
}

impl Table {
    pub(super) fn new(schema: TableSchema) -> Self {
        let dir = TempDir::new().expect("tempdir");
        let engine = Some(open_engine(dir.path(), &schema));
        Self {
            dir,
            schema,
            engine,
        }
    }

    pub(super) fn engine(&mut self) -> &mut WriteEngine {
        self.engine.as_mut().expect("engine open")
    }

    pub(super) fn run(&mut self, statement: &str) {
        self.engine()
            .execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }

    pub(super) async fn flush(&mut self) {
        self.engine().flush().await.expect("flush");
    }

    /// Drop the engine without flushing and reopen it, so the memtable is
    /// rebuilt from the WAL.
    pub(super) fn reopen(&mut self) {
        self.engine = None;
        self.engine = Some(open_engine(self.dir.path(), &self.schema));
    }

    pub(super) fn data_files(&self) -> Vec<PathBuf> {
        data_files_under(
            &self
                .dir
                .path()
                .join("data")
                .join(KS)
                .join(&self.schema.table),
        )
    }

    pub(super) async fn select(&self, data_dir: &Path, column: &str) -> Vec<Value> {
        let config = Config::default();
        let platform = Arc::new(Platform::new(&config).await.expect("platform"));
        let manager = SSTableManager::new(data_dir, &config, platform, None)
            .await
            .expect("sstable manager");
        let table_id =
            cqlite_core::types::TableId::from(format!("{KS}.{}", self.schema.table).as_str());
        let mut values: Vec<Value> = manager
            .scan(&table_id, None, None, None, Some(&self.schema))
            .await
            .expect("scan")
            .into_iter()
            .map(|(_key, row)| match row {
                ScanRow::Row(cells) => cells
                    .iter()
                    .find(|(name, _)| name.as_ref() == column)
                    .map_or(Value::Null, |(_, value)| value.clone()),
                other => panic!("not a live row: {other:?}"),
            })
            .collect();
        // Across generations the scan returns the static block of a clustered
        // partition as a second row (with a scalar static column too), so a
        // static column is read from whichever row carries it.
        if !self.schema.clustering_keys.is_empty() && values.len() == 2 {
            values.sort_by_key(|v| matches!(v, Value::Null));
            if values[1] == Value::Null || values[1] == values[0] {
                values.truncate(1);
            }
        }
        values
    }

    /// The one row's `column`, read before compaction and again after every
    /// SSTable of the table is compacted into one; both must be equal.
    pub(super) async fn read(&self, column: &str) -> Value {
        let before = self.select(&self.dir.path().join("data"), column).await;
        assert_eq!(before.len(), 1, "one row before compaction: {before:?}");

        let out = TempDir::new().expect("tempdir");
        compact_sstables_with_registry(
            self.data_files(),
            out.path(),
            &self.schema,
            100,
            None,
            None,
            false,
            None,
        )
        .await
        .expect("compact");
        let after = self.select(out.path(), column).await;
        assert_eq!(after, before, "compaction must not change {column}");
        before.into_iter().next().expect("one row")
    }
}

pub(super) fn data_files_under(table_dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(table_dir)
        .expect("table dir")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with("-Data.db"))
        })
        .collect();
    files.sort();
    files
}

pub(super) fn open_engine(dir: &Path, schema: &TableSchema) -> WriteEngine {
    let config = WriteEngineConfig::new(dir.join("data"), dir.join("wal"), schema.clone());
    WriteEngine::new(config).expect("engine")
}

/// `NULL` and an empty collection are the same thing to a multi-cell column.
fn elements(value: &Value) -> Vec<String> {
    match value {
        Value::Null => Vec::new(),
        Value::Set(v) | Value::List(v) => v.iter().map(text).collect(),
        Value::Map(v) => v
            .iter()
            .map(|(k, x)| format!("{}={}", text(k), text(x)))
            .collect(),
        Value::Frozen(inner) => elements(inner),
        other => panic!("not a collection: {other:?}"),
    }
}

/// `Display` quotes text.
fn text(value: &Value) -> String {
    value.to_string().trim_matches('\'').to_string()
}

/// How the statements reach disk.
#[derive(Clone, Copy, Debug)]
enum Layout {
    /// One SSTable per statement.
    Separate,
    /// One memtable, one flush.
    Memtable,
    /// One memtable rebuilt from the WAL, then flushed.
    Replayed,
}

const LAYOUTS: [Layout; 3] = [Layout::Separate, Layout::Memtable, Layout::Replayed];

async fn apply(schema: TableSchema, statements: &[String], layout: Layout) -> Table {
    let mut table = Table::new(schema);
    for statement in statements {
        table.run(statement);
        if matches!(layout, Layout::Separate) {
            table.flush().await;
        }
    }
    if matches!(layout, Layout::Replayed) {
        table.reopen();
    }
    if !matches!(layout, Layout::Separate) {
        table.flush().await;
    }
    table
}

/// Runs `statements` in every layout and checks `column` against `expected`.
async fn check(statements: &[String], column: &str, expected: &[&str]) {
    for layout in LAYOUTS {
        let table = apply(coll_schema(), statements, layout).await;
        let got = elements(&table.read(column).await);
        assert_eq!(got, expected, "{layout:?} {statements:#?}");
    }
}

fn insert(column: &str, literal: &str, ts: i64) -> String {
    format!("INSERT INTO ro.coll (pk, {column}, v) VALUES (1, {literal}, 'x') USING TIMESTAMP {ts}")
}

fn update(assignment: &str, ts: i64) -> String {
    format!("UPDATE ro.coll USING TIMESTAMP {ts} SET {assignment} WHERE pk = 1")
}

/// (column, old literal, new literal, what survives)
const KINDS: [(&str, &str, &str, &str); 3] = [
    ("s", "{'a'}", "{'b'}", "b"),
    ("l", "[1]", "[2]", "2"),
    ("m", "{'a': 1}", "{'b': 2}", "b=2"),
];

#[tokio::test]
async fn overwrite_replaces_list_set_and_map() {
    for (column, old, new, survivor) in KINDS {
        let first = insert(column, old, T - 100);
        for second in [
            insert(column, new, T),
            update(&format!("{column} = {new}"), T),
            format!("{} AND TTL 100000", insert(column, new, T)),
            format!("UPDATE ro.coll USING TIMESTAMP {T} AND TTL 100000 SET {column} = {new} WHERE pk = 1"),
        ] {
            check(&[first.clone(), second], column, &[survivor]).await;
        }
    }
}

/// A batch has one timestamp, with or without `USING TIMESTAMP`
/// (`cql3/statements/BatchStatement.java`), so an assignment's deletion, one
/// microsecond older, spares an element appended earlier in the same batch.
#[tokio::test]
async fn a_batch_has_one_timestamp_for_its_collection_writes() {
    for using in [String::new(), format!(" USING TIMESTAMP {T}")] {
        let batch = format!(
            "BEGIN BATCH{using} UPDATE ro.coll SET s += {{'b'}} WHERE pk = 1; \
             UPDATE ro.coll SET s = {{'a'}} WHERE pk = 1; APPLY BATCH"
        );
        check(&[batch], "s", &["a", "b"]).await;
    }
    // A batched column `DELETE` carries the batch's timestamp: newer data stays.
    let delete =
        format!("BEGIN BATCH USING TIMESTAMP {T} DELETE s FROM ro.coll WHERE pk = 1; APPLY BATCH");
    let older = insert("s", "{'a'}", T - 100);
    let newer = update("s += {'c'}", T + 100);
    check(&[older, newer, delete], "s", &["c"]).await;
}

/// `BEGIN BATCH USING TIMESTAMP` times the element cells and the deletion of
/// its statements, not only the statements themselves.
#[tokio::test]
async fn batch_timestamp_applies_to_elements_and_deletions() {
    let batch = |assignment: &str, ts: i64| {
        format!(
            "BEGIN BATCH USING TIMESTAMP {ts} UPDATE ro.coll SET {assignment} WHERE pk = 1; APPLY BATCH"
        )
    };
    check(
        &[batch("s += {'a'}", T - 100), update("s = {'b'}", T)],
        "s",
        &["b"],
    )
    .await;
    check(
        &[
            update("s += {'old'}", T - 1),
            batch("s = null", T),
            update("s += {'new'}", T),
        ],
        "s",
        &["new"],
    )
    .await;
}

/// A hand-built `Write` is an assignment whatever the mutation says about the
/// row marker.
#[tokio::test]
async fn hand_built_write_is_an_assignment_with_a_stated_marker() {
    use cqlite_core::storage::write_engine::mutation::MarkerMode;
    let mut table = Table::new(coll_schema());
    table.run(&insert("s", "{'a'}", T - 100));
    table.flush().await;
    let mut mutation = Mutation::new(
        TableId::new(KS, "coll"),
        PartitionKey::single("pk", Value::Integer(1)),
        None,
        vec![
            CellOperation::Write {
                column: "s".to_string(),
                value: Value::Set(vec![Value::text("b".to_string())]),
            },
            CellOperation::Write {
                column: "v".to_string(),
                value: Value::text("x".to_string()),
            },
        ],
        T,
        None,
    );
    mutation.marker_mode = MarkerMode::Explicit(None);
    table.engine().write(mutation).expect("write");
    table.flush().await;
    assert_eq!(elements(&table.read("s").await), ["b"]);
}

#[tokio::test]
async fn overwrite_deletion_is_one_microsecond_older_than_the_write() {
    for (literal, ts, expected) in [
        ("{'old'}", T - 1, vec!["new"]),
        ("{'old'}", T, vec!["new", "old"]),
    ] {
        check(
            &[
                update(&format!("s += {literal}"), ts),
                update("s = {'new'}", T),
            ],
            "s",
            &expected,
        )
        .await;
    }
}

#[tokio::test]
async fn empty_and_null_assignment_delete_the_collection() {
    for (column, old, empty) in [
        ("s", "{'a'}", "{}"),
        ("l", "[1]", "[]"),
        ("m", "{'a': 1}", "{}"),
    ] {
        for literal in [empty, "null"] {
            for second in [
                insert(column, literal, T),
                update(&format!("{column} = {literal}"), T),
            ] {
                check(&[insert(column, old, T - 100), second], column, &[]).await;
            }
        }
    }
}

#[tokio::test]
async fn append_adds_to_the_collection() {
    for (column, first, addition, expected) in [
        ("s", "{'a'}", "{'b'}", vec!["a", "b"]),
        ("l", "[2]", "[1]", vec!["2", "1"]),
        ("m", "{'a': 1}", "{'b': 2}", vec!["a=1", "b=2"]),
    ] {
        let append = update(&format!("{column} += {addition}"), T);
        check(&[insert(column, first, T - 100), append], column, &expected).await;
    }
}

#[tokio::test]
async fn two_appends_to_a_list_keep_both() {
    check(
        &[update("l += [1]", T), update("l += [1]", T)],
        "l",
        &["1", "1"],
    )
    .await;
}

#[tokio::test]
async fn append_after_overwrite_and_overwrite_after_append() {
    check(
        &[
            insert("s", "{'a'}", T - 100),
            update("s = {'b'}", T),
            update("s += {'c'}", T + 1),
        ],
        "s",
        &["b", "c"],
    )
    .await;
    check(
        &[update("s += {'c'}", T - 50), update("s = {'b'}", T)],
        "s",
        &["b"],
    )
    .await;
    // Arrival order does not matter, timestamps do.
    check(
        &[update("s = {'b'}", T), update("s += {'c'}", T - 50)],
        "s",
        &["b"],
    )
    .await;
}

#[tokio::test]
async fn delete_then_append_in_one_memtable_keeps_the_deletion() {
    check(
        &[
            insert("s", "{'a'}", T - 100),
            format!("DELETE s FROM ro.coll USING TIMESTAMP {T} WHERE pk = 1"),
            update("s += {'b'}", T + 1),
        ],
        "s",
        &["b"],
    )
    .await;
}

#[tokio::test]
async fn frozen_collection_is_replaced_as_one_cell() {
    check(
        &[insert("fs", "{'a'}", T - 100), insert("fs", "{'b'}", T)],
        "fs",
        &["b"],
    )
    .await;
}

#[tokio::test]
async fn negative_numbers_keep_signed_order() {
    check(&[insert("l", "[1, -1]", T)], "l", &["1", "-1"]).await;
}

#[tokio::test]
async fn json_null_assignment_deletes_the_collection() {
    let json = format!(
        r#"INSERT INTO ro.coll JSON '{{"pk": 1, "s": null, "v": "x"}}' USING TIMESTAMP {T}"#
    );
    check(&[insert("s", "{'a'}", T - 100), json], "s", &[]).await;
}

/// Set elements are ordered by the element type, not by raw bytes, also when
/// they come from separate statements of one memtable.
#[tokio::test]
async fn set_elements_keep_the_element_type_order() {
    let schema = schema("ints", vec![column("s", "set<int>", false)], false);
    let statements = [
        format!("INSERT INTO ro.ints (pk, s) VALUES (1, {{1, -1}}) USING TIMESTAMP {T}"),
        format!("UPDATE ro.ints USING TIMESTAMP {T} SET s += {{-2, 2}} WHERE pk = 1"),
    ];
    for layout in LAYOUTS {
        let table = apply(schema.clone(), &statements, layout).await;
        let got = elements(&table.read("s").await);
        assert_eq!(got, ["-2", "-1", "1", "2"], "{layout:?}");
    }
}

#[tokio::test]
async fn static_collections_overwrite_and_append() {
    let insert = |column: &str, literal: &str, ts: i64| {
        format!(
            "INSERT INTO ro.stat (pk, ck, {column}, v) VALUES (1, 1, {literal}, 'x') USING TIMESTAMP {ts}"
        )
    };
    for (column, old, new, both, survivor) in [
        ("s", "{'a'}", "{'b'}", vec!["a", "b"], vec!["b"]),
        ("l", "[1]", "[2]", vec!["1", "2"], vec!["2"]),
        ("m", "{'a': 1}", "{'b': 2}", vec!["a=1", "b=2"], vec!["b=2"]),
    ] {
        let append =
            format!("UPDATE ro.stat USING TIMESTAMP {T} SET {column} += {new} WHERE pk = 1");
        let assign =
            format!("UPDATE ro.stat USING TIMESTAMP {T} SET {column} = {new} WHERE pk = 1");
        for (second, expected) in [
            (insert(column, new, T), &survivor),
            (assign, &survivor),
            (append, &both),
        ] {
            for layout in LAYOUTS {
                let statements = [insert(column, old, T - 100), second.clone()];
                let table = apply(static_schema(), &statements, layout).await;
                let got = elements(&table.read(column).await);
                assert_eq!(&got, expected, "{layout:?} {statements:#?}");
            }
        }
    }
}

/// `cql3/UserTypes.java` `Setter.execute`: assigning a non-frozen UDT, or
/// `null` to it, deletes every field written before. The column is declared by
/// its bare name and resolved through the registry, as `CREATE TYPE` tables are.
#[tokio::test]
async fn udt_assignment_deletes_the_fields_written_before() {
    use cqlite_core::schema::{CqlType, UdtRegistry};
    use cqlite_core::types::{UdtField, UdtTypeDef, UdtValue};

    let mut registry = UdtRegistry::new();
    registry.register_udt(
        UdtTypeDef::new(KS.to_string(), "address".to_string())
            .with_field("street".to_string(), CqlType::Text, true)
            .with_field("zip".to_string(), CqlType::Int, true),
    );
    let schema = schema("u", vec![column("u", "address", false)], false);
    let address = |street: &'static str, zip: Option<i32>| {
        let field = |name: &str, value| UdtField {
            name: name.to_string(),
            value,
        };
        Value::Udt(Box::new(UdtValue {
            type_name: "address".to_string(),
            keyspace: KS.to_string(),
            fields: vec![
                field("street", Some(Value::text(street.to_string()))),
                field("zip", zip.map(Value::Integer)),
            ],
        }))
    };
    let write = |value: Value, ts: i64| {
        Mutation::new(
            TableId::new(KS, "u"),
            PartitionKey::single("pk", Value::Integer(1)),
            None,
            vec![CellOperation::Write {
                column: "u".to_string(),
                value,
            }],
            ts,
            None,
        )
    };

    for second in [address("b", None), Value::Null] {
        for separate in [true, false] {
            let dir = TempDir::new().expect("tempdir");
            let config = WriteEngineConfig::new(
                dir.path().join("data"),
                dir.path().join("wal"),
                schema.clone(),
            )
            .with_udt_registry(registry.clone());
            let mut engine = WriteEngine::new(config).expect("engine");
            for mutation in [
                write(address("a", Some(1)), T - 100),
                write(second.clone(), T),
            ] {
                engine.write(mutation).expect("write");
                if separate {
                    engine.flush().await.expect("flush");
                }
            }
            engine.flush().await.expect("flush");

            // Checked on the files as flushed and after compacting them. The
            // uncompacted scan of two generations does not rebuild a UDT value,
            // so only the compacted one is compared field by field.
            let data = dir.path().join("data");
            let scan = |root: PathBuf| {
                let schema = &schema;
                async move {
                    let config = Config::default();
                    let platform = Arc::new(Platform::new(&config).await.expect("platform"));
                    let manager = SSTableManager::new(&root, &config, platform, None)
                        .await
                        .expect("sstable manager");
                    let table = cqlite_core::types::TableId::from("ro.u");
                    let rows = manager
                        .scan(&table, None, None, None, Some(schema))
                        .await
                        .expect("scan");
                    assert_eq!(rows.len(), 1, "one row: {rows:?}");
                    match rows.into_iter().next() {
                        Some((_, ScanRow::Row(cells))) => cells
                            .iter()
                            .find(|(name, _)| name.as_ref() == "u")
                            .map(|(_, value)| value.clone()),
                        other => panic!("not a live row: {other:?}"),
                    }
                }
            };
            let before = format!("{:?}", scan(data.clone()).await);
            assert!(
                !before.contains("Integer(1)") && !before.contains("Text(b\"a\")"),
                "old fields must be gone (separate={separate}, {second:?}): {before}"
            );

            let out = TempDir::new().expect("tempdir");
            let files: Vec<PathBuf> = std::fs::read_dir(data.join(KS).join("u"))
                .expect("table dir")
                .map(|e| e.expect("dir entry").path())
                .filter(|p| p.to_string_lossy().ends_with("-Data.db"))
                .collect();
            compact_sstables_with_registry(
                files,
                out.path(),
                &schema,
                100,
                None,
                None,
                false,
                Some(&registry),
            )
            .await
            .expect("compact");
            let expected = (second != Value::Null).then(|| second.clone());
            assert_eq!(
                scan(out.path().to_path_buf()).await,
                expected,
                "separate={separate}"
            );
        }
    }
}

/// `(complex deletions, element cells)` per column in the compacted `files`.
fn compacted_shape(files: Vec<PathBuf>, schema: &TableSchema) -> (Vec<String>, Vec<String>) {
    let out = TempDir::new().expect("tempdir");
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    runtime
        .block_on(compact_sstables_with_registry(
            files,
            out.path(),
            schema,
            100,
            None,
            None,
            false,
            None,
        ))
        .expect("compact");
    let compacted = data_files_under(&out.path().join(KS).join(&schema.table));
    let mut merger = KWayMerger::new_with_gc(compacted, schema, None, None).expect("merger");
    let (mut deletions, mut elements) = (Vec::new(), Vec::new());
    loop {
        match merger.step().expect("merger step") {
            MergeStep::Complete => break,
            MergeStep::Partition { rows, .. } => {
                for entry in rows {
                    deletions.extend(entry.complex_deletions.iter().map(|d| d.column.clone()));
                    if let RowData::Live { cells } = &entry.row_data {
                        elements.extend(
                            cells
                                .iter()
                                .filter(|c| c.is_complex_element)
                                .map(|c| c.column.clone()),
                        );
                    }
                }
            }
        }
    }
    deletions.sort();
    elements.sort();
    (deletions, elements)
}

/// Cassandra writes an append as element cells with no complex deletion.
/// Compacting such inputs must not add one; an assignment's deletion, which the
/// same check does see, is kept as the one it is.
#[test]
fn compaction_adds_no_deletion_to_appended_collections() {
    for (table_schema, clustered) in [(coll_schema(), false), (static_schema(), true)] {
        let name = table_schema.table.clone();
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let key = if clustered { "pk, ck" } else { "pk" };
        let values = if clustered { "1, 1" } else { "1" };
        let append = |assignment: &str, ts: i64| {
            format!("UPDATE ro.{name} USING TIMESTAMP {ts} SET {assignment} WHERE pk = 1")
        };
        let mut table = Table::new(table_schema.clone());
        for statement in [
            format!("INSERT INTO ro.{name} ({key}, v) VALUES ({values}, 'x') USING TIMESTAMP {T}"),
            append("s += {'a'}", T),
            append("l += [1]", T),
            append("m += {'a': 1}", T + 1),
        ] {
            table.run(&statement);
            runtime.block_on(table.flush());
        }
        let (deletions, elements) = compacted_shape(table.data_files(), &table_schema);
        assert_eq!(deletions, Vec::<String>::new(), "{name}");
        assert_eq!(elements, ["l", "m", "s"], "{name}");

        table.run(&append("s = {'b'}", T + 2));
        runtime.block_on(table.flush());
        let (deletions, _) = compacted_shape(table.data_files(), &table_schema);
        assert_eq!(deletions, ["s"], "{name}");
    }
}

// --- What is fixed when the write is accepted -------------------------------

/// The merge entries of `files`: cells and complex deletions as stored.
pub(super) fn entries(files: Vec<PathBuf>, schema: &TableSchema) -> Vec<MergeEntry> {
    let mut merger = KWayMerger::new_with_gc(files, schema, None, None).expect("merger");
    let mut entries = Vec::new();
    loop {
        match merger.step().expect("merger step") {
            MergeStep::Complete => return entries,
            MergeStep::Partition { rows, .. } => entries.extend(rows),
        }
    }
}

/// The stored element cells of `column`.
pub(super) fn element_cells(table: &Table, column: &str) -> Vec<CellData> {
    entries(table.data_files(), &table.schema)
        .into_iter()
        .filter_map(|entry| match entry.row_data {
            RowData::Live { cells } => Some(cells),
            RowData::Tombstone { .. } => None,
        })
        .flatten()
        .filter(|c| c.is_complex_element && c.column == column)
        .collect()
}

pub(super) fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

pub(super) fn whole(column: &str, value: Value, ts: i64, ttl: Option<u32>) -> Mutation {
    Mutation::new(
        TableId::new(KS, "coll"),
        PartitionKey::single("pk", Value::Integer(1)),
        None,
        vec![CellOperation::Write {
            column: column.to_string(),
            value,
        }],
        ts,
        ttl,
    )
}

/// `cql3/Lists.java` `Appender.doAppend` gives every new element a fresh
/// clock-based TimeUUID, so a second assignment at one timestamp adds after the
/// first one's elements: both deletions are at `T - 1`.
#[tokio::test]
async fn two_assignments_at_one_timestamp_keep_both_lists_in_order() {
    check(
        &[update("l = [1, 2]", T), update("l = [3]", T)],
        "l",
        &["1", "2", "3"],
    )
    .await;
}

#[tokio::test]
async fn append_to_a_far_future_assignment_comes_after_it() {
    let far = 4_102_444_800_000_000;
    check(
        &[update("l = [1]", far), update("l += [2]", far + 1)],
        "l",
        &["1", "2"],
    )
    .await;
}

/// The paths of assigned elements and of a later append never collide, also
/// when the write timestamp is where the clock is about to be.
#[tokio::test]
async fn an_append_never_overwrites_an_assigned_element() {
    let count = 60_000;
    let list: Vec<String> = (0..count).map(|i| i.to_string()).collect();
    let ts = now_micros() + 1_000_000;
    let mut table = Table::new(coll_schema());
    table.run(&update(&format!("l = [{}]", list.join(",")), ts));
    while now_micros() < ts + 2_000 {
        std::hint::spin_loop();
    }
    table.run(&update("l += [-7]", ts + 1));
    table.flush().await;
    let got = elements(&table.read("l").await);
    assert_eq!(got.len(), count + 1);
    assert_eq!(got.last().map(String::as_str), Some("-7"));
}

/// The WAL holds the element cells, so a replay writes the paths a flush would
/// have written. The node part is not zero, as in `utils/TimeUUID.java`.
#[tokio::test]
async fn replay_writes_the_list_paths_the_write_chose() {
    let mut table = Table::new(coll_schema());
    table.run(&update("l = [1, 2]", T));
    let replayed = TempDir::new().expect("tempdir");
    std::fs::create_dir_all(replayed.path().join("wal")).expect("wal dir");
    for file in std::fs::read_dir(table.dir.path().join("wal")).expect("wal dir") {
        let file = file.expect("entry").path();
        let name = file.file_name().expect("name").to_owned();
        std::fs::copy(&file, replayed.path().join("wal").join(name)).expect("copy wal");
    }
    let mut other = open_engine(replayed.path(), &table.schema);
    other.flush().await.expect("flush");
    table.flush().await;

    let paths = |cells: Vec<CellData>| -> Vec<Vec<u8>> {
        cells.into_iter().filter_map(|c| c.cell_path).collect()
    };
    let written = paths(element_cells(&table, "l"));
    let files = data_files_under(&replayed.path().join("data").join(KS).join("coll"));
    let again: Vec<Vec<u8>> = entries(files, &table.schema)
        .into_iter()
        .filter_map(|e| match e.row_data {
            RowData::Live { cells } => Some(cells),
            RowData::Tombstone { .. } => None,
        })
        .flatten()
        .filter(|c| c.column == "l")
        .filter_map(|c| c.cell_path)
        .collect();
    assert_eq!(written.len(), 2);
    assert_eq!(written, again);
    for path in written {
        assert_eq!(path.len(), 16);
        assert_eq!(path[10] & 1, 1, "multicast bit of a random node");
    }
}

/// The overwrite deletion's `localDeletionTime` and an expiring element's
/// expiration are the statement's time, not the time of the flush or replay.
#[tokio::test]
async fn deletion_time_and_expiry_are_the_statements() {
    for replay in [false, true] {
        let mut table = Table::new(coll_schema());
        let before = (now_micros() / 1_000_000) as i32;
        table.run(&format!(
            "UPDATE ro.coll USING TIMESTAMP {T} AND TTL 1000 SET s = {{'a'}} WHERE pk = 1"
        ));
        table
            .engine()
            .write(whole(
                "l",
                Value::List(vec![Value::Integer(1)]),
                T,
                Some(1000),
            ))
            .expect("write");
        let after = (now_micros() / 1_000_000) as i32;
        std::thread::sleep(std::time::Duration::from_millis(2_100));
        if replay {
            table.reopen();
        }
        table.flush().await;

        for column in ["s", "l"] {
            let cells = element_cells(&table, column);
            assert_eq!(cells.len(), 1, "{column}");
            let expires = cells[0].local_deletion_time.expect("expiring");
            assert!(
                (before + 1000..=after + 1000).contains(&expires),
                "{column} replay={replay}: {expires} vs {before}..{after}"
            );
        }
        for entry in entries(table.data_files(), &table.schema) {
            assert_eq!(entry.complex_deletions.len(), 2);
            for deletion in entry.complex_deletions {
                assert!(
                    (before..=after).contains(&deletion.local_deletion_time),
                    "{} replay={replay}: {} vs {before}..{after}",
                    deletion.column,
                    deletion.local_deletion_time
                );
            }
        }
    }
}

/// `cql3/Maps.java` `Literal.bind` puts entries in a map, so the last one of a
/// repeated key stays.
#[tokio::test]
async fn a_repeated_map_key_keeps_the_last_entry() {
    check(&[update("m = {'a': 2, 'a': 1}", T)], "m", &["a=1"]).await;
    check(&[update("m += {'a': 2, 'a': 1}", T)], "m", &["a=1"]).await;
}

/// `cql3/Lists.java` `doAppend` returns without a cell for an empty or null
/// value, and `UPDATE` writes no row marker: nothing is written at all.
#[tokio::test]
async fn an_empty_append_writes_nothing() {
    for (schema, assignment) in [
        (coll_schema(), "s += {}"),
        (coll_schema(), "l += []"),
        (coll_schema(), "s += null"),
        (static_schema(), "s += {}"),
    ] {
        let name = schema.table.clone();
        let mut table = Table::new(schema);
        table.run(&format!(
            "UPDATE ro.{name} USING TIMESTAMP {T} SET {assignment} WHERE pk = 1"
        ));
        table.flush().await;
        table.reopen();
        table.flush().await;
        let dir = table.dir.path().join("data").join(KS).join(&name);
        assert!(
            !dir.exists() || data_files_under(&dir).is_empty(),
            "{name}: {assignment} wrote an SSTable"
        );
    }
}

/// An explicit JSON `null` assigns `null` to a non-frozen UDT too, also when
/// the schema declares it by its bare name.
#[tokio::test]
async fn json_null_on_a_bare_named_udt_deletes_it() {
    use cqlite_core::schema::{CqlType, UdtRegistry};
    use cqlite_core::types::UdtTypeDef;

    let mut registry = UdtRegistry::new();
    registry.register_udt(
        UdtTypeDef::new(KS.to_string(), "address".to_string()).with_field(
            "street".to_string(),
            CqlType::Text,
            true,
        ),
    );
    let schema = schema(
        "u",
        vec![column("u", "address", false), column("v", "text", false)],
        false,
    );
    let dir = TempDir::new().expect("tempdir");
    let config = WriteEngineConfig::new(
        dir.path().join("data"),
        dir.path().join("wal"),
        schema.clone(),
    )
    .with_udt_registry(registry);
    let mut engine = WriteEngine::new(config).expect("engine");
    engine
        .execute(&format!(
            r#"INSERT INTO ro.u JSON '{{"pk": 1, "u": null, "v": "x"}}' USING TIMESTAMP {T}"#
        ))
        .expect("execute");
    engine.flush().await.expect("flush");
    let files = data_files_under(&dir.path().join("data").join(KS).join("u"));
    let deletions: Vec<(String, i64)> = entries(files, &schema)
        .into_iter()
        .flat_map(|e| e.complex_deletions)
        .map(|d| (d.column, d.marked_for_delete_at))
        .collect();
    assert_eq!(deletions, [("u".to_string(), T - 1)]);
}

/// Every list element gets its cell path as its statement is processed
/// (`cql3/Lists.java` `Setter.execute` and `Appender.doAppend`), so a batch,
/// where all statements share one timestamp, keeps statement order.
#[tokio::test]
async fn list_elements_keep_statement_order() {
    let set = |assignment: &str| format!("UPDATE ro.coll SET {assignment} WHERE pk = 1");
    let batch = |assignments: &[&str]| {
        let statements: String = assignments.iter().map(|a| set(a) + "; ").collect();
        format!("BEGIN BATCH USING TIMESTAMP {T} {statements}APPLY BATCH")
    };
    for (assignments, expected) in [
        (&["l = [2]", "l += [3]"][..], &["2", "3"][..]),
        (&["l += [3]", "l = [2]"], &["3", "2"]),
        // One microsecond older than the batch, an assignment's deletion covers
        // nothing written in it.
        (
            &["l = [2]", "l += [3]", "l = [4, 5]"],
            &["2", "3", "4", "5"],
        ),
    ] {
        check(&[batch(assignments)], "l", expected).await;
    }
    // Without a batch, in one memtable and across flushes.
    let alone = [
        update("l = [2]", T),
        update("l += [3]", T),
        update("l += [1]", T),
    ];
    check(&alone, "l", &["2", "3", "1"]).await;
}

#[tokio::test]
async fn static_list_elements_keep_statement_order() {
    let batch = format!(
        "BEGIN BATCH USING TIMESTAMP {T} UPDATE ro.stat SET l = [2] WHERE pk = 1; \
         UPDATE ro.stat SET l += [3] WHERE pk = 1; APPLY BATCH"
    );
    let row = format!("INSERT INTO ro.stat (pk, ck, v) VALUES (1, 1, 'x') USING TIMESTAMP {T}");
    for layout in LAYOUTS {
        let table = apply(static_schema(), &[row.clone(), batch.clone()], layout).await;
        assert_eq!(elements(&table.read("l").await), ["2", "3"], "{layout:?}");
    }
}

/// #4799: static set, list, map and non-frozen UDT columns flush to files that
/// read back, each alone and together next to a static scalar, also compacted.
#[tokio::test]
async fn static_multicell_inserts_read_back() {
    use cqlite_core::schema::{CqlType, UdtRegistry};
    use cqlite_core::types::{UdtField, UdtTypeDef, UdtValue};

    let mut registry = UdtRegistry::new();
    registry.register_udt(
        UdtTypeDef::new(KS.to_string(), "address".to_string())
            .with_field("street".to_string(), CqlType::Text, true)
            .with_field("zip".to_string(), CqlType::Int, true),
    );
    let schema = schema(
        "st",
        vec![
            column("s", "set<text>", true),
            column("l", "list<int>", true),
            column("m", "map<text, int>", true),
            column("u", "address", true),
            column("t", "text", true),
            column("v", "text", false),
        ],
        true,
    );
    let field = |name: &str, value| UdtField {
        name: name.to_string(),
        value: Some(value),
    };
    let address = Value::Udt(Box::new(UdtValue {
        type_name: "address".to_string(),
        keyspace: KS.to_string(),
        fields: vec![
            field("street", Value::text("a".to_string())),
            field("zip", Value::Integer(1)),
        ],
    }));

    for names in [
        &["s"][..],
        &["l"],
        &["m"],
        &["u"],
        &["s", "l", "m", "u", "t"],
    ] {
        let dir = TempDir::new().expect("tempdir");
        let config = WriteEngineConfig::new(
            dir.path().join("data"),
            dir.path().join("wal"),
            schema.clone(),
        )
        .with_udt_registry(registry.clone());
        let mut engine = WriteEngine::new(config).expect("engine");
        let (mut columns, mut literals) = (String::new(), String::new());
        for name in names {
            let literal = match *name {
                "s" => "{'x'}",
                "l" => "[7]",
                "m" => "{'k': 2}",
                "t" => "'st'",
                _ => continue,
            };
            columns.push_str(&format!(", {name}"));
            literals.push_str(&format!(", {literal}"));
        }
        let insert = format!(
            "INSERT INTO ro.st (pk, ck, v{columns}) VALUES (1, 1, 'row'{literals}) \
             USING TIMESTAMP {T}"
        );
        engine.execute(&insert).expect("insert");
        // CQL text has no UDT literal (#4751).
        if names.contains(&"u") {
            let write = CellOperation::Write {
                column: "u".to_string(),
                value: address.clone(),
            };
            let key = PartitionKey::single("pk", Value::Integer(1));
            let table = TableId::new(KS, "st");
            engine
                .write(Mutation::new(table, key, None, vec![write], T, None))
                .expect("write");
        }
        engine.flush().await.expect("flush");

        let data = dir.path().join("data");
        let out = TempDir::new().expect("tempdir");
        compact_sstables_with_registry(
            data_files_under(&data.join(KS).join("st")),
            out.path(),
            &schema,
            100,
            None,
            None,
            false,
            Some(&registry),
        )
        .await
        .expect("compact");
        for root in [data.as_path(), out.path()] {
            let config = Config::default();
            let platform = Arc::new(Platform::new(&config).await.expect("platform"));
            let manager = SSTableManager::new(root, &config, platform, None)
                .await
                .expect("sstable manager");
            let table = cqlite_core::types::TableId::from("ro.st");
            let mut got = HashMap::new();
            for (_, row) in manager
                .scan(&table, None, None, None, Some(&schema))
                .await
                .expect("scan")
            {
                let ScanRow::Row(cells) = row else {
                    panic!("{names:?}: not a live row");
                };
                for (name, value) in cells.iter() {
                    if *value != Value::Null {
                        got.insert(name.to_string(), value.clone());
                    }
                }
            }
            for name in names.iter().copied().chain(["v"]) {
                let value = got.get(name);
                assert!(value.is_some(), "{names:?}: {name} is missing: {got:?}");
                let Some(value) = value else { continue };
                match name {
                    "s" => assert_eq!(elements(value), ["x"]),
                    "l" => assert_eq!(elements(value), ["7"]),
                    "m" => assert_eq!(elements(value), ["k=2"]),
                    "u" => assert_eq!(value, &address),
                    "t" => assert_eq!(text(value), "st"),
                    _ => assert_eq!(text(value), "row"),
                }
            }
        }
    }
}
