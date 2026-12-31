//! A collection element keeps its own write timestamp whatever the row's liveness says.
//!
//! Cassandra 5.0.8 `db/rows/Cell.java` `Serializer.serialize` sets `USE_ROW_TIMESTAMP_MASK` only
//! when the row has liveness and the cell's timestamp equals it. An `UPDATE` row has none
//! (`UpdateStatement.addUpdateForKey`), and an `INSERT` of another column moves the row's marker
//! without touching the collection's elements.

#![cfg(all(feature = "write-support", feature = "state_machine"))]

use std::collections::BTreeMap;
use std::path::PathBuf;

use cqlite_core::storage::write_engine::merge::{KWayMerger, MergeStep, RowData};
use cqlite_core::storage::write_engine::mutation::{
    CellOperation, ClusteringKey, MarkerMode, Mutation, PartitionKey, RowMarker, TableId,
};
use cqlite_core::types::{UdtField, UdtValue, Value};

use super::row_liveness::Table;

const COLLECTIONS: &str = "CREATE TABLE liv.t (pk int, ck int, v text, m map<text, int>, \
     x set<text>, l list<int>, PRIMARY KEY (pk, ck))";

const ADDRESS: &str = "org.apache.cassandra.db.marshal.UserType(liv,61646472657373,\
     737472656574:org.apache.cassandra.db.marshal.UTF8Type,\
     63697479:org.apache.cassandra.db.marshal.UTF8Type)";

/// Every timestamp of each named column's cells.
fn cell_timestamps(t: &Table, files: &[PathBuf]) -> BTreeMap<String, Vec<i64>> {
    let mut merger = KWayMerger::new(files.to_vec(), &t.schema).expect("open merger");
    let mut out: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    while let MergeStep::Partition { rows, .. } = merger.step().expect("merge step") {
        for e in rows {
            let RowData::Live { cells } = e.row_data else {
                panic!("no row deletions expected");
            };
            for c in cells {
                if c.column != "pk" && c.column != "ck" {
                    out.entry(c.column).or_default().push(c.timestamp);
                }
            }
        }
    }
    out
}

fn want(cells: &[(&str, usize, i64)]) -> BTreeMap<String, Vec<i64>> {
    cells
        .iter()
        .map(|(column, count, ts)| (column.to_string(), vec![*ts; *count]))
        .collect()
}

#[derive(Clone)]
enum Step {
    Cql(String),
    Mutation(Box<Mutation>),
}

async fn run(
    table: impl Fn() -> Table,
    name: &str,
    steps: &[Step],
    expected: &BTreeMap<String, Vec<i64>>,
    failures: &mut Vec<String>,
) {
    for split in [false, true] {
        let mut t = table();
        for (i, step) in steps.iter().enumerate() {
            match step {
                Step::Cql(statement) => {
                    t.exec(&[statement]);
                }
                Step::Mutation(m) => {
                    let engine = t.engine.as_mut().expect("engine");
                    engine.write(m.as_ref().clone()).expect("write");
                }
            }
            if split || i + 1 == steps.len() {
                t.flush().await;
            }
        }
        let files = if split && steps.len() > 1 {
            vec![t.compact().await]
        } else {
            t.flushed.clone()
        };
        let got = cell_timestamps(&t, &files);
        if let Ok(dir) = std::env::var("CQLITE_DUMP_DIR") {
            let to = PathBuf::from(dir).join(format!("{name}-split{split}"));
            std::fs::create_dir_all(&to).expect("dump dir");
            for entry in std::fs::read_dir(files[0].parent().expect("parent")).expect("list") {
                let entry = entry.expect("entry");
                if entry.file_type().expect("type").is_file() {
                    std::fs::copy(entry.path(), to.join(entry.file_name())).expect("copy");
                }
            }
        }
        if &got != expected {
            failures.push(format!("{name} split={split}: {got:?}"));
        }
    }
}

#[tokio::test]
async fn set_map_and_list_elements_keep_their_timestamps() {
    let columns = [
        ("m", "{'a': 1, 'b': 2}"),
        ("x", "{'a', 'b'}"),
        ("l", "[1, 2]"),
    ];
    let mut failures = Vec::new();
    for (column, literal) in columns {
        let update = Step::Cql(format!(
            "UPDATE liv.t USING TIMESTAMP 100 SET {column} = {literal} WHERE pk = 1 AND ck = 1"
        ));
        let insert = Step::Cql(format!(
            "INSERT INTO liv.t (pk, ck, {column}) VALUES (1, 1, {literal}) USING TIMESTAMP 100"
        ));
        let update_v = Step::Cql(
            "UPDATE liv.t USING TIMESTAMP 200 SET v = 'u' WHERE pk = 1 AND ck = 1".to_string(),
        );
        let insert_v = Step::Cql(
            "INSERT INTO liv.t (pk, ck, v) VALUES (1, 1, 'i') USING TIMESTAMP 200".to_string(),
        );
        let alone = want(&[(column, 2, 100)]);
        let with_v = want(&[(column, 2, 100), ("v", 1, 200)]);
        let cases = [
            ("update", vec![update.clone()], &alone),
            ("update-updatev", vec![update.clone(), update_v], &with_v),
            ("update-insertv", vec![update, insert_v.clone()], &with_v),
            ("insert-insertv", vec![insert, insert_v], &with_v),
        ];
        for (name, steps, expected) in cases {
            let name = format!("{column}-{name}");
            let table = || Table::with_ddl(COLLECTIONS);
            run(table, &name, &steps, expected, &mut failures).await;
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

fn udt_table() -> Table {
    let mut t = Table::with_ddl(
        "CREATE TABLE liv.t (pk int, ck int, v text, u address, PRIMARY KEY (pk, ck))",
    );
    for column in &mut t.schema.columns {
        if column.name == "u" {
            column.data_type = ADDRESS.to_string();
        }
    }
    t.reopen();
    t
}

/// The `Mutation` a statement writing one column of row `(1, 1)` lowers to.
fn write_one(column: &str, value: Value, timestamp: i64, inserted: bool) -> Step {
    let mutation = Mutation::new(
        TableId::new("liv", "t"),
        PartitionKey::single("pk", Value::Integer(1)),
        Some(ClusteringKey::single("ck", Value::Integer(1))),
        vec![CellOperation::Write {
            column: column.to_string(),
            value,
        }],
        timestamp,
        None,
    );
    Step::Mutation(Box::new(Mutation {
        marker_mode: MarkerMode::Explicit(inserted.then_some(RowMarker {
            timestamp_micros: timestamp,
            ttl_seconds: None,
            local_expiration_time: None,
        })),
        ..mutation
    }))
}

#[tokio::test]
async fn non_frozen_udt_fields_keep_their_timestamps() {
    let address = || {
        Value::Udt(Box::new(UdtValue {
            type_name: "address".to_string(),
            keyspace: "liv".to_string(),
            fields: ["street", "city"]
                .map(|name| UdtField {
                    name: name.to_string(),
                    value: Some(Value::text(name.to_string())),
                })
                .to_vec(),
        }))
    };
    let update = write_one("u", address(), 100, false);
    let insert = write_one("u", address(), 100, true);
    let update_v = write_one("v", Value::text("u".to_string()), 200, false);
    let insert_v = write_one("v", Value::text("i".to_string()), 200, true);
    let alone = want(&[("u", 2, 100)]);
    let with_v = want(&[("u", 2, 100), ("v", 1, 200)]);
    let cases = [
        ("update", vec![update.clone()], &alone),
        ("update-updatev", vec![update.clone(), update_v], &with_v),
        ("update-insertv", vec![update, insert_v.clone()], &with_v),
        ("insert-insertv", vec![insert, insert_v], &with_v),
    ];
    let mut failures = Vec::new();
    for (name, steps, expected) in cases {
        run(
            udt_table,
            &format!("u-{name}"),
            &steps,
            expected,
            &mut failures,
        )
        .await;
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A row with no liveness has no row timestamp for `WRITETIME(collection)` to report.
#[cfg(feature = "cli-helpers")]
#[tokio::test]
async fn writetime_of_a_collection_in_a_marker_less_row_is_its_elements() {
    use cqlite_core::ingestion::{ingest, IngestionConfig};

    let mut t = Table::with_ddl(COLLECTIONS);
    t.exec(&["UPDATE liv.t USING TIMESTAMP 100 SET m = {'a': 1} WHERE pk = 1 AND ck = 1"])
        .flush()
        .await;
    let data = t.dir.path().join("data");
    let schema = data.join("schema.cql");
    std::fs::write(&schema, COLLECTIONS).expect("schema file");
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
        .execute("SELECT WRITETIME(m) FROM liv.t")
        .await
        .expect("SELECT");
    let got: Vec<_> = result
        .rows
        .iter()
        .map(|r| r.values.get("writetime(m)"))
        .collect();
    assert_eq!(got, [Some(&Value::BigInt(100))]);
}
