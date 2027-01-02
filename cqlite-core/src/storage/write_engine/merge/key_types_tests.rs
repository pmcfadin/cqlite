//! Inputs of one table that type a partition-key UDT differently (issue #4753). Cassandra
//! 5.0.8-written fixtures in `test-data/fixtures/issue_4753/`.

use super::*;
use crate::schema::{udt_registry_from_cql, Column, KeyColumn};
use std::path::{Path, PathBuf};

const FIELDS: &str = "CREATE TYPE ro.addr (n int, s text);";
const RENAMED: &str = "CREATE TYPE ro.addr (n int, label text);";

/// `ro.t (pk int, k frozen<addr>, ck int, v text, PRIMARY KEY ((pk, k), ck))`.
fn schema() -> TableSchema {
    let mut schema = TableSchema::new_for_testing("ro", "t");
    let key = |name: &str, data_type: &str, position| KeyColumn {
        name: name.to_string(),
        data_type: data_type.to_string(),
        position,
    };
    schema.partition_keys = vec![key("pk", "int", 0), key("k", "frozen<addr>", 1)];
    schema.clustering_keys = vec![crate::schema::ClusteringColumn {
        name: "ck".to_string(),
        data_type: "int".to_string(),
        position: 0,
        order: crate::schema::ClusteringOrder::Asc,
    }];
    let column = |name: &str, data_type: &str| Column {
        name: name.to_string(),
        data_type: data_type.to_string(),
        nullable: true,
        default: None,
        is_static: false,
    };
    schema.columns = vec![
        column("pk", "int"),
        column("k", "frozen<addr>"),
        column("ck", "int"),
        column("v", "text"),
    ];
    schema
}

/// Copies of the fixtures as generations 2, 3, .. of one directory, in the order given.
fn inputs(dir: &Path, fixtures: &[&str]) -> Vec<PathBuf> {
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../test-data/fixtures/issue_4753/sstables");
    fixtures
        .iter()
        .zip(2..)
        .map(|(fixture, generation)| {
            for entry in std::fs::read_dir(root.join(fixture)).expect("fixture dir") {
                let entry = entry.expect("entry");
                let name = entry.file_name().to_string_lossy().into_owned();
                let component = name.strip_prefix("nb-2-big-").expect("component");
                let to = dir.join(format!("nb-{generation}-big-{component}"));
                std::fs::copy(entry.path(), to).expect("copy");
            }
            dir.join(format!("nb-{generation}-big-Data.db"))
        })
        .collect()
}

async fn compact(inputs: Vec<PathBuf>, out: &Path, types: Option<&str>) -> Result<()> {
    let registry = types.map(|cql| udt_registry_from_cql(cql, "ro"));
    super::super::compact_sstables_with_registry(
        inputs,
        out,
        &schema(),
        9,
        None,
        None,
        false,
        registry.as_ref(),
    )
    .await
    .map(|_| ())
}

fn output_statistics(out: &Path) -> Vec<u8> {
    std::fs::read(out.join("ro/t/nb-9-big-Statistics.db")).expect("output Statistics.db")
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w == needle.as_bytes())
}

#[tokio::test]
#[serial_test::serial(work_counters)]
async fn inputs_typing_the_key_differently_are_refused_in_either_order() {
    for other in ["cpk_retyped", "cpk_extra"] {
        for order in [["cpk", other], [other, "cpk"]] {
            let tmp = tempfile::tempdir().expect("tmp");
            let files = inputs(tmp.path(), &order);
            let out = tmp.path().join("out");
            let message = compact(files, &out, Some(FIELDS))
                .await
                .expect_err("two key layouts")
                .to_string();
            for needle in [
                "nb-2-big-Data.db",
                "nb-3-big-Data.db",
                "Int32Type",
                "UserType(",
            ] {
                assert!(
                    message.contains(needle),
                    "{order:?} lacks {needle}: {message}"
                );
            }
            assert!(!out.exists(), "{order:?}: nothing may be written");
        }
    }
}

#[tokio::test]
#[serial_test::serial(work_counters)]
async fn a_renamed_field_takes_the_declared_name_in_either_order() {
    // `n` and `s`, `n` and `label`, in hex.
    let label = "6c6162656c:org.apache.cassandra.db.marshal.UTF8Type";
    let s = "73:org.apache.cassandra.db.marshal.UTF8Type";
    for order in [["cpk", "cpk_renamed"], ["cpk_renamed", "cpk"]] {
        for (types, written, gone) in [(RENAMED, label, s), (FIELDS, s, label)] {
            let tmp = tempfile::tempdir().expect("tmp");
            let files = inputs(tmp.path(), &order);
            let out = tmp.path().join("out");
            compact(files, &out, Some(types)).await.expect("compact");
            let statistics = output_statistics(&out);
            assert!(contains(&statistics, written), "{order:?} {types}");
            assert!(!contains(&statistics, gone), "{order:?} {types}");
        }
        let tmp = tempfile::tempdir().expect("tmp");
        let files = inputs(tmp.path(), &order);
        let err = compact(files, &tmp.path().join("out"), None)
            .await
            .expect_err("no declared type");
        assert!(err.to_string().contains("field names differ"), "{err}");
    }
}

/// A library caller's schema with another number of key columns would write a header that does
/// not describe the key bytes.
#[tokio::test]
#[serial_test::serial(work_counters)]
async fn a_schema_with_another_number_of_key_columns_is_refused() {
    let tmp = tempfile::tempdir().expect("tmp");
    let files = inputs(tmp.path(), &["cpk"]);
    let out = tmp.path().join("out");
    let mut narrower = schema();
    narrower.partition_keys.truncate(1);
    let registry = udt_registry_from_cql(FIELDS, "ro");
    let message = super::super::compact_sstables_with_registry(
        files,
        &out,
        &narrower,
        9,
        None,
        None,
        false,
        Some(&registry),
    )
    .await
    .expect_err("two key columns, schema has one")
    .to_string();
    assert!(message.contains("2 partition key column(s)"), "{message}");
    assert!(!out.exists(), "nothing may be written");
}

#[test]
fn a_renamed_udt_in_a_vector_keeps_cassandras_separator() {
    const M: &str = "org.apache.cassandra.db.marshal.";
    // `ro.addr (n int, s text)` as a header spells it, and the same under `label`.
    let vector = |field: &str| {
        format!("{M}VectorType({M}UserType(ro,61646472,6e:{M}Int32Type,{field}:{M}UTF8Type) , 3)")
    };
    let registry = udt_registry_from_cql(RENAMED, "ro");
    assert_eq!(
        with_declared_names(&vector("73"), &registry),
        vector("6c6162656c")
    );
}
