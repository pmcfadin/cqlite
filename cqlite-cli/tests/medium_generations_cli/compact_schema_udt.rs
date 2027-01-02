//! `cqlite compact` table selection where a UDT is involved (issue #4753): the header's
//! `UserType(..)` must be the declared type, by keyspace, name, field names and field types.
//! Cassandra 5.0.8-written fixtures in `test-data/fixtures/issue_4753/`.

#![cfg(feature = "write-support")]

use tempfile::TempDir;

use crate::compact_schema_types::{assert_compacts, assert_refused, compact, copied, inputs, text};

const ADDR: &str = "CREATE TYPE ro.addr (n int, s text);";
const WRAPPER: &str = "CREATE TYPE ro.wrapper (a frozen<addr>, n int);";
const HOME: &str = "CREATE TYPE ro.home_addr (n int, s text);";

fn nested(table: &str, udt: &str) -> String {
    format!("CREATE TABLE ro.{table} (pk int, ck int, v frozen<{udt}>, PRIMARY KEY (pk, ck));")
}

/// The `containers` fixture's table with every UDT column of type `udt`.
fn containers(table: &str, udt: &str, key: &str) -> String {
    format!(
        "CREATE TABLE ro.{table} (pk int, ck int, f frozen<{udt}>, l list<frozen<{udt}>>, \
         m map<{key}, frozen<{udt}>>, u {udt}, PRIMARY KEY (pk, ck));"
    )
}

/// A UDT named inside the header's definition of another one is not the column's type.
#[test]
fn a_nested_udts_name_does_not_make_it_the_columns_type() {
    let tmp = TempDir::new().expect("tmp");
    let (inner, outer) = (nested("inner_t", "addr"), nested("t", "wrapper"));
    let only = format!("{ADDR}\n{WRAPPER}\n{inner}\n");
    assert_refused(tmp.path(), &inputs("nested"), "only.cql", &only, &["'v'"]);
    for (name, first, second) in [
        ("inner-first.cql", &inner, &outer),
        ("outer-first.cql", &outer, &inner),
    ] {
        let schema = format!("{ADDR}\n{WRAPPER}\n{first}\n{second}\n");
        assert_compacts(tmp.path(), &inputs("nested"), "t", name, &schema);
    }
}

/// One UDT name inside another (`addr`, `home_addr`), with identical fields.
#[test]
fn a_udt_name_contained_in_another_is_another_type() {
    let tmp = TempDir::new().expect("tmp");
    let input = inputs("containers");
    let (short, long) = (
        containers("a", "addr", "text"),
        containers("t", "home_addr", "text"),
    );
    let only = format!("{ADDR}\n{short}\n");
    assert_refused(
        tmp.path(),
        &input,
        "only.cql",
        &only,
        &["'f'", "'l'", "'m'", "'u'"],
    );
    for (name, first, second) in [
        ("short-first.cql", &short, &long),
        ("long-first.cql", &long, &short),
    ] {
        let schema = format!("{ADDR}\n{HOME}\n{first}\n{second}\n");
        assert_compacts(tmp.path(), &input, "t", name, &schema);
    }
}

#[test]
fn a_udt_that_differs_from_the_headers_is_refused() {
    let tmp = TempDir::new().expect("tmp");
    let table = containers("t", "home_addr", "text");
    for (name, fields) in [
        ("field-name.cql", "n int, street text"),
        ("field-type.cql", "n bigint, s text"),
        ("field-order.cql", "s text, n int"),
        ("field-missing.cql", "n int"),
    ] {
        let schema = format!("CREATE TYPE ro.home_addr ({fields});\n{table}\n");
        assert_refused(tmp.path(), &inputs("containers"), name, &schema, &["'f'"]);
    }
    let keyspace = format!("CREATE TYPE other.home_addr (n int, s text);\n{table}\n");
    assert_refused(
        tmp.path(),
        &inputs("containers"),
        "ks.cql",
        &keyspace,
        &["'f'"],
    );
    let key = format!("{HOME}\n{}\n", containers("t", "home_addr", "int"));
    assert_refused(tmp.path(), &inputs("containers"), "key.cql", &key, &["'m'"]);
    // A field added to the type after the inputs were written is ordinary evolution.
    let added = format!("CREATE TYPE ro.home_addr (n int, s text, extra int);\n{table}\n");
    assert_compacts(tmp.path(), &inputs("containers"), "t", "added.cql", &added);
}

#[test]
fn a_udt_in_a_composite_partition_key_is_accepted() {
    let tmp = TempDir::new().expect("tmp");
    let table = "CREATE TABLE ro.t (pk int, k frozen<addr>, ck int, v text, \
                 PRIMARY KEY ((pk, k), ck));";
    let schema = format!("{ADDR}\n{table}\n");
    assert_compacts(tmp.path(), &inputs("cpk"), "t", "cpk.cql", &schema);
}

/// Generation 2 and 3 of one directory, from two fixtures.
fn two_inputs(root: &std::path::Path, first: &str, second: &str) -> std::path::PathBuf {
    let dir = copied(root, first, &format!("{first}-{second}"));
    for entry in std::fs::read_dir(inputs(second)).expect("fixture dir") {
        let entry = entry.expect("entry");
        let name = entry
            .file_name()
            .to_string_lossy()
            .replace("nb-2-", "nb-3-");
        std::fs::copy(entry.path(), dir.join(name)).expect("copy");
    }
    dir
}

const KEYED: &str =
    "CREATE TABLE ro.t (pk int, k frozen<addr>, ck int, v text, PRIMARY KEY ((pk, k), ck));";

#[test]
fn inputs_whose_key_udts_differ_are_refused_naming_both() {
    let tmp = TempDir::new().expect("tmp");
    let schema = format!("{ADDR}\n{KEYED}\n");
    let needles = [
        "nb-2-big-Data.db",
        "nb-3-big-Data.db",
        "LongType",
        "Int32Type",
    ];
    for (name, first, second) in [
        ("old-first.cql", "cpk", "cpk_retyped"),
        ("new-first.cql", "cpk_retyped", "cpk"),
    ] {
        let dir = two_inputs(tmp.path(), first, second);
        assert_refused(tmp.path(), &dir, name, &schema, &needles);
    }
}

#[test]
fn a_renamed_field_in_a_key_udt_compacts_in_either_order() {
    let tmp = TempDir::new().expect("tmp");
    let schema = format!("CREATE TYPE ro.addr (n int, label text);\n{KEYED}\n");
    for (name, first, second) in [
        ("old-first.cql", "cpk", "cpk_renamed"),
        ("new-first.cql", "cpk_renamed", "cpk"),
    ] {
        let dir = two_inputs(tmp.path(), first, second);
        let out = tmp.path().join(format!("out-{name}"));
        let o = compact(&dir, &out, name, &schema);
        assert!(o.status.success(), "{}", text(&o));
    }
}

#[test]
fn a_lexical_uuid_is_not_ordered_as_a_uuid() {
    let tmp = TempDir::new().expect("tmp");
    let cql = "CREATE TABLE ro.t (pk int, ck uuid, v text, PRIMARY KEY (pk, ck));";
    assert_refused(
        tmp.path(),
        &inputs("lexical"),
        "lexical.cql",
        cql,
        &["'ck'", "lexicaluuid"],
    );
}
