//! `cqlite compact` table selection where a UDT is involved (issue #4753): the header's
//! `UserType(..)` must be the declared type, by keyspace, name and field types in order. Field names may
//! differ: `ALTER TYPE .. RENAME` changes them and no byte.
//! Cassandra 5.0.8-written fixtures in `test-data/fixtures/issue_4753/`.

#![cfg(feature = "write-support")]

use tempfile::TempDir;

use crate::compact_schema_types::{
    assert_compacts, assert_refused, compact, copied, inputs, rows, text,
};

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
    // A renamed field is the same field.
    let renamed = format!("CREATE TYPE ro.home_addr (n int, street text);\n{table}\n");
    let out = tmp.path().join("out-renamed.cql");
    let o = compact(&inputs("containers"), &out, "renamed.cql", &renamed);
    assert!(o.status.success(), "{}", text(&o));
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

/// `udt_before_rename` and `udt_after_rename`'s table, with `ro.addr`'s second field as `field`.
fn renamed_schema(field: &str) -> String {
    format!(
        "CREATE TYPE ro.addr (n int, {field} text);\n\
         CREATE TABLE ro.t (pk int, ck int, st frozen<addr> static, f frozen<addr>, \
         l list<frozen<addr>>, u addr, PRIMARY KEY (pk, ck));\n"
    )
}

/// `ALTER TYPE .. RENAME` changes no byte, so a schema on either side of it fits an input from
/// either side.
#[test]
fn a_renamed_field_in_a_column_udt_compacts_with_either_name() {
    let tmp = TempDir::new().expect("tmp");
    for (name, input, field) in [
        ("old-input-new-name.cql", "udt_before_rename", "label"),
        ("new-input-old-name.cql", "udt_after_rename", "s"),
    ] {
        let out = tmp.path().join(format!("out-{name}"));
        let o = compact(&inputs(input), &out, name, &renamed_schema(field));
        assert!(o.status.success(), "{name}: {}", text(&o));
    }
}

#[test]
fn inputs_from_both_sides_of_a_rename_compact_together() {
    let tmp = TempDir::new().expect("tmp");
    for (first, second) in [
        ("udt_before_rename", "udt_after_rename"),
        ("udt_after_rename", "udt_before_rename"),
    ] {
        let dir = two_inputs(tmp.path(), first, second);
        for field in ["s", "label"] {
            let name = format!("{first}-{field}.cql");
            let schema = renamed_schema(field);
            let out = tmp.path().join(format!("out-{name}"));
            let o = compact(&dir, &out, &name, &schema);
            assert!(o.status.success(), "{name}: {}", text(&o));
            let path = tmp.path().join(format!("read-{name}"));
            std::fs::write(&path, &schema).expect("write read schema");
            // Each output partition reads as its own input does, under the schema's names.
            let written = rows(&out, &path);
            let written = written.as_array().expect("rows");
            let mut expected = 0;
            for source in [first, second] {
                let source = rows(&inputs(source), &path).to_string();
                let renamed = source
                    .replace(", s: ", &format!(", {field}: "))
                    .replace(", label: ", &format!(", {field}: "));
                let source: serde_json::Value = serde_json::from_str(&renamed).expect("rows");
                for row in source.as_array().expect("rows") {
                    assert!(written.contains(row), "{name}: {row} not in {written:?}");
                    expected += 1;
                }
            }
            assert_eq!(written.len(), expected, "{name}");
        }
    }
}

/// `ALTER TYPE` is not applied to the file's `CREATE TYPE`s, and the refusal says so.
#[test]
fn a_field_added_by_alter_type_is_named_as_unread() {
    let tmp = TempDir::new().expect("tmp");
    let schema = format!(
        "CREATE TYPE ro.addr (n int);\n-- added later\nALTER TYPE ro.addr ADD s text;\n{WRAPPER}\n{}\n",
        nested("t", "wrapper")
    );
    let needles = ["'v'", "ALTER TYPE", "CREATE TYPE"];
    assert_refused(
        tmp.path(),
        &inputs("nested"),
        "alter.cql",
        &schema,
        &needles,
    );
}

/// Expanding such a type would not end, or would exhaust memory.
#[test]
fn a_type_that_cannot_be_expanded_is_refused() {
    let tmp = TempDir::new().expect("tmp");
    let table = nested("t", "wrapper");
    let cyclic = "CREATE TYPE ro.a (w frozen<b>, x frozen<b>);\n\
                  CREATE TYPE ro.b (y frozen<a>, z list<frozen<a>>);";
    // Twenty types, each holding two of the next: a million leaves.
    let wide: String = (0..20)
        .map(|i| {
            format!(
                "CREATE TYPE ro.t{i} (a frozen<t{n}>, b frozen<t{n}>);\n",
                n = i + 1
            )
        })
        .collect::<String>()
        + "CREATE TYPE ro.t20 (n int);";
    for (name, types, needle) in [
        ("cyclic.cql", cyclic.to_string(), "refers to itself"),
        ("wide.cql", wide, "expands to more than"),
    ] {
        let schema = format!("{ADDR}\n{WRAPPER}\n{types}\n{table}\n");
        assert_refused(tmp.path(), &inputs("nested"), name, &schema, &[needle]);
    }
}

/// A comment is not part of the statement it sits in.
#[test]
fn comments_are_not_read_as_names() {
    let tmp = TempDir::new().expect("tmp");
    // The quoted word would keep `Addr` from folding to `addr`.
    let schema = format!(
        "-- the \"Addr\" type\nCREATE TYPE ro.Addr (n int, s text);\n{WRAPPER}\n{}\n",
        nested("t", "wrapper")
    );
    assert_compacts(tmp.path(), &inputs("nested"), "t", "folded.cql", &schema);
    let broken = "-- users table\n/* old */ CREATE TABLE ro.broken (pk int PRIMARY KEY, v map<);";
    assert_refused(
        tmp.path(),
        &inputs("nested"),
        "broken.cql",
        broken,
        &["did not parse", "ro.broken"],
    );
}

/// The UDT registry reads the file's names the same way the table selection does.
#[test]
fn unquoted_udt_names_in_any_case_settle_a_renamed_key_field() {
    let tmp = TempDir::new().expect("tmp");
    let schema = "CREATE TYPE RO.Addr (N int, Label text);\n\
                  CREATE TABLE RO.T (pk int, k frozen<Addr>, ck int, v text, \
                  PRIMARY KEY ((pk, k), ck));\n";
    let dir = two_inputs(tmp.path(), "cpk", "cpk_renamed");
    let out = tmp.path().join("out");
    let o = compact(&dir, &out, "upper.cql", schema);
    assert!(o.status.success(), "{}", text(&o));
    let written = std::fs::read_dir(out.join("ro/t"))
        .expect("output under ro/t")
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.to_string_lossy().ends_with("-Statistics.db"))
        .expect("output Statistics.db");
    let statistics = std::fs::read(written).expect("read Statistics.db");
    // `label` in hex, as the output header spells it.
    let label = b"6c6162656c:";
    assert!(statistics.windows(label.len()).any(|w| w == label));
}
