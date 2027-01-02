//! The declared-type STRING dispatch shared by the bounded value decoder,
//! [`CellKind::from_type`] and `is_complex_column`: any letter case reaches the same
//! arm, unknown names keep their fallback, and matching a type name costs no
//! allocation.
//!
//! These pin DISPATCH only. The byte literals are fixtures for the routing question,
//! not an oracle for the format (#3042).

use super::super::{CellKind, V5CompressedLegacyParser};
use crate::schema::UdtRegistry;
use crate::types::UdtTypeDef;
use crate::{Result, Value};
use std::sync::Arc;

const MARSHAL: &str = "org.apache.cassandra.db.marshal.";

fn parser() -> V5CompressedLegacyParser {
    V5CompressedLegacyParser::new("ks".to_string(), "t".to_string(), 0, 0, None)
}

fn decode(type_str: &str, data: &[u8]) -> Result<(Value, usize)> {
    parser().parse_value_from_raw_bytes_reporting(data, type_str, "v", 0)
}

/// `[i32 count = 1][i32 len = 4][i32 7]`: a one-element frozen list or set of int.
const ONE_INT: [u8; 12] = [0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 7];

#[test]
fn scalar_names_dispatch_in_any_letter_case() {
    let int = 7i32.to_be_bytes();
    let long = 7i64.to_be_bytes();
    for (lower, data, want) in [
        ("int", &int[..], Value::Integer(7)),
        ("bigint", &long[..], Value::BigInt(7)),
        ("counter", &long[..], Value::BigInt(7)),
        ("timestamp", &long[..], Value::Timestamp(7)),
        ("time", &long[..], Value::Time(7)),
        ("smallint", &[0, 7][..], Value::SmallInt(7)),
        ("tinyint", &[7][..], Value::TinyInt(7)),
        ("boolean", &[1][..], Value::Boolean(true)),
        ("text", b"hi", Value::text("hi")),
        ("uuid", &[9; 16][..], Value::Uuid([9; 16])),
    ] {
        let title = lower[..1].to_uppercase() + &lower[1..];
        for spelling in [lower.to_string(), lower.to_uppercase(), title] {
            assert_eq!(
                decode(&spelling, data).unwrap(),
                (want.clone(), data.len()),
                "{spelling}"
            );
        }
    }
}

#[test]
fn nested_types_dispatch_in_any_letter_case() {
    let list = Value::List(vec![Value::Integer(7)]);
    let marshal_list = format!("{MARSHAL}ListType({MARSHAL}Int32Type)");
    for spelling in ["list<int>", "LIST<INT>", "List<Int>", marshal_list.as_str()] {
        assert_eq!(decode(spelling, &ONE_INT).unwrap(), (list.clone(), 12));
    }
    for spelling in [
        "frozen<list<int>>".to_string(),
        "FROZEN<LIST<INT>>".to_string(),
        format!("{MARSHAL}FrozenType({marshal_list})"),
    ] {
        assert_eq!(
            decode(&spelling, &ONE_INT).unwrap(),
            (Value::Frozen(Box::new(list.clone())), 12),
            "{spelling}"
        );
    }
}

/// This dispatch does not trim, and a name whose only near-match is a non-ASCII
/// letter is not that name: all of these are unknown types, decoded as a blob.
#[test]
fn unknown_names_fall_back_to_blob() {
    for name in [" int", "int ", "MyThing", "\u{130}nt", "\u{212A}int", ""] {
        assert_eq!(
            decode(name, &[1, 2, 3]).unwrap(),
            (Value::blob(vec![1, 2, 3]), 3),
            "{name:?}"
        );
    }
}

/// A registry UDT is looked up by its ORIGINAL spelling, never a lowercased one.
#[test]
fn registry_udt_names_stay_case_sensitive() {
    let mut registry = UdtRegistry::new();
    registry.register_udt(
        UdtTypeDef::new("ks".to_string(), "Addr".to_string()).with_field(
            "n".to_string(),
            crate::schema::CqlType::Int,
            true,
        ),
    );
    let parser = parser().with_udt_registry(registry);
    let data = [0, 0, 0, 4, 0, 0, 0, 7];
    let decode = |name| {
        parser
            .parse_value_from_raw_bytes_reporting(&data, name, "v", 0)
            .unwrap()
            .0
    };
    match decode("Addr") {
        Value::Udt(udt) => assert_eq!(udt.fields[0].value, Some(Value::Integer(7))),
        other => panic!("expected a UDT, got {other:?}"),
    }
    assert_eq!(decode("addr"), Value::blob(data.to_vec()));
}

#[test]
fn error_text_names_the_declared_type_as_before() {
    let short = decode("INT", &[1, 2]).unwrap_err().to_string();
    assert!(
        short.ends_with("Frozen element 'v': need 4 byte(s) for int, got 2"),
        "{short}"
    );
    let malformed = decode("LIST<Int", &ONE_INT).unwrap_err().to_string();
    assert!(
        malformed.ends_with("Invalid list type format: LIST<Int"),
        "{malformed}"
    );
}

#[test]
fn is_complex_column_ignores_letter_case_only() {
    let marshal = |name: &str| format!("{MARSHAL}{name}(x)");
    for (declared, want) in [
        ("list<int>".to_string(), true),
        ("SET<Text>".to_string(), true),
        ("Map<text, int>".to_string(), true),
        ("frozen<list<int>>".to_string(), false),
        ("FROZEN<LIST<INT>>".to_string(), false),
        (marshal("ListType"), true),
        (marshal("SetType"), true),
        (marshal("MapType"), true),
        (marshal("UserType"), true),
        (marshal("USERTYPE"), true),
        (marshal("FrozenType"), false),
        (marshal("TupleType"), false),
        ("int".to_string(), false),
        ("Address".to_string(), false),
        (" list<int>".to_string(), false),
        ("l\u{130}st<int>".to_string(), false),
        (String::new(), false),
    ] {
        assert_eq!(
            V5CompressedLegacyParser::is_complex_column(&declared),
            want,
            "{declared:?}"
        );
    }
}

/// The stored string is the full Unicode lowercasing, not an ASCII one.
#[test]
fn complex_kind_stores_the_unicode_lowercased_type() {
    for declared in ["FROZEN<\u{c9}tat>", "\u{212A}ind", " INT", "MyType"] {
        assert_eq!(
            CellKind::from_type(declared),
            CellKind::Complex(Arc::from(declared.to_lowercase().as_str())),
            "{declared:?}"
        );
    }
}

/// A schema keeps the letter case it was written in, so both spellings must be
/// matched in place on the per-value and per-column paths.
#[cfg(all(feature = "state_machine", not(feature = "dhat-heap")))]
#[test]
fn type_names_dispatch_without_allocating() {
    use crate::test_alloc_probe::measure;

    let parser = parser();
    for (lower, width) in [
        ("int", 4),
        ("bigint", 8),
        ("timestamp", 8),
        ("date", 4),
        ("boolean", 1),
        ("double", 8),
        ("uuid", 16),
    ] {
        let data = vec![1u8; width];
        for name in [lower.to_string(), lower.to_uppercase()] {
            let (allocs, decoded) =
                measure(|| parser.parse_value_from_raw_bytes_reporting(&data, &name, "v", 0));
            assert_eq!(decoded.unwrap().1, width, "{name}");
            assert_eq!(allocs, 0, "decoding {name}");

            let (allocs, kind) = measure(|| CellKind::from_type(&name));
            assert!(!matches!(kind, CellKind::Complex(_)), "{name}");
            assert_eq!(allocs, 0, "CellKind::from_type({name})");
        }
    }
    for (name, want) in [
        ("int", false),
        ("INT", false),
        ("list<int>", true),
        ("MAP<TEXT, INT>", true),
        ("frozen<a>", false),
    ] {
        let (allocs, complex) = measure(|| V5CompressedLegacyParser::is_complex_column(name));
        assert_eq!((allocs, complex), (0, want), "is_complex_column({name})");
    }
}
