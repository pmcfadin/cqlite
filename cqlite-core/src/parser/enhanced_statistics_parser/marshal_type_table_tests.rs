//! Every marshal class a header can name, against the CQL type Cassandra 5.0.8 gives it
//! (`cql3/CQL3Type.java` `Native`, and each class's `asCQL3Type`) (issue #4753).

use super::marshal_type::convert_marshal_type_to_cql_checked;

const PACKAGE: &str = "org.apache.cassandra.db.marshal.";

const NATIVE: [(&str, &str); 24] = [
    ("AsciiType", "ascii"),
    ("LongType", "bigint"),
    ("BytesType", "blob"),
    ("BooleanType", "boolean"),
    ("CounterColumnType", "counter"),
    ("SimpleDateType", "date"),
    ("DecimalType", "decimal"),
    ("DoubleType", "double"),
    ("DurationType", "duration"),
    ("EmptyType", "empty"),
    ("FloatType", "float"),
    ("InetAddressType", "inet"),
    ("Int32Type", "int"),
    ("ShortType", "smallint"),
    ("UTF8Type", "text"),
    ("TimeType", "time"),
    ("TimestampType", "timestamp"),
    ("TimeUUIDType", "timeuuid"),
    ("ByteType", "tinyint"),
    ("UUIDType", "uuid"),
    ("IntegerType", "varint"),
    // Not in `Native`: `DateType.asCQL3Type()` is TIMESTAMP (the legacy 8-byte millis type).
    ("DateType", "timestamp"),
    // Orders as a `timeuuid` does. `LexicalUUIDType` does not order as `uuid` and has no CQL
    // type, so it keeps its own name.
    ("LegacyTimeUUIDType", "timeuuid"),
    (
        "VectorType(org.apache.cassandra.db.marshal.FloatType , 3)",
        "vector<float, 3>",
    ),
];

fn converted(marshal: &str) -> String {
    convert_marshal_type_to_cql_checked(marshal).expect("convertible")
}

#[test]
fn every_marshal_type_maps_to_its_cql_type() {
    for (class, cql) in NATIVE {
        assert_eq!(converted(&format!("{PACKAGE}{class}")), cql, "{class}");
    }
}

#[test]
fn wrapped_marshal_types_map_their_arguments() {
    let p = PACKAGE;
    for (marshal, cql) in [
        (format!("{p}ReversedType({p}DateType)"), "timestamp"),
        (format!("{p}ListType({p}IntegerType)"), "list<varint>"),
        (format!("{p}SetType({p}DateType)"), "set<timestamp>"),
        (
            format!("{p}MapType({p}IntegerType,{p}SimpleDateType)"),
            "map<varint, date>",
        ),
        (
            format!("{p}FrozenType({p}ListType({p}IntegerType))"),
            "frozen<list<varint>>",
        ),
        (
            format!("{p}TupleType({p}IntegerType,{p}DateType)"),
            "tuple<varint, timestamp>",
        ),
        (
            format!("{p}CompositeType({p}IntegerType,{p}UTF8Type)"),
            "composite<varint, text>",
        ),
    ] {
        assert_eq!(converted(&marshal), cql, "{marshal}");
    }
}

#[test]
fn a_composite_is_converted_in_the_bare_spelling_and_validated_like_the_qualified_one() {
    assert_eq!(
        converted("CompositeType(IntegerType,UTF8Type)"),
        "composite<varint, text>"
    );
    for composite in [
        "CompositeType",
        "org.apache.cassandra.db.marshal.CompositeType",
    ] {
        let hidden = format!("{composite}(TupleType(Int32Type)x)");
        assert!(
            convert_marshal_type_to_cql_checked(&hidden).is_err(),
            "{hidden}"
        );
    }
}

#[test]
fn a_composite_with_an_empty_component_is_refused() {
    let p = PACKAGE;
    for arguments in [
        format!("{p}Int32Type,,{p}UTF8Type"),
        format!(",{p}Int32Type"),
        format!("{p}Int32Type,"),
        String::new(),
    ] {
        let marshal = format!("{p}CompositeType({arguments})");
        assert!(
            convert_marshal_type_to_cql_checked(&marshal).is_err(),
            "{marshal}"
        );
    }
}
