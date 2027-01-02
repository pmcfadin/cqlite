//! The operations a collection assignment lowers to (#4739).
//!
//! An append or prepend adds cells and writes no deletion (#4739): Cassandra
//! `cassandra-5.0.8` `cql3/Sets.java` `Adder.execute`, `Lists.java` `Appender` /
//! `Prepender` and `Maps.java` `Putter` only call `addCell`; only the `Setter`s
//! call `setComplexDeletionTimeForOverwrite`. A whole `Write` means assignment,
//! so it must not stand for any of them.

use super::{convert_cql_to_mutation, update_to_mutation};
use crate::cql::ast::{
    CqlAssignment, CqlAssignmentOperator, CqlBinaryOperator, CqlCollectionLiteral, CqlExpression,
    CqlIdentifier, CqlLiteral, CqlTable, CqlUpdate,
};
use crate::schema::{Column, KeyColumn, TableSchema};
use crate::storage::write_engine::mutation::{CellOperation, Mutation};
use crate::types::Value;

fn schema() -> TableSchema {
    let column = |name: &str, data_type: &str| Column {
        name: name.into(),
        data_type: data_type.into(),
        nullable: name != "id",
        default: None,
        is_static: false,
    };
    TableSchema {
        keyspace: "test_ks".into(),
        table: "test_table".into(),
        partition_keys: vec![KeyColumn {
            name: "id".into(),
            data_type: "int".into(),
            position: 0,
        }],
        clustering_keys: vec![],
        columns: vec![
            column("id", "int"),
            column("list_col", "list<text>"),
            column("set_col", "set<int>"),
            column("map_col", "map<text,int>"),
        ],
        comments: Default::default(),
        dropped_columns: Default::default(),
    }
}

fn assert_element_cells(mutation: &Mutation, column_name: &str, values: &[Option<Value>]) {
    let cells: Vec<Option<Value>> = mutation
        .operations
        .iter()
        .map(|op| match op {
            CellOperation::WriteComplexElement {
                column,
                value,
                is_deleted: false,
                ..
            } => {
                assert_eq!(column, column_name);
                value.clone()
            }
            other => panic!("expected a live element cell, got {other:?}"),
        })
        .collect();
    assert_eq!(cells, values);
}

#[test]
fn add_assign_adds_element_cells() {
    for (assignment, column, value) in [
        (
            "list_col += ['hello']",
            "list_col",
            Some(Value::Text("hello".into())),
        ),
        ("set_col += {42}", "set_col", None),
        ("map_col += {'key': 1}", "map_col", Some(Value::Integer(1))),
    ] {
        let sql = format!("UPDATE test_ks.test_table SET {assignment} WHERE id = 1");
        let result = convert_cql_to_mutation(&sql, &schema());
        assert!(result.is_ok(), "{sql}: {:?}", result.err());
        if let Ok(mutation) = result {
            assert_element_cells(&mutation, column, &[value]);
        }
    }
}

/// The CQL mutation parser does not produce `ListPrepend`, so the AST is built.
#[test]
fn list_prepend_adds_element_cells() {
    let update = CqlUpdate {
        table: CqlTable::with_keyspace("test_ks", "test_table"),
        using: None,
        assignments: vec![CqlAssignment {
            column: CqlIdentifier::new("list_col"),
            operator: CqlAssignmentOperator::ListPrepend,
            value: CqlExpression::Literal(CqlLiteral::Collection(CqlCollectionLiteral::List(
                vec![CqlLiteral::String("first".into())],
            ))),
        }],
        where_clause: CqlExpression::Binary {
            left: Box::new(CqlExpression::Column(CqlIdentifier::new("id"))),
            operator: CqlBinaryOperator::Eq,
            right: Box::new(CqlExpression::Literal(CqlLiteral::Integer(1))),
        },
        if_condition: None,
    };
    let result = update_to_mutation(&update, &schema());
    assert!(result.is_ok(), "{:?}", result.err());
    if let Ok(mutation) = result {
        assert_element_cells(&mutation, "list_col", &[Some(Value::Text("first".into()))]);
    }
}

/// `SET col = null` is the overwrite deletion itself, one microsecond older
/// than the statement, not a `Write` of null that a later rewrite could turn
/// into a deletion at the statement's own timestamp.
#[test]
fn update_to_null_is_a_complex_deletion() {
    let sql = "UPDATE test_ks.test_table USING TIMESTAMP 100 SET set_col = null WHERE id = 1";
    let result = convert_cql_to_mutation(sql, &schema());
    assert!(result.is_ok(), "{:?}", result.err());
    if let Ok(mutation) = result {
        assert!(
            matches!(
                mutation.operations.as_slice(),
                [CellOperation::ComplexDeletion { column, marked_for_delete_at: 99, .. }]
                    if column == "set_col"
            ),
            "{:?}",
            mutation.operations
        );
    }
}
