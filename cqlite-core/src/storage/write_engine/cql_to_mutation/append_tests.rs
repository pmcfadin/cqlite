//! The operations a collection assignment lowers to (#4739).
//!
//! An append or prepend adds cells and writes no deletion (#4739): Cassandra
//! `cassandra-5.0.8` `cql3/Sets.java` `Adder.execute`, `Lists.java` `Appender` /
//! `Prepender` and `Maps.java` `Putter` only call `addCell`; only the `Setter`s
//! call `setComplexDeletionTimeForOverwrite`. A whole `Write` means assignment,
//! so it must not stand for any of them.

use super::{batch_to_mutations, convert_cql_to_mutation, update_to_mutation};
use crate::cql::ast::{
    CqlAssignment, CqlAssignmentOperator, CqlBatch, CqlBatchStatement, CqlBatchType,
    CqlBinaryOperator, CqlCollectionLiteral, CqlExpression, CqlIdentifier, CqlLiteral, CqlTable,
    CqlUpdate,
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

/// `UPDATE test_ks.test_table SET list_col <operator> [value] WHERE id = <id>`.
fn list_update(id: i64, operator: CqlAssignmentOperator, value: i64) -> CqlBatchStatement {
    CqlBatchStatement::Update(CqlUpdate {
        table: CqlTable::with_keyspace("test_ks", "test_table"),
        using: None,
        assignments: vec![CqlAssignment {
            column: CqlIdentifier::new("list_col"),
            operator,
            value: CqlExpression::Literal(CqlLiteral::Collection(CqlCollectionLiteral::List(
                vec![CqlLiteral::String(value.to_string())],
            ))),
        }],
        where_clause: CqlExpression::Binary {
            left: Box::new(CqlExpression::Column(CqlIdentifier::new("id"))),
            operator: CqlBinaryOperator::Eq,
            right: Box::new(CqlExpression::Literal(CqlLiteral::Integer(id))),
        },
        if_condition: None,
    })
}

/// The 60-bit time of a version 1 UUID, which is what orders list cells.
fn uuid_time(path: &[u8]) -> u64 {
    let field = |range: std::ops::Range<usize>| {
        path[range]
            .iter()
            .fold(0u64, |n, b| (n << 8) | u64::from(*b))
    };
    ((field(6..8) & 0x0fff) << 48) | (field(4..6) << 32) | field(0..4)
}

/// Assignment and append paths rise, and prepend paths fall, in statement
/// order, however many are made within one millisecond.
#[test]
fn list_paths_are_made_in_statement_order() {
    use CqlAssignmentOperator::{Assign, ListAppend, ListPrepend};
    let statements: Vec<_> = (0..3_000)
        .map(|i| {
            let operator = match i % 3 {
                0 => Assign,
                1 => ListAppend,
                _ => ListPrepend,
            };
            list_update(i64::from(i % 2 == 0), operator, i)
        })
        .collect();
    let batch = CqlBatch {
        batch_type: CqlBatchType::Logged,
        using: None,
        statements,
    };
    let mutations = batch_to_mutations(&batch, &[], &schema());
    assert!(mutations.is_ok(), "{:?}", mutations.err());
    let times: Vec<u64> = mutations
        .unwrap_or_default()
        .iter()
        .flat_map(|m| &m.operations)
        .filter_map(|op| match op {
            CellOperation::WriteComplexElement { cell_path, .. } => Some(uuid_time(cell_path)),
            _ => None,
        })
        .collect();
    assert_eq!(times.len(), 3_000);
    let (prepended, appended): (Vec<_>, Vec<_>) =
        times.iter().enumerate().partition(|(i, _)| i % 3 == 2);
    assert!(appended.windows(2).all(|w| w[0].1 < w[1].1));
    assert!(prepended.windows(2).all(|w| w[0].1 > w[1].1));
    let newest_prepend = prepended.iter().map(|(_, t)| **t).max();
    assert!(newest_prepend < appended.first().map(|(_, t)| **t));
}
