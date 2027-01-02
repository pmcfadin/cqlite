//! Issue #4746: what assigning `null` writes (Cassandra 5.0.8 `cql3/Constants.java`
//! `Setter.execute` and the collection/UDT setters).

use std::collections::HashSet;

use super::builders::insert_to_mutation;
use super::delta_helpers::wall_clock_local_deletion_time;
use super::row_liveness::column_of;
use crate::cql::{CqlInsert, CqlInsertValues};
use crate::schema::{is_udt_identifier, CqlType, TableSchema};
use crate::storage::sstable::writer::data_writer::is_complex_column;
use crate::storage::write_engine::mutation::{CellOperation, Mutation};
use crate::types::Value;
use crate::Error;

/// Turn every `column = null` in `operations` into the tombstone Cassandra writes: a cell
/// tombstone for a single-cell column (frozen collections and UDTs included), and for a
/// multi-cell one the complex deletion its `Setter` states, one microsecond before the
/// statement's `timestamp_micros` (`setComplexDeletionTimeForOverwrite`, #4739).
pub(super) fn assign(
    operations: &mut [CellOperation],
    schema: &TableSchema,
    timestamp_micros: i64,
) {
    let local_deletion_time = wall_clock_local_deletion_time();
    for op in operations {
        let CellOperation::Write {
            column,
            value: Value::Null,
        } = op
        else {
            continue;
        };
        let column = std::mem::take(column);
        *op = if is_multi_cell(schema, &column) {
            CellOperation::ComplexDeletion {
                column,
                marked_for_delete_at: timestamp_micros.saturating_sub(1),
                local_deletion_time,
            }
        } else {
            CellOperation::Delete {
                column,
                local_deletion_time: Some(local_deletion_time),
            }
        };
    }
}

/// Non-frozen list, set, map or UDT.
fn is_multi_cell(schema: &TableSchema, column: &str) -> bool {
    schema.get_column(column).is_some_and(|c| {
        if is_complex_column(&c.data_type) {
            return true;
        }
        match super::type_cache::cached_parse(&c.data_type) {
            Ok(CqlType::Udt(..)) => true,
            // A bare UDT name parses as `Custom`; `frozen<name>` parses as `Frozen`.
            // So does a scalar spelled as its marshal class; a marshal UDT is `UserType(...)`,
            // which `is_complex_column` already took.
            Ok(CqlType::Custom(name)) => {
                let name = name.strip_prefix("udt:").unwrap_or(&name);
                !name.starts_with("org.apache.cassandra.db.marshal.") && is_udt_identifier(name)
            }
            _ => false,
        }
    })
}

/// [`insert_to_mutation`] with the `INSERT JSON` default applied.
///
/// Under `DEFAULT NULL`, Cassandra's default, every non-key column the document does not name is
/// null (`cql3/Json.java` `DelayedColumnValue.bind`), static columns included. The key columns
/// are all present: `insert_to_mutation` rejects a document that omits one.
pub(super) fn insert_with_default(
    insert: &CqlInsert,
    schema: &TableSchema,
    default_unset: bool,
) -> Result<Mutation, Error> {
    let mut mutation = insert_to_mutation(insert, schema)?;
    if default_unset || !matches!(insert.values, CqlInsertValues::Json(_)) {
        return Ok(mutation);
    }
    let named: HashSet<&str> = mutation.operations.iter().filter_map(column_of).collect();
    let mut omitted: Vec<CellOperation> = schema
        .columns
        .iter()
        .filter(|c| !named.contains(c.name.as_str()))
        .filter(|c| !schema.is_partition_key(&c.name) && !schema.is_clustering_key(&c.name))
        .map(|c| CellOperation::Write {
            column: c.name.clone(),
            value: Value::Null,
        })
        .collect();
    assign(&mut omitted, schema, mutation.timestamp_micros);
    mutation.operations.append(&mut omitted);
    Ok(mutation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::cql_parser::parse_cql_schema;

    /// A scalar spelled as its `org.apache.cassandra.db.marshal` class is not a UDT.
    #[test]
    fn a_marshal_scalar_takes_a_cell_tombstone() {
        let scalars = [
            "AsciiType",
            "BooleanType",
            "ByteType",
            "BytesType",
            "CounterColumnType",
            "DateType",
            "DecimalType",
            "DoubleType",
            "DurationType",
            "EmptyType",
            "FloatType",
            "InetAddressType",
            "Int32Type",
            "IntegerType",
            "LexicalUUIDType",
            "LongType",
            "ShortType",
            "SimpleDateType",
            "TimeType",
            "TimeUUIDType",
            "TimestampType",
            "UTF8Type",
            "UUIDType",
        ];
        let mut schema =
            parse_cql_schema("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)").expect("parse DDL");
        let mut refused = Vec::new();
        for scalar in scalars {
            let marshal = format!("org.apache.cassandra.db.marshal.{scalar}");
            for column in schema.columns.iter_mut().filter(|c| c.name == "v") {
                column.data_type = marshal.clone();
            }
            let mut ops = [CellOperation::Write {
                column: "v".to_string(),
                value: Value::Null,
            }];
            assign(&mut ops, &schema, 100);
            if !matches!(ops[0], CellOperation::Delete { .. }) {
                refused.push(marshal);
            }
        }
        assert!(refused.is_empty(), "{refused:#?}");
    }

    /// A non-frozen UDT is deleted as a whole like a collection; a frozen one is one cell.
    #[test]
    fn a_non_frozen_udt_takes_a_complex_deletion() {
        let schema = parse_cql_schema(
            "CREATE TABLE ks.t (pk int PRIMARY KEY, a address, f frozen<address>)",
        )
        .expect("parse DDL");
        let mut ops = ["a", "f"].map(|column| CellOperation::Write {
            column: column.to_string(),
            value: Value::Null,
        });
        assign(&mut ops, &schema, 200);
        assert!(
            matches!(
                &ops,
                [
                    CellOperation::ComplexDeletion { column: a, marked_for_delete_at: 199, .. },
                    CellOperation::Delete { column: f, .. },
                ] if a == "a" && f == "f"
            ),
            "{ops:?}"
        );
    }
}
