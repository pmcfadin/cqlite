//! Issue #4746: what assigning `null` writes (Cassandra 5.0.8 `cql3/Constants.java`
//! `Setter.execute` and the collection/UDT setters).

use std::collections::HashSet;

use super::builders::insert_to_mutation;
use super::delta_helpers::wall_clock_local_deletion_time;
use crate::cql::{CqlInsert, CqlInsertValues};
use crate::schema::{is_udt_identifier, CqlType, TableSchema};
use crate::storage::sstable::writer::data_writer::is_complex_column;
use crate::storage::write_engine::mutation::{CellOperation, Mutation};
use crate::types::Value;
use crate::Error;

/// Turn every `column = null` in `operations` into the cell tombstone Cassandra writes for a
/// single-cell column (frozen collections and UDTs included).
///
/// A multi-cell column needs a complex deletion, which is not written yet (#4748), so the
/// statement is refused: dropping the assignment would report a delete that never happened.
/// `hint` ends the error message.
pub(super) fn assign(
    operations: &mut [CellOperation],
    schema: &TableSchema,
    hint: &str,
) -> Result<(), Error> {
    let local_deletion_time = Some(wall_clock_local_deletion_time());
    for op in operations {
        let CellOperation::Write {
            column,
            value: Value::Null,
        } = op
        else {
            continue;
        };
        if is_multi_cell(schema, column) {
            return Err(Error::UnsupportedFormat(format!(
                "Column '{column}': deleting a non-frozen collection or UDT is not supported \
                 yet, and nothing was applied{hint}"
            )));
        }
        *op = CellOperation::Delete {
            column: std::mem::take(column),
            local_deletion_time,
        };
    }
    Ok(())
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
/// null (`cql3/Json.java` `DelayedColumnValue.bind`), static columns included. Without a
/// clustering key on a clustering table there is no row, so only statics apply.
pub(super) fn insert_with_default(
    insert: &CqlInsert,
    schema: &TableSchema,
    default_unset: bool,
) -> Result<Mutation, Error> {
    let mut mutation = insert_to_mutation(insert, schema)?;
    if default_unset || !matches!(insert.values, CqlInsertValues::Json(_)) {
        return Ok(mutation);
    }
    let named: HashSet<&str> = mutation
        .operations
        .iter()
        .filter_map(|op| match op {
            CellOperation::Write { column, .. } | CellOperation::Delete { column, .. } => {
                Some(column.as_str())
            }
            _ => None,
        })
        .collect();
    let static_row_only = !schema.clustering_keys.is_empty() && mutation.clustering_key.is_none();
    let mut omitted: Vec<CellOperation> = schema
        .columns
        .iter()
        .filter(|c| !named.contains(c.name.as_str()))
        .filter(|c| !schema.is_partition_key(&c.name) && !schema.is_clustering_key(&c.name))
        .filter(|c| c.is_static || !static_row_only)
        .map(|c| CellOperation::Write {
            column: c.name.clone(),
            value: Value::Null,
        })
        .collect();
    assign(
        &mut omitted,
        schema,
        ". INSERT JSON deletes a column it omits under DEFAULT NULL; add DEFAULT UNSET to keep it",
    )?;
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
            if assign(&mut ops, &schema, "").is_err()
                || !matches!(ops[0], CellOperation::Delete { .. })
            {
                refused.push(marshal);
            }
        }
        assert!(refused.is_empty(), "{refused:#?}");
    }
}
