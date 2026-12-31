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

/// Turn every `column = null` in `operations` into what Cassandra writes for it.
///
/// A single-cell column (frozen collections and UDTs included) gets a cell tombstone. A
/// multi-cell one needs a complex deletion and never a cell tombstone: writing it is #4739, so
/// until then the assignment is dropped here.
pub(super) fn assign(operations: &mut Vec<CellOperation>, schema: &TableSchema) {
    let local_deletion_time = Some(wall_clock_local_deletion_time());
    operations.retain_mut(|op| {
        let CellOperation::Write {
            column,
            value: Value::Null,
        } = op
        else {
            return true;
        };
        if is_multi_cell(schema, column) {
            // #4739 seam: emit the complex deletion (at the statement timestamp - 1) here.
            return false;
        }
        *op = CellOperation::Delete {
            column: std::mem::take(column),
            local_deletion_time,
        };
        true
    });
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
            Ok(CqlType::Custom(name)) => {
                is_udt_identifier(name.strip_prefix("udt:").unwrap_or(&name))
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
    // A multi-cell column set to an explicit null has no operation left and is listed again here;
    // `assign` drops it again.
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
    assign(&mut omitted, schema);
    mutation.operations.append(&mut omitted);
    Ok(mutation)
}
