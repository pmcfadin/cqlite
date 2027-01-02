//! What each CQL statement says about a row's primary-key liveness (#4740).
//!
//! Cassandra 5.0.8 `cql3/statements/UpdateStatement.java` `addUpdateForKey` calls
//! `addPrimaryKeyLivenessInfo()` only when `type.isInsert()`, and never for the static row. The
//! lowering states that decision on the `Mutation`; the writer never infers it from the cells.

use super::nulls;
use crate::schema::TableSchema;
use crate::storage::sstable::writer::data_writer::assignment_ops;
use crate::storage::write_engine::mutation::{CellOperation, MarkerMode, Mutation, RowMarker};
use crate::types::Value;
use crate::Error;

/// `INSERT`: the row has a marker at the statement's timestamp and TTL. An insert of static
/// columns only, with no clustering key, touches no regular row (`updatesRegularRows()`).
pub(super) fn inserted(mut mutation: Mutation, schema: &TableSchema) -> Result<Mutation, Error> {
    require_key(&mutation, schema)?;
    let static_only = !schema.clustering_keys.is_empty()
        && mutation.clustering_key.is_none()
        && !mutation.operations.is_empty()
        && mutation.operations.iter().all(|op| {
            column_of(op)
                .and_then(|c| schema.get_column(c))
                .is_some_and(|c| c.is_static)
        });
    let marker = (!static_only).then_some(RowMarker {
        timestamp_micros: mutation.timestamp_micros,
        ttl_seconds: mutation.ttl_seconds,
        local_expiration_time: None,
    });
    mutation.marker_mode = MarkerMode::Explicit(marker);
    nulls::assign(&mut mutation.operations, schema, mutation.timestamp_micros);
    expand_assignments(&mut mutation, schema)?;
    Ok(mutation)
}

/// An `INSERT` assigns; its multi-cell values become cells here, in statement
/// order, as [`assignment_ops`] does for each `UPDATE` assignment.
fn expand_assignments(mutation: &mut Mutation, schema: &TableSchema) -> Result<(), Error> {
    let mut operations = Vec::with_capacity(mutation.operations.len());
    for op in mutation.operations.drain(..) {
        let cells = match &op {
            CellOperation::Write { column, value } => schema.get_column(column).and_then(|c| {
                assignment_ops(c, value, mutation.timestamp_micros, mutation.ttl_seconds)
            }),
            _ => None,
        };
        match cells {
            Some(cells) => operations.extend(cells?),
            None => operations.push(op),
        }
    }
    mutation.operations = operations;
    Ok(())
}

/// `UPDATE`: no marker. `statics_only` is whether it assigns static columns alone, which holds
/// even when an empty append leaves no operation to say so.
pub(super) fn updated(
    mut mutation: Mutation,
    schema: &TableSchema,
    statics_only: bool,
) -> Result<Mutation, Error> {
    if !(statics_only && mutation.clustering_key.is_none()) {
        require_key(&mutation, schema)?;
    } else {
        require_non_null_key(&mutation)?;
    }
    nulls::assign(&mut mutation.operations, schema, mutation.timestamp_micros);
    mutation.marker_mode = MarkerMode::Explicit(None);
    Ok(mutation)
}

/// No key column the statement names may be null, whatever the statement writes or deletes.
pub(super) fn require_non_null_key(mutation: &Mutation) -> Result<(), Error> {
    let keys = mutation.partition_key.columns.iter();
    let clustering = mutation.clustering_key.iter().flat_map(|k| &k.columns);
    match keys
        .chain(clustering)
        .find(|(_, value)| matches!(value, Value::Null))
    {
        Some((name, _)) => Err(null_key(name)),
        None => Ok(()),
    }
}

/// The column an operation writes or deletes.
pub(super) fn column_of(op: &CellOperation) -> Option<&str> {
    match op {
        CellOperation::Write { column, .. }
        | CellOperation::WriteWithTtl { column, .. }
        | CellOperation::Delete { column, .. }
        | CellOperation::WriteComplexElement { column, .. }
        | CellOperation::ComplexDeletion { column, .. } => Some(column),
        CellOperation::DeleteRow => None,
    }
}

pub(super) fn null_key(name: &str) -> Error {
    Error::InvalidInput(format!(
        "Invalid null value for primary key column '{name}'"
    ))
}

/// Cassandra 5.0.8 `cql3/restrictions/StatementRestrictions.java`: no key column may be null, and
/// anything but static columns needs every clustering column ("Some clustering keys are
/// missing"). An `INSERT` of the key alone creates a row, so it needs the whole key too.
pub(super) fn require_key(mutation: &Mutation, schema: &TableSchema) -> Result<(), Error> {
    require_non_null_key(mutation)?;
    let clustering = mutation
        .clustering_key
        .as_ref()
        .map(|k| k.columns.as_slice());
    if clustering.map_or(0, <[_]>::len) == schema.clustering_keys.len() {
        return Ok(());
    }
    let static_only = clustering.is_none()
        && !mutation.operations.is_empty()
        && mutation.operations.iter().all(|op| {
            column_of(op)
                .and_then(|c| schema.get_column(c))
                .is_some_and(|c| c.is_static)
        });
    if static_only {
        return Ok(());
    }
    Err(Error::InvalidInput(format!(
        "Some clustering keys are missing for table '{}'; only static columns can be written \
         without them",
        schema.table
    )))
}
