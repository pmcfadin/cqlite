//! What each CQL statement says about a row's primary-key liveness (#4740).
//!
//! Cassandra 5.0.8 `cql3/statements/UpdateStatement.java` `addUpdateForKey` calls
//! `addPrimaryKeyLivenessInfo()` only when `type.isInsert()`, and never for the static row. The
//! lowering states that decision on the `Mutation`; the writer never infers it from the cells.

use super::nulls;
use crate::schema::TableSchema;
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
            matches!(op, CellOperation::Write { column, .. }
                if schema.get_column(column).is_some_and(|c| c.is_static))
        });
    let marker = (!static_only).then_some(RowMarker {
        timestamp_micros: mutation.timestamp_micros,
        ttl_seconds: mutation.ttl_seconds,
        local_expiration_time: None,
    });
    mutation.marker_mode = MarkerMode::Explicit(marker);
    nulls::assign(&mut mutation.operations, schema, "")?;
    Ok(mutation)
}

/// `UPDATE`: no marker.
pub(super) fn updated(mut mutation: Mutation, schema: &TableSchema) -> Result<Mutation, Error> {
    require_key(&mutation, schema)?;
    nulls::assign(&mut mutation.operations, schema, "")?;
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
            matches!(op, CellOperation::Write { column, .. } | CellOperation::Delete { column, .. }
                if schema.get_column(column).is_some_and(|c| c.is_static))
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
