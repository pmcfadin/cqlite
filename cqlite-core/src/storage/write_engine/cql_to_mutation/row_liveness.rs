//! What each CQL statement says about a row's primary-key liveness (#4740).
//!
//! Cassandra 5.0.8 `cql3/statements/UpdateStatement.java` `addUpdateForKey` calls
//! `addPrimaryKeyLivenessInfo()` only when `type.isInsert()`, and never for the static row. The
//! lowering states that decision on the `Mutation`; the writer never infers it from the cells.

use super::delta_helpers::wall_clock_local_deletion_time;
use crate::schema::TableSchema;
use crate::storage::write_engine::mutation::{CellOperation, MarkerMode, Mutation, RowMarker};
use crate::types::Value;

/// `INSERT`: the row has a marker at the statement's timestamp and TTL. An insert of static
/// columns only, with no clustering key, touches no regular row (`updatesRegularRows()`).
pub(super) fn inserted(mut mutation: Mutation, schema: &TableSchema) -> Mutation {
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
    mutation
}

/// `UPDATE`: no marker. `SET col = null` is a cell tombstone (`cql3/Constants.java`
/// `Setter.execute` → `params.addTombstone`), without which a marker-less row would be empty.
pub(super) fn updated(mut mutation: Mutation) -> Mutation {
    for op in &mut mutation.operations {
        if let CellOperation::Write {
            column,
            value: Value::Null,
        } = op
        {
            *op = CellOperation::Delete {
                column: std::mem::take(column),
                local_deletion_time: Some(wall_clock_local_deletion_time()),
            };
        }
    }
    mutation.marker_mode = MarkerMode::Explicit(None);
    mutation
}

/// Move a lowered statement to `timestamp_micros` (`BEGIN BATCH USING TIMESTAMP`), marker included.
pub(super) fn restamp(mutation: &mut Mutation, timestamp_micros: i64) {
    mutation.timestamp_micros = timestamp_micros;
    if let MarkerMode::Explicit(Some(marker)) = &mut mutation.marker_mode {
        marker.timestamp_micros = timestamp_micros;
    }
}
