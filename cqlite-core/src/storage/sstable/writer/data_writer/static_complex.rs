//! Static multi-cell columns (issue #4775): the per-element ops of a static non-frozen
//! collection or UDT, reconciled cell by cell and written like a regular complex column.
//!
//! A static row has no liveness timestamp, so no element borrows one (#1196).

use std::collections::{BTreeMap, HashMap};

use super::*;
use crate::storage::write_engine::mutation::CellOperation;
use crate::storage::write_engine::reconcile_rules;

/// The `(column, markedForDeleteAt | element timestamp)` of a complex op, `None` otherwise.
pub(super) fn complex_op_clock(op: &CellOperation) -> Option<(&str, i64)> {
    match op {
        CellOperation::WriteComplexElement {
            column,
            timestamp_micros,
            ..
        } => Some((column, *timestamp_micros)),
        CellOperation::ComplexDeletion {
            column,
            marked_for_delete_at,
            ..
        } => Some((column, *marked_for_delete_at)),
        _ => None,
    }
}

/// Which of two cells at one path is kept: the newer, and at equal timestamps the tombstone.
fn rank(op: &CellOperation) -> (i64, bool, Option<i32>) {
    match op {
        CellOperation::WriteComplexElement {
            timestamp_micros,
            is_deleted,
            local_deletion_time,
            ..
        } => (*timestamp_micros, *is_deleted, *local_deletion_time),
        CellOperation::ComplexDeletion {
            marked_for_delete_at,
            local_deletion_time,
            ..
        } => (*marked_for_delete_at, true, Some(*local_deletion_time)),
        _ => (i64::MIN, false, None),
    }
}

/// Merge the static candidates of one partition: per column the strongest complex deletion, per
/// cell path the winning element that survives it. A column written both whole and per element
/// keeps the newer form (#927).
pub(super) fn reconcile(
    mut whole: HashMap<String, StaticMergedOp>,
    complex: Vec<StaticMergedOp>,
) -> Vec<StaticMergedOp> {
    let mut newest: HashMap<String, i64> = HashMap::new();
    for mop in &complex {
        if let Some((column, ts)) = complex_op_clock(&mop.op) {
            let entry = newest.entry(column.to_string()).or_insert(ts);
            *entry = (*entry).max(ts);
        }
    }
    whole.retain(|column, op| {
        newest
            .get(column)
            .is_none_or(|ts| op.timestamp_micros >= *ts)
    });

    type Key = (String, Option<Vec<u8>>);
    let mut by_key: BTreeMap<Key, StaticMergedOp> = BTreeMap::new();
    for mop in complex {
        let key = match &mop.op {
            CellOperation::WriteComplexElement {
                column, cell_path, ..
            } => (column.clone(), Some(cell_path.clone())),
            CellOperation::ComplexDeletion { column, .. } => (column.clone(), None),
            _ => continue,
        };
        if whole.contains_key(&key.0) {
            continue;
        }
        match by_key.get(&key) {
            Some(kept) if rank(&kept.op) > rank(&mop.op) => {}
            _ => {
                by_key.insert(key, mop);
            }
        }
    }
    let deletions: HashMap<String, i64> = by_key
        .iter()
        .filter(|((_, path), _)| path.is_none())
        .map(|((column, _), mop)| (column.clone(), mop.timestamp_micros))
        .collect();
    by_key.retain(|(column, path), mop| {
        path.is_none()
            || deletions.get(column).is_none_or(|marked| {
                reconcile_rules::element_survives_complex_deletion(mop.timestamp_micros, *marked)
            })
    });
    whole.into_values().chain(by_key.into_values()).collect()
}

/// The reconciled complex ops of a static row, by column.
pub(super) fn group(static_ops: &[StaticMergedOp]) -> BTreeMap<&str, ComplexColumnGroup> {
    let mut columns: BTreeMap<&str, ComplexColumnGroup> = BTreeMap::new();
    for mop in static_ops {
        match &mop.op {
            CellOperation::WriteComplexElement {
                column,
                cell_path,
                value,
                timestamp_micros,
                ttl_seconds,
                local_deletion_time,
                is_deleted,
            } => columns
                .entry(column)
                .or_default()
                .1
                .push(ComplexElementWrite {
                    cell_path: cell_path.clone(),
                    value: value.clone(),
                    timestamp_micros: *timestamp_micros,
                    ttl_seconds: *ttl_seconds,
                    local_deletion_time: *local_deletion_time,
                    is_deleted: *is_deleted,
                }),
            CellOperation::ComplexDeletion {
                column,
                marked_for_delete_at,
                local_deletion_time,
            } => {
                columns.entry(column).or_default().0 =
                    Some((*marked_for_delete_at, *local_deletion_time));
            }
            _ => {}
        }
    }
    columns
}
