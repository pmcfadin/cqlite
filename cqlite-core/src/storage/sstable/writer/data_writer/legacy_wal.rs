//! Whole writes of multi-cell columns found in a WAL (#4739).
//!
//! The engine expands every assignment before logging it, so a whole write in
//! a WAL was logged by an older version, which logged `+=` the same way. The
//! record cannot say which it was, so NOTHING IS DELETED for it: per row and
//! column the latest whole write with elements wins, as that version flushed
//! it, and its elements get `(timestamp, index)` list paths (so replaying twice
//! doubles nothing).
//!
//! An empty value may be `+= {}` or `= {}`, so it takes no part in choosing the
//! winner and becomes the marker-only write the writer drops once a column has
//! element cells. A `NULL` does take part: it supersedes the earlier unflushed
//! whole writes, so the replay gives what that version would have flushed, and
//! still deletes nothing flushed before. Cassandra differs: its `= null` deletes
//! everything and its `+= null` does nothing; the record cannot say which.
//!
//! A column `DELETE` is logged as a `Delete`, which nothing else produces, so
//! it is no guess: it deletes at its own timestamp, whatever was written after
//! it. (The older version dropped it when a later write won.)
//!
//! The winner is turned into element cells here so that element writes made
//! after the upgrade add to it instead of replacing it.

use std::collections::{BTreeMap, BTreeSet};

use super::collection_overwrite::{already_lowered, element_ops, whole_target};
use super::*;
use crate::storage::write_engine::mutation::{CellOperation, ClusteringKey};
use crate::storage::write_engine::reconcile_rules;

/// Whether one partition's replayed mutations hold any such write.
pub(crate) fn has_legacy_writes(mutations: &[Mutation], schema: &TableSchema) -> bool {
    mutations.iter().any(|m| {
        m.operations
            .iter()
            .any(|op| whole_target(op, schema).is_some() && !already_lowered(m, op))
    })
}

/// One column of one row (`None` for a static column).
type Target<'a> = (&'a str, Option<&'a ClusteringKey>);

fn target<'a>(
    mutation: &'a Mutation,
    op: &CellOperation,
    schema: &'a TableSchema,
) -> Option<(&'a Column, Target<'a>)> {
    let column = match op {
        CellOperation::WriteComplexElement { column, .. }
        | CellOperation::ComplexDeletion { column, .. } => {
            schema.columns.iter().find(|c| &c.name == column)?
        }
        _ => whole_target(op, schema).filter(|_| !already_lowered(mutation, op))?,
    };
    let row = mutation.clustering_key.as_ref();
    let row = row.filter(|_| !column.is_static);
    Some((column, (column.name.as_str(), row)))
}

/// The element cells a winning whole write becomes. `None` for an invalid
/// value, which stays as logged for the flush to report.
fn expansion(
    mutation: &Mutation,
    op: &CellOperation,
    column: &Column,
    now_seconds: i32,
) -> Option<Vec<CellOperation>> {
    let (value, ttl, expires) = match op {
        CellOperation::Write { value, .. } => (value, mutation.ttl_seconds, None),
        CellOperation::WriteWithTtl {
            value,
            ttl_seconds,
            local_deletion_time,
            ..
        } => (value, Some(*ttl_seconds), *local_deletion_time),
        _ => return None,
    };
    let timestamp = mutation.cell_write_timestamp(&column.name);
    let ttl = ttl.filter(|t| *t != 0);
    // The old version derived an unstated expiration when it wrote the cell.
    let expires = ttl.map(|t| expires.unwrap_or_else(|| now_seconds.saturating_add(t as i32)));
    element_ops(column, value, timestamp, ttl, expires, |i| {
        generate_list_cell_path_timeuuid(timestamp, i)
    })
    .ok()
}

fn is_null_write(op: &CellOperation) -> bool {
    matches!(
        op,
        CellOperation::Write {
            value: Value::Null,
            ..
        } | CellOperation::WriteWithTtl {
            value: Value::Null,
            ..
        }
    )
}

/// Rewrite one partition's replayed mutations, given in log order.
pub(crate) fn expand_legacy_writes(mutations: &mut [Mutation], schema: &TableSchema) {
    let now_seconds = wall_clock_seconds();
    let merged = |m: &Mutation, op, column: &Column| MergedOp {
        op,
        timestamp_micros: m.cell_write_timestamp(&column.name),
        row_ttl_seconds: m.ttl_seconds.filter(|t| *t != 0),
        cell_local_deletion_time: op_cell_local_deletion_time(op, m),
        now_seconds,
        derives_liveness: false,
    };

    // The winning whole write of each target, by the merge's own cell rules,
    // and the writes that add no cell.
    let mut empty: BTreeSet<(usize, usize)> = BTreeSet::new();
    let mut winners: BTreeMap<Target<'_>, (usize, usize, &Column)> = BTreeMap::new();
    for (mi, m) in mutations.iter().enumerate() {
        for (oi, op) in m.operations.iter().enumerate() {
            if whole_target(op, schema).is_none() {
                continue;
            }
            let Some((column, key)) = target(m, op, schema) else {
                continue;
            };
            if matches!(op, CellOperation::Delete { .. }) {
                continue;
            }
            // An empty value may be `+= {}` and takes no part. A `NULL` competes
            // like any write, so it supersedes what that version would not flush.
            if !is_null_write(op)
                && expansion(m, op, column, now_seconds).is_some_and(|cells| cells.is_empty())
            {
                empty.insert((mi, oi));
                continue;
            }
            let wins = winners.get(&key).is_none_or(|&(wm, wo, _)| {
                let existing = &mutations[wm];
                reconcile_rules::cell_wins(
                    &merged(m, op, column),
                    &merged(existing, &existing.operations[wo], column),
                )
            });
            if wins {
                winners.insert(key, (mi, oi, column));
            }
        }
    }
    let expanded: BTreeMap<Target<'_>, (usize, usize, Vec<CellOperation>)> = winners
        .into_iter()
        .filter_map(|(key, (mi, oi, column))| {
            let m = &mutations[mi];
            let ops = expansion(m, &m.operations[oi], column, now_seconds)?;
            Some((key, (mi, oi, ops)))
        })
        .collect();

    let rewritten: Vec<Vec<CellOperation>> = mutations
        .iter()
        .enumerate()
        .map(|(mi, m)| {
            let mut operations = Vec::with_capacity(m.operations.len());
            for (oi, op) in m.operations.iter().enumerate() {
                let Some((column, key)) = target(m, op, schema) else {
                    operations.push(op.clone());
                    continue;
                };
                let winner = expanded.get(&key);
                match op {
                    CellOperation::Delete { .. } => {
                        operations.push(CellOperation::ComplexDeletion {
                            column: column.name.clone(),
                            marked_for_delete_at: m.cell_write_timestamp(&column.name),
                            local_deletion_time: op_cell_local_deletion_time(op, m),
                        });
                    }
                    CellOperation::WriteComplexElement {
                        timestamp_micros, ..
                    } => {
                        // Logged before the winner and no newer: it replaced it.
                        let replaced = winner.is_some_and(|(wm, wo, _)| {
                            let newest = mutations[*wm].cell_write_timestamp(&column.name);
                            (mi, oi) < (*wm, *wo) && *timestamp_micros <= newest
                        });
                        if !replaced {
                            operations.push(op.clone());
                        }
                    }
                    CellOperation::Write { .. } | CellOperation::WriteWithTtl { .. } => {
                        if let Some((wm, wo, ops)) = winner {
                            if (mi, oi) == (*wm, *wo) {
                                operations.extend(ops.iter().cloned());
                            }
                        } else if !empty.contains(&(mi, oi)) {
                            // Invalid: left as logged, for the flush to report.
                            operations.push(op.clone());
                            continue;
                        }
                        // A write, won or lost, still marks the row as written.
                        operations.push(CellOperation::Write {
                            column: column.name.clone(),
                            value: Value::Null,
                        });
                    }
                    _ => operations.push(op.clone()),
                }
            }
            operations
        })
        .collect();

    for (m, operations) in mutations.iter_mut().zip(rewritten) {
        m.operations = operations;
    }
}
