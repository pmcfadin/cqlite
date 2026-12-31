//! Replaying WAL records (#4754), including those written before it.
//!
//! A record written now that holds a range or a delete carries the marker trailer
//! (`wal/record.rs`), so it decodes with an explicit `MarkerMode`; its bounds are in clustering
//! order. A record without one (`Derive`) may come from the old CQL lowering, whose range bounds
//! were in VALUE order and lacked the statement's equality prefix. Nothing is guessed: a record
//! whose meaning cannot be established fails the open and the log is left as it is.

use super::clustering_shape::is_prefix;
use super::{CellOperation, ClusteringBound, ClusteringKey, MarkerMode, Mutation, RangeTombstone};
use crate::error::{Error, Result};
use crate::schema::{ClusteringOrder, TableSchema};
use crate::storage::write_engine::memtable::Memtable;
use crate::storage::write_engine::merge::KWayMerger;
use crate::types::Value;

/// Where a record sits in the log.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Frame {
    /// 1-based position among the frames read.
    pub(crate) number: u64,
    /// Byte offset of the frame header.
    pub(crate) offset: u64,
    /// Bytes of the whole frame, header included.
    pub(crate) length: u64,
}

impl Memtable {
    /// Insert a mutation recovered from the WAL.
    pub(crate) fn insert_replayed(
        &mut self,
        frame: Frame,
        mutation: Mutation,
        schema: &TableSchema,
    ) -> Result<()> {
        let record = describe(frame, &mutation);
        let refuse = |reason: Error| {
            Error::Storage(format!(
                "Cannot replay the WAL: {record}: {reason}. The WAL is unchanged; see \
                 docs/write-support.md to remove that one record after backing it up"
            ))
        };
        let Some(mutation) = readable(mutation, schema, &record).map_err(refuse)? else {
            return Ok(());
        };
        mutation.check_new_write(schema).map_err(refuse)?;
        let key = mutation.decorated_key(schema).map_err(refuse)?;
        self.insert_with_key(key, mutation)
    }
}

fn describe(frame: Frame, mutation: &Mutation) -> String {
    let key: Vec<String> = mutation
        .partition_key
        .columns
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    format!(
        "record {} at byte {} ({} bytes), table {}.{}, partition {}",
        frame.number,
        frame.offset,
        frame.length,
        mutation.table.keyspace,
        mutation.table.table,
        key.join(", ")
    )
}

/// The mutation a record means today, `None` when it deletes nothing.
fn readable(
    mut mutation: Mutation,
    schema: &TableSchema,
    record: &str,
) -> Result<Option<Mutation>> {
    let had_ranges = !mutation.range_tombstones.is_empty();
    // Nulls first: a null bound has no order to reason about.
    if mutation.marker_mode == MarkerMode::Derive && !mutation.has_null_clustering() {
        if !repair_prefix_delete(&mut mutation, schema) {
            order_value_bounds(&mut mutation, schema)?;
        }
    }
    let before = mutation.range_tombstones.len();
    if !mutation.has_null_clustering() {
        mutation
            .range_tombstones
            .retain(|rt| !<KWayMerger>::range_is_empty(rt, schema));
    }
    if mutation.range_tombstones.len() < before {
        tracing::warn!("WAL {record}: dropping a range that contains no row");
    }
    let nothing_left = had_ranges
        && mutation.range_tombstones.is_empty()
        && mutation.operations.is_empty()
        && mutation.partition_tombstone.is_none();
    Ok((!nothing_left).then_some(mutation))
}

/// Rewrite an old `DELETE` by clustering prefix into the range tombstone it meant.
///
/// Such a record carries the equality prefix as `clustering_key`, with either `DeleteRow`, or
/// (for `a = 1 AND b > 2`) bounds over the following column alone, in value order.
fn repair_prefix_delete(mutation: &mut Mutation, schema: &TableSchema) -> bool {
    let Some(prefix) = &mutation.clustering_key else {
        return false;
    };
    let used = prefix.columns.len();
    if used == 0 || used >= schema.clustering_keys.len() || !is_prefix(prefix, schema, 0) {
        return false;
    }
    let at_prefix = || ClusteringBound::Inclusive(prefix.clone());
    let repaired = if matches!(mutation.operations.as_slice(), [CellOperation::DeleteRow])
        && mutation.range_tombstones.is_empty()
    {
        vec![RangeTombstone {
            start: at_prefix(),
            end: at_prefix(),
            deletion_time: mutation.timestamp_micros,
            local_deletion_time: mutation
                .local_deletion_time
                .unwrap_or((mutation.timestamp_micros / 1_000_000) as i32),
        }]
    } else if mutation.operations.is_empty() && !mutation.range_tombstones.is_empty() {
        let column = schema.ordered_clustering_keys()[used];
        let mut repaired = mutation.range_tombstones.clone();
        for rt in &mut repaired {
            for bound in [&mut rt.start, &mut rt.end] {
                match bound {
                    ClusteringBound::Inclusive(key) | ClusteringBound::Exclusive(key) => {
                        if key.columns.len() != 1 || !is_prefix(key, schema, used) {
                            return false;
                        }
                        let mut columns = prefix.columns.clone();
                        columns.append(&mut key.columns);
                        key.columns = columns;
                    }
                    ClusteringBound::Bottom | ClusteringBound::Top => {}
                }
            }
            if column.order == ClusteringOrder::Desc {
                std::mem::swap(&mut rt.start, &mut rt.end);
            }
            for bound in [&mut rt.start, &mut rt.end] {
                if matches!(bound, ClusteringBound::Bottom | ClusteringBound::Top) {
                    *bound = at_prefix();
                }
            }
        }
        repaired
    } else {
        return false;
    };
    mutation.range_tombstones = repaired;
    mutation.operations.clear();
    mutation.clustering_key = None;
    true
}

/// An old record's ranges over one column, without an equality prefix.
///
/// Two bounds inverted in clustering order can only be in value order (on a `DESC` column), so
/// they are swapped. A single bound on a `DESC` column reads either way.
fn order_value_bounds(mutation: &mut Mutation, schema: &TableSchema) -> Result<()> {
    if mutation.range_tombstones.is_empty() {
        return Ok(());
    }
    if mutation.clustering_key.is_some() && mutation.operations.is_empty() {
        return Err(Error::InvalidInput(
            "incomplete clustering: a range delete combined with an equality it cannot keep"
                .to_string(),
        ));
    }
    let Some(column) = schema.ordered_clustering_keys().first().copied() else {
        return Ok(());
    };
    if column.order != ClusteringOrder::Desc {
        return Ok(());
    }
    let single = |bound: &ClusteringBound| match bound {
        ClusteringBound::Inclusive(key) | ClusteringBound::Exclusive(key) => {
            match key.columns.as_slice() {
                [(name, value)] if name.eq_ignore_ascii_case(&column.name) => {
                    Some(Some(value.clone()))
                }
                _ => None,
            }
        }
        ClusteringBound::Bottom | ClusteringBound::Top => Some(None),
    };
    let mut ascending = schema.clone();
    ascending.clustering_keys = vec![column.clone()];
    ascending.clustering_keys[0].order = ClusteringOrder::Asc;
    let key = |value: Value| ClusteringKey::new(vec![(column.name.clone(), value)]);
    for rt in &mut mutation.range_tombstones {
        match (single(&rt.start), single(&rt.end)) {
            (Some(Some(start)), Some(Some(end))) => {
                if key(start).compare(&key(end), &ascending)? == std::cmp::Ordering::Less {
                    std::mem::swap(&mut rt.start, &mut rt.end);
                }
            }
            (Some(Some(_)), Some(None)) | (Some(None), Some(Some(_))) => {
                return Err(Error::InvalidInput(format!(
                    "a one-sided range on the DESC column '{}' written before the record format \
                     said which order its bound is in",
                    column.name
                )));
            }
            _ => {}
        }
    }
    Ok(())
}
