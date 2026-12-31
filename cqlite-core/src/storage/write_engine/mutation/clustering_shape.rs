//! Which clustering a row, a range bound and a tombstone may carry (#4754).
//!
//! A row is serialized with every clustering column (Cassandra `Clustering.Serializer` writes
//! `clusteringTypes().size()` values with no count), so a row with fewer corrupts the SSTable. A
//! range tombstone bound carries its own count and may be any non-empty prefix.

use std::cmp::Ordering;

use super::{CellOperation, ClusteringBound, ClusteringKey, MarkerMode, Mutation, RangeTombstone};
use crate::schema::{ClusteringOrder, TableSchema};
use crate::storage::write_engine::merge::KWayMerger;
use crate::{Error, Result};

/// True when the tombstone's slice contains `ck`. A bound shorter than `ck` is compared over its
/// own components only: `[1]` inclusive contains every `(1, *)`.
pub(crate) fn covers(rt: &RangeTombstone, ck: &ClusteringKey, schema: &TableSchema) -> bool {
    let cmp = |bound: &ClusteringKey| {
        let head = ClusteringKey {
            columns: ck
                .columns
                .iter()
                .take(bound.columns.len())
                .cloned()
                .collect(),
        };
        head.compare(bound, schema)
            .unwrap_or_else(|_| head.cmp(bound))
    };
    let after_start = match &rt.start {
        ClusteringBound::Inclusive(b) => cmp(b) != Ordering::Less,
        ClusteringBound::Exclusive(b) => cmp(b) == Ordering::Greater,
        ClusteringBound::Bottom => true,
        ClusteringBound::Top => false,
    };
    let before_end = match &rt.end {
        ClusteringBound::Inclusive(b) => cmp(b) != Ordering::Greater,
        ClusteringBound::Exclusive(b) => cmp(b) == Ordering::Less,
        ClusteringBound::Top => true,
        ClusteringBound::Bottom => false,
    };
    after_start && before_end
}

/// A partition's range tombstones as the writer may emit them: every mutation's clustering is
/// checked first, and the ranges are made disjoint (one memtable may hold nested deletes).
pub(crate) fn partition_range_tombstones(
    mutations: &[Mutation],
    schema: &TableSchema,
) -> Result<Vec<RangeTombstone>> {
    for mutation in mutations {
        mutation.check_clustering(schema)?;
    }
    let ranges = mutations.iter().flat_map(|m| m.range_tombstones.iter());
    Ok(<KWayMerger>::coalesce_partition_range_tombstones(
        ranges.cloned().collect(),
        schema,
    ))
}

/// The error for a row whose clustering does not name every clustering column.
pub(crate) fn incomplete_row(schema: &TableSchema, found: usize) -> Error {
    Error::InvalidInput(format!(
        "Incomplete clustering for table '{}': a row has {found} of {} clustering columns",
        schema.table,
        schema.clustering_keys.len()
    ))
}

/// True when `key` names the first `key.columns.len()` clustering columns, in order.
fn is_prefix(key: &ClusteringKey, schema: &TableSchema, from: usize) -> bool {
    let columns = schema.ordered_clustering_keys();
    key.columns.len() + from <= columns.len()
        && key
            .columns
            .iter()
            .zip(&columns[from..])
            .all(|((name, _), column)| name.eq_ignore_ascii_case(&column.name))
}

impl crate::storage::write_engine::memtable::Memtable {
    /// Insert a mutation recovered from the WAL, repaired if it predates #4754.
    pub(crate) fn insert_replayed(
        &mut self,
        mut mutation: Mutation,
        schema: &TableSchema,
    ) -> Result<()> {
        mutation.repair_prefix_delete(schema);
        mutation.check_clustering(schema).map_err(|e| {
            Error::Storage(format!(
                "Cannot replay the WAL: a record at timestamp {} is invalid ({e}). The WAL is \
                 unchanged",
                mutation.timestamp_micros
            ))
        })?;
        self.insert_with_key(mutation.decorated_key(schema)?, mutation)
    }
}

impl Mutation {
    /// Refuse a row, or a range bound, whose clustering cannot be serialized for this table.
    pub(crate) fn check_clustering(&self, schema: &TableSchema) -> Result<()> {
        let total = schema.clustering_keys.len();
        for rt in &self.range_tombstones {
            for bound in [&rt.start, &rt.end] {
                if let ClusteringBound::Inclusive(key) | ClusteringBound::Exclusive(key) = bound {
                    if key.columns.is_empty() || !is_prefix(key, schema, 0) {
                        return Err(Error::InvalidInput(format!(
                            "Invalid range tombstone bound for table '{}': not a clustering prefix",
                            schema.table
                        )));
                    }
                }
            }
        }
        match &self.clustering_key {
            Some(key) if key.columns.len() == total && is_prefix(key, schema, 0) => Ok(()),
            Some(key) => Err(incomplete_row(schema, key.columns.len())),
            None if total == 0 => Ok(()),
            // A static-row carrier: the writer emits no clustering row for it, and never a
            // static row deletion (#4246).
            None if schema.columns.iter().any(|c| c.is_static) => {
                let is_static = |name: &str| schema.get_column(name).is_some_and(|c| c.is_static);
                let carrier = self.operations.iter().all(|op| match op {
                    CellOperation::Write { column, .. }
                    | CellOperation::WriteWithTtl { column, .. }
                    | CellOperation::Delete { column, .. }
                    | CellOperation::WriteComplexElement { column, .. }
                    | CellOperation::ComplexDeletion { column, .. } => is_static(column),
                    CellOperation::DeleteRow => true,
                });
                carrier
                    .then_some(())
                    .ok_or_else(|| incomplete_row(schema, 0))
            }
            // Without static columns only a tombstone carrier (or a mutation that writes
            // nothing) has no clustering; anything else is a row.
            None => {
                let not_a_row = self.partition_tombstone.is_some()
                    || !self.range_tombstones.is_empty()
                    || matches!(self.marker_mode, MarkerMode::Explicit(None));
                (self.operations.is_empty() && self.row_tombstone.is_none() && not_a_row)
                    .then_some(())
                    .ok_or_else(|| incomplete_row(schema, 0))
            }
        }
    }

    /// Rewrite a `DELETE` by clustering prefix as a WAL written before #4754 holds it, into the
    /// range tombstone it meant. Anything else is left alone, for [`Self::check_clustering`].
    ///
    /// Those records carry the equality prefix as `clustering_key`, with either `DeleteRow`, or
    /// (for `a = 1 AND b > 2`) bounds over the following column alone, in value order.
    pub(crate) fn repair_prefix_delete(&mut self, schema: &TableSchema) {
        let Some(prefix) = &self.clustering_key else {
            return;
        };
        let used = prefix.columns.len();
        if used == 0 || used >= schema.clustering_keys.len() || !is_prefix(prefix, schema, 0) {
            return;
        }
        let at_prefix = || ClusteringBound::Inclusive(prefix.clone());
        let repaired = if matches!(self.operations.as_slice(), [CellOperation::DeleteRow])
            && self.range_tombstones.is_empty()
        {
            vec![RangeTombstone {
                start: at_prefix(),
                end: at_prefix(),
                deletion_time: self.timestamp_micros,
                local_deletion_time: self
                    .local_deletion_time
                    .unwrap_or((self.timestamp_micros / 1_000_000) as i32),
            }]
        } else if self.operations.is_empty() && !self.range_tombstones.is_empty() {
            let column = schema.ordered_clustering_keys()[used];
            let mut repaired = self.range_tombstones.clone();
            for rt in &mut repaired {
                for bound in [&mut rt.start, &mut rt.end] {
                    match bound {
                        ClusteringBound::Inclusive(key) | ClusteringBound::Exclusive(key) => {
                            if key.columns.len() != 1 || !is_prefix(key, schema, used) {
                                return;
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
            return;
        };
        self.range_tombstones = repaired;
        self.operations.clear();
        self.clustering_key = None;
    }
}
