//! Which clustering a row, a range bound and a tombstone may carry (#4754).
//!
//! A row is serialized with every clustering column (Cassandra `Clustering.Serializer` writes
//! `clusteringTypes().size()` values with no count), so a row with fewer corrupts the SSTable. A
//! range tombstone bound carries its own count and may be any non-empty prefix.

use std::cmp::Ordering;

use super::{CellOperation, ClusteringBound, ClusteringKey, MarkerMode, Mutation, RangeTombstone};
use crate::schema::TableSchema;
use crate::storage::write_engine::merge::KWayMerger;
use crate::types::Value;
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
        // Before coalescing, which could drop such a range without saying so.
        if mutation.has_null_bound() {
            return Err(null_bound(schema));
        }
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

fn has_null(key: &ClusteringKey) -> bool {
    key.columns.iter().any(|(_, v)| matches!(v, Value::Null))
}

/// The error for a null range bound. Neither CQLite's readers nor Cassandra's accept the bytes.
pub(crate) fn null_bound(schema: &TableSchema) -> Error {
    Error::InvalidInput(format!(
        "Refusing to write a range tombstone with a null clustering bound for table '{}': the \
         input is corrupt",
        schema.table
    ))
}

/// Each component of `key` names the clustering column at its position.
fn check_names(key: &ClusteringKey, schema: &TableSchema) -> Result<()> {
    let columns = schema.ordered_clustering_keys();
    for (position, ((name, _), column)) in key.columns.iter().zip(&columns).enumerate() {
        if !name.eq_ignore_ascii_case(&column.name) {
            return Err(Error::InvalidInput(format!(
                "Incomplete clustering for table '{}': clustering column {} is '{}', not '{name}'",
                schema.table,
                position + 1,
                column.name
            )));
        }
    }
    Ok(())
}

/// True when `key` names the first `key.columns.len()` clustering columns, in order.
pub(super) fn is_prefix(key: &ClusteringKey, schema: &TableSchema, from: usize) -> bool {
    let columns = schema.ordered_clustering_keys();
    key.columns.len() + from <= columns.len()
        && key
            .columns
            .iter()
            .zip(&columns[from..])
            .all(|((name, _), column)| name.eq_ignore_ascii_case(&column.name))
}

impl Mutation {
    /// What a new write may hold: [`Self::check_clustering`], no null clustering value or bound,
    /// no empty range, and no deletion of a static row, which has none in Cassandra.
    pub(crate) fn check_new_write(&self, schema: &TableSchema) -> Result<()> {
        let invalid = |reason: &str| {
            Err(Error::InvalidInput(format!(
                "{reason} for table '{}'",
                schema.table
            )))
        };
        if self.has_null_clustering() {
            return invalid("Invalid null clustering value or bound");
        }
        self.check_clustering(schema)?;
        if self
            .range_tombstones
            .iter()
            .any(|rt| <KWayMerger>::range_is_empty(rt, schema))
        {
            return invalid("Empty or inverted range tombstone");
        }
        let static_row_delete = self.row_tombstone.is_some()
            || self
                .operations
                .iter()
                .any(|op| matches!(op, CellOperation::DeleteRow));
        if self.clustering_key.is_none() && !schema.clustering_keys.is_empty() && static_row_delete
        {
            return invalid("A row deletion needs every clustering column");
        }
        Ok(())
    }

    pub(super) fn has_null_clustering(&self) -> bool {
        let null_row = self.clustering_key.iter().any(has_null);
        null_row || self.has_null_bound()
    }

    /// A range bound with a null component, which only corrupt input holds.
    pub(crate) fn has_null_bound(&self) -> bool {
        self.range_tombstones
            .iter()
            .flat_map(|rt| [&rt.start, &rt.end])
            .any(|bound| match bound {
                ClusteringBound::Inclusive(key) | ClusteringBound::Exclusive(key) => has_null(key),
                ClusteringBound::Bottom | ClusteringBound::Top => false,
            })
    }

    /// Refuse a row, or a range bound, whose clustering cannot be serialized for this table.
    pub(crate) fn check_clustering(&self, schema: &TableSchema) -> Result<()> {
        let total = schema.clustering_keys.len();
        for rt in &self.range_tombstones {
            for bound in [&rt.start, &rt.end] {
                if let ClusteringBound::Inclusive(key) | ClusteringBound::Exclusive(key) = bound {
                    if key.columns.is_empty() || key.columns.len() > total {
                        return Err(Error::InvalidInput(format!(
                            "Invalid range tombstone bound for table '{}': not a clustering prefix",
                            schema.table
                        )));
                    }
                    check_names(key, schema)?;
                }
            }
        }
        match &self.clustering_key {
            Some(key) if key.columns.len() == total => check_names(key, schema),
            // Name the column first, if the key is not even a prefix.
            Some(key) => {
                check_names(key, schema).and(Err(incomplete_row(schema, key.columns.len())))
            }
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
}
