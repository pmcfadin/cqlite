//! Incremental static-column last-write-wins tracker (issue #1668, stage
//! 5c-ii).
//!
//! `collect_static_operations` (`encoding.rs`) used to scan a whole
//! `&[Mutation]` slice in one pass, folding each static-column op into a
//! `best: HashMap<String, StaticMergedOp>` last-write-wins map. That fold is
//! ALREADY incremental in spirit — nothing about it actually needs the whole
//! slice materialized upfront, it just happened to be written as a `for`
//! loop over a slice. This module extracts the SAME per-mutation logic into
//! [`StaticOpsTracker`]: a running tracker with `feed()` (one `Mutation` at a
//! time) and `finish()` (the same `Vec<StaticMergedOp>` the whole-slice
//! version returns), so a FUTURE incremental writer entry point (stage
//! 5c-iv) can feed it one cluster group at a time instead of requiring a
//! fully-materialized `Vec<Mutation>` first.
//!
//! `collect_static_operations` itself is now a THIN WRAPPER over this
//! tracker — same signature, same behavior, byte-identical output — so the
//! CURRENT production call site (`DataWriter::write_partition_with_index_blocks`)
//! is completely unaffected by this stage; only the internal mechanism
//! changed shape.
//!
//! ## Order-dependence note (why `feed()` order must match today's slice order)
//!
//! The last-write-wins tie-break is `>=`, not `>` (see [`StaticOpsTracker::feed`]):
//! at an EXACT timestamp tie, the LATER-fed candidate wins. This is
//! observable, not incidental — `collect_static_operations` iterates
//! `mutations` in whatever order the caller's slice presents them, and
//! `write_partition` sorts that slice by clustering key before this runs. A
//! future incremental caller (5c-iv) MUST feed cluster groups in the SAME
//! order `write_partition`'s sort would have produced for this to remain
//! byte-identical — not resolved here (this stage only proves the TRACKER
//! itself reproduces today's whole-slice result when fed in the SAME order).

use super::*;
use crate::storage::write_engine::mutation::CellOperation;
use crate::storage::write_engine::reconcile_rules::cell_wins;

/// Running last-write-wins tracker for static-column operations (issue
/// #1668, stage 5c-ii). See the module doc for the order-dependence note.
pub(crate) struct StaticOpsTracker {
    /// column_name → winning `StaticMergedOp` seen so far.
    best: std::collections::HashMap<String, StaticMergedOp>,
    /// One wall-clock reading for every comparison, so a tie does not depend on arrival time.
    now_seconds: i32,
    /// Complex ops, reconciled cell by cell in [`Self::finish`].
    complex: Vec<StaticMergedOp>,
}

impl StaticMergedOp {
    /// The view the shared `Cells.reconcile` rule compares.
    fn as_cell(&self, now_seconds: i32) -> MergedOp<'_> {
        MergedOp {
            op: &self.op,
            timestamp_micros: self.timestamp_micros,
            row_ttl_seconds: self.row_ttl_seconds,
            cell_local_deletion_time: self.cell_local_deletion_time,
            now_seconds,
            derives_liveness: false,
        }
    }
}

/// `std::mem::take` leaves a fresh tracker behind, with its own clock reading.
impl Default for StaticOpsTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticOpsTracker {
    /// A fresh tracker with no candidates yet.
    pub(crate) fn new() -> Self {
        Self {
            best: std::collections::HashMap::new(),
            now_seconds: wall_clock_seconds(),
            complex: Vec::new(),
        }
    }

    /// Fold one mutation's static-column operations into the running
    /// last-write-wins map. Mirrors `collect_static_operations`'s per-
    /// mutation loop body EXACTLY (mutation-level and per-cell shadow-floor
    /// skips, per-cell writetime resolution, `Cells.reconcile` tie rule).
    pub(crate) fn feed(
        &mut self,
        mutation: &Mutation,
        schema: &TableSchema,
        shadow_floor: Option<i64>,
    ) {
        let row_shadowed = shadow_floor.is_some_and(|floor| mutation.timestamp_micros <= floor);
        let now = self.now_seconds;
        for op in &mutation.operations {
            if !is_static_operation(op, schema) {
                continue;
            }
            // Complex ops carry their own timestamps, also inside a shadowed mutation.
            let own_ts = match op {
                CellOperation::WriteComplexElement {
                    timestamp_micros, ..
                } => Some(*timestamp_micros),
                CellOperation::ComplexDeletion {
                    marked_for_delete_at,
                    ..
                } => Some(*marked_for_delete_at),
                _ => None,
            };
            if let Some(timestamp_micros) = own_ts {
                if shadow_floor.is_none_or(|floor| timestamp_micros > floor) {
                    self.complex.push(StaticMergedOp {
                        cell_local_deletion_time: mutation.effective_local_deletion_time(),
                        op: op.clone(),
                        timestamp_micros,
                        row_ttl_seconds: mutation.ttl_seconds.filter(|t| *t != 0),
                    });
                }
                continue;
            }
            if row_shadowed {
                continue;
            }
            let col_name = match op {
                CellOperation::Write { column, .. }
                | CellOperation::WriteWithTtl { column, .. }
                | CellOperation::Delete { column, .. } => column.clone(),
                // Complex ops were taken above; a static row deletion is never emitted.
                _ => continue,
            };
            let candidate_ts = op_cell_write_timestamp(op, mutation);
            if shadow_floor.is_some_and(|floor| candidate_ts <= floor)
                && matches!(
                    op,
                    CellOperation::Write { .. }
                        | CellOperation::WriteWithTtl { .. }
                        | CellOperation::Delete { .. }
                )
            {
                continue;
            }
            let candidate = StaticMergedOp {
                cell_local_deletion_time: op_cell_local_deletion_time(op, mutation),
                op: op.clone(),
                timestamp_micros: candidate_ts,
                row_ttl_seconds: mutation.ttl_seconds.filter(|t| *t != 0),
            };
            match self.best.entry(col_name) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(candidate);
                }
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    if cell_wins(&candidate.as_cell(now), &entry.get().as_cell(now)) {
                        entry.insert(candidate);
                    }
                }
            }
        }
    }

    /// Consume the tracker and return the resolved static operations, one
    /// per distinct static column, in an unspecified order (the writer sorts
    /// them by schema column order when building the row body) — matches
    /// `collect_static_operations`'s existing contract exactly.
    pub(crate) fn finish(self) -> Vec<StaticMergedOp> {
        let mut best = self.best;
        let mut complex = self.complex;
        collection_overwrite::reconcile_complex_ops(&mut complex, |mop| &mop.op);
        // A column with both forms: a NULL write only carried liveness (a static
        // row has none), and otherwise the newer form wins (issue #927).
        let mut newest: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
        for mop in &complex {
            if let Some(column) = merged_op_column(&mop.op) {
                let ts = newest.entry(column.to_string()).or_insert(i64::MIN);
                *ts = (*ts).max(mop.timestamp_micros);
            }
        }
        best.retain(|column, whole| match newest.get(column) {
            None => true,
            Some(&newest_ts) => {
                collection_overwrite::liveness_carrier(&whole.op, |_| true).is_none()
                    && whole.timestamp_micros >= newest_ts
            }
        });
        complex.retain(|mop| {
            merged_op_column(&mop.op).is_none_or(|column| !best.contains_key(column))
        });
        best.into_values().chain(complex).collect()
    }
}

/// The column `op` would write a simple cell for: a live value, a
/// `Value::Tombstone` or a column delete. A `NULL` write emits no cell.
fn simple_cell_column(op: &CellOperation) -> Option<&str> {
    match op {
        CellOperation::Write { column, value }
        | CellOperation::WriteWithTtl { column, value, .. }
            if !matches!(value, Value::Null) =>
        {
            Some(column)
        }
        CellOperation::Delete { column, .. } => Some(column),
        _ => None,
    }
}

/// The static multi-cell column `op` would store as a simple cell, if any.
/// Salvage loses such a partition instead of handing it to the writer.
#[cfg(not(feature = "tombstones"))]
pub(crate) fn static_multicell_simple_cell<'o>(
    op: &'o CellOperation,
    schema: &TableSchema,
) -> Option<&'o str> {
    simple_cell_column(op).filter(|name| {
        schema
            .columns
            .iter()
            .any(|c| &c.name == name && c.is_static && is_complex_column(&c.data_type))
    })
}

impl DataWriter {
    /// A multi-cell column is stored as element cells only. Writing a whole
    /// value or tombstone for a static one as a simple cell leaves a file that
    /// nothing reads (#4799), so it is an error to get this far with one. That
    /// includes a `Value::Tombstone`: Cassandra 5.0.8 `UnfilteredSerializer`
    /// writes a multi-cell column as `ComplexColumnData` only, never as a cell.
    pub(super) fn refuse_whole_multicell_write(
        &self,
        static_ops: &[StaticMergedOp],
        schema: &TableSchema,
    ) -> Result<()> {
        for column in static_ops
            .iter()
            .filter_map(|mop| simple_cell_column(&mop.op))
        {
            if self.column_is_complex(schema, column) {
                return Err(Error::InvalidInput(format!(
                    "static multi-cell column '{column}' reached the writer as a whole write; \
                     it must be a complex deletion and element cells"
                )));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{Column, KeyColumn};
    use crate::storage::write_engine::mutation::{CellOperation, Mutation, PartitionKey, TableId};
    use crate::types::Value;

    fn schema_with_static() -> TableSchema {
        TableSchema {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![],
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "region".to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                    default: None,
                    is_static: true,
                },
                Column {
                    name: "quota".to_string(),
                    data_type: "int".to_string(),
                    nullable: true,
                    default: None,
                    is_static: true,
                },
            ],
            comments: std::collections::HashMap::new(),
            dropped_columns: std::collections::HashMap::new(),
        }
    }

    fn static_write(column: &str, value: Value, ts: i64) -> Mutation {
        let table_id = TableId::new("ks", "t");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let ops = vec![CellOperation::Write {
            column: column.to_string(),
            value,
        }];
        Mutation::new(table_id, pk, None, ops, ts, None)
    }

    fn static_op_text(ops: &[StaticMergedOp], column: &str) -> Option<String> {
        ops.iter().find_map(|m| match &m.op {
            CellOperation::Write {
                column: c,
                value: Value::Text(s),
            } if c == column => Some(String::from_utf8_lossy(s).into_owned()),
            _ => None,
        })
    }

    /// THE proof: feeding mutations ONE AT A TIME via `StaticOpsTracker`
    /// resolves the SAME winner as `collect_static_operations`'s whole-slice
    /// scan, for a fixture with a genuine last-write-wins conflict — checked
    /// against an INDEPENDENTLY reasoned expected winner (the strictly
    /// highest timestamp), not just old-path-equals-new-path.
    #[test]
    fn tracker_matches_whole_slice_for_lww_conflict() {
        let schema = schema_with_static();
        let mutations = vec![
            static_write("region", Value::text("us-east".to_string()), 100),
            static_write("region", Value::text("us-west".to_string()), 300), // wins: highest ts
            static_write("region", Value::text("eu-west".to_string()), 200),
            static_write("quota", Value::Integer(10), 150),
        ];

        // Whole-slice (today's production path, unchanged).
        let whole_slice = collect_static_operations(&mutations, &schema, None);

        // Incremental: fed one mutation at a time, in the SAME arrival order.
        let mut tracker = StaticOpsTracker::new();
        for m in &mutations {
            tracker.feed(m, &schema, None);
        }
        let incremental = tracker.finish();

        // Independent expectation: "us-west" (ts=300) is strictly the
        // highest timestamp among the "region" candidates.
        assert_eq!(
            static_op_text(&whole_slice, "region"),
            Some("us-west".to_string()),
            "whole-slice path must resolve the strictly-highest-timestamp winner"
        );
        assert_eq!(
            static_op_text(&incremental, "region"),
            Some("us-west".to_string()),
            "incremental tracker must resolve the SAME strictly-highest-timestamp winner"
        );
        assert_eq!(
            whole_slice.len(),
            incremental.len(),
            "both paths must resolve the same NUMBER of distinct static columns"
        );
    }

    /// Tie-break proof: at an EXACT timestamp tie, the LATER-fed candidate
    /// wins (the `>=` comparison) — proven independently by construction
    /// (the fixture's SECOND write at the tied timestamp is the one that
    /// must survive), and confirmed identical between the incremental
    /// tracker and the whole-slice path.
    #[test]
    fn tracker_matches_whole_slice_for_exact_timestamp_tie() {
        let schema = schema_with_static();
        let mutations = vec![
            static_write("region", Value::text("first".to_string()), 500),
            static_write("region", Value::text("second".to_string()), 500), // later-fed at the SAME ts: wins
        ];

        let whole_slice = collect_static_operations(&mutations, &schema, None);
        let mut tracker = StaticOpsTracker::new();
        for m in &mutations {
            tracker.feed(m, &schema, None);
        }
        let incremental = tracker.finish();

        assert_eq!(
            static_op_text(&whole_slice, "region"),
            Some("second".to_string()),
            "at an exact timestamp tie, the LATER mutation in arrival order must win"
        );
        assert_eq!(
            static_op_text(&incremental, "region"),
            Some("second".to_string()),
            "incremental tracker must resolve the tie identically to the whole-slice path"
        );
    }

    /// Shadow-floor proof: a mutation at or before the partition-tombstone
    /// floor contributes NOTHING, in both paths.
    #[test]
    fn tracker_matches_whole_slice_with_shadow_floor() {
        let schema = schema_with_static();
        let mutations = vec![
            static_write("region", Value::text("shadowed".to_string()), 100), // <= floor
            static_write("region", Value::text("survivor".to_string()), 300), // > floor
        ];
        let shadow_floor = Some(200i64);

        let whole_slice = collect_static_operations(&mutations, &schema, shadow_floor);
        let mut tracker = StaticOpsTracker::new();
        for m in &mutations {
            tracker.feed(m, &schema, shadow_floor);
        }
        let incremental = tracker.finish();

        assert_eq!(
            static_op_text(&whole_slice, "region"),
            Some("survivor".to_string())
        );
        assert_eq!(
            static_op_text(&incremental, "region"),
            Some("survivor".to_string()),
            "incremental tracker must apply the SAME shadow-floor gate"
        );
    }

    /// Empty input: both paths resolve to nothing.
    #[test]
    fn tracker_matches_whole_slice_for_empty_input() {
        let schema = schema_with_static();
        let whole_slice = collect_static_operations(&[], &schema, None);
        let tracker = StaticOpsTracker::new();
        let incremental = tracker.finish();
        assert!(whole_slice.is_empty());
        assert!(incremental.is_empty());
    }

    /// #4799: a whole write of a static multi-cell column is refused, not
    /// written as a simple cell. A `NULL` write, which emits no cell, is not.
    #[test]
    fn a_whole_write_of_a_static_multicell_column_is_refused() {
        let mut schema = schema_with_static();
        schema.columns.push(Column {
            name: "tags".to_string(),
            data_type: "set<int>".to_string(),
            nullable: true,
            default: None,
            is_static: true,
        });
        let column = || "tags".to_string();
        let value = || Value::Set(vec![Value::Integer(7)]);
        let write = |op: CellOperation| {
            let mut mutation = static_write("region", Value::Null, 2_000_000);
            mutation.operations = vec![op];
            let mut stats = StatisticsMetadata::new();
            stats.min_timestamp = 1_000_000;
            stats.min_ttl = 0;
            stats.min_local_deletion_time = 0;
            DataWriter::new(stats).write_static_row(&mutation, &schema)
        };
        for op in [
            CellOperation::Write {
                column: column(),
                value: value(),
            },
            CellOperation::WriteWithTtl {
                column: column(),
                value: value(),
                ttl_seconds: 60,
                local_deletion_time: None,
            },
            CellOperation::Delete {
                column: column(),
                local_deletion_time: None,
            },
            CellOperation::Write {
                column: column(),
                value: Value::Tombstone(Box::new(crate::types::TombstoneInfo {
                    deletion_time: 2_000_000,
                    tombstone_type: crate::types::TombstoneType::CellTombstone,
                    ttl: None,
                    local_deletion_time: 1,
                    range_start: None,
                    range_end: None,
                })),
            },
        ] {
            let result = write(op.clone());
            assert!(
                matches!(&result, Err(Error::InvalidInput(m)) if m.contains("'tags'")),
                "{op:?}: {result:?}"
            );
        }
        let null = write(CellOperation::Write {
            column: column(),
            value: Value::Null,
        });
        assert!(null.is_ok(), "{null:?}");
    }
}
