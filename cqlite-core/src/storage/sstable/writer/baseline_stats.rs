//! Encoding baselines folded over a partition before it is written
//! (issue #729 two-pass flush).

use super::*;

impl SSTableWriter {
    /// The baselines of a memtable partition, against the schema this writer
    /// emits with. Its mutations are written as they are (#4739).
    pub(crate) fn baseline_stats_for(&self, mutations: &[Mutation]) -> (i64, i32, i32) {
        Self::fold_baselines(mutations, &self.schema)
    }

    /// Compute the encoding baseline stats (min values only) from a slice of mutations.
    ///
    /// Used for the pre-pass before `write_partition` is called (issue #729
    /// two-pass flush).  Returns `(min_timestamp, min_local_deletion_time, min_ttl)`.
    /// Sentinel value `i64::MAX` / `i32::MAX` is returned for each field when no
    /// relevant data is found in the slice (caller should handle via `.min()`
    /// accumulation and then pass the final result to `pre_seed_encoding_baselines`).
    ///
    /// `mutations_slice` is one memtable PARTITION's mutations (the caller,
    /// `WriteEngine::flush_internal_async`, calls this once per partition and
    /// `.min()`s the results across all partitions before locking the
    /// baseline). `schema` decides clustering-row grouping and static-column
    /// classification for the issue #4246 shadow gate below.
    ///
    /// Issue #4246: this is the baseline `WriteEngine::flush_internal_async`
    /// LOCKS via `pre_seed_encoding_baselines` BEFORE any partition is
    /// written — `write_partition`'s own per-mutation fold runs strictly
    /// AFTER that lock and can only ever LOWER `min_timestamp` further
    /// (`update_timestamp`'s fold is a plain `.min()`), never raise a
    /// too-low pre-seeded value back up. So gating `write_partition`'s own
    /// fold (done separately, see its call site) is necessary but NOT
    /// sufficient in any production flush — THIS function is where the fix
    /// must actually take effect: a mutation whose clustering-row group is
    /// fully shadow-dropped by a covering partition/range tombstone (and so
    /// never reaches Data.db) must not lower the baseline Cassandra's own
    /// `MetadataCollector` would compute from the SAME emitted rows.
    pub fn compute_mutations_baseline_stats(
        mutations_slice: &[Mutation],
        schema: &TableSchema,
    ) -> (i64, i32, i32) {
        // Fold what `write_partition` will emit: a multi-cell assignment adds a
        // deletion one microsecond older than the write (#4739). An invalid
        // value is folded as given; `write_partition` reports it.
        let lowered = data_writer::lower_collection_writes(mutations_slice, schema);
        Self::fold_baselines(lowered.as_deref().unwrap_or(mutations_slice), schema)
    }

    /// The fold itself, over mutations in the form they are emitted.
    fn fold_baselines(mutations_slice: &[Mutation], schema: &TableSchema) -> (i64, i32, i32) {
        let mut min_timestamp = i64::MAX;
        let mut min_ldt = i32::MAX;
        let mut min_ttl = i32::MAX;

        // Tombstone MARKERS are never themselves row-shadowed — they ARE the
        // deletion — so they always contribute, folded unconditionally here
        // exactly as before this fix.
        //
        // DELIBERATELY folds EVERY mutation's OWN `partition_tombstone`, not
        // just the WINNING one `write_partition`'s marker fold keeps
        // (`.max_by_key(|pt| pt.deletion_time)`, the only one actually
        // EMITTED into Data.db's partition header — issue #4246 roborev
        // round-4 Medium finding, verified empirically: two `DELETE`s for
        // one partition in a single flush batch, PT@5 superseded by PT@10,
        // persists `min_timestamp = 5`, even though only the `@10` marker is
        // written). This is the SAME architectural pattern #4286 already
        // documents for row content (two separate `DELETE` CQL statements
        // are two separate `PartitionUpdate`s, each contributing
        // UNCONDITIONALLY to real Cassandra's `EncodingStats.Collector`,
        // `SkipListMemtable.put`) — not a defect this function should close:
        // `write_partition`'s OWN winning-only marker fold can only ever
        // LOWER this pre-seeded value further, never raise it, so folding
        // EVERY partition tombstone here (the group-wide MINIMUM across all
        // candidates) is the ENCODING-baseline-correct behavior, and
        // `write_partition`'s own fold is consequently a no-op whenever this
        // pre-seed already dominates. See #4286 for the full accounting.
        for mutation in mutations_slice {
            if let Some(pt) = &mutation.partition_tombstone {
                min_timestamp = min_timestamp.min(pt.deletion_time);
                min_ldt = min_ldt.min(pt.local_deletion_time);
            }
            for rt in &mutation.range_tombstones {
                min_timestamp = min_timestamp.min(rt.deletion_time);
                min_ldt = min_ldt.min(rt.local_deletion_time);
            }
        }

        let partition_floor = mutations_slice
            .iter()
            .filter_map(|m| m.partition_tombstone.as_ref())
            .map(|pt| pt.deletion_time)
            .max();
        let range_tombstones: Vec<_> = mutations_slice
            .iter()
            .flat_map(|m| m.range_tombstones.iter())
            .cloned()
            .collect();
        let schema_has_static = schema.columns.iter().any(|c| c.is_static);

        // Group the row-bearing mutations by clustering key (mirrors
        // `merge_clustering_rows`'s own adjacency grouping) and fold ONLY the
        // groups that actually survive shadow filtering — the same
        // `DataWriter::merge_row_group` decision `write_partition`'s emitter
        // makes. Sorted locally (this slice is memtable-internal storage,
        // not guaranteed pre-sorted, unlike `write_partition`'s own
        // caller-sorted `mutations`).
        let mut row_mutations = data_writer::clustering_row_mutations(mutations_slice, schema);
        row_mutations.sort_by(|a, b| match (&a.clustering_key, &b.clustering_key) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(ck_a), Some(ck_b)) => ck_a
                .compare(ck_b, schema)
                .unwrap_or_else(|_| ck_a.cmp(ck_b)),
        });

        data_writer::for_each_clustering_row_group(
            &row_mutations,
            schema,
            partition_floor,
            &range_tombstones,
            |group, shadow_floor| {
                let survives =
                    stats_fold::row_group_survives(group, schema, schema_has_static, shadow_floor);
                // GROUP-level gating only (issue #4246): deliberately NOT the
                // per-mutation `deletion_ts` refinement `write_partition` (the
                // PERSISTED-stats fold, below) uses. This function computes the
                // ENCODING baseline (`pre_seed_encoding_baselines`'s input),
                // which is a SEPARATE Cassandra concept from the persisted STATS
                // component `write_partition`'s fold feeds: Cassandra's own
                // `EncodingStats` accumulates from EVERY memtable update applied
                // (`SkipListMemtable.put`'s `statsCollector.update(update.stats())`,
                // cassandra-5.0.8), UNCONDITIONALLY — it does not re-derive from
                // the post-reconciliation row the way `MetadataCollector`
                // (persisted STATS) does. Verified against `issue_717_row_
                // tombstone_columns_subset.rs::row_tombstone_emits_columns_subset`,
                // a Cassandra-rejection-motivated byte-level test asserting an
                // INSERT-then-DELETE for the SAME clustering key in ONE flush
                // batch encodes its tombstone delta against the INSERT's
                // timestamp, not the DELETE's — the per-mutation refinement
                // broke it. So an INSERT shadowed by a same-batch, same-key
                // DELETE (unlike a range/partition-tombstone shadow, which this
                // group-level gate already excludes correctly since the
                // SHADOWED clustering key's own group returns `None`) is a
                // KNOWN, DOCUMENTED residual of this fix: the ENCODING baseline
                // still includes it, matching Cassandra, but the PERSISTED STATS
                // component inherits that same (possibly lower) value here too,
                // since `pre_seed_encoding_baselines` seeds `self.stats` from
                // this function's return value directly — see
                // `issue_4246_writer_stats_shadow_regression.rs`'s
                // `insert_then_delete_same_batch_baseline_residual_is_documented`
                // for the exact boundary this leaves.
                for mutation in group {
                    let carries_static = schema_has_static
                        && mutation
                            .operations
                            .iter()
                            .any(|op| data_writer::is_static_operation(op, schema));
                    if survives || carries_static {
                        Self::fold_one_mutation_baseline(
                            mutation,
                            schema,
                            &mut min_timestamp,
                            &mut min_ldt,
                            &mut min_ttl,
                        );
                    }
                }
            },
        );

        // Wholly-static mutations (excluded from `row_mutations` above) are
        // out of the SHADOW-GATING part of this fix's verified scope (see
        // `stats_fold::row_group_survives`'s doc comment) — their row CONTENT
        // is folded unconditionally, matching prior behavior. Their own ROW
        // DELETION is not: `fold_one_mutation_baseline` re-derives that from
        // `is_static_row_mutation` internally (issue #4246 roborev round 10),
        // so this call site stays a plain per-mutation fold and the two
        // call sites cannot answer that question differently.
        for mutation in mutations_slice {
            if data_writer::is_static_row_mutation(mutation, schema) {
                Self::fold_one_mutation_baseline(
                    mutation,
                    schema,
                    &mut min_timestamp,
                    &mut min_ldt,
                    &mut min_ttl,
                );
            }
        }

        (min_timestamp, min_ldt, min_ttl)
    }

    /// One mutation's row-content contribution to the encoding baseline
    /// (issue #4246): everything `compute_mutations_baseline_stats` used to
    /// fold unconditionally EXCEPT the partition/range tombstone MARKER
    /// fields, which that function folds separately and unconditionally
    /// (they are never row-shadowed). Extracted so the caller can gate
    /// exactly this row-content fold on `stats_fold::row_group_survives`
    /// without duplicating the per-`CellOperation` classification logic.
    ///
    /// `schema` is used for ONE decision: whether `mutation` is a STATIC-ROW
    /// CARRIER, whose own row deletion this function must not fold — see the
    /// two `row_deletion_is_emitted` sites below and
    /// [`stats_fold::fold_static_carrier_stats`]'s doc comment for the
    /// adjudication and its Cassandra authority.
    fn fold_one_mutation_baseline(
        mutation: &Mutation,
        schema: &TableSchema,
        min_timestamp: &mut i64,
        min_ldt: &mut i32,
        min_ttl: &mut i32,
    ) {
        // Issue #4246 roborev round 10. A STATIC-ROW CARRIER's own row
        // deletion — in EITHER representation, `CellOperation::DeleteRow` or
        // the #932 decoupled `Mutation::row_tombstone` field — is never
        // written to Data.db: `is_static_operation` returns `false` for
        // `DeleteRow` (so `collect_static_operations`/`StaticOpsTracker::feed`
        // drop it before the merged set the emitter writes from), and
        // `write_static_row_with_prev_size` never consults `row_tombstone` at
        // all. Full adjudication + the pinned `cassandra-5.0.8`
        // `SortedTableWriter::addStaticRow`/`Rows.collectStats` authority:
        // `stats_fold::fold_static_carrier_stats`'s doc comment.
        //
        // Round 8 removed the equivalent phantom from the DIRECT fold path
        // (`fold_static_carrier_stats`, which feeds `self.stats` from
        // `write_partition`/`KWayMerger::merge`/`maintenance_step`). THIS is
        // the SECOND, independent path to the SAME persisted field:
        // `compute_mutations_baseline_stats` -> here ->
        // `pre_seed_encoding_baselines`, which assigns the returned `min_ldt`
        // VERBATIM into `self.stats.min_local_deletion_time`. Because
        // `write_partition`'s own fold runs strictly AFTER that assignment and
        // is a `.min()`, it can only LOWER the value further, never raise a
        // phantom-contaminated one back — so gating the direct path alone left
        // the phantom fully intact in the persisted `Statistics.db`. (It is
        // invisible to the tombstone-drop-time histogram, because pre-seeding
        // is a field assignment rather than an `update_local_deletion_time`
        // call — which is precisely how it survived rounds 8 and 9.)
        //
        // Both re-derivations of "was this actually emitted?" have to answer
        // identically, and nothing structurally forces them to; that coupling
        // is what issue #4320 proposes to remove by deriving stats from the
        // emitted artifact instead.
        //
        // WHY THE #4286 "ENCODING STATS ACCUMULATE UNCONDITIONALLY" DOCTRINE
        // (quoted at length in `compute_mutations_baseline_stats` above) DOES
        // NOT COVER THIS. That doctrine is about updates Cassandra's
        // `SkipListMemtable.put` folds into `EncodingStats` even though
        // RECONCILIATION later supersedes them — e.g. a partition tombstone
        // that loses to a newer one. Those markers ARE emitted, by some
        // writer, in some generation; the fold merely predates the winner
        // being chosen. A static carrier's row deletion is categorically
        // different: it is emitted by NOTHING, in EITHER representation, so
        // there is no `Row` object for Cassandra's `addStaticRow` to hand to
        // `Rows.collectStats` in the first place (pinned `cassandra-5.0.8`:
        // `partitionWriter.addStaticRow(row); if (!row.isEmpty())
        // Rows.collectStats(row, metadataCollector);` — same object, adjacent
        // statements). Excluding it can also never underflow an encoding
        // delta, because a delta is only computed for bytes that ARE written.
        //
        // NOTE the asymmetry this deliberately preserves: a `Delete { column }`
        // targeting a STATIC column IS emitted (`is_static_operation` returns
        // `true` for it), so its LDT stays an unconditional contribution below.
        // Only the ROW deletion is phantom, and only on a static carrier.
        let row_deletion_is_emitted = !data_writer::is_static_row_mutation(mutation, schema);

        *min_timestamp = (*min_timestamp).min(mutation.timestamp_micros);

        // Issue #1018: a simple `Write`/`WriteWithTtl`/`Delete` cell may carry
        // its OWN (lower) per-cell timestamp in
        // `Mutation::cell_write_timestamps` — a live cell's writetime OR a cell
        // tombstone's markedForDeleteAt (the compaction merge→mutation path
        // records it when it differs from the row's `timestamp_micros`). The
        // DataWriter emits that cell's explicit timestamp as a `min_timestamp`
        // delta, so the pre-seeded baseline must cover EVERY per-cell timestamp
        // — otherwise `min_timestamp` could be pre-seeded ABOVE an emitted
        // cell's actual (lower) timestamp and the unsigned-VInt delta
        // underflows/wraps. Fold them all in here, mirroring the per-cell
        // timestamp threading in `rows.rs` / `encoding.rs`.
        if let Some(cell_ts) = &mutation.cell_write_timestamps {
            for ts in cell_ts.values() {
                *min_timestamp = (*min_timestamp).min(*ts);
            }
        }

        for op in &mutation.operations {
            match op {
                crate::storage::write_engine::mutation::CellOperation::WriteWithTtl {
                    ttl_seconds,
                    local_deletion_time,
                    ..
                } => {
                    let ttl = *ttl_seconds as i32;
                    if ttl > 0 {
                        *min_ttl = (*min_ttl).min(ttl);
                        // Issue #1538: the encoding baseline must match the LDT
                        // the expiring cell will ACTUALLY be written with, else
                        // the unsigned delta underflows. An authoritative
                        // per-cell `local_deletion_time: Some(L)` is emitted with
                        // `L` verbatim (a surviving expiring cell preserved
                        // through compaction); `None` derives `now + ttl`.
                        let ldt = match local_deletion_time {
                            Some(l) => *l,
                            None => {
                                let now_seconds = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map(|d| d.as_secs() as i32)
                                    .unwrap_or(0);
                                now_seconds.saturating_add(ttl)
                            }
                        };
                        *min_ldt = (*min_ldt).min(ldt);
                    }
                }
                op @ crate::storage::write_engine::mutation::CellOperation::Delete { .. } => {
                    // Issue #764 / #921 finding 2: the encoding baseline must
                    // match the LDT the row/cell tombstone will ACTUALLY be
                    // written with, else the delta underflows. A `Delete` with
                    // a per-cell `local_deletion_time: Some(L)` is emitted with
                    // `L` verbatim; reuse the emit path's
                    // `op_cell_local_deletion_time` helper so the pre-seeded
                    // baseline always covers the smallest LDT actually written.
                    //
                    // UNCONDITIONAL, including on a static carrier: a cell
                    // tombstone on a static column IS emitted (see the
                    // asymmetry note on `row_deletion_is_emitted` above).
                    let ldt =
                        crate::storage::sstable::writer::data_writer::op_cell_local_deletion_time(
                            op, mutation,
                        );
                    *min_ldt = (*min_ldt).min(ldt);
                }
                op @ crate::storage::write_engine::mutation::CellOperation::DeleteRow => {
                    // Same #764 / #921 rule as `Delete` above — but only when
                    // the row deletion is actually emitted. On a STATIC CARRIER
                    // it never is (issue #4246 roborev round 10; see
                    // `row_deletion_is_emitted` above), so folding its LDT
                    // would seed the persisted `min_local_deletion_time` from
                    // bytes that were never written — and the below-baseline
                    // guard it exists to satisfy cannot fire for a deletion the
                    // emitter will not write.
                    if row_deletion_is_emitted {
                        let ldt = crate::storage::sstable::writer::data_writer::
                            op_cell_local_deletion_time(op, mutation);
                        *min_ldt = (*min_ldt).min(ldt);
                    }
                }
                // Issue #887: the pre-seeded baseline path must fold the SAME
                // marker timestamps/LDTs the DataWriter delta-encodes (it
                // subtracts `min_timestamp` / `min_local_deletion_time` from
                // `marked_for_delete_at` and the element LDT). A
                // `ComplexDeletion`/`WriteComplexElement` carrying a timestamp or
                // LDT BELOW the mutation's own values would make the delta
                // underflow when baselines are locked — exactly what #729's
                // two-pass flush is meant to prevent. Mirror the non-pre-seeded
                // accumulation in `write_partition`.
                crate::storage::write_engine::mutation::CellOperation::ComplexDeletion {
                    marked_for_delete_at,
                    local_deletion_time,
                    ..
                } => {
                    // Exclude LIVE / NO_DELETION sentinels exactly as the
                    // `update_*` chokepoints do (issue #851), so a sentinel
                    // marker cannot drag the min baselines to `i64::MIN` /
                    // `i32::MAX`.
                    if *marked_for_delete_at != i64::MIN && *marked_for_delete_at != i64::MAX {
                        *min_timestamp = (*min_timestamp).min(*marked_for_delete_at);
                    }
                    if *local_deletion_time != i32::MAX {
                        *min_ldt = (*min_ldt).min(*local_deletion_time);
                    }
                }
                crate::storage::write_engine::mutation::CellOperation::WriteComplexElement {
                    timestamp_micros,
                    ttl_seconds,
                    local_deletion_time,
                    ..
                } => {
                    if *timestamp_micros != i64::MIN && *timestamp_micros != i64::MAX {
                        *min_timestamp = (*min_timestamp).min(*timestamp_micros);
                    }
                    if let Some(ttl) = ttl_seconds {
                        let ttl = *ttl as i32;
                        if ttl > 0 {
                            *min_ttl = (*min_ttl).min(ttl);
                        }
                    }
                    if let Some(ldt) = local_deletion_time {
                        if *ldt != i32::MAX {
                            *min_ldt = (*min_ldt).min(*ldt);
                        }
                    }
                }
                crate::storage::write_engine::mutation::CellOperation::Write { .. } => {}
            }
        }

        // Partition-level TTL (top-level ttl_seconds on the Mutation)
        if let Some(ttl) = mutation.ttl_seconds.filter(|t| *t != 0) {
            let ttl = ttl as i32;
            if ttl > 0 {
                *min_ttl = (*min_ttl).min(ttl);
                let now_seconds = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs() as i32)
                    .unwrap_or(0);
                let ldt = now_seconds.saturating_add(ttl);
                *min_ldt = (*min_ldt).min(ldt);
            }
        }

        // Issue #1721: a decoupled row tombstone (#932
        // `Mutation::row_tombstone = Some((deletion_time, ldt))`) is emitted by
        // DataWriter as a `HAS_DELETION` row stamped with its OWN
        // `(deletion_time, ldt)` — DECOUPLED from `timestamp_micros`, so the
        // folds above never see it. The pre-seeded flush path locks THIS
        // baseline; without folding the row tombstone, `min_ldt` stays
        // `i32::MAX` and the below-baseline guard in data_writer/rows.rs rejects
        // the row (and the `deletion_time` delta underflows against
        // `min_timestamp`). Mirror the `partition_tombstone` fold; LIVE
        // sentinels never reach this field.
        //
        // Issue #4246 roborev round 10: gated on `row_deletion_is_emitted` for
        // the SAME reason as the `DeleteRow` arm above. This is the SECOND
        // representation of a static carrier's phantom row deletion —
        // `write_static_row_with_prev_size` never reads `row_tombstone`, so
        // neither its `deletion_time` nor its `ldt` reaches Data.db, and
        // #1721's below-baseline argument (quoted above) is about a CLUSTERING
        // row, whose deletion `merge_row_group` really does emit.
        if row_deletion_is_emitted {
            if let Some((deletion_time, ldt)) = mutation.row_tombstone {
                *min_timestamp = (*min_timestamp).min(deletion_time);
                *min_ldt = (*min_ldt).min(ldt);
            }
        }
    }
}
