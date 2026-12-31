//! Streaming SELECT producer (`execute_streaming_background`) — issue #1578 split.
//!
//! Relocated verbatim from `execute.rs` (epic #1116 file-size split) so the
//! materializing runner and the streaming producer live in separate files. As a
//! child module of `select_executor` this reaches `mod.rs`'s private items
//! directly; logic, ordering, and error handling are unchanged.

use super::cql_predicate::cql_matches;
use super::{
    apply_forcing, build_row_from_scan_cached, classify_partition_lookup, honest_targeted_path,
    partition_key_digest, point_requires_engaged, sort_rows_by_token, validate_token_predicates,
    ForcedPlan, PartitionKeyCache, PartitionLookupOutcome,
};
use super::{
    AccessPath, ExecutionStep, FallbackReason, QueryRow, Result, SelectExecutor, StorageEngine,
    TableId, TableSchema,
};
use crate::config::ReadPathMode;
use std::sync::Arc;
use tokio::sync::mpsc;

impl SelectExecutor {
    /// Background task: Execute streaming scan and send rows through channel
    pub(super) async fn execute_streaming_background(
        storage: Arc<StorageEngine>,
        // Issue #1587 (E5): schema resolved ONCE per query by `execute_streaming`
        // and moved into this task — no per-scan-step registry lock + deep clone.
        query_schema: Option<Arc<TableSchema>>,
        _table_id: TableId,
        execution_steps: Vec<ExecutionStep>,
        tx: mpsc::Sender<Result<QueryRow>>,
        buffer_size: usize,
        // Issue #1918: the read-path forcing mode, resolved once by
        // `execute_streaming` (so an invalid env value fails the query
        // synchronously before this task is spawned).
        mode: ReadPathMode,
    ) -> Result<()> {
        // Issue #581: LIMIT/OFFSET must be enforced by the producer in the
        // streaming path. The `ExecutionStep::Limit` arm previously only logged a
        // message and relied on a consumer that never applied it, so
        // `execute_streaming` yielded the full result set regardless of LIMIT.
        // Extract the bound up front (steps are ordered with Limit after the scan)
        // and stop sending once it is satisfied — mirroring `execute_limit`
        // (drain OFFSET, then truncate to `count`) row-by-row so the producer
        // stops scanning early.
        let limit = execution_steps.iter().find_map(|step| match step {
            ExecutionStep::Limit { count, offset } => Some((*count, offset.unwrap_or(0))),
            _ => None,
        });
        let (limit_count, mut offset_remaining) = match limit {
            Some((count, offset)) => (Some(count), offset),
            None => (None, 0),
        };

        // A `LIMIT 0` means no rows can ever be sent; return before scanning.
        if limit_count == Some(0) {
            return Ok(());
        }

        // Issue #757: PER PARTITION LIMIT caps rows per partition before the
        // query-wide LIMIT/OFFSET. The scan yields rows grouped by partition
        // key, so we track the current partition and reset the counter at each
        // boundary. Issue #1590 (E8): the boundary is compared on the partition
        // key's 128-bit `partition_key_digest` (a heap-free hash of the key bytes
        // we already hold) as a FAST pre-check, then confirmed by EXACT byte
        // equality against the current partition's raw bytes — stored ONCE when
        // the boundary advances, never cloned per row. This keeps correctness
        // independent of digest collisions (a collision between two DISTINCT
        // partitions never shares a counter).
        let per_partition_limit = execution_steps.iter().find_map(|step| match step {
            ExecutionStep::PerPartitionLimit { count } => Some(*count),
            _ => None,
        });
        let mut current_partition: Option<(u128, Vec<u8>)> = None;
        let mut partition_count: u64 = 0;

        let mut sent: u64 = 0;

        for step in &execution_steps {
            match step {
                ExecutionStep::SSTableScan {
                    table,
                    predicates,
                    projection,
                    ..
                } => {
                    let schema_opt = query_schema.as_deref();

                    // FINDING 2 (Issue #955 follow-up): reject a `token(...)` whose
                    // columns are not the full partition key in declared order
                    // before scanning (same rule as the materializing path).
                    validate_token_predicates(predicates, schema_opt)?;

                    // Issue #949: a fully-constrained `WHERE pk = ?` is served by a
                    // partition-targeted lookup that prunes SSTables via bloom/BTI,
                    // instead of streaming a scan over every SSTable. The resulting
                    // rows are sent through the same per-row pipeline below
                    // (predicates, PER PARTITION LIMIT, OFFSET, LIMIT). Note
                    // `scan_partition` reconciles across SSTable generations like the
                    // materializing `scan()` (last-write-wins + tombstone shadowing),
                    // which is the authoritative read semantics; it does not merely
                    // mirror `scan_stream`'s per-key merge.
                    // Issue #1918: the single forcing gate wraps the classifier
                    // outcome. Forced `full` records the distinct `ForcedFullScan`
                    // reason and skips the targeted branches (`lookup = None`) so
                    // the shared full-scan streaming code below runs; `point` fails
                    // closed on a classification `Fallback` inside `apply_forcing`.
                    let outcome = classify_partition_lookup(predicates, schema_opt);
                    let lookup = match apply_forcing(outcome, mode)? {
                        ForcedPlan::ForceFullScan => {
                            crate::query::access_path::record(AccessPath::FallbackFullScan {
                                reason: FallbackReason::ForcedFullScan,
                            });
                            None
                        }
                        ForcedPlan::Proceed(o) => Some(o),
                    };
                    if let Some(PartitionLookupOutcome::Targeted(ref pk_bytes)) = lookup {
                        // Issue #960: the streaming analogue of the materializing
                        // partition-targeted lookup. Epic #951 (honest paths): the
                        // `tombstones` build's `scan_partition` is a full-scan +
                        // retain with NO prune, reported via `engaged == false`; only
                        // claim `StreamingPartitionLookup` when it really pruned.
                        let (rows, engaged) =
                            storage.scan_partition(table, pk_bytes, schema_opt).await?;
                        // Issue #1918: `point` fails closed on the tombstones-build
                        // no-prune rather than silently full-scanning.
                        point_requires_engaged(
                            mode,
                            engaged,
                            FallbackReason::TombstonesBuildNoPrune,
                        )?;
                        crate::query::access_path::record(honest_targeted_path(
                            AccessPath::StreamingPartitionLookup,
                            engaged,
                        ));
                        // Issue #1817: hoist the partition-key decode across a
                        // partition's rows (a lookup returns one partition's rows).
                        let mut pk_cache = PartitionKeyCache::default();
                        for (key, value) in rows {
                            let part_sig =
                                per_partition_limit.map(|_| partition_key_digest(&key.0));
                            let Some(row) = build_row_from_scan_cached(
                                key,
                                value,
                                projection,
                                schema_opt,
                                &mut pk_cache,
                            ) else {
                                continue;
                            };
                            if !cql_matches(&row, predicates, schema_opt)? {
                                continue;
                            }
                            if let (Some(cap), Some(sig)) = (per_partition_limit, part_sig) {
                                // Fast digest pre-check, then EXACT byte confirm so a
                                // digest collision between DISTINCT partitions never
                                // shares a counter (issue #1590).
                                let same = matches!(
                                    &current_partition,
                                    Some((d, bytes))
                                        if *d == sig && bytes.as_slice() == row.key.as_bytes()
                                );
                                if !same {
                                    // Clone the key bytes ONCE per boundary, not per row.
                                    current_partition = Some((sig, row.key.as_bytes().to_vec()));
                                    partition_count = 0;
                                }
                                if partition_count >= cap {
                                    continue;
                                }
                                partition_count += 1;
                            }
                            if offset_remaining > 0 {
                                offset_remaining -= 1;
                                continue;
                            }
                            if tx.send(Ok(row)).await.is_err() {
                                return Ok(());
                            }
                            sent += 1;
                            if let Some(count) = limit_count {
                                if sent >= count {
                                    return Ok(());
                                }
                            }
                        }
                        // This SSTableScan step is fully served by the lookup.
                        continue;
                    }

                    // Issue #955: `WHERE pk IN (...)` over the complete key is the
                    // union of N partition-targeted lookups. Gather them, sort by
                    // token to match full-scan order, then drive the same per-row
                    // pipeline (predicates, PER PARTITION LIMIT, OFFSET, LIMIT).
                    if let Some(PartitionLookupOutcome::MultiTargeted(ref pk_keys)) = lookup {
                        // Epic #951 (honest paths): each lookup reports whether it
                        // pruned. On the `tombstones` build every call full-scans
                        // (`engaged == false`); claim `MultiPartitionLookup` only when
                        // the lookups actually pruned, else report the honest fallback.
                        let mut combined = Vec::new();
                        let mut all_engaged = true;
                        for pk_bytes in pk_keys {
                            let (rows, engaged) =
                                storage.scan_partition(table, pk_bytes, schema_opt).await?;
                            all_engaged &= engaged;
                            combined.extend(rows);
                        }
                        // Issue #1918: `point` fails closed when the fan-out did not
                        // prune (tombstones build).
                        point_requires_engaged(
                            mode,
                            all_engaged,
                            FallbackReason::TombstonesBuildNoPrune,
                        )?;
                        crate::query::access_path::record(honest_targeted_path(
                            AccessPath::MultiPartitionLookup,
                            all_engaged,
                        ));
                        sort_rows_by_token(&mut combined);
                        // Issue #1817: hoist the partition-key decode across a
                        // partition's rows (combined is token-sorted, so a
                        // partition's rows are contiguous).
                        let mut pk_cache = PartitionKeyCache::default();
                        for (key, value) in combined {
                            let part_sig =
                                per_partition_limit.map(|_| partition_key_digest(&key.0));
                            let Some(row) = build_row_from_scan_cached(
                                key,
                                value,
                                projection,
                                schema_opt,
                                &mut pk_cache,
                            ) else {
                                continue;
                            };
                            if !cql_matches(&row, predicates, schema_opt)? {
                                continue;
                            }
                            if let (Some(cap), Some(sig)) = (per_partition_limit, part_sig) {
                                // Fast digest pre-check, then EXACT byte confirm so a
                                // digest collision between DISTINCT partitions never
                                // shares a counter (issue #1590).
                                let same = matches!(
                                    &current_partition,
                                    Some((d, bytes))
                                        if *d == sig && bytes.as_slice() == row.key.as_bytes()
                                );
                                if !same {
                                    // Clone the key bytes ONCE per boundary, not per row.
                                    current_partition = Some((sig, row.key.as_bytes().to_vec()));
                                    partition_count = 0;
                                }
                                if partition_count >= cap {
                                    continue;
                                }
                                partition_count += 1;
                            }
                            if offset_remaining > 0 {
                                offset_remaining -= 1;
                                continue;
                            }
                            if tx.send(Ok(row)).await.is_err() {
                                return Ok(());
                            }
                            sent += 1;
                            if let Some(count) = limit_count {
                                if sent >= count {
                                    return Ok(());
                                }
                            }
                        }
                        // This SSTableScan step is fully served by the lookups.
                        continue;
                    }

                    // Issue #960: the streaming path did not take a targeted
                    // lookup; report the honest fallback reason. `lookup` is the
                    // `Fallback` arm here (the `Targeted`/`MultiTargeted` arms
                    // returned above via `continue`). Issue #1918: forced `full`
                    // (`lookup == None`) already recorded `ForcedFullScan` above, so
                    // it falls straight through to the full scan without re-recording.
                    if let Some(PartitionLookupOutcome::Fallback(reason)) = lookup {
                        crate::query::access_path::record(AccessPath::FallbackFullScan { reason });
                    }

                    // Issue #790: pull rows lazily from a bounded streaming scan
                    // instead of materializing the full result `Vec`. The reader
                    // parses one entry at a time into this channel, so live heap
                    // stays bounded by `buffer_size` rather than O(result rows).
                    // Issue #1592: consume the BATCHED streaming surface — one
                    // async wake per batch, not per row. Flattening each batch
                    // yields the same rows in the same order as `scan_stream`.
                    let mut scan_stream = storage
                        .scan_stream_batched(table, None, None, schema_opt, buffer_size)
                        .await?;

                    // Issue #1817: hoist the partition-key decode across a
                    // partition's rows. The cache persists ACROSS batches (a
                    // partition may straddle a batch boundary), so a partition's
                    // key is decoded once regardless of batching.
                    let mut pk_cache = PartitionKeyCache::default();
                    loop {
                        // #1695: stop as soon as OUR consumer is gone, even with nothing
                        // to send AND even while the upstream batch is still coming.
                        //
                        // `tx.send(..).is_err()` below is otherwise the only stop signal,
                        // and it is reached only by a row that SURVIVES the row build,
                        // the predicates, the per-partition limit and the OFFSET skip —
                        // every one of which `continue`s. A no-match predicate, or an
                        // OFFSET past the result set, therefore sent nothing, checked
                        // nothing, and drained this whole scan after the caller already
                        // had its `QueryTimeout`.
                        //
                        // A bare `is_closed()` at the top of the loop was NOT enough
                        // (roborev round 11): it runs only after `recv()` RETURNS, so a
                        // stalled or slow upstream batch never reached it. Awaiting
                        // `tx.closed()` CONCURRENTLY with the batch bounds the wait
                        // itself — the same correction round 10 forced on the export
                        // chunk pull, which I applied there and not here.
                        //
                        // `biased` so closure is polled BEFORE the batch: an already-gone
                        // consumer ends the scan without first taking another batch.
                        //
                        // This task also holds `scan_stream`, the STORAGE producer's
                        // receiver, so the `is_closed()` check down in `generation_merge`
                        // cannot fire on our behalf: from the storage side its consumer
                        // is alive and asking for batches. One check per layer, and
                        // neither substitutes for the other.
                        let batch = tokio::select! {
                            biased;
                            _ = tx.closed() => return Ok(()),
                            next = scan_stream.recv() => match next {
                                Some(batch) => batch,
                                None => break,
                            },
                        };
                        for (key, value) in batch? {
                            // Capture the partition-key digest before `key` is moved
                            // into row construction (only when needed).
                            let part_sig =
                                per_partition_limit.map(|_| partition_key_digest(&key.0));
                            let Some(row) = build_row_from_scan_cached(
                                key,
                                value,
                                projection,
                                schema_opt,
                                &mut pk_cache,
                            ) else {
                                continue;
                            };

                            if !cql_matches(&row, predicates, schema_opt)? {
                                continue;
                            }

                            // Apply PER PARTITION LIMIT: cap matching rows per
                            // partition, before OFFSET/LIMIT (Cassandra semantics).
                            if let (Some(cap), Some(sig)) = (per_partition_limit, part_sig) {
                                // Fast digest pre-check, then EXACT byte confirm so a
                                // digest collision between DISTINCT partitions never
                                // shares a counter (issue #1590).
                                let same = matches!(
                                    &current_partition,
                                    Some((d, bytes))
                                        if *d == sig && bytes.as_slice() == row.key.as_bytes()
                                );
                                if !same {
                                    // Clone the key bytes ONCE per boundary, not per row.
                                    current_partition = Some((sig, row.key.as_bytes().to_vec()));
                                    partition_count = 0;
                                }
                                if partition_count >= cap {
                                    continue;
                                }
                                partition_count += 1;
                            }

                            // Apply OFFSET: skip the first `offset_remaining` matches.
                            if offset_remaining > 0 {
                                offset_remaining -= 1;
                                continue;
                            }

                            // Send row through channel (with backpressure). Consumer drop ends the scan.
                            if tx.send(Ok(row)).await.is_err() {
                                return Ok(());
                            }
                            sent += 1;

                            // Apply LIMIT: stop scanning once `count` rows have been
                            // sent. Dropping `scan_stream` here signals the producer
                            // (via a closed channel) to stop parsing early.
                            if let Some(count) = limit_count {
                                if sent >= count {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
                ExecutionStep::Limit { .. } | ExecutionStep::PerPartitionLimit { .. } => {
                    // Enforced inline during the scan above (see the bounds
                    // extracted before the loop).
                }
                // Projection and predicate filtering are pushed into SSTableScan above.
                ExecutionStep::Project { .. } | ExecutionStep::Filter { .. } => {}
                _ => {
                    // Data-safety (issue #1694): log the step's variant name only,
                    // never its contents (which carry query literals/values).
                    tracing::warn!(
                        "Streaming execution: skipping unsupported step {}",
                        step.variant_name()
                    );
                }
            }
        }

        Ok(())
    }
}
