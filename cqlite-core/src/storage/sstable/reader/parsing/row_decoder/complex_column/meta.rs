//! What one decoded complex column reports beside its value.

use super::*;

/// Extra metadata produced by `parse_complex_column_inner` for delta-scan callers
/// (Issue #700, DS4: non-frozen collection v1 semantics).
///
/// Returned alongside the `Value` and new offset so the emit path can set the correct
/// `replaced` flag and `writetime` on the resulting `CellDelta`.
///
/// Fields are read by `parse_block_emit_delta` which is `#[cfg(feature = "delta-scan")]`;
/// without that feature the struct is built but not consumed, hence the allow.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct ComplexColumnMeta {
    /// `true` when the collection generation carries a collection-level tombstone
    /// (`s = {...}` overwrite), meaning the consumer must **replace** rather than
    /// merge the prior collection state.
    pub has_collection_tombstone: bool,
    /// Number of element-level tombstones detected (`is_deleted` flag) in this
    /// collection cell (Issue #493 territory).  v1 does not represent them; callers
    /// must count and warn.
    pub element_tombstone_count: u64,
    /// Real complex deletion `(markedForDeleteAt µs, localDeletionTime s)` for
    /// this column, or `None` for the `LIVE` sentinel (epic #899). Used by the
    /// compaction read path to populate `ComplexColumn.complex_deletion`.
    /// Always `None` on the user-facing read path (where the field is unused).
    pub complex_deletion: Option<(i64, i32)>,
    /// Issue #1741 (Finding 3): read-time TTL aggregate over this collection's
    /// LIVE (non-deleted) elements. `true` when at least one live element carries
    /// no TTL of any kind (genuinely live-forever) — such an element keeps the
    /// row visible regardless of the row-liveness TTL. Computed from authoritative
    /// per-element cell flags (no heuristics), scalar-only (no extra allocation).
    pub has_live_forever_element: bool,
    /// Issue #1741 (Finding 3): max effective expiry (epoch seconds) across this
    /// collection's live elements that carry an EXPLICIT per-element TTL. `None`
    /// when no live element has an explicit expiry (elements that inherit the row
    /// TTL via `USE_ROW_TTL` are governed by the row-liveness expiry instead).
    /// Folded into the row's `max_data_cell_expires_at` so a collection whose
    /// elements are all expired does not keep an otherwise-expired row alive.
    pub max_element_expires_at: Option<i64>,
    /// Issue #2038 (roborev Medium finding): the `CellExpiration` surfaced in
    /// per-cell metadata for `TTL(non_frozen_collection/UDT)`, IFF every VISIBLE
    /// (post shadow/TTL-filter, non-tombstone) element shares the IDENTICAL
    /// explicit `(ttl_seconds, expires_at_seconds)` pair. Decoded from the
    /// authoritative per-element cell fields (no heuristics, #28) via the
    /// `ExpiryHomogeneity` tracker.
    ///
    /// Deliberately NARROWER than `max_element_expires_at` above: a dropped
    /// (shadow/TTL-filtered) element never contributes here (it does for
    /// `max_element_expires_at`, which drives the orthogonal #1741 row-hidden
    /// decision), and a MIXED collection (elements with different TTLs, or a
    /// live-forever element mixed with an expiring one) has no single TTL that
    /// describes it — this is `None` in that case, correctness over
    /// over-approximating with one element's expiry. This is the complex-cell
    /// analogue of the scalar #1743 fix, which surfaces a single-cell expiry
    /// unambiguously.
    pub visible_uniform_expiration: Option<CellExpiration>,
    /// Issue #1741 (per-element filtering): number of LIVE (non-tombstone)
    /// elements DROPPED from the emitted container by the read-side per-element
    /// shadow/TTL filter — i.e. elements shadowed by the covering deletion (own
    /// write ts `<= cover`) or TTL-expired at the read clock. Always `0` for every
    /// physical consumer (the filter is `None`), so their output is byte-unchanged.
    /// The read call site uses `> 0` (together with an emptied container) to tell a
    /// collection that the filter reduced to nothing (read as absent/null) apart
    /// from one that was genuinely empty / all element-tombstones (kept as-is).
    pub shadow_filtered_element_count: usize,
    /// Which write timestamps this column's elements carry or borrow (#4740).
    pub timestamps: ElementTimestamps,
}

/// The write timestamps of a complex column's elements (`db/rows/Cell.java`): each element has
/// its own, or borrows the row's (`USE_ROW_TIMESTAMP`).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ElementTimestamps {
    newest_live: Option<i64>,
    live_borrows: bool,
    deleted_borrows: bool,
}

impl ElementTimestamps {
    /// Fold one decoded element: `own` is `None` when it borrows the row's timestamp.
    ///
    /// A deleted element's timestamp is not the column's write time. A live one counts even
    /// when the read shadows it, so a wholly shadowed column still reads as shadowed.
    pub(super) fn observe(&mut self, own: Option<i64>, deleted: bool) {
        match (own, deleted) {
            (None, true) => self.deleted_borrows = true,
            (None, false) => self.live_borrows = true,
            (Some(ts), false) => self.newest_live = self.newest_live.max(Some(ts)),
            (Some(_), true) => {}
        }
    }

    /// The newest timestamp a live element carries itself, or `0`.
    pub(super) fn newest_own(&self) -> i64 {
        self.newest_live.unwrap_or(0).max(0)
    }
}

impl ComplexColumnMeta {
    /// Whether any element, live or deleted, borrows the row's timestamp.
    pub(crate) fn borrows_row_timestamp(&self) -> bool {
        self.timestamps.live_borrows || self.timestamps.deleted_borrows
    }

    /// Maximum element writetime seen across all cells in this collection, in µs
    /// since Unix epoch.  `0` when no element had its own explicit timestamp
    /// (all inherited the row timestamp).
    pub(crate) fn max_element_writetime(&self) -> i64 {
        self.timestamps.newest_own()
    }

    /// `WRITETIME` of the column: its newest live element, or the row's timestamp when there
    /// is none. Cassandra 5.0.8 returns a LIST for a multi-cell column
    /// (`cql3/selection/WritetimeOrTTLSelector.java`); CQLite reports one value, that list's
    /// maximum, which is Cassandra's `MAXWRITETIME`.
    pub(crate) fn write_time(&self, row_ts: Option<i64>) -> i64 {
        let borrowed = row_ts.filter(|_| self.timestamps.live_borrows);
        borrowed
            .max(self.timestamps.newest_live)
            .or(row_ts)
            .unwrap_or(0)
    }
}
