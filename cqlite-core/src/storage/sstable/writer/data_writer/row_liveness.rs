//! The primary-key liveness of one merged row (#4581, #4740).
//!
//! A mutation either STATES its marker (`MarkerMode::Explicit`: CQL `INSERT`/`UPDATE`, WAL replay
//! of those, compaction) or does not (`MarkerMode::Derive`: hand-built and `--mutation` JSON
//! mutations, pre-#4740 WAL records), in which case the writer derives it from that mutation's
//! content as before. The row's marker is the newest of the two; a stated "no marker" contributes
//! nothing and cannot remove another mutation's marker (`Row.Merger` keeps the newest
//! `LivenessInfo`).

use std::cmp::Reverse;
use std::collections::HashMap;

use super::types::{implicit_expiration, MergedOp};
use crate::storage::write_engine::mutation::{CellOperation, Mutation, RowMarker};

/// `(timestamp, ttl)` of a row's liveness.
type Liveness = Option<(i64, Option<u32>)>;

/// Cassandra 5.0.8 `db/LivenessInfo.java` `supersedes` (as `db/rows/BTreeRow.java` `merge`
/// applies it) as a sort key: timestamp, then expiring over not, then the later expiry, then the
/// lower TTL.
///
/// Its `isExpired` clause is not modelled: that is `ExpiredLivenessInfo`, the materialized
/// view marker with `ttl == EXPIRED_LIVENESS_TTL`, not a TTL that has passed. CQL writes
/// cannot create one.
fn supersedence(now: i32) -> impl Fn(&RowMarker) -> (i64, Option<(i32, Reverse<u32>)>) {
    move |marker| {
        let expiry = marker.ttl_seconds.map(|ttl| {
            let at = marker.local_expiration_time;
            (
                at.unwrap_or_else(|| implicit_expiration(now, ttl)),
                Reverse(ttl),
            )
        });
        (marker.timestamp_micros, expiry)
    }
}

/// The superseding of two derived candidates, by the same [`supersedence`] a stated marker uses.
pub(super) fn newest_liveness(
    current: (i64, Option<u32>),
    candidate: (i64, Option<u32>),
    now: i32,
) -> (i64, Option<u32>) {
    let key = supersedence(now);
    if key(&derived(candidate)) >= key(&derived(current)) {
        candidate
    } else {
        current
    }
}

/// A derived candidate as a marker: it states no expiry, so it expires `ttl` after `now`.
fn derived((timestamp_micros, ttl_seconds): (i64, Option<u32>)) -> RowMarker {
    RowMarker {
        timestamp_micros,
        ttl_seconds,
        local_expiration_time: None,
    }
}

impl super::DataWriter {
    /// The group's stated marker: the superseding explicit [`RowMarker`] strictly newer than
    /// `deletion_ts`. A marker at or below the covering deletion is shadowed
    /// (`DeletionTime.deletes`: `ts <= markedForDeleteAt`).
    pub(crate) fn explicit_row_marker(
        group: &[&Mutation],
        deletion_ts: Option<i64>,
        now_seconds: i32,
    ) -> Option<RowMarker> {
        group
            .iter()
            .filter_map(|m| m.marker_mode.marker())
            .filter(|mk| deletion_ts.is_none_or(|dts| mk.timestamp_micros > dts))
            .max_by_key(supersedence(now_seconds))
    }

    /// Resolve the row's liveness and, for a stated expiring marker, its authoritative expiry.
    ///
    /// `cell_less` and `whole_col` were collected from `Derive` mutations only. Complex-element
    /// liveness is derived here from the SURVIVING elements (#887/#921), so an element dropped or
    /// shadowed by reconciliation cannot keep the row live.
    pub(super) fn resolve_row_liveness(
        group: &[&Mutation],
        deletion_ts: Option<i64>,
        cell_less: Liveness,
        whole_col: &HashMap<&str, (i64, Option<u32>)>,
        elements: &[MergedOp<'_>],
        now_seconds: i32,
    ) -> (Liveness, Option<i32>) {
        let mut liveness = cell_less;
        let fold = |ts: i64, ttl: Option<u32>, liveness: &mut Liveness| {
            let new = (ts, ttl);
            *liveness = Some(liveness.map_or(new, |cur| newest_liveness(cur, new, now_seconds)));
        };
        for &(ts, ttl) in whole_col.values() {
            fold(ts, ttl, &mut liveness);
        }
        for mop in elements {
            let CellOperation::WriteComplexElement {
                value,
                timestamp_micros,
                ttl_seconds,
                is_deleted,
                ..
            } = mop.op
            else {
                continue;
            };
            // Element tombstones and empty-value members carry no liveness.
            if *is_deleted || value.is_none() || !mop.derives_liveness {
                continue;
            }
            let ttl = ttl_seconds.filter(|t| *t != 0);
            fold(*timestamp_micros, ttl, &mut liveness);
        }
        match Self::explicit_row_marker(group, deletion_ts, now_seconds) {
            Some(mk)
                if liveness.is_none_or(|cur| {
                    let key = supersedence(now_seconds);
                    key(&mk) >= key(&derived(cur))
                }) =>
            {
                (
                    Some((mk.timestamp_micros, mk.ttl_seconds)),
                    mk.local_expiration_time,
                )
            }
            _ => (liveness, None),
        }
    }
}
