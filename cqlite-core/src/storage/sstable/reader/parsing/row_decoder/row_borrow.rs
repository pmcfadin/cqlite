//! What a cell may borrow from its row (`db/rows/Cell.java` `Serializer.deserialize`).

use super::*;

/// `USE_ROW_TIMESTAMP` on a row with no liveness is malformed: Cassandra's writer sets it only
/// on a row that has one. Cassandra would read `NO_TIMESTAMP`; CQLite fails instead.
pub(super) fn require_row_timestamp(borrows: bool, row: &RowHeader) -> Result<()> {
    if borrows && row.timestamp.is_none() {
        return Err(Error::corruption(
            "a cell borrows the row timestamp (USE_ROW_TIMESTAMP) and the row has none",
        ));
    }
    Ok(())
}

impl V5CompressedLegacyParser {
    /// The read-side shadow and TTL context of one row's collection elements (#1741).
    pub(super) fn element_shadow(
        &self,
        row_header: &RowHeader,
        cover: Option<i64>,
        now: i64,
    ) -> ElementShadow {
        ElementShadow {
            cover,
            now,
            row_ts: row_header.timestamp,
            // The expiry a USE_ROW_TTL element inherits, as for a scalar cell: the liveness
            // expiry, else the row `local_deletion_time` read unsigned on oa/da.
            row_expires_at: row_header.liveness_expires_at_seconds.or_else(|| {
                row_header.local_deletion_time.map(|s| {
                    if self.has_uint_deletion_time() {
                        (s as u32) as i64
                    } else {
                        s as i64
                    }
                })
            }),
            // Paired with `row_expires_at` for the element's `TTL()` metadata (#2038).
            row_ttl_seconds: row_header.ttl,
        }
    }
}
