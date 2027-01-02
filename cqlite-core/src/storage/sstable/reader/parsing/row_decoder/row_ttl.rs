//! What a compaction cell takes from its row when it is not on disk (`db/rows/Cell.java`
//! `Serializer`, `USE_ROW_TIMESTAMP` / `USE_ROW_TTL`), issue #4774. The compaction path hands
//! cells to the merge on their own, so every borrowed field is resolved here or refused.

use super::*;
use crate::storage::sstable::reader::compaction_row::ComplexElement;

/// Push one decoded element of a complex column into `out` (compaction path only).
/// `decoded_value` is `None` for a tombstoned or empty element.
pub(super) fn record_element(
    out: &mut Option<&mut Vec<ComplexElement>>,
    cell: &ComplexCellParse,
    decoded_value: Option<Value>,
    decoded_key: Option<Value>,
    row_timestamp: i64,
) {
    if let Some(vec) = out.as_mut() {
        vec.push(ComplexElement {
            cell_path: cell.path_bytes.clone(),
            value: decoded_value,
            decoded_key,
            timestamp: cell.element_writetime.unwrap_or(row_timestamp),
            ttl: cell.element_ttl,
            local_deletion_time: cell.element_local_deletion_time,
            uses_row_ttl: cell.use_row_ttl,
            is_deleted: cell.is_deleted,
            has_empty_value: cell.has_empty_value,
        });
    }
}

/// The row liveness `(ttl, localExpirationTime)` a `USE_ROW_TTL` cell stands for.
pub(super) fn row_expiry(row: &RowHeader) -> Result<(u32, i32)> {
    match (row.ttl, row.liveness_expires_at_seconds) {
        // `[2^31, 2^32)` stays the wrapping `as u32 as i32` form (epic #899).
        (Some(ttl), Some(ldt)) => Ok((ttl as u32, ldt as u32 as i32)),
        _ => Err(Error::corruption(
            "a cell takes the row TTL (USE_ROW_TTL) and the row has no expiring liveness",
        )),
    }
}

/// Give every element that takes the row TTL its own TTL and `localDeletionTime`.
pub(super) fn resolve_row_ttl(elements: &mut [ComplexElement], row: &RowHeader) -> Result<()> {
    for element in elements.iter_mut().filter(|e| e.uses_row_ttl) {
        let (ttl, ldt) = row_expiry(row)?;
        element.ttl = Some(ttl);
        element.local_deletion_time = Some(ldt);
    }
    Ok(())
}

impl V5CompressedLegacyParser {
    /// The expiry a simple cell takes from its row, `None` when it takes none. A compaction
    /// read refuses a `USE_ROW_TTL` cell the row cannot supply.
    pub(super) fn row_level_expiration(
        &self,
        cell_flags: u8,
        row: &RowHeader,
        compaction: bool,
    ) -> Result<Option<CellExpiration>> {
        if cell_flags & 0x10 == 0 {
            return Ok(None);
        }
        if compaction {
            row_expiry(row)?;
        }
        // The pk-liveness localExpirationTime, not the row `local_deletion_time` (the
        // GC-grace clock of a row tombstone), which is re-read unsigned on oa/da.
        let expires_at = row.liveness_expires_at_seconds.or_else(|| {
            row.local_deletion_time.map(|s| {
                if self.has_uint_deletion_time() {
                    (s as u32) as i64
                } else {
                    s as i64
                }
            })
        });
        Ok(match (row.ttl, expires_at) {
            (Some(ttl_seconds), Some(expires_at_seconds)) => Some(CellExpiration {
                ttl_seconds,
                expires_at_seconds,
            }),
            _ => None,
        })
    }
}
