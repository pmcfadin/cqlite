//! The bytes of one complex cell (`db/rows/Cell.java` `Serializer`).

use super::*;

impl DataWriter {
    /// Write one cell's flags and temporal fields: the timestamp (unsigned VInt delta) unless
    /// it is the row's, then, for an expiring cell, its `localDeletionTime` and TTL deltas.
    ///
    /// `now_seconds` (issue #2038 Scope B, roborev): the caller's SHARED
    /// captured wall-clock reading for this write — NOT a fresh
    /// `SystemTime::now()` read per cell. This function used to read the
    /// clock independently on every call, so a multi-element collection
    /// written under one uniform TTL could get a different
    /// `local_deletion_time` per element if the clock ticked mid-write,
    /// defeating the read-side `ExpiryHomogeneity` check (which requires an
    /// EXACT match to surface `TTL(col)`).
    pub(super) fn write_complex_cell_header(
        &self,
        buf: &mut Vec<u8>,
        base_flags: u8,
        timestamp_micros: i64,
        row_ts: i64,
        ttl_seconds: Option<u32>,
        now_seconds: i32,
    ) -> Result<()> {
        // `db/rows/Cell.java` `Serializer.serialize`: USE_ROW_TIMESTAMP when the row has a
        // timestamp (`row_ts` is `i64::MIN` otherwise) and it is this cell's, expiring or not.
        let use_row_ts = timestamp_micros == row_ts;
        let mut flags = base_flags;
        if ttl_seconds.is_some() {
            flags |= CELL_IS_EXPIRING;
        }
        if use_row_ts {
            flags |= CELL_USE_ROW_TIMESTAMP;
        }
        buf.push(flags);
        if !use_row_ts {
            // Fix #644 (S6): SerializationHeader.java:167 uses writeUnsignedVInt.
            let delta = (timestamp_micros - self.stats.min_timestamp) as u64;
            encode_unsigned(delta, buf);
        }
        // Cassandra also sets USE_ROW_TTL, and omits both fields, when they are the expiring
        // row's. That half is not written here: compaction does not read it back yet (#4774).
        if let Some(ttl) = ttl_seconds {
            // local_deletion_time = now_seconds + ttl (shared `now_seconds`).
            let local_deletion_time = now_seconds.saturating_add(ttl as i32);
            let ldt_delta =
                (local_deletion_time as i64) - (self.stats.min_local_deletion_time as i64);
            if ldt_delta < 0 {
                return Err(Error::InvalidInput(format!(
                    "Complex cell: local deletion time {} is less than min_local_deletion_time {}",
                    local_deletion_time, self.stats.min_local_deletion_time
                )));
            }
            encode_unsigned(ldt_delta as u64, buf);

            let ttl_delta = (ttl as i64) - (self.stats.min_ttl as i64);
            if ttl_delta < 0 {
                return Err(Error::InvalidInput(format!(
                    "Complex cell: TTL {} is less than min_ttl {}",
                    ttl, self.stats.min_ttl
                )));
            }
            encode_unsigned(ttl_delta as u64, buf);
        }
        Ok(())
    }

    /// Write one per-element complex cell (epic #899, Phase B).
    ///
    /// Wire format (matching the reader's `parse_complex_cell_value`):
    /// ```text
    /// [flags: u8]
    /// [timestamp_delta: unsigned VInt]   if NOT USE_ROW_TIMESTAMP
    /// [ldt_delta: unsigned VInt]         if (IS_DELETED || IS_EXPIRING) && !USE_ROW_TTL
    /// [ttl_delta: unsigned VInt]         if IS_EXPIRING && !USE_ROW_TTL
    /// [path_len: unsigned VInt][path_bytes]
    /// [value_len: unsigned VInt][value_bytes]   if NOT HAS_EMPTY_VALUE
    /// ```
    ///
    /// A tombstone (`is_deleted`) carries no value bytes, so it sets
    /// HAS_EMPTY_VALUE (0x04) alongside IS_DELETED (0x01) — final flags 0x05 —
    /// matching Cassandra's Cell.Serializer (`hasValue = !flag(HAS_EMPTY_VALUE)`).
    /// `value_scratch` (issue #1672): caller-owned buffer reused across the
    /// element loop; cleared before serializing each element's value.
    pub(super) fn write_complex_element_cell(
        &self,
        buf: &mut Vec<u8>,
        elem: &ComplexElementWrite,
        row_ts: i64,
        value_scratch: &mut Vec<u8>,
    ) -> Result<()> {
        // Determine flags.
        //
        // Cassandra's Cell.Serializer (BufferCell) derives value presence from the
        // HAS_EMPTY_VALUE (0x04) bit alone: `hasValue = !flag(HAS_EMPTY_VALUE_MASK)`.
        // A cell that carries NO value bytes on disk MUST set 0x04, otherwise a
        // strict reader will attempt to read a value-length VInt that is not present
        // and desynchronize. Two cases carry no value bytes here:
        //   1. A tombstone (IS_DELETED 0x01) — a deleted element holds no value.
        //   2. A live empty-value element (e.g. a SET member, whose datum lives in
        //      the cell_path rather than a value).
        // Both therefore set HAS_EMPTY_VALUE. A tombstone serializes with
        // IS_DELETED | HAS_EMPTY_VALUE = 0x05; a live SET member with 0x04. A live
        // MAP/LIST element that carries a value sets neither, so a value-length VInt
        // and value bytes follow.
        let mut flags = 0u8;
        if elem.is_deleted {
            // IS_DELETED implies no value bytes; pair it with HAS_EMPTY_VALUE so
            // Cassandra/strict readers do not look for a value length.
            flags |= CELL_IS_DELETED | CELL_HAS_EMPTY_VALUE;
        } else if elem.value.is_none() {
            flags |= CELL_HAS_EMPTY_VALUE;
        }
        if elem.ttl_seconds.is_some() {
            flags |= CELL_IS_EXPIRING;
        }
        // Keep USE_ROW_TIMESTAMP only when the element's timestamp equals the row
        // timestamp; otherwise the element carries its own explicit delta.
        let use_row_ts = elem.timestamp_micros == row_ts;
        if use_row_ts {
            flags |= CELL_USE_ROW_TIMESTAMP;
        }

        buf.push(flags);

        // Timestamp delta (unsigned VInt) only when not borrowing the row ts.
        if !use_row_ts {
            let ts_delta = (elem.timestamp_micros - self.stats.min_timestamp) as u64;
            encode_unsigned(ts_delta, buf);
        }

        // Local deletion time delta — present for deleted or expiring cells.
        let is_expiring = elem.ttl_seconds.is_some();
        if elem.is_deleted || is_expiring {
            let ldt = match elem.local_deletion_time {
                Some(ldt) => ldt,
                None => {
                    return Err(Error::InvalidInput(format!(
                        "Complex element (deleted/expiring) requires a local_deletion_time \
                         (cell_path={:?})",
                        elem.cell_path
                    )));
                }
            };
            // Same i32 wrapping cast as the row/range/complex-deletion paths so a
            // far-future LDT in [2^31, 2^32) keeps the right byte count (epic #899).
            if ldt >= 0
                && self.stats.min_local_deletion_time >= 0
                && ldt < self.stats.min_local_deletion_time
            {
                return Err(Error::InvalidInput(format!(
                    "Complex element: local deletion time {} is less than min_local_deletion_time {}",
                    ldt, self.stats.min_local_deletion_time
                )));
            }
            let ldt_delta = ldt.wrapping_sub(self.stats.min_local_deletion_time) as u32;
            encode_unsigned(ldt_delta as u64, buf);
        }

        // TTL delta — present for expiring cells.
        if is_expiring {
            let ttl = elem.ttl_seconds.unwrap_or(0);
            let ttl_delta = (ttl as i64) - (self.stats.min_ttl as i64);
            if ttl_delta < 0 {
                return Err(Error::InvalidInput(format!(
                    "Complex element: TTL {} is less than min_ttl {}",
                    ttl, self.stats.min_ttl
                )));
            }
            encode_unsigned(ttl_delta as u64, buf);
        }

        // Cell path — PRESERVED verbatim (LIST 16-byte TimeUUID round-trips).
        encode_unsigned(elem.cell_path.len() as u64, buf);
        buf.extend_from_slice(&elem.cell_path);

        // Value — written iff HAS_EMPTY_VALUE is clear (Cassandra:
        // `hasValue = !flag(HAS_EMPTY_VALUE_MASK)`). 0x04 is set above for both
        // tombstones and live empty-value elements, so this writes value bytes only
        // for a live MAP/LIST element that actually carries one. Keying off the flag
        // (not is_deleted directly) keeps the wire byte-for-byte consistent with the
        // header: a value length VInt is emitted only when a reader will read it.
        let has_empty_value = (flags & CELL_HAS_EMPTY_VALUE) != 0;
        if !has_empty_value {
            if let Some(value) = &elem.value {
                value_scratch.clear();
                serialize_value_into(value, value_scratch)?;
                encode_unsigned(value_scratch.len() as u64, buf);
                buf.extend_from_slice(value_scratch);
            }
        }

        Ok(())
    }
}
