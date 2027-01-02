//! One WAL record's payload: the bincode `Mutation`, plus (#4740) an optional marker trailer.
//!
//! `Mutation::marker_mode` is not part of the serialized `Mutation`, so it rides in a trailer:
//!
//! ```text
//! [body] [u8 its length] [u8 version] ["CQLMARK\xF1"]
//! ```
//!
//! - Version 2 (#4754): every record holding a range or a delete. The body is a bincode
//!   `Option<Option<RowMarker>>`, the mode UNCHANGED (`None` is `Derive`). Its range bounds are in
//!   clustering order.
//! - Version 1 (#4740): other records whose mode is explicit; the body is `Option<RowMarker>`.
//! - No trailer: other `Derive` records, byte-identical to before.
//!
//! A version 1 record holding a range or a delete, and any such record without a trailer, was
//! written before #4754: its bounds are in the old layout (`mutation/replay.rs`). A binary older
//! than #4740 ignores the trailer; a later one without #4754 rejects version 2 rather than
//! misread it, so a log is flushed before a downgrade (`docs/write-support.md`).

use super::{
    LegacyMutation, LegacyMutationWithLdt, PreCellLdtWriteTtlMutation,
    PreCellWriteTimestampsMutation, PreRowTombstoneMutation,
};
use crate::error::{Error, Result};
use crate::storage::write_engine::mutation::{MarkerMode, Mutation, RowMarker};

const MARKER_MAGIC: &[u8; 8] = b"CQLMARK\xF1";
/// The trailer holds an explicit marker.
const MARKER_VERSION: u8 = 1;
/// The trailer holds the whole mode, and the record is in the #4754 bound layout.
const MODE_VERSION: u8 = 2;

/// Append the record's trailer, if it needs one.
pub(super) fn append_trailer(payload: &mut Vec<u8>, mutation: &Mutation) -> Result<()> {
    use crate::storage::write_engine::mutation::CellOperation as Op;
    let deletes = !mutation.range_tombstones.is_empty()
        || mutation.partition_tombstone.is_some()
        || mutation.row_tombstone.is_some()
        || mutation.operations.iter().any(|op| {
            matches!(
                op,
                Op::Delete { .. } | Op::DeleteRow | Op::ComplexDeletion { .. }
            )
        });
    match mutation.marker_mode {
        mode if deletes => {
            let mode = match mode {
                MarkerMode::Derive => None,
                MarkerMode::Explicit(marker) => Some(marker),
            };
            append_body(payload, &mode, MODE_VERSION)
        }
        MarkerMode::Explicit(marker) => append_body(payload, &marker, MARKER_VERSION),
        MarkerMode::Derive => Ok(()),
    }
}

fn append_body<T: serde::Serialize>(payload: &mut Vec<u8>, body: &T, version: u8) -> Result<()> {
    let start = payload.len();
    bincode::serialize_into(&mut *payload, body)
        .map_err(|e| Error::Storage(format!("Failed to serialize row marker: {e}")))?;
    let len = u8::try_from(payload.len() - start)
        .map_err(|_| Error::Storage("row marker exceeds its trailer".to_string()))?;
    payload.extend_from_slice(&[len, version]);
    payload.extend_from_slice(MARKER_MAGIC);
    Ok(())
}

/// The payload length the `Mutation` and [`append_trailer`] make, without building the payload.
pub(in crate::storage::write_engine) fn payload_len(mutation: &Mutation) -> Result<u64> {
    let len = bincode::serialized_size(mutation)
        .map_err(|e| Error::Storage(format!("Failed to size mutation: {e}")))?;
    let mut trailer = Vec::new();
    append_trailer(&mut trailer, mutation)?;
    Ok(len.saturating_add(trailer.len() as u64))
}

/// A decoded record: the mutation, and whether its bounds are in the #4754 layout.
pub(super) type Decoded = (Mutation, bool);

/// Split a payload into its `Mutation` and stated marker, `None` when it does not end in the
/// trailer's magic.
///
/// A record that does is never decoded as if it had no trailer: that would replay an `UPDATE`
/// as `Derive` and give its row a marker.
fn decode_marked(bytes: &[u8]) -> Option<std::result::Result<Decoded, bincode::Error>> {
    bytes
        .strip_suffix(MARKER_MAGIC.as_slice())
        .map(decode_trailer)
}

/// `rest` is a marked record without its magic: `body | marker | marker length | version`.
fn decode_trailer(rest: &[u8]) -> std::result::Result<Decoded, bincode::Error> {
    use bincode::Options;
    let invalid = |what: &str| Box::new(bincode::ErrorKind::Custom(what.to_string()));
    let (&version, rest) = rest
        .split_last()
        .ok_or_else(|| invalid("no trailer version"))?;
    if version != MARKER_VERSION && version != MODE_VERSION {
        return Err(invalid("unknown row marker trailer version"));
    }
    let (&len, rest) = rest
        .split_last()
        .ok_or_else(|| invalid("no trailer length"))?;
    let (body, marker) = rest
        .len()
        .checked_sub(usize::from(len))
        .and_then(|at| rest.split_at_checked(at))
        .ok_or_else(|| invalid("row marker longer than its record"))?;
    // Strict (no trailing bytes), with `bincode::serialize`'s integer encoding.
    let strict = || bincode::options().with_fixint_encoding();
    let current = version == MODE_VERSION;
    let mode = if current {
        let mode: Option<Option<RowMarker>> = strict().deserialize(marker)?;
        mode.map_or(MarkerMode::Derive, MarkerMode::Explicit)
    } else {
        MarkerMode::Explicit(strict().deserialize(marker)?)
    };
    let mut mutation: Mutation = strict().deserialize(body)?;
    mutation.marker_mode = mode;
    Ok((mutation, current))
}

/// Decode one record payload.
pub(super) fn decode_mutation(bytes: &[u8]) -> std::result::Result<Decoded, bincode::Error> {
    decode_marked(bytes).unwrap_or_else(|| decode_layouts(bytes).map(|m| (m, false)))
}

/// Deserialize a `Mutation` from WAL bytes, tolerating records written by an
/// older binary that predates the `Mutation::local_deletion_time` field
/// (Issue #764), the `CellOperation::Delete::local_deletion_time` field
/// (Issue #921), the `Mutation::row_tombstone` (Issue #932) /
/// `cell_write_timestamps` (Issue #1018) fields, or the
/// `CellOperation::WriteWithTtl::local_deletion_time` field (Issue #1538).
///
/// Attempts the layouts most-recent-first (each subsequent layout has fewer
/// trailing fields / an older op shape): current, then layout (E) (post-#1018/
/// pre-#1538: all current mutation fields but a 3-field `WriteWithTtl`), then
/// (D), (C), (B), (A). Each maps to the current [`Mutation`]/[`CellOperation`]
/// with the newer fields upgraded to their historical defaults (`None`).
fn decode_layouts(bytes: &[u8]) -> std::result::Result<Mutation, bincode::Error> {
    // RESIDUAL RISK (inherent to the versionless, positional bincode WAL): because
    // the current-layout decode is tried FIRST and we return on its first `Ok(..)`,
    // correctness for a pre-version record relies on that current-layout decode
    // ERRORING rather than succeeding-but-wrong. #1538 widened `WriteWithTtl` 3->4
    // fields, so a pre-#1538 record's trailing byte can be positionally misread as
    // the new `Option<i32>` tag; there is no GENERAL guarantee every such record's
    // trailing bytes form an invalid tag (the mirror tests only prove the realistic
    // cases, e.g. WriteWithTtl followed by Delete). This is NOT a new bug — the same
    // succeed-but-wrong hazard already applies to layouts A-D — just a new instance.
    // The structural mitigation (a per-record version tag / length-prefixed op
    // envelope) is tracked in issue #2054; do NOT attempt it here.
    match bincode::deserialize::<Mutation>(bytes) {
        Ok(mutation) => Ok(mutation),
        Err(current_err) => {
            // Layout (E): post-#1018, pre-#1538 — ALL current mutation-level
            // trailing fields present, but `WriteWithTtl` ops carry the pre-#1538
            // 3-field shape. Tried FIRST among the fallbacks because it has the
            // most trailing fields (same count as the current layout), so a
            // pre-#1538 `WriteWithTtl` record decodes here rather than misaligning
            // under the fewer-trailing-field mirrors below. A current record never
            // reaches this block (the current layout above already decoded it), and
            // an older (D/C/B/A) record lacks bytes for the extra trailing field(s)
            // and errors out of this mirror into the correct one below.
            if let Ok(m) = bincode::deserialize::<PreCellLdtWriteTtlMutation>(bytes) {
                return Ok(Mutation::from(m));
            }
            // Layout (D): post-#932, pre-#1018 — current op shapes + mutation LDT
            // + `row_tombstone` but no trailing `cell_write_timestamps`. Tried
            // first so a #932-era record decodes correctly rather than misaligning
            // under the older mirrors below.
            if let Ok(m) = bincode::deserialize::<PreCellWriteTimestampsMutation>(bytes) {
                return Ok(Mutation::from(m));
            }
            // Layout (C): post-#921, pre-#932 — current op shapes + mutation LDT
            // but no trailing `row_tombstone`. Tried first so a #921-era record
            // with current `Delete { column, local_deletion_time }` ops decodes
            // correctly rather than misaligning under the pre-#921 mirrors below.
            if let Ok(m) = bincode::deserialize::<PreRowTombstoneMutation>(bytes) {
                return Ok(Mutation::from(m));
            }
            // Layout (B): mutation-level LDT present, pre-#921 Delete ops.
            if let Ok(m) = bincode::deserialize::<LegacyMutationWithLdt>(bytes) {
                return Ok(Mutation::from(m));
            }
            // Layout (A): pre-#764 (no mutation LDT), pre-#921 Delete ops. If
            // this also fails, surface the original (current-layout) error,
            // which is the more informative one.
            bincode::deserialize::<LegacyMutation>(bytes)
                .map(Mutation::from)
                .map_err(|_| current_err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::write_engine::mutation::{PartitionKey, TableId};
    use crate::types::Value;

    fn mutation() -> Mutation {
        Mutation::new(
            TableId::new("ks", "t"),
            PartitionKey::new(vec![("pk".into(), Value::Integer(1))]),
            None,
            Vec::new(),
            1000,
            None,
        )
    }

    fn payload(mode: MarkerMode) -> (Vec<u8>, Vec<u8>) {
        let mut m = mutation();
        m.marker_mode = mode;
        let plain = bincode::serialize(&m).expect("serialize");
        let mut record = plain.clone();
        append_trailer(&mut record, &m).expect("trailer");
        (plain, record)
    }

    #[test]
    fn each_marker_mode_round_trips() {
        let marker = RowMarker {
            timestamp_micros: 7,
            ttl_seconds: Some(60),
            local_expiration_time: Some(9),
        };
        for mode in [
            MarkerMode::Derive,
            MarkerMode::Explicit(None),
            MarkerMode::Explicit(Some(marker)),
        ] {
            let (_, record) = payload(mode);
            let decoded = decode_mutation(&record).expect("decode").0;
            assert_eq!(decoded.marker_mode, mode);
            assert_eq!(decoded.timestamp_micros, 1000);
        }
    }

    #[test]
    fn a_derive_record_is_unchanged_and_an_older_reader_ignores_the_trailer() {
        let (plain, record) = payload(MarkerMode::Derive);
        assert_eq!(record, plain);
        let (plain, record) = payload(MarkerMode::Explicit(None));
        assert!(record.len() > plain.len() && record.starts_with(&plain));
        // What a pre-#4740 binary does with the record: the same call its `decode_mutation` makes.
        let old: Mutation = bincode::deserialize(&record).expect("older reader decodes");
        assert_eq!(old.marker_mode, MarkerMode::Derive);
    }

    #[test]
    fn a_record_with_a_trailer_is_never_replayed_without_it() {
        let (plain, record) = payload(MarkerMode::Explicit(None));
        let trailer = &record[plain.len()..];
        // One stray byte after the body: an allow-trailing decode of the whole record succeeds.
        let bad_body = [plain.as_slice(), &[0], trailer].concat();
        assert!(bincode::deserialize::<Mutation>(&bad_body).is_ok());
        let mut unknown_version = record.clone();
        let at = unknown_version.len() - MARKER_MAGIC.len() - 1;
        unknown_version[at] = MODE_VERSION + 1;
        for bytes in [bad_body, unknown_version] {
            let decoded = decode_mutation(&bytes);
            assert!(decoded.is_err(), "replayed as {decoded:?}");
        }
    }
}
