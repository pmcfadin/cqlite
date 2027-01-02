//! The TimeUUID cell paths of new list elements (#4739).
//!
//! `cassandra-5.0.8` `cql3/Lists.java` `Appender.doAppend` gives every element
//! it writes, for an append and for an assignment alike, a fresh
//! `utils/TimeUUID.java` `Generator.nextTimeUUIDAsBytes`: the current time, kept
//! strictly increasing within the process, plus a clock sequence and node that
//! are fixed per process. The write timestamp plays no part.
//!
//! The clock sequence and node are random with the multicast bit set, which is
//! what RFC 4122 prescribes without a hardware address. Cassandra hashes the
//! host's addresses and process id; all it needs from them is that two
//! processes do not produce the same path, because equal paths are one cell.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::OnceLock;

use super::generate_list_cell_path_timeuuid;

/// The path of the next appended or assigned element.
pub(super) fn append_path() -> [u8; 16] {
    path(next_micros())
}

/// The paths of `count` prepended elements, in element order. Cassandra's
/// `Lists.Prepender` mirrors the clock around 2010-01-01
/// (`PrecisionTime.REFERENCE_TIME`), so each prepend sorts before everything
/// written so far.
pub(super) fn prepend_paths(count: u64) -> impl Fn(u64) -> [u8; 16] {
    let first = next_prepend_micros(i64::try_from(count).unwrap_or(i64::MAX));
    move |i| path(first.saturating_add(i64::try_from(i).unwrap_or(i64::MAX)))
}

fn path(micros: i64) -> [u8; 16] {
    let mut uuid = generate_list_cell_path_timeuuid(micros, 0);
    uuid[8..].copy_from_slice(clock_seq_and_node());
    uuid
}

fn clock_seq_and_node() -> &'static [u8; 8] {
    static LSB: OnceLock<[u8; 8]> = OnceLock::new();
    LSB.get_or_init(|| {
        let random = uuid::Uuid::new_v4().into_bytes();
        let mut lsb = [0u8; 8];
        // The last eight bytes of a v4 UUID carry the variant bits already.
        lsb.copy_from_slice(&random[8..]);
        lsb[2] |= 0x01;
        lsb
    })
}

/// The first of `count` mirrored microseconds, all below every earlier block.
fn next_prepend_micros(count: i64) -> i64 {
    const REFERENCE_MICROS: i64 = 1_262_304_000_000_000;
    static FIRST: AtomicI64 = AtomicI64::new(i64::MAX);
    let mirrored = REFERENCE_MICROS.saturating_mul(2) - next_micros();
    let start = |first: i64| mirrored.min(first).saturating_sub(count);
    let previous = FIRST
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |first| {
            Some(start(first))
        })
        .unwrap_or(i64::MAX);
    start(previous)
}

/// Wall-clock microseconds, strictly increasing within the process.
fn next_micros() -> i64 {
    static LAST: AtomicI64 = AtomicI64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or(0);
    let previous = LAST
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
            Some(now.max(last.saturating_add(1)))
        })
        .unwrap_or(0);
    now.max(previous.saturating_add(1))
}
