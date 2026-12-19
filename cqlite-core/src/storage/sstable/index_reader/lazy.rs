//! Lazy Summary-guided `Index.db` open (issue #2412, design §A).
//!
//! Split out of `index_reader/mod.rs` (campsite #1116) — the eager constructors,
//! struct definition, and sync accessors stay in `mod.rs` unchanged; this file adds
//! the NEW lazy-open primitives `IndexReader::open_lazy` /
//! `IndexReader::ensure_materialized` plus their internal `MaterializedIndex` cell
//! type, used only by `SSTableReader`'s BIG-open composition
//! (`reader::component_loading::load_index_reader`).

use super::parse::{parse_big_index_entry_framing, parse_index_data_cancellable};
use super::{IndexData, IndexReader};
use crate::error::{Error, Result};
use crate::platform::Platform;
use rustc_hash::FxHashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::AsyncReadExt;

/// Cap on the bounded validity-probe prefix [`IndexReader::open_lazy`] reads
/// (issue #2302 open-time-detection preservation through the lazy-open change).
/// Large enough to cover the WORST-CASE single `Index.db` entry's fixed FRAMING
/// (`key_len` u16 + up to a 65535-byte key + two small vints — [`parse_big_index_entry_framing`]),
/// so a legitimately huge partition KEY can never false-trigger the probe; bounded
/// so the probe's cost stays O(1) at open time, never O(partition count). This
/// intentionally does NOT need to cover the promoted-index PAYLOAD — that is
/// UNBOUNDED in principle (see [`parse_big_index_entry_framing`]'s doc) and is
/// validated structurally instead (declared length vs. the file's actual size),
/// never by requiring the bytes to be physically present in this probe (roborev
/// endgame finding, High — a probe requiring the full payload rejected HEALTHY
/// wide-partition files).
const VALIDITY_PROBE_PREFIX_CAP: usize = 70_000;

/// The full parse result, materialized either eagerly (at construction, the
/// unchanged legacy behavior every direct [`IndexReader::open`] caller relies on)
/// or lazily (issue #2412, on the first [`IndexReader::ensure_materialized`] call).
pub(super) struct MaterializedIndex {
    pub(super) index_data: IndexData,
    /// Whether the entry parse consumed the ENTIRE Index.db file (issue #2302).
    /// The parser `break`s on the first unparseable entry and returns the parsed
    /// PREFIX, so a mid-entry-truncated file opens with leftover bytes. `true` ⟺
    /// no bytes remained — the authoritative signal the stream was not cut
    /// mid-entry (WHOLE trailing entries dropped at an exact boundary are caught
    /// separately at the enumeration site). Only the completeness-sensitive full
    /// enumeration consults it; point-lookup callers tolerate a partial prefix.
    pub(super) fully_parsed: bool,
    /// Private copy of `index_data.key_lookup` under a fast non-keyed hasher,
    /// read by [`IndexReader::lookup_partition`]. The keys are partition keys
    /// stored in this SSTable's own `Index.db`, so SipHash's flooding defence
    /// buys nothing on this per-request path. `key_lookup` (a `pub` field) is
    /// left unchanged.
    fast_lookup: FastLookup,
}

/// Longest key [`ShortKey`] holds. Covers the fixed-width partition keys
/// (`uuid`/`timeuuid` 16 bytes, `bigint` 8, `int` 4).
const SHORT_KEY_MAX: usize = 16;

/// A key of at most [`SHORT_KEY_MAX`] bytes, held by value as its length and
/// two machine words, so that equality is three integer compares in line
/// instead of a call to `bcmp` on bytes behind an `Arc` pointer.
///
/// `(len, lo, hi)` is a lossless encoding of the key bytes: [`ShortKey::new`]
/// maps two keys to the same value only if they are byte-for-byte equal, so a
/// hit is still decided by a comparison of every byte of the key.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct ShortKey {
    len: usize,
    lo: u64,
    hi: u64,
}

impl ShortKey {
    /// `None` when `key` is longer than [`SHORT_KEY_MAX`].
    ///
    /// Every byte of `key` is read into `lo` or `hi` at a position fixed by
    /// `key.len()` alone, and `len` is part of the value:
    /// - 8 to 16 bytes: `lo` is the first 8 bytes, `hi` the last 8 (they
    ///   overlap when the key is shorter than 16);
    /// - 4 to 7 bytes: `lo` is the first 4 bytes, `hi` the last 4;
    /// - 0 to 3 bytes: the bytes one by one.
    #[inline]
    fn new(key: &[u8]) -> Option<Self> {
        let len = key.len();
        if len > SHORT_KEY_MAX {
            return None;
        }
        let (lo, hi) = if let (Some(first), Some(last)) =
            (key.first_chunk::<8>(), key.last_chunk::<8>())
        {
            (u64::from_ne_bytes(*first), u64::from_ne_bytes(*last))
        } else if let (Some(first), Some(last)) = (key.first_chunk::<4>(), key.last_chunk::<4>()) {
            (
                u64::from(u32::from_ne_bytes(*first)),
                u64::from(u32::from_ne_bytes(*last)),
            )
        } else {
            match *key {
                [a] => (u64::from(a), 0),
                [a, b] => (u64::from(a), u64::from(b)),
                [a, b, c] => (u64::from(a), u64::from(b) | (u64::from(c) << 8)),
                _ => (0, 0),
            }
        };
        Some(Self { len, lo, hi })
    }
}

/// The map behind [`MaterializedIndex::entry_index`]: keys of at most
/// [`SHORT_KEY_MAX`] bytes live in `short`, stored in the table itself; longer
/// keys live in `long`, sharing their bytes with `key_lookup` through the
/// `Arc` and compared with the ordinary slice equality. A key is in exactly
/// one of the two, chosen by its length alone.
struct FastLookup {
    short: FxHashMap<ShortKey, usize>,
    long: FxHashMap<Arc<[u8]>, usize>,
}

impl FastLookup {
    /// Same key-to-index pairs as `key_lookup`, entry for entry.
    fn new(key_lookup: &std::collections::HashMap<Arc<[u8]>, usize>) -> Self {
        let short_count = key_lookup
            .keys()
            .filter(|key| key.len() <= SHORT_KEY_MAX)
            .count();
        let mut short = FxHashMap::with_capacity_and_hasher(short_count, Default::default());
        let mut long =
            FxHashMap::with_capacity_and_hasher(key_lookup.len() - short_count, Default::default());
        for (key, &index) in key_lookup {
            match ShortKey::new(key) {
                Some(short_key) => {
                    short.insert(short_key, index);
                }
                None => {
                    long.insert(Arc::clone(key), index);
                }
            }
        }
        Self { short, long }
    }

    #[inline]
    fn get(&self, key: &[u8]) -> Option<usize> {
        match ShortKey::new(key) {
            Some(short_key) => self.short.get(&short_key).copied(),
            None => self.long.get(key).copied(),
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.short.len() + self.long.len()
    }
}

impl MaterializedIndex {
    /// Build the cell, deriving the fast lookup map from `index_data.key_lookup`
    /// entry for entry, so both maps hold the same key-to-index pairs.
    pub(super) fn new(index_data: IndexData, fully_parsed: bool) -> Self {
        let fast_lookup = FastLookup::new(&index_data.key_lookup);
        Self {
            index_data,
            fully_parsed,
            fast_lookup,
        }
    }

    /// Index into `index_data.partition_entries` for `key_digest`; the same
    /// answer `index_data.key_lookup.get(key_digest)` gives.
    pub(super) fn entry_index(&self, key_digest: &[u8]) -> Option<usize> {
        self.fast_lookup.get(key_digest)
    }
}

impl IndexReader {
    /// Path to the backing `Index.db` file (issue #2412 §B). The Summary-guided
    /// point-lookup path (`reader::summary_point`) seeks bounded intervals from this
    /// path WITHOUT materializing the whole map. Lives here (not the parent module)
    /// as a lazy-open support accessor, keeping `index_reader/mod.rs` under the
    /// campsite line (#1116).
    pub(crate) fn index_path(&self) -> PathBuf {
        // Owned snapshot of the interior-mutable path (issue #2356 roborev): a
        // #2383 rebind can repoint it, so we cannot hand out a borrow into the
        // `ArcSwap`. Cheap relative to the bounded-interval read that consumes it.
        self.file_path.load().as_ref().clone()
    }

    /// Repoint this reader's DEFERRED `Index.db` open at `new_path` after a #2383
    /// warm inode-rebind (issue #2356 roborev). The caller (`SSTableReader::rebind_path`)
    /// has already proven the new generation is the SAME immutable on-disk generation by
    /// authoritative `(device, inode, generation)` + size identity, and `new_path` is the
    /// `Index.db` hardlink SIBLING of the rebound `Data.db`; snapshot components are
    /// same-inode hardlinks, so the bytes are byte-identical (issue #28 no-heuristics).
    /// Without this, a LAZY reader that has not yet materialized would `File::open` its
    /// ORIGINAL (now torn-down) snapshot path on the next `ensure_materialized`/interval
    /// read and ENOENT — the #2352 class the Data.db-only rebind reintroduced.
    pub(crate) fn rebind_path(&self, new_path: &Path) {
        self.file_path.store(Arc::new(new_path.to_path_buf()));
    }

    /// Whether the full `Index.db` parse has already run (issue #2412 §B). A lazily
    /// opened reader ([`Self::open_lazy`]) reports `false` until the first
    /// [`Self::ensure_materialized`]; an eagerly opened reader reports `true` from
    /// construction. The Summary-guided point path uses this to prefer the resident
    /// map once it is already in memory (e.g. after a full scan) and the bounded
    /// interval read only while the map is still deferred.
    pub(crate) fn is_materialized(&self) -> bool {
        self.materialized.get().is_some()
    }

    /// Lazy Summary-guided open (issue #2412, design §A): checks the file EXISTS
    /// and is STRUCTURALLY VALID via a bounded O(1) prefix probe, but performs NO
    /// full `Index.db` parse. Used by `SSTableReader`'s BIG open composition when a
    /// usable `Summary.db` is present, so open cost is bounded by `Summary.db`
    /// size + the probe's fixed cap, not by `Index.db` partition count. The full
    /// parse is deferred to the first [`Self::ensure_materialized`] call from an
    /// internal consumer that genuinely needs the resident map (a full-enumeration
    /// scan, or the point-lookup fallback before Stage 3's interval-bounded lookup
    /// lands); a point-lookup-dominated workload may never pay it at all.
    ///
    /// ## Open-time present-but-unloadable detection (issue #2302 contract preserved)
    ///
    /// A present-but-EMPTY or present-but-structurally-broken `Index.db` (open/parse
    /// fails at the very first entry) MUST be distinguishable from a genuinely
    /// valid file AT OPEN TIME, not only when a later consumer happens to call
    /// [`Self::ensure_materialized`] — issue #2302 killed exactly this class of
    /// silent degradation (the pre-#2412 eager `open` always full-parsed at open,
    /// so a corrupt file was detected immediately; a lazy open that ONLY checked
    /// file existence would silently regress that guarantee, reporting a broken
    /// file as a usable lazy reader until something eventually materialized it —
    /// possibly never, for a point-lookup-only workload). This is NOT negotiable:
    /// open-time detection is the safer contract (`component_loading::load_index_reader`
    /// maps any non-`NotFound` `Err` here to the loud-WARN `PresentButUnloadable`
    /// path, exactly as the eager path always has).
    ///
    /// The probe: read a BOUNDED prefix (≤ [`VALIDITY_PROBE_PREFIX_CAP`] bytes, or
    /// the whole file when smaller), confirm the file is non-empty, and confirm the
    /// FIRST entry's fixed FRAMING parses ([`parse_big_index_entry_framing`]) —
    /// the SAME authoritative on-disk framing `ensure_materialized`'s full parse
    /// and the eager `open` both use (no heuristics, issue #28). Deliberately
    /// validates ONLY the framing, not the promoted-index payload bytes
    /// themselves (roborev endgame finding, High): the payload is UNBOUNDED in
    /// principle (~one `IndexInfo` per 64KiB of partition data), so a probe
    /// requiring it to be PHYSICALLY PRESENT in a bounded read would reject a
    /// perfectly healthy `Index.db` whose first partition is simply wide —
    /// stricter than the eager-parse contract it exists to preserve. Instead the
    /// declared `promoted_len` is checked STRUCTURALLY against the file's actual
    /// length (`framing_len + promoted_len <= file_len`): a value that would push
    /// the entry past EOF is a structural impossibility (corrupt), while any
    /// value that fits — however large, however far past this probe's read
    /// window — is accepted as a legitimately wide (not corrupt) partition.
    ///
    /// This is intentionally NOT a full structural guarantee (a corruption deep
    /// inside the file, past the first entry, is still caught later by
    /// `is_fully_parsed()`/Signal A at first materializing use, exactly as before
    /// this change) — it is the SAME bounded confidence the original eager `open`
    /// effectively offered before its first byte was even consumed, at O(1) cost
    /// instead of O(partitions).
    ///
    /// Not counted on EITHER `index_parses_total` or `index_interval_parses_total`:
    /// this probe is neither a full parse nor a Summary-guided per-lookup interval
    /// read (design §F) — conflating it with either would muddy the field-round
    /// parse-count dashboards those counters exist for. It is deliberately silent
    /// on success (the common case) and loud only via the `PresentButUnloadable`
    /// WARN path on failure, matching #2302's existing observability contract.
    pub(crate) async fn open_lazy(path: &Path, platform: Arc<Platform>) -> Result<Self> {
        if !platform.fs().exists(path).await? {
            return Err(Error::not_found(format!(
                "Index.db file not found: {}",
                path.display()
            )));
        }

        let mut file = File::open(path).await?;
        let file_len = file.metadata().await?.len();
        if file_len == 0 {
            return Err(Error::corruption(format!(
                "Index.db file is empty: {}",
                path.display()
            )));
        }
        let probe_len = file_len.min(VALIDITY_PROBE_PREFIX_CAP as u64) as usize;
        let mut probe_buf = vec![0u8; probe_len];
        file.read_exact(&mut probe_buf).await?;
        let (framing_len, promoted_len) = match parse_big_index_entry_framing(&probe_buf) {
            Ok((_, (framing_len, promoted_len))) => (framing_len, promoted_len),
            Err(e) => {
                return Err(Error::corruption(format!(
                    "Index.db first entry's framing failed to parse (present-but-unloadable) \
                     at {}: {:?}",
                    path.display(),
                    e
                )));
            }
        };
        // Structural bound (no-heuristics #28): the DECLARED promoted-index
        // payload length must fit within the file's ACTUAL length — a value that
        // would push the entry past EOF is a real structural impossibility,
        // never accepted regardless of how the framing itself parsed. A payload
        // that legitimately extends past this probe's bounded read window (the
        // wide-partition field shape) is NOT an error here.
        let implied_entry_end = (framing_len as u64).saturating_add(promoted_len);
        if implied_entry_end > file_len {
            return Err(Error::corruption(format!(
                "Index.db first entry's declared promoted-index length ({promoted_len}) \
                 extends past the file's actual length ({file_len} bytes) at {} — \
                 structurally impossible, present-but-unloadable",
                path.display()
            )));
        }

        // `file_path`/`materialized` are private fields of `IndexReader`, defined in
        // the parent `index_reader` module — visible here because `lazy` is a
        // DESCENDANT module of it (Rust privacy: private items are visible to the
        // defining module and all its descendants), so no field-access bridge
        // methods are needed on the struct itself.
        Ok(Self {
            file_path: arc_swap::ArcSwap::from_pointee(path.to_path_buf()),
            materialized: tokio::sync::OnceCell::new(),
            platform,
        })
    }

    /// Ensure the full `Index.db` parse has run, performing it exactly once
    /// (memoized) on first call — the deferred cost [`Self::open_lazy`] skips at
    /// open time (issue #2412). A no-op (immediate return) for a reader constructed
    /// via the eager constructors, since their cell is already populated. Cancel-
    /// aware: polls `cancel` the same way the eager parse does, so a cooperative
    /// cancellation still aborts a large deferred parse promptly.
    pub(crate) async fn ensure_materialized(
        &self,
        cancel: &crate::storage::scan_cancel::ScanCancel,
    ) -> Result<()> {
        self.materialized
            .get_or_try_init(|| async {
                cancel.check()?;
                // Load the CURRENT (possibly #2383-rebound) path so a lazy reader
                // whose original snapshot dir was torn down opens the live hardlink,
                // not the dead path (issue #2356 roborev, #2352 class).
                let path = self.file_path.load_full();
                let mut file = File::open(path.as_ref()).await?;
                let mut buffer = Vec::new();
                file.read_to_end(&mut buffer).await?;
                if buffer.is_empty() {
                    return Err(Error::corruption(format!(
                        "Index.db file is empty: {}",
                        path.display()
                    )));
                }
                let (remaining, index_data) =
                    match parse_index_data_cancellable(&buffer, None, cancel) {
                        Ok(pair) => pair,
                        Err(e @ Error::Cancelled) => return Err(e),
                        Err(e) => {
                            return Err(Error::corruption(format!(
                                "Failed to parse Index.db: {:?}",
                                e
                            )));
                        }
                    };
                let fully_parsed = remaining.is_empty();
                Ok(MaterializedIndex::new(index_data, fully_parsed))
            })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_index_file(name_hint: &str, entry: &[u8]) -> (std::path::PathBuf, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "cqlite-2412-{name_hint}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("nb-1-big-Index.db");
        std::fs::write(&path, entry).unwrap();
        (dir, path)
    }

    /// Issue #2412 (Stage 2, §A): `open_lazy` performs ZERO `Index.db` parse work —
    /// no entries touched, `is_fully_parsed()` conservatively `false` — until
    /// `ensure_materialized` is called. Scale-free work probe: constructed from a
    /// synthetic single-entry `Index.db` so the assertion is about ORDER of
    /// operations, not entry count.
    #[tokio::test]
    async fn open_lazy_touches_zero_entries_until_materialized() {
        // One well-formed BIG entry: key_len(2) + key(4) + vint offset + vint promoted_len=0.
        let entry: Vec<u8> = vec![0x00, 0x04, 0xAA, 0xBB, 0xCC, 0xDD, 0x00, 0x00];
        let (dir, path) = temp_index_file("open-lazy", &entry);

        let config = crate::Config::default();
        let platform = Arc::new(
            crate::Platform::new(&config)
                .await
                .expect("platform must initialize"),
        );

        let reader = IndexReader::open_lazy(&path, platform)
            .await
            .expect("open_lazy must succeed for an existing file");

        // Zero work at open: no entries visible, not reported fully-parsed.
        assert!(
            reader.get_partition_entries().is_empty(),
            "open_lazy must not materialize any entries before ensure_materialized"
        );
        assert!(
            !reader.is_fully_parsed(),
            "open_lazy must not report fully_parsed before materialization"
        );
        assert!(reader.lookup_partition(&[0xAA, 0xBB, 0xCC, 0xDD]).is_none());

        // First real use triggers exactly the deferred full parse.
        reader
            .ensure_materialized(&crate::storage::scan_cancel::ScanCancel::default())
            .await
            .expect("deferred materialize must succeed for a well-formed file");
        assert_eq!(reader.get_partition_entries().len(), 1);
        assert!(reader.is_fully_parsed());
        assert!(reader.lookup_partition(&[0xAA, 0xBB, 0xCC, 0xDD]).is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Issue #2302 open-time contract, preserved through lazy open (roborev
    /// endgame finding): a present-but-EMPTY `Index.db` must be REJECTED by
    /// `open_lazy` itself — `Err`, never a silently "valid" lazy reader.
    /// `component_loading::load_index_reader` maps this `Err` to the loud-WARN
    /// `PresentButUnloadable` path (the field-level pin is
    /// `issue_2302_written_index_resolve::present_but_unloadable_index_warns_with_summary`).
    #[tokio::test]
    async fn open_lazy_rejects_an_empty_file() {
        let (dir, path) = temp_index_file("empty", &[]);

        let config = crate::Config::default();
        let platform = Arc::new(
            crate::Platform::new(&config)
                .await
                .expect("platform must initialize"),
        );
        let result = IndexReader::open_lazy(&path, platform).await;
        let is_corruption = matches!(result, Err(Error::Corruption(_)));
        let err_display = result.as_ref().err().map(|e| e.to_string());
        assert!(
            is_corruption,
            "open_lazy must reject an empty Index.db as Corruption, got {err_display:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Companion to the empty-file case: a present, NON-EMPTY file whose FIRST
    /// entry is structurally unparseable (a dangling key-length header with no
    /// body — the SAME truncation shape `full_index_stream`'s
    /// `scan_stops_on_truncated_tail`-style tests use elsewhere) must ALSO be
    /// rejected by the bounded validity probe, not just the zero-byte case.
    #[tokio::test]
    async fn open_lazy_rejects_a_truncated_first_entry() {
        // Dangling key-length header (claims a 0x40-byte key) with zero body bytes.
        let entry: Vec<u8> = vec![0x00, 0x40];
        let (dir, path) = temp_index_file("truncated-first-entry", &entry);

        let config = crate::Config::default();
        let platform = Arc::new(
            crate::Platform::new(&config)
                .await
                .expect("platform must initialize"),
        );
        let result = IndexReader::open_lazy(&path, platform).await;
        let is_corruption = matches!(result, Err(Error::Corruption(_)));
        let err_display = result.as_ref().err().map(|e| e.to_string());
        assert!(
            is_corruption,
            "open_lazy must reject a truncated first entry as Corruption, got {err_display:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// THE roborev endgame false-positive pin (High): a HEALTHY `Index.db` whose
    /// FIRST partition is wide — a `promoted_len` (promoted-index payload) far
    /// larger than [`VALIDITY_PROBE_PREFIX_CAP`] — must be ACCEPTED by
    /// `open_lazy`, not rejected. A probe requiring the whole payload to be
    /// physically present in its bounded read would silently regress every
    /// point/range query for this real field shape to an O(file) `scan_for_key`
    /// scan (the exact cliff issue #2412 exists to remove). The payload bytes
    /// themselves are irrelevant to the framing-only probe (never inspected), so
    /// zero-padding is a faithful stand-in for a real promoted-index payload.
    #[tokio::test]
    async fn open_lazy_accepts_a_healthy_wide_partition_past_the_probe_cap() {
        let key = [0xAAu8, 0xBB, 0xCC, 0xDD];
        let data_offset = 0u64;
        // Comfortably over VALIDITY_PROBE_PREFIX_CAP (70_000) — the shape a real
        // wide partition's promoted index (~1 IndexInfo block per 64KiB of
        // partition data) produces.
        const PROMOTED_LEN: usize = 100_000;

        let mut entry = Vec::new();
        entry.extend_from_slice(&(key.len() as u16).to_be_bytes());
        entry.extend_from_slice(&key);
        entry.extend_from_slice(&crate::parser::vint::encode_vuint(data_offset));
        entry.extend_from_slice(&crate::parser::vint::encode_vuint(PROMOTED_LEN as u64));
        entry.extend(vec![0u8; PROMOTED_LEN]); // the (unread) payload

        let (dir, path) = temp_index_file("wide-partition", &entry);

        let config = crate::Config::default();
        let platform = Arc::new(
            crate::Platform::new(&config)
                .await
                .expect("platform must initialize"),
        );
        let reader = IndexReader::open_lazy(&path, platform).await;
        let err_display = reader.as_ref().err().map(|e| e.to_string());
        assert!(
            reader.is_ok(),
            "a HEALTHY Index.db whose first partition's promoted-index payload \
             ({PROMOTED_LEN} bytes) exceeds the probe's bounded read window must \
             still open lazily — got Err: {err_display:?} (roborev endgame \
             finding, High: the probe must not be stricter than the eager-parse \
             contract it preserves)"
        );
        let reader = reader.unwrap();
        // Still genuinely LAZY: opening did not materialize the resident map
        // (the whole point — this is an O(1) framing check, not a full parse).
        assert!(
            reader.get_partition_entries().is_empty(),
            "open_lazy must stay lazy even after accepting a wide-partition file"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `ensure_materialized` is idempotent/memoized: calling it twice does not
    /// re-parse (the second call is a cheap `OnceCell::get` under the hood) and
    /// yields the identical result both times.
    #[tokio::test]
    async fn ensure_materialized_is_memoized() {
        let entry: Vec<u8> = vec![0x00, 0x02, 0x11, 0x22, 0x00, 0x00];
        let (dir, path) = temp_index_file("memoized", &entry);

        let config = crate::Config::default();
        let platform = Arc::new(
            crate::Platform::new(&config)
                .await
                .expect("platform must initialize"),
        );
        let reader = IndexReader::open_lazy(&path, platform).await.unwrap();
        let cancel = crate::storage::scan_cancel::ScanCancel::default();

        reader.ensure_materialized(&cancel).await.unwrap();
        let first_len = reader.get_partition_entries().len();
        reader.ensure_materialized(&cancel).await.unwrap();
        let second_len = reader.get_partition_entries().len();
        assert_eq!(first_len, second_len);
        assert_eq!(first_len, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Eager constructors ([`IndexReader::open`]) are UNCHANGED: entries are
    /// visible immediately, no `ensure_materialized` call needed — the pre-#2412
    /// behavior every direct caller (including the many integration tests that
    /// construct `IndexReader` directly) relies on.
    #[tokio::test]
    async fn eager_open_is_immediately_materialized() {
        let entry: Vec<u8> = vec![0x00, 0x02, 0x33, 0x44, 0x00, 0x00];
        let (dir, path) = temp_index_file("eager", &entry);

        let config = crate::Config::default();
        let platform = Arc::new(
            crate::Platform::new(&config)
                .await
                .expect("platform must initialize"),
        );
        let reader = IndexReader::open(&path, platform).await.unwrap();
        assert_eq!(reader.get_partition_entries().len(), 1);
        assert!(reader.is_fully_parsed());
        assert!(reader.lookup_partition(&[0x33, 0x44]).is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Encode one BIG `Index.db` entry: `[key_len u16 BE][key][data_offset vint][promoted_len vint=0]`
    /// (mirrors `index_reader::stream`'s test helper — kept local since this
    /// module has no shared test-fixture crate to depend on without a cycle).
    fn encode_entry(key: &[u8], data_offset: u64) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(key.len() as u16).to_be_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(&crate::parser::vint::encode_vuint(data_offset));
        out.extend_from_slice(&crate::parser::vint::encode_vuint(0));
        out
    }

    /// The private fast-hash map read by `lookup_partition` must hold exactly the
    /// key-to-index pairs of the public `key_lookup` map, including which index a
    /// repeated key resolves to, and must miss on keys `key_lookup` misses.
    #[tokio::test]
    async fn fast_lookup_matches_key_lookup() {
        let keys: Vec<Vec<u8>> = (0..64u32)
            .map(|i| format!("pk{i:04}").into_bytes())
            .chain([b"pk0007".to_vec()])
            .collect();
        let mut bytes = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            bytes.extend_from_slice(&encode_entry(key, i as u64 * 100));
        }
        let (dir, path) = temp_index_file("fast-lookup", &bytes);

        let config = crate::Config::default();
        let platform = Arc::new(
            crate::Platform::new(&config)
                .await
                .expect("platform must initialize"),
        );
        let reader = IndexReader::open(&path, platform).await.unwrap();
        let m = reader.materialized.get().expect("eager open materializes");
        assert_eq!(m.fast_lookup.len(), m.index_data.key_lookup.len());
        for key in &keys {
            let want = m.index_data.key_lookup.get(key.as_slice()).copied();
            assert!(want.is_some(), "key {key:?} must be in key_lookup");
            assert_eq!(m.entry_index(key), want, "key {key:?}");
            let via_reader = reader.lookup_partition(key).map(|e| e.data_offset);
            let via_public = want.map(|i| m.index_data.partition_entries[i].data_offset);
            assert_eq!(via_reader, via_public, "key {key:?}");
        }
        for missing in [&b"pk9999"[..], b"pk000", b"pk00070"] {
            assert_eq!(m.index_data.key_lookup.get(missing), None);
            assert_eq!(m.entry_index(missing), None);
            assert!(reader.lookup_partition(missing).is_none());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Keys of every length from 0 to 40 bytes, with pairs that share a prefix,
    /// share a suffix, differ in one byte or differ only in length (zero bytes
    /// included, since a short key is held zero-extended in two words).
    fn boundary_keys() -> Vec<Vec<u8>> {
        let mut keys: Vec<Vec<u8>> = Vec::new();
        for len in 0..=40usize {
            keys.push(vec![0x00; len]);
            keys.push(vec![0xff; len]);
            keys.push((0..len).map(|i| i as u8 + 1).collect());
            for at in 0..len {
                let mut one = vec![0x00; len];
                one[at] = 0x01;
                keys.push(one);
                let mut high = vec![0x00; len];
                high[at] = 0x80;
                keys.push(high);
            }
        }
        keys.sort();
        keys.dedup();
        keys
    }

    /// `ShortKey` is a lossless encoding: two keys get the same `ShortKey` only
    /// if they are the same bytes, and it exists exactly for keys of at most
    /// `SHORT_KEY_MAX` bytes.
    #[test]
    fn short_key_is_injective_and_bounded() {
        let keys = boundary_keys();
        let mut seen: std::collections::HashMap<(usize, u64, u64), Vec<u8>> =
            std::collections::HashMap::new();
        for key in &keys {
            match ShortKey::new(key) {
                Some(short) => {
                    assert!(key.len() <= SHORT_KEY_MAX, "key {key:?}");
                    assert_eq!(short.len, key.len(), "key {key:?}");
                    if let Some(other) = seen.insert((short.len, short.lo, short.hi), key.clone()) {
                        panic!("keys {other:?} and {key:?} share a ShortKey");
                    }
                }
                None => assert!(key.len() > SHORT_KEY_MAX, "key {key:?}"),
            }
        }
        assert!(ShortKey::new(&[0u8; SHORT_KEY_MAX]).is_some());
        assert!(ShortKey::new(&[0u8; SHORT_KEY_MAX + 1]).is_none());
    }

    /// `FastLookup` answers exactly as the std map it was built from, for short
    /// keys, long keys, the empty key, and keys that are absent but share a
    /// prefix, a suffix or a length with a present one.
    #[test]
    fn fast_lookup_agrees_with_std_map_at_every_length() {
        let keys = boundary_keys();
        // Every other key is present; the rest are probed as misses.
        let mut std_map: std::collections::HashMap<Arc<[u8]>, usize> =
            std::collections::HashMap::new();
        for (i, key) in keys.iter().enumerate() {
            if i % 2 == 0 {
                std_map.insert(Arc::from(key.as_slice()), i);
            }
        }
        let fast = FastLookup::new(&std_map);
        assert_eq!(fast.len(), std_map.len());
        assert!(!fast.short.is_empty());
        assert!(!fast.long.is_empty());
        for (i, key) in keys.iter().enumerate() {
            let want = std_map.get(key.as_slice()).copied();
            assert_eq!(want.is_some(), i % 2 == 0, "key {key:?}");
            assert_eq!(fast.get(key), want, "key {key:?}");
        }
    }

    /// Issue #2412 (coordinator-flagged regression, re-anchor of the #2383 fix-C
    /// guard): a cancellation tripped DURING [`IndexReader::ensure_materialized`]'s
    /// deferred full parse must abort promptly with `Error::Cancelled`, not run
    /// the whole O(entries) parse to completion.
    ///
    /// `ensure_materialized` is the SURVIVING big-parse site for a Summary-usable
    /// BIG reader (design §A/§C): open itself is now O(summary) and performs no
    /// parse at all, but a consumer that still needs the resident map — a full
    /// enumeration whose Summary-guided streaming walk `FellBack`, or a
    /// compaction full-ring scan — calls `ensure_materialized`, which reuses the
    /// SAME `parse_index_data_cancellable` entry loop the pre-#2412 eager `open`
    /// always ran (unchanged: `CANCEL_POLL_INTERVAL`-bounded cooperative poll,
    /// `index_reader/parse.rs`). This test proves that cancel-poll survived the
    /// move to the deferred/lazy call site.
    ///
    /// Deterministic (issue #4538): the cancel is tripped ON A CHOSEN POLL of the parse loop's own
    /// `ScanCancel::check`, never by a wall-clock race. The loop polls once before the header (1),
    /// at entry 0 (2) and again every `CANCEL_POLL_INTERVAL` entries (3, 4, ...). Tripping on poll 3
    /// can only be observed if the loop genuinely parsed a full interval and then polled again — so
    /// a loop that polled only at the coarse pre-check (or never) would run all the way to completion
    /// and fail the assertion below, however fast or loaded the host.
    #[tokio::test]
    async fn ensure_materialized_cancel_mid_parse_aborts_promptly() {
        use crate::storage::scan_cancel::ScanCancel;

        // Large enough to span several `CANCEL_POLL_INTERVAL` (65536) windows.
        const N: usize = 400_000;
        let mut bytes = Vec::new();
        for i in 0..N {
            let key = format!("key{i:010}");
            bytes.extend_from_slice(&encode_entry(key.as_bytes(), i as u64));
        }
        let (dir, path) = temp_index_file("ensure-materialized-cancel", &bytes);

        let config = crate::Config::default();
        let platform = Arc::new(
            crate::Platform::new(&config)
                .await
                .expect("platform must initialize"),
        );

        let reader = IndexReader::open_lazy(&path, platform)
            .await
            .expect("timed open_lazy");
        let cancel = ScanCancel::cancel_on_poll(3);

        let result = reader.ensure_materialized(&cancel).await;

        assert!(
            matches!(result, Err(Error::Cancelled)),
            "a cancel tripped DURING ensure_materialized's deferred Index.db parse \
             must abort with Error::Cancelled on the loop's third poll (after a full \
             interval was parsed), got {result:?} (issue #2412 re-anchor of #2383 fix C)"
        );
        // The aborted materialize must NOT have left a poisoned "materialized"
        // state: entries stay empty/not-fully-parsed, matching `open_lazy`'s
        // pre-materialize contract (never a half-parsed resident map).
        assert!(
            reader.get_partition_entries().is_empty(),
            "a cancelled materialize must not expose a partial resident map"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
