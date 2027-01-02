//! Statistics metadata collected during memtable flush.
//!
//! Holds the per-SSTable aggregates (timestamp/TTL/deletion-time ranges, counts,
//! key range, tombstone drop-time histogram) consumed by the Statistics.db
//! component builders.

use super::estimated_histogram::EstimatedHistogram;
use std::collections::BTreeMap;

/// Maximum number of bins in the tombstone drop-time histogram.
///
/// Mirrors Cassandra's `StreamingTombstoneHistogramBuilder.MAX_BIN_SIZE = 100`.
pub(super) const TOMBSTONE_HISTOGRAM_MAX_BIN_SIZE: i32 = 100;

/// Streaming tombstone drop-time histogram.
///
/// Mirrors Cassandra's `StreamingTombstoneHistogramBuilder` with a fixed maximum
/// of 100 bins. Tombstone local-deletion-times are accumulated; when the bin count
/// exceeds the maximum the two nearest bins are merged, keeping the bin count at or
/// below `MAX_BIN_SIZE`.
///
/// Serialisation uses the **legacy** (nb/mc) format:
/// ```text
/// i32 BE  maxBinSize  (100 when non-empty, 0 when empty)
/// i32 BE  size        (actual number of bins)
/// for each bin:
///   f64 BE  point  (local-deletion-time as a double)
///   i64 BE  value  (count of tombstones in this bin)
/// ```
#[derive(Debug, Clone, Default)]
pub struct TombstoneHistogram {
    /// Bins keyed by `local_deletion_time as i64` (for stable ordering).
    /// Each value is the count of tombstones that map to this bin.
    bins: BTreeMap<i64, i64>,
}

impl TombstoneHistogram {
    /// Create an empty histogram.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a tombstone with the given local-deletion-time (Unix seconds).
    ///
    /// If adding the new point would exceed `MAX_BIN_SIZE` the two closest
    /// existing bins are merged first, exactly as Cassandra's builder does.
    pub fn update(&mut self, local_deletion_time: i32) {
        let key = local_deletion_time as i64;
        *self.bins.entry(key).or_insert(0) += 1;

        // Merge bins while over capacity
        while self.bins.len() as i32 > TOMBSTONE_HISTOGRAM_MAX_BIN_SIZE {
            self.merge_closest_bins();
        }
    }

    /// Return `true` if no tombstone deletion times have been recorded.
    pub fn is_empty(&self) -> bool {
        self.bins.is_empty()
    }

    /// Return the number of populated bins — NOT the number of observations
    /// folded (issue #4246 roborev round-4 HIGH finding: a caller asserting
    /// "folded exactly once/twice" must use [`Self::total_observations`]
    /// instead — two `update()` calls for the SAME `local_deletion_time`
    /// land in the SAME bin, so `size()` stays `1` either way).
    pub fn size(&self) -> i32 {
        self.bins.len() as i32
    }

    /// Total observation count across every bin (`Σ` of each bin's count) —
    /// the exact quantity `update()` increments once per call, regardless of
    /// how many DISTINCT `local_deletion_time` values have been observed.
    /// `pub(crate)` and `#[cfg(test)]` (issue #4246 roborev round-4 finding)
    /// so a stats-fold regression test in a DIFFERENT module (same crate,
    /// `writer::stats_fold::tests`) can assert a marker was folded exactly
    /// once, not merely that it landed in one bin — `size()` cannot
    /// distinguish "folded once" from "folded twice at the identical LDT".
    /// `#[cfg(test)]` because it has no production caller: gating it lets a
    /// crate-wide `--cfg test` build (any `cargo test`) see it while the
    /// normal (non-test) lib build — which `cargo clippy`'s dead-code pass
    /// checks independently of any test target, even under `--all-targets`
    /// — compiles it out entirely rather than flagging it dead.
    #[cfg(test)]
    pub(crate) fn total_observations(&self) -> i64 {
        self.bins.values().sum()
    }

    /// Merge the two bins whose keys are closest together.
    ///
    /// The merged bin's key is the weighted average of the two points;
    /// its value is the sum of both counts.  This matches Cassandra's
    /// `mergeNearestBins` approach.
    fn merge_closest_bins(&mut self) {
        if self.bins.len() < 2 {
            return;
        }

        // Find the pair of adjacent keys with the smallest gap.
        let keys: Vec<i64> = self.bins.keys().copied().collect();
        let mut min_gap = i64::MAX;
        let mut merge_idx = 0usize;
        for i in 0..keys.len() - 1 {
            let gap = keys[i + 1] - keys[i];
            if gap < min_gap {
                min_gap = gap;
                merge_idx = i;
            }
        }

        let k1 = keys[merge_idx];
        let k2 = keys[merge_idx + 1];
        let v1 = self.bins.remove(&k1).unwrap_or(0);
        let v2 = self.bins.remove(&k2).unwrap_or(0);
        let total = v1 + v2;
        // Weighted average key (same formula as Cassandra)
        let merged_key = if total == 0 {
            (k1 + k2) / 2
        } else {
            (k1 * v1 + k2 * v2) / total
        };
        *self.bins.entry(merged_key).or_insert(0) += total;
    }

    /// Iterate over bins in ascending key order as `(point_as_f64, count)` pairs.
    pub(super) fn entries(&self) -> impl Iterator<Item = (f64, i64)> + '_ {
        self.bins.iter().map(|(&k, &v)| (k as f64, v))
    }
}

/// Statistics metadata collected during memtable flush
///
/// This structure holds all the metadata needed to write Statistics.db.
/// Values are collected as rows are written to Data.db.
#[derive(Debug, Clone)]
pub struct StatisticsMetadata {
    /// Minimum timestamp in the SSTable (microseconds since epoch)
    pub min_timestamp: i64,
    /// Maximum timestamp in the SSTable (microseconds since epoch)
    pub max_timestamp: i64,
    /// Minimum local deletion time (seconds since epoch, for tombstones)
    pub min_local_deletion_time: i32,
    /// Maximum local deletion time (seconds since epoch)
    pub max_local_deletion_time: i32,
    /// Minimum TTL value (seconds, 0 if no TTL)
    pub min_ttl: i32,
    /// Maximum TTL value (seconds, 0 if no TTL)
    pub max_ttl: i32,
    /// Whether a cell or liveness without a TTL was written. Cassandra's STATS records those
    /// as TTL 0 (`MetadataCollector.update` calls `updateTTL` unconditionally); the header's
    /// `EncodingStats.minTTL` does not, so it is kept apart from [`Self::min_ttl`] until
    /// [`Self::finalize`].
    pub has_zero_ttl: bool,
    /// Total number of partitions in the SSTable
    pub partition_count: u64,
    /// Total number of rows (live + tombstones)
    pub row_count: u64,
    /// Total number of columns across all rows
    pub column_count: u64,
    /// Total size of all rows in bytes
    pub total_rows_size: u64,
    /// Histogram of tombstone local-deletion-times for `estimatedTombstoneDropTime`.
    ///
    /// Populated by `update_local_deletion_time`; serialised into Statistics.db
    /// so Cassandra can compute `estimatedDroppableTombstoneRatio` and schedule
    /// tombstone compaction.  Uses the same streaming builder algorithm as
    /// Cassandra's `StreamingTombstoneHistogramBuilder` (max 100 bins).
    pub tombstone_histogram: TombstoneHistogram,
    /// First (lowest-token) decorated partition-key bytes written to this
    /// SSTable, or `None` if no partition has been written. Serialised as the
    /// `da`-format `StatsMetadata.firstKey` (BtiFormat `hasKeyRange`); tracked in
    /// token order by `SSTableWriter::write_partition`.
    pub first_key: Option<Vec<u8>>,
    /// Last (highest-token) decorated partition-key bytes written to this
    /// SSTable. Serialised as the `da`-format `StatsMetadata.lastKey`.
    pub last_key: Option<Vec<u8>>,
    /// Whether any partition written to this SSTable carries a partition-level
    /// deletion (partition tombstone).
    ///
    /// Serialised as the `da`-format `StatsMetadata.hasPartitionLevelDeletions`
    /// boolean (`hasPartitionLevelDeletionsPresenceMarker`); written as a single
    /// `writeBoolean` byte (`0x01` true, `0x00` false) — matching
    /// cassandra-5.0.0 `StatsMetadata.StatsMetadataSerializer.serialize`
    /// (line 495). Set by `SSTableWriter::write_partition` whenever a mutation
    /// contributes a `partition_tombstone`. Ignored by the legacy BIG (nb/oa)
    /// STATS body, which never serialises this field.
    pub has_partition_level_deletions: bool,

    /// `repairedAt` repair timestamp (`0` = unrepaired). Serialised verbatim
    /// into the STATS component `repairedAt` field. Preserved through compaction
    /// from the (compatible) input SSTables (issue #1021); a fresh memtable flush
    /// leaves it `0`.
    pub repaired_at: i64,

    /// `pendingRepair` incremental-repair session UUID (`None` = no pending
    /// repair). Serialised as the STATS `pendingRepair` nullable field (presence
    /// byte then 16-byte UUID). Preserved through compaction from compatible
    /// inputs (issue #1021); a fresh flush leaves it `None`.
    pub pending_repair: Option<[u8; 16]>,

    /// `isTransient` flag (transiently-replicated data). Serialised as the STATS
    /// `isTransient` boolean. Preserved through compaction from compatible inputs
    /// (issue #1021); a fresh flush leaves it `false`.
    pub is_transient: bool,

    /// `estimatedPartitionSize` EstimatedHistogram — one observation per
    /// partition of its serialized Data.db size in bytes. Serialised as the FIRST
    /// STATS field; the authoritative partition-count decode (`read_table_counts`,
    /// issue #944) sums its bucket counts, so `Σ counts == partition_count`
    /// (issue #1327). Populated by [`Self::record_partition`].
    pub estimated_partition_size: EstimatedHistogram,

    /// `estimatedCellPerPartitionCount` EstimatedHistogram — one observation per
    /// partition of its cell count. Serialised as the SECOND STATS field.
    /// Seeded with its OWN authoritative shape (118 offsets → 119 buckets), which
    /// is DISTINCT from the partition-size histogram's 155/156 shape (issue #1327
    /// finding 1; cassandra-5.0.0
    /// `MetadataCollector.defaultCellPerPartitionCountHistogram` → `EstimatedHistogram(118)`).
    /// Populated by [`Self::record_partition`].
    pub estimated_cell_count: EstimatedHistogram,

    /// An EXPLICIT `SerializationHeader.EncodingStats` delta-encoding baseline,
    /// for the case where it is NOT the same triple as this SSTable's own
    /// content minima (issue #4197).
    ///
    /// `None` — the overwhelmingly common case, and every write path's — means
    /// "the baseline IS `min_timestamp`/`min_local_deletion_time`/`min_ttl`",
    /// which is correct for a flush: Cassandra derives a flushed SSTable's
    /// `EncodingStats` from the same memtable content the `StatsMetadata`
    /// minima are collected over, so one triple serves both.
    ///
    /// `Some(..)` separates them, because in Cassandra they are TWO DIFFERENT
    /// VALUES produced by two different mechanisms:
    ///
    /// * `EncodingStats` (SERIALIZATION_HEADER) is the baseline every row's
    ///   timestamp/TTL/LDT VInt was delta-encoded against. At compaction it is
    ///   MERGED FORWARD from the input SSTables' own headers
    ///   (`SerializationHeader.make(metadata, sstables)` → `EncodingStats.merge`,
    ///   `cassandra-5.0.8`), so it can sit strictly BELOW anything present in
    ///   the output's own rows.
    /// * `StatsMetadata.minTimestamp`/`minLocalDeletionTime`/`minTTL` (STATS)
    ///   are folded from the cells and tombstones actually WRITTEN
    ///   (`MetadataCollector`).
    ///
    /// `cqlite rebuild` is the first caller that must hold both at once: it
    /// RECOVERS the baseline verbatim from the original `Statistics.db` (the
    /// only authoritative record of what the unchanged `Data.db` was encoded
    /// against) while RE-FOLDING the STATS minima from the rows it decodes. If
    /// one field carried both, a compaction-produced input's regenerated
    /// `Statistics.db` would claim the inherited baseline as its STATS minimum
    /// — a value no row in the file has.
    ///
    /// Read ONLY by `build_serialization_header_component`, via
    /// [`Self::effective_encoding_stats_baseline`]. The STATS body never reads
    /// it.
    pub encoding_stats_baseline: Option<EncodingStatsBaseline>,
}

/// The whole-SSTable `SerializationHeader.EncodingStats` triple — the
/// delta-encoding baseline every row's timestamp/TTL/local-deletion-time VInt
/// in `Data.db` is measured against (issue #4197).
///
/// Distinct from `StatsMetadata`'s minima of the same names; see
/// [`StatisticsMetadata::encoding_stats_baseline`] for why Cassandra has two.
/// `i64::MAX`/`i32::MAX` are the "nothing recorded" sentinels the header
/// serializer normalises to Cassandra's own epoch/`LIVE` baselines, exactly as
/// it does for the content minima.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodingStatsBaseline {
    /// `EncodingStats.minTimestamp` (microseconds).
    pub min_timestamp: i64,
    /// `EncodingStats.minLocalDeletionTime` (seconds).
    pub min_local_deletion_time: i32,
    /// `EncodingStats.minTTL` (seconds).
    pub min_ttl: i32,
}

impl Default for StatisticsMetadata {
    fn default() -> Self {
        Self {
            min_timestamp: i64::MAX,
            max_timestamp: i64::MIN,
            min_local_deletion_time: i32::MAX,
            max_local_deletion_time: i32::MIN,
            min_ttl: i32::MAX,
            max_ttl: 0,
            has_zero_ttl: false,
            partition_count: 0,
            row_count: 0,
            column_count: 0,
            total_rows_size: 0,
            tombstone_histogram: TombstoneHistogram::new(),
            first_key: None,
            last_key: None,
            has_partition_level_deletions: false,
            repaired_at: 0,
            pending_repair: None,
            is_transient: false,
            // Two DISTINCT Cassandra-canonical shapes (issue #1327 finding 1):
            // partition-size seeds EH(155) (156 buckets), cell-count seeds
            // EH(118) (119 buckets). cassandra-5.0.0 MetadataCollector
            // defaultPartitionSizeHistogram / defaultCellPerPartitionCountHistogram.
            estimated_partition_size: EstimatedHistogram::partition_size(),
            estimated_cell_count: EstimatedHistogram::cell_per_partition_count(),
            // `None` = "the EncodingStats baseline IS the content minima
            // above", which is what every write path wants (see the field's
            // doc comment).
            encoding_stats_baseline: None,
        }
    }
}

impl StatisticsMetadata {
    /// Create a new empty statistics metadata
    pub fn new() -> Self {
        Self::default()
    }

    /// The `SerializationHeader.EncodingStats` baseline to serialize: the
    /// explicit [`Self::encoding_stats_baseline`] when a caller set one, else
    /// this SSTable's own content minima (the write-path default — see that
    /// field's doc comment for why the two can legitimately differ).
    ///
    /// Returns the RAW (pre-[`Self::finalize`]) values, sentinels included:
    /// `build_serialization_header_component` does its own
    /// `i64::MAX`/`i32::MAX` → epoch/`LIVE` normalisation, and the EncodingStats
    /// baseline must match what `DataWriter` delta-encoded against, which is
    /// also the raw value.
    pub fn effective_encoding_stats_baseline(&self) -> EncodingStatsBaseline {
        self.encoding_stats_baseline
            .unwrap_or(EncodingStatsBaseline {
                min_timestamp: self.min_timestamp,
                min_local_deletion_time: self.min_local_deletion_time,
                min_ttl: self.min_ttl,
            })
    }

    /// Fix the baseline `Data.db` is delta-encoded against, which the serialization header
    /// records, apart from the STATS minima, which stay what the content folds (#4776): an
    /// input header may sit above or below its own data (`CQLSSTableWriter` writes the
    /// epochs). A missing timestamp or TTL becomes Cassandra's epoch.
    pub fn seed_encoding_baseline(&mut self, min_timestamp: i64, min_ldt: i32, min_ttl: i32) {
        self.encoding_stats_baseline = Some(EncodingStatsBaseline {
            min_timestamp: if min_timestamp == i64::MAX {
                super::TIMESTAMP_EPOCH
            } else {
                min_timestamp
            },
            min_local_deletion_time: min_ldt,
            min_ttl: if min_ttl == i32::MAX { 0 } else { min_ttl },
        });
    }

    /// Update timestamp range with a new timestamp value.
    ///
    /// LIVE deletion markers must never enter the min/max aggregates (issue
    /// #851, Cassandra `d5bc7fb5`). Cassandra encodes `DeletionTime.LIVE` with
    /// `markedForDeleteAt = Long.MIN_VALUE`, and a `NO_DELETION` / absent
    /// liveness timestamp surfaces as `Long.MAX_VALUE`. Folding either sentinel
    /// into `minTimestamp` / `maxTimestamp` would poison the stats, so they are
    /// skipped here at the single aggregation chokepoint.
    pub fn update_timestamp(&mut self, timestamp: i64) {
        if Self::is_live_timestamp(timestamp) {
            return;
        }
        self.min_timestamp = self.min_timestamp.min(timestamp);
        self.max_timestamp = self.max_timestamp.max(timestamp);
    }

    /// Update local deletion time range (for tombstones) and the drop-time histogram.
    ///
    /// Call this for every tombstone local-deletion-time encountered while writing:
    /// cell tombstones, row deletions, range tombstones, and partition tombstones.
    ///
    /// A LIVE marker (`DeletionTime.LIVE.localDeletionTime == Integer.MAX_VALUE`,
    /// the same value as `Cell.NO_DELETION_TIME`) is not a tombstone: it must not
    /// pull `minLocalDeletionTime` down to the sentinel nor inflate the tombstone
    /// drop-time histogram (issue #851, Cassandra `d5bc7fb5`).
    pub fn update_local_deletion_time(&mut self, deletion_time: i32) {
        if Self::is_live_local_deletion_time(deletion_time) {
            return;
        }
        self.min_local_deletion_time = self.min_local_deletion_time.min(deletion_time);
        self.max_local_deletion_time = self.max_local_deletion_time.max(deletion_time);
        self.tombstone_histogram.update(deletion_time);
    }

    /// Fold a LIVE (non-TTL) cell's `NO_DELETION_TIME` sentinel into the
    /// `maxLocalDeletionTime` aggregate ONLY.
    ///
    /// Cassandra stamps every live, non-expiring cell with
    /// `Cell.NO_DELETION_TIME` (`Integer.MAX_VALUE`) as its `localDeletionTime`,
    /// and `MetadataCollector.update(Cell)` folds that value into
    /// `maxLocalDeletionTime`. So any SSTable that contains at least one live
    /// non-TTL cell finalizes `maxLocalDeletionTime == Integer.MAX_VALUE`,
    /// EVEN when the same SSTable also carries older tombstones with a smaller
    /// real LDT (a mixed SSTable — e.g. after compaction). Without this fold a
    /// mixed SSTable would keep `maxLocalDeletionTime` at the largest TOMBSTONE
    /// LDT and diverge from Cassandra (issue #1728).
    ///
    /// Unlike [`Self::update_local_deletion_time`], the live sentinel must NOT
    /// pull `minLocalDeletionTime` down nor enter the tombstone drop-time
    /// histogram (those describe real tombstones only; issue #851). This method
    /// therefore raises the max alone. A pure-live SSTable ends at
    /// `max_local_deletion_time == i32::MAX`, which serialises to the same
    /// `NO_DELETION_TIME` sentinel as the `== 0` "no deletions" case, so the
    /// pure-live output byte-parity is unchanged.
    pub fn note_live_local_deletion_time(&mut self) {
        // `i32::MAX` is the largest possible local-deletion-time, so folding it
        // into the running max is simply an assignment (a real tombstone LDT is
        // always strictly smaller). Written directly to avoid the no-op
        // `.max(i32::MAX)` clippy::unnecessary_min_or_max lint.
        self.max_local_deletion_time = i32::MAX;
        // The same cells and liveness carry no TTL.
        self.note_zero_ttl();
    }

    /// Record a written cell or liveness that has no TTL: a tombstone, or live data.
    pub fn note_zero_ttl(&mut self) {
        self.has_zero_ttl = true;
    }

    /// True when `timestamp` is a LIVE / `NO_DELETION` marker rather than a real
    /// deletion timestamp. CQLite writes `DeletionTime.LIVE` as `Long.MIN_VALUE`
    /// (see `data_writer.rs`); Cassandra's `NO_DELETION` / `NO_TIMESTAMP` sentinel
    /// is `Long.MAX_VALUE`. Both mean "no deletion" and must be excluded from
    /// timestamp aggregation.
    fn is_live_timestamp(timestamp: i64) -> bool {
        timestamp == i64::MIN || timestamp == i64::MAX
    }

    /// True when `deletion_time` is a LIVE marker (`Integer.MAX_VALUE`) rather
    /// than a real tombstone local-deletion-time.
    fn is_live_local_deletion_time(deletion_time: i32) -> bool {
        deletion_time == i32::MAX
    }

    /// Update TTL range
    pub fn update_ttl(&mut self, ttl: i32) {
        if ttl > 0 {
            self.min_ttl = self.min_ttl.min(ttl);
            self.max_ttl = self.max_ttl.max(ttl);
        }
    }

    /// Increment partition count
    pub fn increment_partition_count(&mut self) {
        self.partition_count += 1;
    }

    /// Record one partition's serialized size and cell count into the
    /// `estimatedPartitionSize` / `estimatedCellPerPartitionCount` histograms.
    ///
    /// Called once per partition written to Data.db with the exact serialized
    /// partition byte length (`serialized_size`) and the number of cells emitted
    /// (`cell_count`). Because it adds exactly one observation per partition, the
    /// `estimatedPartitionSize` histogram's Σ bucket counts equals the SSTable's
    /// partition count — the value the read-side authoritative decode
    /// (`read_table_counts`, issue #944) reports. This mirrors Cassandra's
    /// `MetadataCollector.addPartitionSizeInBytes` /
    /// `addCellPerPartitionCount` (issue #1327).
    pub fn record_partition(&mut self, serialized_size: u64, cell_count: u64) {
        self.estimated_partition_size.add(serialized_size);
        self.estimated_cell_count.add(cell_count);
    }

    /// Record a partition key in the SSTable key range.
    ///
    /// Partitions are written in ascending token order (enforced by
    /// `SSTableWriter::write_partition`), so the FIRST key seen is the lowest and
    /// the LAST is the highest. Used to populate the `da`-format
    /// `StatsMetadata.firstKey`/`lastKey` (`hasKeyRange`). The clone is bounded by
    /// the partition-key size (typically tens of bytes), not the partition data.
    pub fn update_key_range(&mut self, key: &[u8]) {
        if self.first_key.is_none() {
            self.first_key = Some(key.to_vec());
        }
        self.last_key = Some(key.to_vec());
    }

    /// Record that a partition-level deletion (partition tombstone) was written.
    ///
    /// Once set, this stays `true` for the lifetime of the SSTable and drives the
    /// `da`-format `StatsMetadata.hasPartitionLevelDeletions` marker. Called by
    /// `SSTableWriter::write_partition` for any partition carrying a
    /// `partition_tombstone`.
    pub fn mark_partition_level_deletion(&mut self) {
        self.has_partition_level_deletions = true;
    }

    /// Set the persisted repair state (`repairedAt`, `pendingRepair`,
    /// `isTransient`) carried into the output STATS component.
    ///
    /// Used by the compaction merge path to preserve the repair metadata of
    /// compatible inputs through to the merged output (issue #1021). A fresh
    /// memtable flush never calls this, so the default unrepaired state
    /// (`repaired_at = 0`, `pending_repair = None`, `is_transient = false`) is
    /// retained.
    pub fn set_repair_state(
        &mut self,
        repaired_at: i64,
        pending_repair: Option<[u8; 16]>,
        is_transient: bool,
    ) {
        self.repaired_at = repaired_at;
        self.pending_repair = pending_repair;
        self.is_transient = is_transient;
    }

    /// Increment row count
    pub fn increment_row_count(&mut self) {
        self.row_count += 1;
    }

    /// Add to column count
    pub fn add_column_count(&mut self, count: u64) {
        self.column_count += count;
    }

    /// Add to total rows size
    pub fn add_rows_size(&mut self, size: u64) {
        self.total_rows_size += size;
    }

    /// Finalize metadata before writing (normalize sentinel values)
    pub fn finalize(&mut self) {
        // If no timestamps were recorded, set to 0
        if self.min_timestamp == i64::MAX {
            self.min_timestamp = 0;
        }
        if self.max_timestamp == i64::MIN {
            self.max_timestamp = 0;
        }

        // If no deletion times were recorded, set to 0
        if self.min_local_deletion_time == i32::MAX {
            self.min_local_deletion_time = 0;
        }
        if self.max_local_deletion_time == i32::MIN {
            self.max_local_deletion_time = 0;
        }

        // STATS only: the serialization header is built from the unfinalized values.
        if self.min_ttl == i32::MAX || self.has_zero_ttl {
            self.min_ttl = 0;
        }
    }
}

#[cfg(test)]
#[path = "metadata_tests.rs"]
mod tests;
