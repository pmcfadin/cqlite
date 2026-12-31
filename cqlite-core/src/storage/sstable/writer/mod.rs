//! SSTable writer components for producing Cassandra 5.0-compatible SSTables
//!
//! This module coordinates the generation of all SSTable components:
//! - Data.db: Row data with partition and clustering ordering
//! - Index.db: Partition index for fast lookups
//! - Filter.db: Bloom filter for existence checks
//! - Statistics.db: Metadata for delta encoding
//! - Summary.db: Sampled index entries
//! - CompressionInfo.db: Compression metadata (only when compressed)
//! - TOC.txt: Component manifest (publication barrier)
//!
//! Component generation order is critical (see M5 Council Recommendation):
//! 1. Statistics.db (provides delta encoding baseline)
//! 2. Data.db + Index.db (single pass, track offsets)
//! 3. Summary.db (sample Index.db entries)
//! 4. Filter.db (finalize Bloom filter)
//! 5. CompressionInfo.db (only when compressed)
//! 6. Digest.crc32
//! 7. TOC.txt (makes SSTable visible)
//!
//! TODO: Implementation in M5.0-7 through M5.0-13

// BIG vs BTI write-path split (issue #1128, epic #1116). `bti_state` holds the
// BTI (`da`) deferred-payload state + Rows.db/Partitions.db serialization;
// `finish` holds the format-aware finalization + component-path helpers. Both
// are private submodules that extend `SSTableWriter` via `impl` blocks; the
// public surface is re-exported from this `mod.rs` unchanged.
#[cfg(feature = "write-support")]
mod bti_state;
#[cfg(feature = "write-support")]
mod finish;
/// `SSTableWriter`-level incremental partition-write wiring (issue #1668,
/// stage 5c-iv part 2). See [`SSTableWriter::begin_partition_incremental`].
#[cfg(feature = "write-support")]
mod incremental;
/// Shared per-mutation statistics fold (issue #1668, stage 5c-iv part 2),
/// called by `write_partition`, `KWayMerger::merge`'s streaming compaction
/// path, and `WriteEngine::maintenance_step`'s budgeted drain, so they can
/// never drift (issue #4246 roborev round-4 finding: updated — the fold is
/// now the composition of [`stats_fold::fold_row_content_stats`],
/// [`stats_fold::fold_marker_stats`], and
/// [`stats_fold::fold_row_deletion_marker`]/
/// [`stats_fold::fold_single_mutation_row_group`], not a single
/// `fold_mutation_stats` call — that function is `#[cfg(test)]`-only now,
/// kept as a test-only convenience wrapper with no production caller).
#[cfg(feature = "write-support")]
pub(crate) mod stats_fold;

#[cfg(feature = "write-support")]
pub mod compressed_data_writer;
#[cfg(feature = "write-support")]
pub mod compression_info_writer;
#[cfg(feature = "write-support")]
pub mod crc_writer;
#[cfg(feature = "write-support")]
pub mod data_writer;
#[cfg(feature = "write-support")]
pub mod digest_writer;
#[cfg(feature = "write-support")]
pub mod filter_writer;
#[cfg(feature = "write-support")]
pub mod index_writer;
#[cfg(feature = "write-support")]
pub mod partitions_writer;
#[cfg(feature = "write-support")]
pub mod stats_writer;
#[cfg(feature = "write-support")]
pub mod summary_writer;
#[cfg(feature = "write-support")]
pub mod toc_writer;

#[cfg(all(feature = "write-support", feature = "deflate"))]
pub use compressed_data_writer::DeflateCompressor;
#[cfg(all(feature = "write-support", feature = "lz4"))]
pub use compressed_data_writer::Lz4Compressor;
#[cfg(all(feature = "write-support", feature = "snappy"))]
pub use compressed_data_writer::SnappyCompressor;
#[cfg(all(feature = "write-support", feature = "zstd"))]
pub use compressed_data_writer::ZstdCompressor;
#[cfg(feature = "write-support")]
pub use compressed_data_writer::{
    create_compressor, CompressedDataWriter, Compressor, NoopCompressor,
};
#[cfg(feature = "write-support")]
pub use compression_info_writer::{
    CompressionAlgorithm, CompressionInfoWriter, CompressionMetadata,
};
#[cfg(feature = "write-support")]
pub use data_writer::{DataWriter, StreamFinish};
#[cfg(feature = "write-support")]
pub use digest_writer::DigestWriter;
#[cfg(feature = "write-support")]
pub use filter_writer::FilterWriter;
#[cfg(feature = "write-support")]
pub use index_writer::{
    IndexEntryInfo, IndexWriter, PromotedIndexBlock, COLUMN_INDEX_SIZE_BYTES, INDEX_INFO_WIDTH_BASE,
};
// Test-only oracle helper for the promoted-index reader round-trip (Issue #993):
// reachable in-crate without widening the published API. Gated on `test` so the
// non-test lib build does not flag it as dead code under `-D warnings`.
#[cfg(all(test, feature = "write-support"))]
pub(crate) use index_writer::serialize_promoted_index_for_test;
#[cfg(feature = "write-support")]
pub use stats_writer::{EncodingStatsBaseline, StatisticsMetadata, StatisticsWriter};
#[cfg(feature = "write-support")]
pub use summary_writer::SummaryWriter;
#[cfg(feature = "write-support")]
pub use toc_writer::{ComponentEntry, TocWriter};

use crate::error::{Error, Result};
use crate::schema::TableSchema;
#[cfg(feature = "write-support")]
use crate::schema::UdtRegistry;
use crate::storage::write_engine::mutation::{DecoratedKey, Mutation};
use std::path::PathBuf;

/// On-disk index format emitted by [`SSTableWriter`].
///
/// Issue #766 (epic #762, writer fidelity D4). The default is [`Big`], which
/// produces the legacy `Index.db`/`Summary.db` partition index and is byte-for-byte
/// unchanged from before this option existed. [`Bti`] additionally writes a BTI
/// `Partitions.db` trie (phase 1) so partition lookups can resolve `Data.db`
/// offsets via the trie reader.
///
/// [`Big`]: SSTableFormat::Big
/// [`Bti`]: SSTableFormat::Bti
#[cfg(feature = "write-support")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SSTableFormat {
    /// Legacy BIG format: `Index.db` + `Summary.db`. **Default.**
    #[default]
    Big,
    /// Cassandra-canonical BTI format (`da-<gen>-bti-*`).
    ///
    /// Issue #908 (epic #872). Emits a true BTI component set:
    /// - `Data.db` — the partition/row serialization is **identical** to BIG in
    ///   Cassandra 5 (the BTI format shares `BigTableWriter`'s row encoding; only
    ///   the descriptor/version and index components differ — see
    ///   `docs/sstables-definitive-guide/chapters/17-bti-formats.md`, which lists
    ///   `Data.db` as a *common component retained*). The bytes are therefore the
    ///   same as BIG; only the filename descriptor changes.
    /// - `Partitions.db` — partition trie (replaces `Index.db`/`Summary.db`).
    /// - `Rows.db` — within-partition row-index trie (issue #910). WIDE
    ///   partitions (`>= 2` × 64 KiB column-index blocks) get a per-partition
    ///   row index and a positive `RowsOffset` in their partition-trie leaf;
    ///   NARROW partitions keep a direct (negative) `Data.db` offset. `Rows.db`
    ///   is always emitted for a BTI SSTable — possibly 0 bytes when no partition
    ///   is wide, matching the real `da` fixtures.
    /// - `Statistics.db`, `Filter.db`, `Digest.crc32`, `TOC.txt`.
    ///
    /// **No `Index.db` and no `Summary.db`** — those are BIG-only components; BTI
    /// resolves partitions through the trie. All components use the `da` version
    /// letter and `bti` format segment.
    ///
    /// An **empty** BTI SSTable (zero partitions) is refused by `finish()`: a
    /// `da` SSTable requires a readable `Partitions.db` (8-byte root footer),
    /// which has no valid zero-partition form.
    Bti,
}

/// Information about a written SSTable
///
/// Returned by `SSTableWriter::finish()` after successfully writing all components.
#[cfg(feature = "write-support")]
#[derive(Debug, Clone)]
pub struct SSTableInfo {
    /// Path to the Data.db file
    pub data_path: PathBuf,
    /// Path to the Index.db file.
    ///
    /// `Some` for the BIG format; `None` for [`SSTableFormat::Bti`], which has
    /// no `Index.db` (partition lookups use the `Partitions.db` trie). Issue #908.
    pub index_path: Option<PathBuf>,
    /// Path to the Filter.db file. `None` when the table disables its bloom
    /// filter (`bloom_filter_fp_chance = 1.0`, Cassandra's AlwaysPresentFilter),
    /// in which case NO Filter.db component is emitted (Issue #852). Downstream
    /// consumers (e.g. compaction publish/byte-accounting) must skip the filter
    /// when this is `None`.
    pub filter_path: Option<PathBuf>,
    /// Path to the Summary.db file.
    ///
    /// `Some` for the BIG format; `None` for [`SSTableFormat::Bti`], which has
    /// no `Summary.db`. Issue #908.
    pub summary_path: Option<PathBuf>,
    /// Path to the Statistics.db file
    pub stats_path: PathBuf,
    /// Path to the CompressionInfo.db file (None when data is uncompressed)
    pub compression_info_path: Option<PathBuf>,
    /// Path to the BTI `Partitions.db` trie (Some only for [`SSTableFormat::Bti`];
    /// None for the default BIG format). Issue #766.
    pub partitions_path: Option<PathBuf>,
    /// Path to the BTI `Rows.db` within-partition row-index trie (Some only for
    /// [`SSTableFormat::Bti`]; None for BIG). Always present for a non-empty BTI
    /// SSTable, even when 0 bytes (no wide partitions). Issue #910.
    pub rows_path: Option<PathBuf>,
    /// Path to the TOC.txt file
    pub toc_path: PathBuf,
    /// Path to the Digest.crc32 file
    pub digest_path: PathBuf,
    /// Path to the `CRC.db` per-chunk checksum file.
    ///
    /// `Some` for uncompressed BIG (`nb`) SSTables, which Cassandra 5.0 always
    /// emits alongside `Digest.crc32` (issue #1197). `None` for BTI (`da`)
    /// tables and for the compressed path (compressed tables carry per-chunk
    /// CRCs inline and describe them in `CompressionInfo.db`, so they have no
    /// `CRC.db`).
    pub crc_path: Option<PathBuf>,
    /// Number of partitions written
    pub partition_count: usize,
    /// Total size of Data.db file in bytes
    pub data_size: u64,
}

/// SSTable writer coordinator
///
/// Orchestrates the generation of all SSTable components in the correct order.
/// Produces valid Cassandra 5.0 BIG format SSTables.
///
/// # Write Order
///
/// Components are written in the following critical order:
/// 1. Statistics.db - Provides delta encoding baseline (FIRST)
/// 2. Data.db - Main partition/row data
/// 3. Index.db - Partition index (uses Data.db offsets)
/// 4. Filter.db - Bloom filter
/// 5. Summary.db - Sampled index entries
/// 6. CompressionInfo.db - Compression metadata (only when compressed)
/// 7. Digest.crc32 - Data.db checksum
/// 8. TOC.txt - Table of contents (LAST, publication barrier)
///
/// # File Naming
///
/// All components follow the pattern: `nb-{generation}-big-{Component}.db`
/// Example: `nb-1-big-Data.db`, `nb-1-big-Index.db`
///
/// # Partition Ordering
///
/// Partitions MUST be written in Murmur3 token order (caller responsibility).
/// The writer validates token ordering on each `write_partition()` call.
///
/// # Example
///
/// ```rust,ignore
/// use cqlite_core::storage::sstable::writer::SSTableWriter;
/// use cqlite_core::storage::write_engine::mutation::{Mutation, DecoratedKey};
/// use cqlite_core::schema::TableSchema;
///
/// // Create schema
/// let schema = TableSchema::from_json("...")?;
///
/// // Create writer
/// let mut writer = SSTableWriter::new(
///     PathBuf::from("data/ks/table"),
///     1,  // generation
///     &schema
/// )?;
///
/// // Write partitions (MUST be in token order)
/// let key = DecoratedKey::new(token, key_bytes);
/// let mutations = vec![/* ... */];
/// writer.write_partition(key, mutations)?;
///
/// // Finish writing
/// let info = writer.finish().await?;
/// println!("Wrote SSTable with {} partitions", info.partition_count);
/// ```
#[cfg(feature = "write-support")]
#[derive(Debug)]
pub struct SSTableWriter {
    /// SSTable output directory: output_dir/keyspace/table/
    sstable_dir: PathBuf,
    /// SSTable generation number
    generation: u64,
    /// Table schema for column metadata
    schema: TableSchema,
    /// Statistics metadata (collected during writes)
    stats: StatisticsMetadata,
    /// Data.db writer
    data_writer: DataWriter,
    /// Index.db writer
    index_writer: IndexWriter,
    /// Filter.db writer
    filter_writer: Option<FilterWriter>,
    /// Summary.db writer
    summary_writer: SummaryWriter,
    /// Last token written (for ordering validation)
    last_token: Option<i64>,
    /// Number of partitions written
    partition_count: usize,
    /// Summary sampling counter (sample every N entries)
    summary_sample_counter: usize,
    /// Sampling interval for Summary.db (default: 128)
    summary_sample_interval: usize,
    /// Whether encoding baselines have been pre-seeded via `pre_seed_encoding_baselines`.
    ///
    /// When `true`, `write_partition` skips the incremental `data_writer.update_stats()`
    /// call so the pre-computed final baselines are not overwritten by an intermediate
    /// (and potentially higher) baseline from an earlier partition.
    ///
    /// Issue #729: two-pass flush baseline fix.
    baselines_locked: bool,
    /// Index format to emit (issue #766). Defaults to [`SSTableFormat::Big`].
    format: SSTableFormat,
    /// BTI partition trie accumulator. Populated only when `format` is
    /// [`SSTableFormat::Bti`]; `None` otherwise so the BIG path allocates nothing.
    partitions_trie: Option<partitions_writer::PartitionsTrieWriter>,
    /// BTI per-partition pending payloads (issue #910). Populated only for
    /// [`SSTableFormat::Bti`]. The partition-trie leaf payload (direct
    /// `Data.db` offset vs `Rows.db` `RowsOffset`) cannot be finalized until
    /// `Rows.db` is serialized in [`Self::finish`] (the `RowsOffset` is the
    /// `TrieIndexEntry` position), so we defer the decision: each entry records
    /// the partition's raw key, its `Data.db` offset, and — for WIDE partitions
    /// (>= 2 column-index blocks) — the row-index blocks. `None` for BIG so that
    /// path allocates nothing. See [`bti_state::PendingBtiPartition`].
    bti_pending: Option<Vec<bti_state::PendingBtiPartition>>,
    /// Whether this writer produces a COMPACTION output (issue #1222).
    ///
    /// `false` for the default FLUSH path. When `true`, [`Self::finish`] emits
    /// the uncompressed-BIG `CRC.db` with Cassandra's compaction-only trailing
    /// empty-final-chunk `CRC32 = 0` (see [`crc_writer::CrcTrailer`]); the flush
    /// path's `CRC.db` is byte-for-byte unchanged. Set via
    /// [`Self::mark_compaction_output`] by the two compaction producers
    /// (`compact_sstables` and the WriteEngine background compactor).
    is_compaction_output: bool,
}

#[cfg(feature = "write-support")]
impl SSTableWriter {
    /// Create a new SSTable writer
    ///
    /// # Arguments
    ///
    /// * `output_dir` - Directory where SSTable files will be written
    /// * `generation` - SSTable generation number (e.g., 1, 2, 3...)
    /// * `schema` - Table schema for column metadata
    ///
    /// # Returns
    ///
    /// A new SSTableWriter ready to accept partitions.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let writer = SSTableWriter::new(
    ///     PathBuf::from("data/test_ks/users"),
    ///     1,
    ///     &schema
    /// )?;
    /// ```
    pub fn new(output_dir: PathBuf, generation: u64, schema: &TableSchema) -> Result<Self> {
        Self::with_expected_partitions(output_dir, generation, schema, 128)
    }

    /// Create a new SSTable writer with an expected partition count hint
    ///
    /// The expected count is used to size the Bloom filter optimally.
    pub fn with_expected_partitions(
        output_dir: PathBuf,
        generation: u64,
        schema: &TableSchema,
        expected_partitions: usize,
    ) -> Result<Self> {
        Self::with_format(
            output_dir,
            generation,
            schema,
            expected_partitions,
            SSTableFormat::default(),
        )
    }

    /// Create a new SSTable writer selecting the on-disk index `format`
    /// (issue #766).
    ///
    /// [`SSTableFormat::Big`] (the default used by [`Self::new`] and
    /// [`Self::with_expected_partitions`]) is byte-for-byte unchanged.
    /// [`SSTableFormat::Bti`] additionally emits a `Partitions.db` trie at
    /// `finish()`.
    pub fn with_format(
        output_dir: PathBuf,
        generation: u64,
        schema: &TableSchema,
        expected_partitions: usize,
        format: SSTableFormat,
    ) -> Result<Self> {
        Self::with_format_and_registry(
            output_dir,
            generation,
            schema,
            expected_partitions,
            format,
            None,
        )
    }

    /// Create a new SSTable writer with an expected partition count hint and an
    /// optional [`UdtRegistry`] for resolving bare UDT column types (issue #929).
    ///
    /// When `registry` is `Some`, any column whose `data_type` is a TOP-LEVEL
    /// bare CQL UDT name (e.g. `person`) that resolves in the registry is
    /// rewritten to its full `UserType(...)` marshal string so the existing
    /// complex-cell decomposition path writes per-field cells. With `None`, or
    /// for an unregistered name, behavior is unchanged (single simple cell).
    pub fn with_expected_partitions_and_registry(
        output_dir: PathBuf,
        generation: u64,
        schema: &TableSchema,
        expected_partitions: usize,
        registry: Option<&UdtRegistry>,
    ) -> Result<Self> {
        Self::with_format_and_registry(
            output_dir,
            generation,
            schema,
            expected_partitions,
            SSTableFormat::default(),
            registry,
        )
    }

    /// Configure compression for the SSTable this writer emits.
    ///
    /// FAIL-CLOSED GUARD (issue #1406, posture b — "guard now, wire compression
    /// later"). CQLite's production write surface emits **uncompressed** SSTables
    /// only: there is no wired path from flush or compaction to the
    /// `CompressedDataWriter` / `CompressionInfoWriter` building blocks, and no
    /// Cassandra-side byte-parity coverage exists for a CQLite-emitted
    /// CompressionInfo.db. Rather than silently drop a compression request (and
    /// emit an uncompressed SSTable that falsely claims otherwise) or emit an
    /// unvalidated CompressionInfo.db, this constructor errors for every real
    /// compression algorithm via
    /// [`CompressionInfoWriter::guard_unsupported_production_write`].
    /// [`CompressionAlgorithm::None`] is accepted and maps to the normal
    /// uncompressed writer. Wiring real compression (posture a) is tracked in
    /// issue #1406.
    pub fn with_compression(
        output_dir: PathBuf,
        generation: u64,
        schema: &TableSchema,
        algorithm: CompressionAlgorithm,
    ) -> Result<Self> {
        CompressionInfoWriter::guard_unsupported_production_write(algorithm)?;
        Self::with_expected_partitions(output_dir, generation, schema, 128)
    }

    /// Create a new SSTable writer selecting the on-disk index `format` and an
    /// optional [`UdtRegistry`] for bare-UDT resolution (issue #766 + #929).
    pub fn with_format_and_registry(
        output_dir: PathBuf,
        generation: u64,
        schema: &TableSchema,
        expected_partitions: usize,
        format: SSTableFormat,
        registry: Option<&UdtRegistry>,
    ) -> Result<Self> {
        // Issue #929: resolve TOP-LEVEL bare UDT column names to their marshal
        // form on the schema copy the writer holds, so the existing complex-cell
        // path treats them as multi-cell UDTs. No registry => no rewrite.
        // Refuse counter tables and vector keys before anything is written (#4765, #4764).
        data_writer::refuse_unwritable_schema(schema)?;

        let mut schema = schema.clone();
        if let Some(registry) = registry {
            crate::storage::sstable::writer::data_writer::normalize_schema_udts(
                &mut schema,
                registry,
            );
        }
        let schema = &schema;

        // Initialize statistics metadata with sentinel values
        let mut stats = StatisticsMetadata::new();
        // Pre-set min values to reasonable defaults (will be updated during writes)
        stats.min_timestamp = i64::MAX;
        stats.min_ttl = i32::MAX;
        stats.min_local_deletion_time = i32::MAX;

        // Compute the SSTable output directory: output_dir/keyspace/table/
        // This ensures the reader's extract_table_name() can map files to table names.
        let sstable_dir = output_dir.join(&schema.keyspace).join(&schema.table);

        // Create Data.db writer in streaming mode (Issue #492): each partition is
        // flushed to the Data.db file as it is written, bounding peak memory to a
        // single partition instead of buffering the whole component. The file is
        // opened lazily on the first partition (creating sstable_dir as needed).
        let data_path = Self::component_path_for(&sstable_dir, generation, format, "Data.db");
        // Issue #1741: `da` (BTI) SSTables must serialize the partition-level
        // `DeletionTime` in the oa layout so the reader's `hasUIntDeletionTime`
        // branch reads the LIVE sentinel correctly (a legacy `nb` layout in a `da`
        // file is misread as a partition tombstone). `nb` (BIG) keeps the legacy
        // layout, byte-identical to before.
        let data_writer = DataWriter::with_sink(stats.clone(), data_path)
            .with_oa_partition_deletion(matches!(format, SSTableFormat::Bti));

        // Index.db writer.
        //
        // BIG (Issue #753): streaming mode flushes each entry straight to
        // `Index.db` as it arrives, keeping only the current entry's bytes in
        // memory (O(1) in partition count).
        //
        // BTI (Issue #908): the BTI format has no `Index.db` — partition lookups
        // go through the `Partitions.db` trie instead. We use a *counting-only*
        // `IndexWriter` (no sink, so no file is created) purely to compute the
        // per-partition index offsets and promoted-block bookkeeping reused by
        // the write path. Counting mode serializes each entry into a scratch buffer
        // only to measure it, then clears the scratch, so peak memory stays
        // O(one entry). (The prior in-memory mode retained every serialized entry
        // forever — a full, never-emitted in-memory `Index.db` that defeated the
        // streaming memory budget on large BTI writes.) Nothing is persisted and no
        // `Index.db` is emitted.
        let index_writer = match format {
            SSTableFormat::Big => {
                let index_path =
                    Self::component_path_for(&sstable_dir, generation, format, "Index.db");
                IndexWriter::with_sink(index_path)
            }
            SSTableFormat::Bti => IndexWriter::counting(),
        };

        // Create Filter.db writer. The false-positive chance comes from the
        // table's `bloom_filter_fp_chance` (Issue #852): thread the schema's
        // actual value through instead of hardcoding 0.01. A value of exactly
        // 1.0 disables the filter (Cassandra's AlwaysPresentFilter) and the
        // FilterWriter then emits no Filter.db component; the default when the
        // schema does not specify one remains Cassandra's 0.01.
        let filter_path = Self::component_path_for(&sstable_dir, generation, format, "Filter.db");
        let fp_chance = Self::bloom_filter_fp_chance(schema);
        let filter_writer = Some(FilterWriter::new(
            filter_path,
            expected_partitions.max(1),
            fp_chance,
        )?);

        // Create Summary.db writer (sample every 128 entries per Cassandra default)
        let summary_sample_interval = 128;
        let summary_writer = SummaryWriter::new(summary_sample_interval as u32);

        // BTI phase 1 (issue #766): only allocate the partition-trie accumulator
        // when the BTI format is selected, so the default BIG path is unchanged.
        let partitions_trie = match format {
            SSTableFormat::Big => None,
            SSTableFormat::Bti => Some(partitions_writer::PartitionsTrieWriter::new()),
        };
        // BTI (issue #910): defer partition-trie payloads until Rows.db is built.
        let bti_pending = match format {
            SSTableFormat::Big => None,
            SSTableFormat::Bti => Some(Vec::new()),
        };

        Ok(Self {
            sstable_dir,
            generation,
            schema: schema.clone(),
            stats,
            data_writer,
            index_writer,
            filter_writer,
            summary_writer,
            last_token: None,
            partition_count: 0,
            summary_sample_counter: 0,
            summary_sample_interval,
            baselines_locked: false,
            format,
            partitions_trie,
            bti_pending,
            is_compaction_output: false,
        })
    }

    /// The on-disk index format this writer emits (issue #766).
    pub fn format(&self) -> SSTableFormat {
        self.format
    }

    /// Mark this writer as producing a COMPACTION output (issue #1222).
    ///
    /// Cassandra's compaction write path appends one trailing empty-final-chunk
    /// `CRC32 = 0` to the uncompressed-BIG `CRC.db` (its close-time zero-length
    /// buffer flush); the flush path does not. Compaction producers
    /// (`compact_sstables`, the WriteEngine background compactor) call this so
    /// [`Self::finish`] emits the byte-faithful compacted `CRC.db`. Leaving it
    /// unset (the default) keeps the flush `CRC.db` byte-for-byte unchanged.
    pub fn mark_compaction_output(&mut self) -> &mut Self {
        self.is_compaction_output = true;
        self
    }

    /// Write a partition (partition key + all mutations)
    ///
    /// # Arguments
    ///
    /// * `key` - DecoratedKey (token + raw partition key bytes)
    /// * `mutations` - All mutations for this partition (must be in clustering order)
    ///
    /// # Returns
    ///
    /// Ok(()) on success, or an error if:
    /// - Partitions are not in token order
    /// - Schema validation fails
    /// - I/O error occurs
    ///
    /// # Ordering Requirement
    ///
    /// Partitions MUST be written in ascending token order. This method validates
    /// ordering and returns an error if violated.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let key = DecoratedKey::new(12345, vec![0x00, 0x01, 0x02]);
    /// let mutations = vec![
    ///     Mutation::new(/* ... */)
    /// ];
    /// writer.write_partition(key, mutations)?;
    /// ```
    #[tracing::instrument(
        name = "writer.write_partition",
        level = "debug",
        skip(self, key, mutations)
    )]
    pub fn write_partition(&mut self, key: DecoratedKey, mutations: Vec<Mutation>) -> Result<()> {
        // Validate token ordering
        if let Some(last_token) = self.last_token {
            if key.token <= last_token {
                return Err(Error::InvalidInput(format!(
                    "Partitions must be written in token order: got token {} after {}",
                    key.token, last_token
                )));
            }
        }
        self.last_token = Some(key.token);

        // Record the SSTable key range (lowest = first seen, highest = last) for
        // the `da`-format StatsMetadata `hasKeyRange` fields. Partitions arrive in
        // ascending token order (validated above), so first/last fall out for
        // free. Harmless for BIG (the legacy STATS body ignores these fields).
        self.stats.update_key_range(&key.key);

        // Sort mutations by clustering key (Cassandra requires sorted rows within partitions)
        let mut mutations = mutations;
        mutations.sort_by(|a, b| match (&a.clustering_key, &b.clustering_key) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(ck_a), Some(ck_b)) => ck_a
                .compare(ck_b, &self.schema)
                .unwrap_or_else(|_| ck_a.cmp(ck_b)),
        });

        // Extract partition tombstone and range tombstones from mutations
        // FIRST (moved ahead of the statistics fold below — issue #4246):
        // the fold needs the complete shadow-floor inputs to decide whether a
        // row survives before folding its contribution. The tombstone can
        // arrive on ANY mutation of the partition (a DELETE typically follows
        // earlier INSERTs), so scan all of them and keep the newest deletion
        // (Issue #716: taking only the first mutation dropped the tombstone
        // and left the partition header LIVE).
        let partition_tombstone = mutations
            .iter()
            .filter_map(|m| m.partition_tombstone.as_ref())
            .max_by_key(|pt| (pt.deletion_time, pt.local_deletion_time as u32));

        // Collect all range tombstones from mutations
        let range_tombstones: Vec<_> = mutations
            .iter()
            .flat_map(|m| m.range_tombstones.iter())
            .cloned()
            .collect();

        // Fold the tombstone MARKERS themselves unconditionally (issue
        // #4246): a partition/range tombstone is never itself row-shadowed —
        // it IS the deletion — so its timestamp/local-deletion-time always
        // contribute to persisted stats regardless of what it shadows.
        // Folded directly from the authoritative extracted values above
        // rather than re-scanning each carrier mutation (whose own
        // `partition_tombstone`/`range_tombstones` fields duplicate these),
        // so a carrier mutation being excluded from the row-shadow gate
        // below (its `operations` are always empty, so it never survives
        // `row_group_survives`) loses nothing.
        if let Some(pt) = partition_tombstone {
            self.stats.update_timestamp(pt.deletion_time);
            self.stats
                .update_local_deletion_time(pt.local_deletion_time);
            self.stats.mark_partition_level_deletion();
        }
        for rt in &range_tombstones {
            self.stats.update_timestamp(rt.deletion_time);
            self.stats
                .update_local_deletion_time(rt.local_deletion_time);
        }

        // Update statistics from mutations. Issue #1668 stage 5c-iv part 2:
        // extracted into `stats_fold` (see that module's own doc comment for
        // which functions compose the fold today, issue #4246 roborev
        // round-4 finding) so the incremental streaming path folds the exact
        // same logic per mutation and the paths can never drift.
        //
        // Issue #851: row_count (totalRows) and column_count
        // (totalColumnsSet) are NOT re-derived per-mutation here. The two
        // previous attempts re-grouped rows in this loop and kept diverging
        // from `DataWriter::merge_row_group`, which is what actually emits
        // rows/cells to Data.db (e.g. it drops partition/clustering-key
        // columns from cells, and merges static ops from ALL mutations into
        // a single static prelude that is a SEPARATE row from the clustering
        // row). Instead, the emitter returns `PartitionEmitCounts` and we add
        // them below (see the `write_partition_with_index_blocks` call) so
        // the stats can never drift from what was physically written.
        //
        // Issue #4246: the OLD blind loop folded EVERY mutation's
        // timestamp/TTL/LDT unconditionally, including a row's whose whole
        // clustering-key group is later shadow-dropped by a covering
        // partition/range tombstone and never reaches Data.db — so a
        // physically-dropped row (e.g. an old write shadowed by a newer
        // range deletion) still lowered `min_timestamp`, diverging from
        // Cassandra's `MetadataCollector` (which only observes emitted
        // rows/markers, `SortedTableWriter.java`/`MetadataCollector.java`).
        // Fixed by gating each clustering-row GROUP's fold on
        // `stats_fold::row_group_survival` — the SAME `merge_row_group`
        // shadow decision `write_partition_with_index_blocks` makes for the
        // real emission below — while partition/range tombstone MARKERS
        // (folded unconditionally above, inline from the authoritative
        // extracted `partition_tombstone`/`range_tombstones` values — issue
        // #4246 roborev finding: NOT via `fold_marker_stats`/
        // `fold_mutation_stats`, which would re-scan each carrier mutation
        // and double-count into the tombstone-drop-time histogram for a
        // mutation carrying both row content and a tombstone) and
        // wholly-static mutations (out of this fix's verified scope, see
        // `row_group_survives`'s doc comment) keep the prior unconditional
        // fold, minus markers.
        //
        // A GROUP surviving is not sufficient (issue #4246 roborev finding):
        // a newer row deletion INSIDE the same group can still shadow an
        // OLDER mutation in it (e.g. an INSERT then a DELETE for the same
        // clustering key in one flush batch) even though the group as a
        // whole still produces a row. `row_group_survival` additionally
        // returns the group's resolved `deletion_ts` so each mutation is
        // checked individually against it, mirroring `merge_row_group`'s own
        // `mutation_shadowed` test.
        let partition_floor = partition_tombstone.map(|pt| pt.deletion_time);
        let schema_has_static = self.schema.columns.iter().any(|c| c.is_static);
        //
        // THE SHARED GROUPING (issue #4246 roborev round-8 finding 2).
        // The clustering-row selection, adjacency grouping and shadow-floor
        // resolution below are the SHARED ones the EMITTER
        // (`DataWriter::merge_clustering_rows`) uses — issue #4246 roborev
        // round-8 finding 2, `data_writer/row_groups.rs`. That sharing is
        // the structural form of this fix's property: the fold cannot make
        // a different grouping/shadow decision than the emitter, because it
        // is not a copy of that decision.
        let row_mutations = data_writer::clustering_row_mutations(&mutations, &self.schema);
        let schema = &self.schema;
        let stats = &mut self.stats;
        data_writer::for_each_clustering_row_group(
            &row_mutations,
            schema,
            partition_floor,
            &range_tombstones,
            |group, shadow_floor| {
                let (survives, deletion_ts, row_deletion) =
                    stats_fold::row_group_survival(group, schema, schema_has_static, shadow_floor);
                // The group's own row-deletion marker (winning `DeleteRow` /
                // #932 `row_tombstone`) is folded exactly ONCE here, at the
                // group level — never per-mutation (issue #4246 roborev
                // round-2 finding: see `fold_row_deletion_marker`'s doc).
                stats_fold::fold_row_deletion_marker(stats, row_deletion);
                for mutation in group {
                    let carries_static = schema_has_static
                        && mutation
                            .operations
                            .iter()
                            .any(|op| data_writer::is_static_operation(op, schema));
                    if carries_static {
                        // Static-cell shadowing uses a SEPARATE,
                        // partition-floor-only mechanism unrelated to this
                        // row-level `deletion_ts` (out of this fix's
                        // verified scope, see `row_group_survives`'s doc
                        // comment) — pass `None` so per-op shadow gating
                        // never applies to it, exactly the prior
                        // unconditional-fold behavior.
                        stats_fold::fold_row_content_stats(stats, mutation, None);
                    } else if survives {
                        // `fold_row_content_stats` itself gates per-mutation
                        // (simple content) and per-op
                        // (independent-timestamp `ComplexDeletion`/
                        // `WriteComplexElement`) against `deletion_ts` — see
                        // its doc comment (issue #4246 roborev finding). It
                        // no longer folds a row's own deletion marker
                        // (handled once above).
                        stats_fold::fold_row_content_stats(stats, mutation, deletion_ts);
                    }
                }
            },
        );
        for mutation in &mutations {
            if data_writer::is_static_row_mutation(mutation, &self.schema) {
                // The STATIC-CARRIER fold, matching both compaction paths.
                // It folds the carrier's row CONTENT only: a static
                // carrier's own row deletion (`CellOperation::DeleteRow` or
                // the #932 `row_tombstone` field) is excluded HERE, and
                // deliberately so — no production path emits a static-row
                // deletion to Data.db, so counting one here would be a
                // PHANTOM marker of exactly the class issue #4246 exists to
                // eliminate. The SECOND path to the same persisted fields —
                // the #729 two-pass pre-seed baseline — excludes it
                // separately, in `fold_one_mutation_baseline` below; both
                // exclusions are required, and #4320 tracks collapsing the
                // two re-derivations into one. Full adjudication, Cassandra
                // authority and emitter trace:
                // `stats_fold::fold_static_carrier_stats`'s doc comment
                // (issue #4246 roborev rounds 8 and 10).
                stats_fold::fold_static_carrier_stats(&mut self.stats, mutation);
            }
        }

        // Update DataWriter's stats before writing, unless baselines were
        // pre-seeded for the whole SSTable (issue #729 two-pass flush).
        // When baselines are locked, the DataWriter already holds the final
        // minimum values computed over ALL partitions; overwriting them with
        // the incrementally-growing stats of this partition would raise the
        // baseline and corrupt delta encoding for earlier partitions.
        if !self.baselines_locked {
            self.data_writer.update_stats_from_metadata(&self.stats);
        }

        // Write partition to Data.db, collecting promoted index blocks for wide partitions.
        // Wide partitions (≥ 64 KiB of row data) get a non-zero promoted index so Cassandra
        // can seek directly to a clustering-key range without reading the full partition.
        let (data_offset, promoted_blocks, emit_counts) =
            self.data_writer.write_partition_with_index_blocks(
                &key,
                &mutations,
                &self.schema,
                partition_tombstone,
                &range_tombstones,
            )?;

        // Issue #851: Statistics' totalRows / totalColumnsSet are fed directly
        // from what `DataWriter` physically emitted (the single source of truth),
        // so they cannot drift from Data.db. The empty static-row prelude and
        // range tombstone markers are already excluded by the emitter, matching
        // Cassandra `Row.isEmpty()` / `Row.columnCount()`.
        self.stats.row_count += emit_counts.rows;
        self.stats.column_count += emit_counts.columns;

        // Issue #1327: record this partition's serialized Data.db size and cell
        // count into the estimatedPartitionSize / estimatedCellPerPartitionCount
        // EstimatedHistograms (one observation per partition). `data_offset` is
        // this partition's start offset in Data.db and `data_writer.position()`
        // is the running Data.db length after the write, so their difference is
        // the exact serialized partition byte length — the value Cassandra's
        // MetadataCollector records. Σ estimatedPartitionSize bucket counts then
        // equals the SSTable partition count for the authoritative read-side
        // decode (`read_table_counts`, issue #944).
        let partition_serialized_size = self.data_writer.position().saturating_sub(data_offset);
        self.stats
            .record_partition(partition_serialized_size, emit_counts.columns);

        // Add partition to Index.db and get entry info.
        // Pass promoted blocks (writer gates on >= 2 blocks before emitting payload).
        // IMPORTANT: Capture index_offset AFTER the entry is written to Index.db.
        let entry_info =
            self.index_writer
                .add_partition_with_promoted(&key, data_offset, &promoted_blocks)?;

        // Add partition key to Filter.db
        if let Some(ref mut filter) = self.filter_writer {
            filter.add_key(&key);
        }

        // BTI (issue #766 / #910): defer this partition's Partitions.db trie
        // payload (a no-op for BIG). The wide/narrow gate, OSS50-separator
        // construction, and the deferred-finalization rationale live in
        // [`Self::queue_bti_partition`] (see `bti_state`).
        self.queue_bti_partition(&key, data_offset, &promoted_blocks, partition_tombstone);

        // Track every partition for Summary.db bounds, not only sampled entries.
        // Cassandra range queries must cover the full SSTable span (Issue #666).
        self.summary_writer.note_partition(&key);

        // Sample Summary.db every Nth entry; use entry_info's actual index_offset.
        if self
            .summary_sample_counter
            .is_multiple_of(self.summary_sample_interval)
        {
            self.summary_writer
                .add_entry(&key, entry_info.index_offset)?;
        }

        self.summary_sample_counter += 1;
        self.partition_count += 1;
        self.stats.increment_partition_count();

        // Partitions-written counter (issue #1036). One per successful partition.
        crate::observability::add_counter(crate::observability::catalog::WRITE_PARTITIONS, 1, &[]);

        Ok(())
    }

    /// Total number of Data.db bytes produced so far (issue #1238).
    ///
    /// Returns the running Data.db size: bytes already flushed to the streaming
    /// sink plus the current per-partition scratch. After the last
    /// `write_partition` call this equals the `data_size` that
    /// [`SSTableWriter::finish`] will report (and the on-disk Data.db length),
    /// because the streaming `DataWriter` flushes each partition as it is written
    /// and `finish` only flushes residual scratch (normally empty). Callers that
    /// drive `write_partition` directly — e.g. `KWayMerger::merge` — use this to
    /// fill in the authoritative output byte count without re-stat-ing the file.
    pub fn data_bytes_written(&self) -> u64 {
        self.data_writer.position()
    }

    /// Pre-seed the encoding baselines with pre-computed final values.
    ///
    /// Call this BEFORE any `write_partition` call with the minimum values
    /// computed over ALL partitions that will be written. This ensures that
    /// delta encoding in Data.db uses the same baselines that will be written
    /// to Statistics.db, preventing silently corrupted values on read.
    ///
    /// Two-pass flush (issue #729): caller iterates all partitions once to
    /// find final mins, then calls this, then iterates again calling
    /// `write_partition`.
    pub fn pre_seed_encoding_baselines(
        &mut self,
        min_timestamp: i64,
        min_local_deletion_time: i32,
        min_ttl: i32,
    ) {
        self.stats.min_timestamp = min_timestamp;
        self.stats.min_local_deletion_time = min_local_deletion_time;
        self.stats.min_ttl = min_ttl;
        // Push final baselines to DataWriter immediately so the very first
        // write_partition call uses them.
        self.data_writer.update_stats_from_metadata(&self.stats);
        // Lock baselines: write_partition will not call update_stats again.
        self.baselines_locked = true;
    }

    /// Preserve the persisted repair state (`repairedAt`, `pendingRepair`,
    /// `isTransient`) into this writer's output `Statistics.db` (issue #1021).
    ///
    /// Called by the compaction merge path with the single shared repair state of
    /// the (compatible) inputs so the merged SSTable carries the inputs' repair
    /// metadata forward. A fresh memtable flush never calls this, so the output
    /// stays unrepaired (`repaired_at = 0`, no pending repair, non-transient).
    pub fn set_repair_state(
        &mut self,
        repaired_at: i64,
        pending_repair: Option<[u8; 16]>,
        is_transient: bool,
    ) {
        self.stats
            .set_repair_state(repaired_at, pending_repair, is_transient);
    }

    /// Compute the encoding baseline stats (min values only) from a slice of mutations.
    ///
    /// Used for the pre-pass before `write_partition` is called (issue #729
    /// two-pass flush).  Returns `(min_timestamp, min_local_deletion_time, min_ttl)`.
    /// Sentinel value `i64::MAX` / `i32::MAX` is returned for each field when no
    /// relevant data is found in the slice (caller should handle via `.min()`
    /// accumulation and then pass the final result to `pre_seed_encoding_baselines`).
    ///
    /// `mutations_slice` is one memtable PARTITION's mutations (the caller,
    /// `WriteEngine::flush_internal_async`, calls this once per partition and
    /// `.min()`s the results across all partitions before locking the
    /// baseline). `schema` decides clustering-row grouping and static-column
    /// classification for the issue #4246 shadow gate below.
    ///
    /// Issue #4246: this is the baseline `WriteEngine::flush_internal_async`
    /// LOCKS via `pre_seed_encoding_baselines` BEFORE any partition is
    /// written — `write_partition`'s own per-mutation fold runs strictly
    /// AFTER that lock and can only ever LOWER `min_timestamp` further
    /// (`update_timestamp`'s fold is a plain `.min()`), never raise a
    /// too-low pre-seeded value back up. So gating `write_partition`'s own
    /// fold (done separately, see its call site) is necessary but NOT
    /// sufficient in any production flush — THIS function is where the fix
    /// must actually take effect: a mutation whose clustering-row group is
    /// fully shadow-dropped by a covering partition/range tombstone (and so
    /// never reaches Data.db) must not lower the baseline Cassandra's own
    /// `MetadataCollector` would compute from the SAME emitted rows.
    pub fn compute_mutations_baseline_stats(
        mutations_slice: &[Mutation],
        schema: &TableSchema,
    ) -> (i64, i32, i32) {
        let mut min_timestamp = i64::MAX;
        let mut min_ldt = i32::MAX;
        let mut min_ttl = i32::MAX;

        // Tombstone MARKERS are never themselves row-shadowed — they ARE the
        // deletion — so they always contribute, folded unconditionally here
        // exactly as before this fix.
        //
        // DELIBERATELY folds EVERY mutation's OWN `partition_tombstone`, not
        // just the WINNING one `write_partition`'s marker fold keeps
        // (`.max_by_key(|pt| pt.deletion_time)`, the only one actually
        // EMITTED into Data.db's partition header — issue #4246 roborev
        // round-4 Medium finding, verified empirically: two `DELETE`s for
        // one partition in a single flush batch, PT@5 superseded by PT@10,
        // persists `min_timestamp = 5`, even though only the `@10` marker is
        // written). This is the SAME architectural pattern #4286 already
        // documents for row content (two separate `DELETE` CQL statements
        // are two separate `PartitionUpdate`s, each contributing
        // UNCONDITIONALLY to real Cassandra's `EncodingStats.Collector`,
        // `SkipListMemtable.put`) — not a defect this function should close:
        // `write_partition`'s OWN winning-only marker fold can only ever
        // LOWER this pre-seeded value further, never raise it, so folding
        // EVERY partition tombstone here (the group-wide MINIMUM across all
        // candidates) is the ENCODING-baseline-correct behavior, and
        // `write_partition`'s own fold is consequently a no-op whenever this
        // pre-seed already dominates. See #4286 for the full accounting.
        for mutation in mutations_slice {
            if let Some(pt) = &mutation.partition_tombstone {
                min_timestamp = min_timestamp.min(pt.deletion_time);
                min_ldt = min_ldt.min(pt.local_deletion_time);
            }
            for rt in &mutation.range_tombstones {
                min_timestamp = min_timestamp.min(rt.deletion_time);
                min_ldt = min_ldt.min(rt.local_deletion_time);
            }
        }

        let partition_floor = mutations_slice
            .iter()
            .filter_map(|m| m.partition_tombstone.as_ref())
            .map(|pt| pt.deletion_time)
            .max();
        let range_tombstones: Vec<_> = mutations_slice
            .iter()
            .flat_map(|m| m.range_tombstones.iter())
            .cloned()
            .collect();
        let schema_has_static = schema.columns.iter().any(|c| c.is_static);

        // Group the row-bearing mutations by clustering key (mirrors
        // `merge_clustering_rows`'s own adjacency grouping) and fold ONLY the
        // groups that actually survive shadow filtering — the same
        // `DataWriter::merge_row_group` decision `write_partition`'s emitter
        // makes. Sorted locally (this slice is memtable-internal storage,
        // not guaranteed pre-sorted, unlike `write_partition`'s own
        // caller-sorted `mutations`).
        let mut row_mutations = data_writer::clustering_row_mutations(mutations_slice, schema);
        row_mutations.sort_by(|a, b| match (&a.clustering_key, &b.clustering_key) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(ck_a), Some(ck_b)) => ck_a
                .compare(ck_b, schema)
                .unwrap_or_else(|_| ck_a.cmp(ck_b)),
        });

        data_writer::for_each_clustering_row_group(
            &row_mutations,
            schema,
            partition_floor,
            &range_tombstones,
            |group, shadow_floor| {
                let survives =
                    stats_fold::row_group_survives(group, schema, schema_has_static, shadow_floor);
                // GROUP-level gating only (issue #4246): deliberately NOT the
                // per-mutation `deletion_ts` refinement `write_partition` (the
                // PERSISTED-stats fold, below) uses. This function computes the
                // ENCODING baseline (`pre_seed_encoding_baselines`'s input),
                // which is a SEPARATE Cassandra concept from the persisted STATS
                // component `write_partition`'s fold feeds: Cassandra's own
                // `EncodingStats` accumulates from EVERY memtable update applied
                // (`SkipListMemtable.put`'s `statsCollector.update(update.stats())`,
                // cassandra-5.0.8), UNCONDITIONALLY — it does not re-derive from
                // the post-reconciliation row the way `MetadataCollector`
                // (persisted STATS) does. Verified against `issue_717_row_
                // tombstone_columns_subset.rs::row_tombstone_emits_columns_subset`,
                // a Cassandra-rejection-motivated byte-level test asserting an
                // INSERT-then-DELETE for the SAME clustering key in ONE flush
                // batch encodes its tombstone delta against the INSERT's
                // timestamp, not the DELETE's — the per-mutation refinement
                // broke it. So an INSERT shadowed by a same-batch, same-key
                // DELETE (unlike a range/partition-tombstone shadow, which this
                // group-level gate already excludes correctly since the
                // SHADOWED clustering key's own group returns `None`) is a
                // KNOWN, DOCUMENTED residual of this fix: the ENCODING baseline
                // still includes it, matching Cassandra, but the PERSISTED STATS
                // component inherits that same (possibly lower) value here too,
                // since `pre_seed_encoding_baselines` seeds `self.stats` from
                // this function's return value directly — see
                // `issue_4246_writer_stats_shadow_regression.rs`'s
                // `insert_then_delete_same_batch_baseline_residual_is_documented`
                // for the exact boundary this leaves.
                for mutation in group {
                    let carries_static = schema_has_static
                        && mutation
                            .operations
                            .iter()
                            .any(|op| data_writer::is_static_operation(op, schema));
                    if survives || carries_static {
                        Self::fold_one_mutation_baseline(
                            mutation,
                            schema,
                            &mut min_timestamp,
                            &mut min_ldt,
                            &mut min_ttl,
                        );
                    }
                }
            },
        );

        // Wholly-static mutations (excluded from `row_mutations` above) are
        // out of the SHADOW-GATING part of this fix's verified scope (see
        // `stats_fold::row_group_survives`'s doc comment) — their row CONTENT
        // is folded unconditionally, matching prior behavior. Their own ROW
        // DELETION is not: `fold_one_mutation_baseline` re-derives that from
        // `is_static_row_mutation` internally (issue #4246 roborev round 10),
        // so this call site stays a plain per-mutation fold and the two
        // call sites cannot answer that question differently.
        for mutation in mutations_slice {
            if data_writer::is_static_row_mutation(mutation, schema) {
                Self::fold_one_mutation_baseline(
                    mutation,
                    schema,
                    &mut min_timestamp,
                    &mut min_ldt,
                    &mut min_ttl,
                );
            }
        }

        (min_timestamp, min_ldt, min_ttl)
    }

    /// One mutation's row-content contribution to the encoding baseline
    /// (issue #4246): everything `compute_mutations_baseline_stats` used to
    /// fold unconditionally EXCEPT the partition/range tombstone MARKER
    /// fields, which that function folds separately and unconditionally
    /// (they are never row-shadowed). Extracted so the caller can gate
    /// exactly this row-content fold on `stats_fold::row_group_survives`
    /// without duplicating the per-`CellOperation` classification logic.
    ///
    /// `schema` is used for ONE decision: whether `mutation` is a STATIC-ROW
    /// CARRIER, whose own row deletion this function must not fold — see the
    /// two `row_deletion_is_emitted` sites below and
    /// [`stats_fold::fold_static_carrier_stats`]'s doc comment for the
    /// adjudication and its Cassandra authority.
    fn fold_one_mutation_baseline(
        mutation: &Mutation,
        schema: &TableSchema,
        min_timestamp: &mut i64,
        min_ldt: &mut i32,
        min_ttl: &mut i32,
    ) {
        // Issue #4246 roborev round 10. A STATIC-ROW CARRIER's own row
        // deletion — in EITHER representation, `CellOperation::DeleteRow` or
        // the #932 decoupled `Mutation::row_tombstone` field — is never
        // written to Data.db: `is_static_operation` returns `false` for
        // `DeleteRow` (so `collect_static_operations`/`StaticOpsTracker::feed`
        // drop it before the merged set the emitter writes from), and
        // `write_static_row_with_prev_size` never consults `row_tombstone` at
        // all. Full adjudication + the pinned `cassandra-5.0.8`
        // `SortedTableWriter::addStaticRow`/`Rows.collectStats` authority:
        // `stats_fold::fold_static_carrier_stats`'s doc comment.
        //
        // Round 8 removed the equivalent phantom from the DIRECT fold path
        // (`fold_static_carrier_stats`, which feeds `self.stats` from
        // `write_partition`/`KWayMerger::merge`/`maintenance_step`). THIS is
        // the SECOND, independent path to the SAME persisted field:
        // `compute_mutations_baseline_stats` -> here ->
        // `pre_seed_encoding_baselines`, which assigns the returned `min_ldt`
        // VERBATIM into `self.stats.min_local_deletion_time`. Because
        // `write_partition`'s own fold runs strictly AFTER that assignment and
        // is a `.min()`, it can only LOWER the value further, never raise a
        // phantom-contaminated one back — so gating the direct path alone left
        // the phantom fully intact in the persisted `Statistics.db`. (It is
        // invisible to the tombstone-drop-time histogram, because pre-seeding
        // is a field assignment rather than an `update_local_deletion_time`
        // call — which is precisely how it survived rounds 8 and 9.)
        //
        // Both re-derivations of "was this actually emitted?" have to answer
        // identically, and nothing structurally forces them to; that coupling
        // is what issue #4320 proposes to remove by deriving stats from the
        // emitted artifact instead.
        //
        // WHY THE #4286 "ENCODING STATS ACCUMULATE UNCONDITIONALLY" DOCTRINE
        // (quoted at length in `compute_mutations_baseline_stats` above) DOES
        // NOT COVER THIS. That doctrine is about updates Cassandra's
        // `SkipListMemtable.put` folds into `EncodingStats` even though
        // RECONCILIATION later supersedes them — e.g. a partition tombstone
        // that loses to a newer one. Those markers ARE emitted, by some
        // writer, in some generation; the fold merely predates the winner
        // being chosen. A static carrier's row deletion is categorically
        // different: it is emitted by NOTHING, in EITHER representation, so
        // there is no `Row` object for Cassandra's `addStaticRow` to hand to
        // `Rows.collectStats` in the first place (pinned `cassandra-5.0.8`:
        // `partitionWriter.addStaticRow(row); if (!row.isEmpty())
        // Rows.collectStats(row, metadataCollector);` — same object, adjacent
        // statements). Excluding it can also never underflow an encoding
        // delta, because a delta is only computed for bytes that ARE written.
        //
        // NOTE the asymmetry this deliberately preserves: a `Delete { column }`
        // targeting a STATIC column IS emitted (`is_static_operation` returns
        // `true` for it), so its LDT stays an unconditional contribution below.
        // Only the ROW deletion is phantom, and only on a static carrier.
        let row_deletion_is_emitted = !data_writer::is_static_row_mutation(mutation, schema);

        *min_timestamp = (*min_timestamp).min(mutation.timestamp_micros);

        // Issue #1018: a simple `Write`/`WriteWithTtl`/`Delete` cell may carry
        // its OWN (lower) per-cell timestamp in
        // `Mutation::cell_write_timestamps` — a live cell's writetime OR a cell
        // tombstone's markedForDeleteAt (the compaction merge→mutation path
        // records it when it differs from the row's `timestamp_micros`). The
        // DataWriter emits that cell's explicit timestamp as a `min_timestamp`
        // delta, so the pre-seeded baseline must cover EVERY per-cell timestamp
        // — otherwise `min_timestamp` could be pre-seeded ABOVE an emitted
        // cell's actual (lower) timestamp and the unsigned-VInt delta
        // underflows/wraps. Fold them all in here, mirroring the per-cell
        // timestamp threading in `rows.rs` / `encoding.rs`.
        if let Some(cell_ts) = &mutation.cell_write_timestamps {
            for ts in cell_ts.values() {
                *min_timestamp = (*min_timestamp).min(*ts);
            }
        }

        for op in &mutation.operations {
            match op {
                crate::storage::write_engine::mutation::CellOperation::WriteWithTtl {
                    ttl_seconds,
                    local_deletion_time,
                    ..
                } => {
                    let ttl = *ttl_seconds as i32;
                    if ttl > 0 {
                        *min_ttl = (*min_ttl).min(ttl);
                        // Issue #1538: the encoding baseline must match the LDT
                        // the expiring cell will ACTUALLY be written with, else
                        // the unsigned delta underflows. An authoritative
                        // per-cell `local_deletion_time: Some(L)` is emitted with
                        // `L` verbatim (a surviving expiring cell preserved
                        // through compaction); `None` derives `now + ttl`.
                        let ldt = match local_deletion_time {
                            Some(l) => *l,
                            None => {
                                let now_seconds = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map(|d| d.as_secs() as i32)
                                    .unwrap_or(0);
                                now_seconds.saturating_add(ttl)
                            }
                        };
                        *min_ldt = (*min_ldt).min(ldt);
                    }
                }
                op @ crate::storage::write_engine::mutation::CellOperation::Delete { .. } => {
                    // Issue #764 / #921 finding 2: the encoding baseline must
                    // match the LDT the row/cell tombstone will ACTUALLY be
                    // written with, else the delta underflows. A `Delete` with
                    // a per-cell `local_deletion_time: Some(L)` is emitted with
                    // `L` verbatim; reuse the emit path's
                    // `op_cell_local_deletion_time` helper so the pre-seeded
                    // baseline always covers the smallest LDT actually written.
                    //
                    // UNCONDITIONAL, including on a static carrier: a cell
                    // tombstone on a static column IS emitted (see the
                    // asymmetry note on `row_deletion_is_emitted` above).
                    let ldt =
                        crate::storage::sstable::writer::data_writer::op_cell_local_deletion_time(
                            op, mutation,
                        );
                    *min_ldt = (*min_ldt).min(ldt);
                }
                op @ crate::storage::write_engine::mutation::CellOperation::DeleteRow => {
                    // Same #764 / #921 rule as `Delete` above — but only when
                    // the row deletion is actually emitted. On a STATIC CARRIER
                    // it never is (issue #4246 roborev round 10; see
                    // `row_deletion_is_emitted` above), so folding its LDT
                    // would seed the persisted `min_local_deletion_time` from
                    // bytes that were never written — and the below-baseline
                    // guard it exists to satisfy cannot fire for a deletion the
                    // emitter will not write.
                    if row_deletion_is_emitted {
                        let ldt = crate::storage::sstable::writer::data_writer::
                            op_cell_local_deletion_time(op, mutation);
                        *min_ldt = (*min_ldt).min(ldt);
                    }
                }
                // Issue #887: the pre-seeded baseline path must fold the SAME
                // marker timestamps/LDTs the DataWriter delta-encodes (it
                // subtracts `min_timestamp` / `min_local_deletion_time` from
                // `marked_for_delete_at` and the element LDT). A
                // `ComplexDeletion`/`WriteComplexElement` carrying a timestamp or
                // LDT BELOW the mutation's own values would make the delta
                // underflow when baselines are locked — exactly what #729's
                // two-pass flush is meant to prevent. Mirror the non-pre-seeded
                // accumulation in `write_partition`.
                crate::storage::write_engine::mutation::CellOperation::ComplexDeletion {
                    marked_for_delete_at,
                    local_deletion_time,
                    ..
                } => {
                    // Exclude LIVE / NO_DELETION sentinels exactly as the
                    // `update_*` chokepoints do (issue #851), so a sentinel
                    // marker cannot drag the min baselines to `i64::MIN` /
                    // `i32::MAX`.
                    if *marked_for_delete_at != i64::MIN && *marked_for_delete_at != i64::MAX {
                        *min_timestamp = (*min_timestamp).min(*marked_for_delete_at);
                    }
                    if *local_deletion_time != i32::MAX {
                        *min_ldt = (*min_ldt).min(*local_deletion_time);
                    }
                }
                crate::storage::write_engine::mutation::CellOperation::WriteComplexElement {
                    timestamp_micros,
                    ttl_seconds,
                    local_deletion_time,
                    ..
                } => {
                    if *timestamp_micros != i64::MIN && *timestamp_micros != i64::MAX {
                        *min_timestamp = (*min_timestamp).min(*timestamp_micros);
                    }
                    if let Some(ttl) = ttl_seconds {
                        let ttl = *ttl as i32;
                        if ttl > 0 {
                            *min_ttl = (*min_ttl).min(ttl);
                        }
                    }
                    if let Some(ldt) = local_deletion_time {
                        if *ldt != i32::MAX {
                            *min_ldt = (*min_ldt).min(*ldt);
                        }
                    }
                }
                crate::storage::write_engine::mutation::CellOperation::Write { .. } => {}
            }
        }

        // Partition-level TTL (top-level ttl_seconds on the Mutation)
        if let Some(ttl) = mutation.ttl_seconds.filter(|t| *t != 0) {
            let ttl = ttl as i32;
            if ttl > 0 {
                *min_ttl = (*min_ttl).min(ttl);
                let now_seconds = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs() as i32)
                    .unwrap_or(0);
                let ldt = now_seconds.saturating_add(ttl);
                *min_ldt = (*min_ldt).min(ldt);
            }
        }

        // Issue #1721: a decoupled row tombstone (#932
        // `Mutation::row_tombstone = Some((deletion_time, ldt))`) is emitted by
        // DataWriter as a `HAS_DELETION` row stamped with its OWN
        // `(deletion_time, ldt)` — DECOUPLED from `timestamp_micros`, so the
        // folds above never see it. The pre-seeded flush path locks THIS
        // baseline; without folding the row tombstone, `min_ldt` stays
        // `i32::MAX` and the below-baseline guard in data_writer/rows.rs rejects
        // the row (and the `deletion_time` delta underflows against
        // `min_timestamp`). Mirror the `partition_tombstone` fold; LIVE
        // sentinels never reach this field.
        //
        // Issue #4246 roborev round 10: gated on `row_deletion_is_emitted` for
        // the SAME reason as the `DeleteRow` arm above. This is the SECOND
        // representation of a static carrier's phantom row deletion —
        // `write_static_row_with_prev_size` never reads `row_tombstone`, so
        // neither its `deletion_time` nor its `ldt` reaches Data.db, and
        // #1721's below-baseline argument (quoted above) is about a CLUSTERING
        // row, whose deletion `merge_row_group` really does emit.
        if row_deletion_is_emitted {
            if let Some((deletion_time, ldt)) = mutation.row_tombstone {
                *min_timestamp = (*min_timestamp).min(deletion_time);
                *min_ldt = (*min_ldt).min(ldt);
            }
        }
    }
}

#[cfg(all(test, feature = "write-support"))]
mod tests {
    use super::*;
    use crate::schema::{ClusteringColumn, Column, KeyColumn};
    use crate::storage::write_engine::mutation::{
        CellOperation, ClusteringKey, PartitionKey, TableId,
    };
    use crate::types::Value;
    use std::collections::HashMap;
    use tempfile::TempDir;

    fn create_test_schema() -> TableSchema {
        TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_table".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![],
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "name".to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                    default: None,
                    is_static: false,
                },
            ],
            comments: HashMap::new(),
            dropped_columns: HashMap::new(),
        }
    }

    /// Issue #929: a bare-name non-frozen UDT column, after registry-backed
    /// normalization, must be advertised in the Statistics.db SERIALIZATION_HEADER
    /// as the full `UserType(...)` marshal — NOT `BytesType`. Otherwise Data.db
    /// would carry complex UDT cells while the header claims a blob, producing an
    /// inconsistent SSTable (roborev #999).
    #[tokio::test]
    async fn bare_udt_column_emits_usertype_in_serialization_header() {
        use crate::schema::{CqlType, UdtRegistry};
        use crate::types::{UdtField, UdtTypeDef, UdtValue};

        let schema = TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_table".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![],
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                // Declared with the BARE UDT name `person`.
                Column {
                    name: "addr".to_string(),
                    data_type: "person".to_string(),
                    nullable: true,
                    default: None,
                    is_static: false,
                },
            ],
            comments: HashMap::new(),
            dropped_columns: HashMap::new(),
        };

        let mut registry = UdtRegistry::new();
        registry.register_udt(
            UdtTypeDef::new("test_ks".to_string(), "person".to_string())
                .with_field("name".to_string(), CqlType::Text, true)
                .with_field("age".to_string(), CqlType::Int, true),
        );

        let temp_dir = TempDir::new().unwrap();
        let mut writer = SSTableWriter::with_expected_partitions_and_registry(
            temp_dir.path().to_path_buf(),
            1,
            &schema,
            1,
            Some(&registry),
        )
        .unwrap();

        let table_id = TableId::new("test_ks", "test_table");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let udt = Value::Udt(Box::new(UdtValue {
            type_name: "person".to_string(),
            keyspace: "test_ks".to_string(),
            fields: vec![
                UdtField {
                    name: "name".to_string(),
                    value: Some(Value::text("Alice".to_string())),
                },
                UdtField {
                    name: "age".to_string(),
                    value: Some(Value::Integer(30)),
                },
            ],
        }));
        let mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::Write {
                column: "addr".to_string(),
                value: udt,
            }],
            1_000_000,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();
        let info = writer.finish().await.unwrap();

        let stats_bytes = std::fs::read(&info.stats_path).unwrap();
        let expected = "org.apache.cassandra.db.marshal.UserType(test_ks,706572736f6e,6e616d65:org.apache.cassandra.db.marshal.UTF8Type,616765:org.apache.cassandra.db.marshal.Int32Type)";
        let contains = stats_bytes
            .windows(expected.len())
            .any(|w| w == expected.as_bytes());
        assert!(
            contains,
            "serialization header must advertise the bare UDT column as UserType(...)"
        );
    }

    /// A schema with a single static column (and a clustering key, so static
    /// columns are meaningful). Used to exercise the empty static-row prelude.
    fn create_static_schema() -> TableSchema {
        TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_static".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![ClusteringColumn {
                name: "ck".to_string(),
                data_type: "int".to_string(),
                position: 0,
                order: Default::default(),
            }],
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "ck".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "s".to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                    default: None,
                    is_static: true,
                },
            ],
            comments: HashMap::new(),
            dropped_columns: HashMap::new(),
        }
    }

    /// A clustered schema with NO static columns: partition `id`, clustering
    /// `ck`, regular `name`. Used to verify that a write whose only op targets a
    /// clustering-key column produces a live row with ZERO regular cells (#851
    /// review finding #1: `DataWriter::merge_row_group` drops clustering-key
    /// columns from the emitted cells, but the row stays live).
    fn create_clustered_schema() -> TableSchema {
        TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_clustered".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![ClusteringColumn {
                name: "ck".to_string(),
                data_type: "int".to_string(),
                position: 0,
                order: Default::default(),
            }],
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "ck".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "name".to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                    default: None,
                    is_static: false,
                },
            ],
            comments: HashMap::new(),
            dropped_columns: HashMap::new(),
        }
    }

    /// A clustered schema with BOTH a static column `s` and a regular column
    /// `name`. Used to verify that a single clustered mutation carrying a static
    /// write AND a regular write emits TWO rows: the static prelude plus the
    /// clustering row (#851 review finding #2).
    fn create_static_and_regular_schema() -> TableSchema {
        TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_static_regular".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![ClusteringColumn {
                name: "ck".to_string(),
                data_type: "int".to_string(),
                position: 0,
                order: Default::default(),
            }],
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "ck".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "s".to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                    default: None,
                    is_static: true,
                },
                Column {
                    name: "name".to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                    default: None,
                    is_static: false,
                },
            ],
            comments: HashMap::new(),
            dropped_columns: HashMap::new(),
        }
    }

    /// A flat schema with TWO regular columns (`name`, `age`) and no clustering
    /// or static columns. Used to verify that an INSERT mixing a non-null write
    /// with a null-valued write counts only the cell that is physically
    /// serialized (#851 review): `write_merged_cells` skips the null write.
    fn create_two_regular_schema() -> TableSchema {
        TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_two_regular".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![],
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "name".to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "age".to_string(),
                    data_type: "int".to_string(),
                    nullable: true,
                    default: None,
                    is_static: false,
                },
            ],
            comments: HashMap::new(),
            dropped_columns: HashMap::new(),
        }
    }

    fn create_test_mutation(
        keyspace: &str,
        table: &str,
        partition_id: i32,
        name: &str,
        timestamp: i64,
    ) -> Mutation {
        let table_id = TableId::new(keyspace, table);
        let pk = PartitionKey::single("id", Value::Integer(partition_id));

        Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::Write {
                column: "name".to_string(),
                value: Value::text(name.to_string()),
            }],
            timestamp,
            None,
        )
    }

    #[tokio::test]
    async fn test_sstable_writer_single_partition() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // Create a partition
        let mutation = create_test_mutation("test_ks", "test_table", 1, "Alice", 1000000);
        let key = mutation.decorated_key(&schema).unwrap();

        writer.write_partition(key, vec![mutation]).unwrap();

        let info = writer.finish().await.unwrap();

        // Verify all files were created (BIG format: Index.db + Summary.db present)
        assert!(info.data_path.exists());
        assert!(info.index_path.as_ref().expect("BIG has Index.db").exists());
        assert!(info.filter_path.as_ref().is_some_and(|p| p.exists()));
        assert!(info
            .summary_path
            .as_ref()
            .expect("BIG has Summary.db")
            .exists());
        assert!(info.stats_path.exists());
        assert!(info.compression_info_path.is_none());
        assert!(info.toc_path.exists());
        assert!(info.digest_path.exists());

        // Verify metadata
        assert_eq!(info.partition_count, 1);
        assert!(info.data_size > 0);

        // Verify file naming convention
        assert!(info
            .data_path
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .contains("nb-1-big-Data.db"));
    }

    /// Issue #1392: a NON-EMPTY first flush into a brand-new keyspace/table path
    /// must have its full leaf→data-root ancestor chain fsynced by the flush
    /// durability barrier BEFORE the WAL is truncated, so a crash cannot lose the
    /// freshly created directory tree.
    ///
    /// The end-to-end handoff through `finalize_flush_durability` fsyncs the leaf
    /// SSTable dir, its parents up to the data root, and only THEN truncates the
    /// WAL — regardless of which attempt created the directories (roborev r6:
    /// the full chain is synced unconditionally).
    #[tokio::test]
    async fn nonempty_first_flush_fsyncs_ancestor_dirs_before_wal_truncate() {
        use crate::storage::write_engine::durability::{
            finalize_flush_durability, RealDurabilityBarrier,
        };
        use crate::storage::write_engine::wal::WriteAheadLog;

        let root = TempDir::new().unwrap();
        let data_dir = root.path();
        let schema = create_test_schema();

        // Brand-new nested SSTable dir: data_dir/test_ks/test_table (neither the
        // keyspace nor the table directory exists yet). A non-empty flush creates
        // this whole tree via the streaming writers' `ensure_sink`.
        let ks_dir = data_dir.join("test_ks");
        let leaf_dir = ks_dir.join("test_table");
        assert!(!ks_dir.exists() && !leaf_dir.exists());

        // A real WAL at the data_dir root, with an entry that must survive until
        // the SSTable's dirents are durable.
        let mut wal = WriteAheadLog::create(data_dir).unwrap();
        let mutation = create_test_mutation("test_ks", "test_table", 1, "Alice", 1_000_000);
        wal.append(&mutation).unwrap();
        wal.sync().unwrap();

        let mut writer = SSTableWriter::new(leaf_dir.clone(), 1, &schema).unwrap();
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();
        let info = writer.finish().await.unwrap();

        // The non-empty flush created the whole tree; the barrier fsyncs the
        // full leaf→data-root chain before dropping the WAL copy.
        assert!(info.data_size > 0, "flush must be non-empty");
        assert!(ks_dir.is_dir() && leaf_dir.is_dir());

        // End-to-end handoff: fsync the leaf + every ancestor up to the data
        // root (deepest-first) then truncate the WAL.
        finalize_flush_durability(&RealDurabilityBarrier, &info.data_path, data_dir, &mut wal)
            .unwrap();

        // The WAL truncate ran only after the dir fsyncs succeeded.
        assert_eq!(
            wal.replay().unwrap().mutations.len(),
            0,
            "WAL must be truncated after the ancestor dirs are fsynced"
        );
    }

    /// Issue #852: a table with `bloom_filter_fp_chance = 1.0` disables the
    /// bloom filter (Cassandra's AlwaysPresentFilter). The writer must not
    /// panic, must emit NO Filter.db component, and must omit Filter from TOC.txt
    /// — while every other component is still written normally.
    #[tokio::test]
    async fn test_sstable_writer_disabled_bloom_filter() {
        let temp_dir = TempDir::new().unwrap();
        let mut schema = create_test_schema();
        schema
            .comments
            .insert("bloom_filter_fp_chance".to_string(), "1.0".to_string());

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let mutation = create_test_mutation("test_ks", "test_table", 1, "Alice", 1_000_000);
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        let info = writer.finish().await.unwrap();

        // No panic, and the other components are still present.
        assert!(info.data_path.exists());
        assert!(info.index_path.as_ref().expect("BIG has Index.db").exists());
        assert!(info
            .summary_path
            .as_ref()
            .expect("BIG has Summary.db")
            .exists());
        assert!(info.stats_path.exists());
        assert!(info.toc_path.exists());
        assert!(info.digest_path.exists());

        // Byte-parity: Cassandra writes NO Filter.db for a disabled filter, and
        // SSTableInfo carries `None` so compaction skips the component.
        assert!(
            info.filter_path.is_none(),
            "disabled bloom filter must not report a Filter.db path"
        );

        // TOC.txt must NOT list the Filter component.
        let toc = std::fs::read_to_string(&info.toc_path).unwrap();
        assert!(
            !toc.contains("Filter.db"),
            "TOC must omit Filter.db for a disabled filter, got: {toc}"
        );
        // Sanity: other components ARE listed.
        assert!(toc.contains("Data.db"));
        assert!(toc.contains("Summary.db"));
    }

    /// Issue #852 (review finding 2): the disabled-filter behavior must work
    /// end-to-end from CQL. Parsing `CREATE TABLE ... WITH
    /// bloom_filter_fp_chance = 1.0` must thread the option through to the writer
    /// so that NO Filter.db component (file or TOC entry) is emitted — not just
    /// when `schema.comments` is hand-populated.
    #[tokio::test]
    async fn test_sstable_writer_disabled_filter_from_parsed_cql() {
        use crate::schema::cql_parser::parse_cql_schema;

        let temp_dir = TempDir::new().unwrap();
        let schema = parse_cql_schema(
            "CREATE TABLE test_ks.test_table (id int PRIMARY KEY, name text) \
             WITH bloom_filter_fp_chance = 1.0",
        )
        .expect("CQL with bloom_filter_fp_chance must parse");

        // The parser must have preserved the option (regression guard for the
        // previous `comments: HashMap::new()` drop).
        assert_eq!(
            schema
                .comments
                .get("bloom_filter_fp_chance")
                .map(String::as_str),
            Some("1.0")
        );

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();
        let mutation = create_test_mutation("test_ks", "test_table", 1, "Alice", 1_000_000);
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        let info = writer.finish().await.unwrap();

        // No Filter.db reported, file absent, and TOC omits the component.
        assert!(
            info.filter_path.is_none(),
            "parsed fp_chance=1.0 must not report a Filter.db path"
        );
        let toc = std::fs::read_to_string(&info.toc_path).unwrap();
        assert!(
            !toc.contains("Filter.db"),
            "TOC must omit Filter.db for a parsed disabled filter, got: {toc}"
        );
    }

    /// Issue #852: a normal `bloom_filter_fp_chance` (the default) still emits a
    /// concrete Filter.db component and lists it in TOC.txt.
    #[tokio::test]
    async fn test_sstable_writer_default_bloom_filter_still_emitted() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema(); // no fp_chance -> default 0.01

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let mutation = create_test_mutation("test_ks", "test_table", 1, "Bob", 2_000_000);
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        let info = writer.finish().await.unwrap();

        assert!(
            info.filter_path.as_ref().is_some_and(|p| p.exists()),
            "default fp_chance must emit a Filter.db file"
        );
        let toc = std::fs::read_to_string(&info.toc_path).unwrap();
        assert!(toc.contains("Filter.db"), "TOC must list Filter.db");
    }

    #[tokio::test]
    async fn test_sstable_writer_multiple_partitions() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // Write 3 partitions in token order
        let mutations = vec![
            create_test_mutation("test_ks", "test_table", 1, "Alice", 1000000),
            create_test_mutation("test_ks", "test_table", 2, "Bob", 1001000),
            create_test_mutation("test_ks", "test_table", 3, "Charlie", 1002000),
        ];

        // Sort by token
        let mut keyed_mutations: Vec<_> = mutations
            .into_iter()
            .map(|m| {
                let key = m.decorated_key(&schema).unwrap();
                (key, m)
            })
            .collect();
        keyed_mutations.sort_by_key(|(k, _)| k.token);

        for (key, mutation) in keyed_mutations {
            writer.write_partition(key, vec![mutation]).unwrap();
        }

        let info = writer.finish().await.unwrap();

        assert_eq!(info.partition_count, 3);
        assert!(info.data_size > 0);
    }

    #[tokio::test]
    async fn test_sstable_writer_token_ordering_validation() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // Write first partition
        let mutation1 = create_test_mutation("test_ks", "test_table", 1, "Alice", 1000000);
        let key1 = mutation1.decorated_key(&schema).unwrap();
        let token1 = key1.token;

        writer
            .write_partition(key1.clone(), vec![mutation1])
            .unwrap();

        // Try to write a partition with lower token (should fail)
        let key2 = DecoratedKey::new(token1 - 1, vec![0x00, 0x00, 0x00, 0x02]);
        let mutation2 = create_test_mutation("test_ks", "test_table", 2, "Bob", 1001000);

        let result = writer.write_partition(key2, vec![mutation2]);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("token order"));
    }

    #[tokio::test]
    async fn test_sstable_writer_component_paths() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let _writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 42, &schema).unwrap();

        // Verify generation number is used in paths
        // (we don't actually write anything, just test path construction)

        let big_path =
            SSTableWriter::component_path_for(temp_dir.path(), 42, SSTableFormat::Big, "Data.db");
        assert_eq!(
            big_path.file_name().unwrap().to_str().unwrap(),
            "nb-42-big-Data.db"
        );

        // BTI uses the `da` version letter and `bti` format segment (issue #908).
        let bti_path =
            SSTableWriter::component_path_for(temp_dir.path(), 42, SSTableFormat::Bti, "Data.db");
        assert_eq!(
            bti_path.file_name().unwrap().to_str().unwrap(),
            "da-42-bti-Data.db"
        );
    }

    #[tokio::test]
    async fn test_sstable_writer_toc_contents() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let mutation = create_test_mutation("test_ks", "test_table", 1, "Alice", 1000000);
        let key = mutation.decorated_key(&schema).unwrap();

        writer.write_partition(key, vec![mutation]).unwrap();
        let info = writer.finish().await.unwrap();

        // Read TOC.txt and verify contents
        let toc_contents = std::fs::read_to_string(&info.toc_path).unwrap();
        assert!(toc_contents.contains("Data.db"));
        assert!(toc_contents.contains("Index.db"));
        assert!(toc_contents.contains("Filter.db"));
        assert!(toc_contents.contains("Summary.db"));
        assert!(toc_contents.contains("Statistics.db"));
        assert!(!toc_contents.contains("CompressionInfo.db"));
        assert!(toc_contents.contains("Digest.crc32"));
        assert!(toc_contents.contains("TOC.txt"));
    }

    #[tokio::test]
    async fn test_sstable_writer_statistics_metadata() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // Write partitions with varying timestamps and TTLs
        let mutations = vec![
            {
                let mut m = create_test_mutation("test_ks", "test_table", 1, "Alice", 1000000);
                m.ttl_seconds = Some(3600);
                m
            },
            create_test_mutation("test_ks", "test_table", 2, "Bob", 2000000),
            {
                let mut m = create_test_mutation("test_ks", "test_table", 3, "Charlie", 1500000);
                m.ttl_seconds = Some(7200);
                m
            },
        ];

        for mutation in mutations {
            let key = mutation.decorated_key(&schema).unwrap();
            writer.write_partition(key, vec![mutation]).unwrap();
        }

        // Check statistics were updated
        assert_eq!(writer.stats.min_timestamp, 1000000);
        assert_eq!(writer.stats.max_timestamp, 2000000);
        assert_eq!(writer.stats.min_ttl, 3600);
        assert_eq!(writer.stats.max_ttl, 7200);
        assert_eq!(writer.stats.partition_count, 3);

        let _info = writer.finish().await.unwrap();
    }

    /// A schema with one partition key, one clustering key, and a non-frozen
    /// `set<text>` regular column `tags` (a complex/multi-cell column). Used by the
    /// issue #887 complex-deletion / per-element stats regressions.
    fn create_complex_schema() -> TableSchema {
        TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_complex".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![ClusteringColumn {
                name: "ck".to_string(),
                data_type: "int".to_string(),
                position: 0,
                order: Default::default(),
            }],
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "ck".to_string(),
                    data_type: "int".to_string(),
                    nullable: false,
                    default: None,
                    is_static: false,
                },
                Column {
                    name: "tags".to_string(),
                    data_type: "set<text>".to_string(),
                    nullable: true,
                    default: None,
                    is_static: false,
                },
            ],
            comments: std::collections::HashMap::new(),
            dropped_columns: std::collections::HashMap::new(),
        }
    }

    /// Issue #887: a tombstone-only row that ALSO carries a surviving complex-deletion
    /// marker (its `marked_for_delete_at` strictly supersedes the row tombstone) must
    /// fold the marker's OWN `marked_for_delete_at` / `local_deletion_time` into the
    /// SSTable stats. The DataWriter delta-encodes the marker against `min_timestamp`
    /// / `min_local_deletion_time`, so if the stats only saw the row tombstone's
    /// timestamp/LDT the marker's bytes would be encoded against a baseline that
    /// Statistics.db never advertises.
    #[tokio::test]
    async fn test_complex_deletion_marker_folds_into_stats() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_complex_schema();
        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let table_id = TableId::new("test_ks", "test_complex");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let ck = ClusteringKey::single("ck", Value::Integer(1));
        let mutation = Mutation::new(
            table_id,
            pk,
            Some(ck),
            vec![
                CellOperation::DeleteRow,
                CellOperation::ComplexDeletion {
                    column: "tags".to_string(),
                    marked_for_delete_at: 9_000_000,
                    local_deletion_time: 1_500,
                },
            ],
            5_000_000,
            None,
        )
        .with_local_deletion_time(1_700);
        let key = mutation.decorated_key(&schema).unwrap();

        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(
            writer.stats.max_timestamp, 9_000_000,
            "complex-deletion marked_for_delete_at must lift max_timestamp above the row timestamp"
        );
        assert_eq!(
            writer.stats.min_local_deletion_time, 1_500,
            "complex-deletion local_deletion_time must lower min_local_deletion_time below the row LDT"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #887: a per-element complex cell carries its OWN timestamp/ttl/
    /// local_deletion_time, which the DataWriter delta-encodes against the SSTable
    /// baselines. A `WriteComplexElement`-only row must fold all three into the stats.
    #[tokio::test]
    async fn test_write_complex_element_folds_into_stats() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_complex_schema();
        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let table_id = TableId::new("test_ks", "test_complex");
        let pk = PartitionKey::single("id", Value::Integer(2));
        let ck = ClusteringKey::single("ck", Value::Integer(1));
        let mutation = Mutation::new(
            table_id,
            pk,
            Some(ck),
            vec![CellOperation::WriteComplexElement {
                column: "tags".to_string(),
                cell_path: b"hot".to_vec(),
                value: None,
                timestamp_micros: 9_500_000,
                ttl_seconds: Some(4_200),
                local_deletion_time: Some(1_400),
                is_deleted: false,
            }],
            3_000_000,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();

        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(
            writer.stats.max_timestamp, 9_500_000,
            "per-element timestamp must lift max_timestamp above the row timestamp"
        );
        assert_eq!(
            writer.stats.min_ttl, 4_200,
            "per-element TTL must populate min_ttl"
        );
        assert_eq!(
            writer.stats.max_ttl, 4_200,
            "per-element TTL must populate max_ttl"
        );
        assert_eq!(
            writer.stats.min_local_deletion_time, 1_400,
            "per-element local_deletion_time must populate min_local_deletion_time"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #1728 (roborev finding 2): a LIVE complex element (`is_deleted:
    /// false`, `ttl_seconds: None`, `local_deletion_time: None`) carries the
    /// `NO_DELETION_TIME` sentinel just like a simple live `Write`. In a MIXED
    /// row (a `ComplexDeletion` marker at a real LDT plus a live element) the
    /// finalized `max_local_deletion_time` must be the live sentinel (`i32::MAX`),
    /// while `min_local_deletion_time` stays at the real marker LDT (issue #851).
    #[tokio::test]
    async fn test_live_complex_element_plus_marker_max_ldt_is_live_sentinel() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_complex_schema();
        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        const MARKER_LDT: i32 = 1_500;
        let table_id = TableId::new("test_ks", "test_complex");
        let pk = PartitionKey::single("id", Value::Integer(3));
        let ck = ClusteringKey::single("ck", Value::Integer(1));
        let mutation = Mutation::new(
            table_id,
            pk,
            Some(ck),
            vec![
                // Older complex-deletion marker at a real LDT.
                CellOperation::ComplexDeletion {
                    column: "tags".to_string(),
                    marked_for_delete_at: 1_000_000,
                    local_deletion_time: MARKER_LDT,
                },
                // A LIVE element (not deleted, not expiring, no explicit LDT).
                CellOperation::WriteComplexElement {
                    column: "tags".to_string(),
                    cell_path: b"live".to_vec(),
                    value: None,
                    timestamp_micros: 5_000_000,
                    ttl_seconds: None,
                    local_deletion_time: None,
                    is_deleted: false,
                },
            ],
            5_000_000,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(
            writer.stats.max_local_deletion_time,
            i32::MAX,
            "a live complex element must lift max_local_deletion_time to the \
             NO_DELETION_TIME sentinel even alongside an older ComplexDeletion marker"
        );
        assert_eq!(
            writer.stats.min_local_deletion_time, MARKER_LDT,
            "the live sentinel must not poison min_local_deletion_time (issue #851)"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #887: the PRE-SEEDED baseline path (`compute_mutations_baseline_stats`,
    /// issue #729 two-pass flush) must fold the same marker/element timestamps the
    /// DataWriter delta-encodes. A marker LDT or element ts/ttl BELOW the mutation's
    /// own values would otherwise underflow the locked delta baseline.
    #[test]
    fn test_compute_baseline_folds_complex_ops() {
        let table_id = TableId::new("test_ks", "test_complex");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let ck = ClusteringKey::single("ck", Value::Integer(1));

        let mutation = Mutation::new(
            table_id,
            pk,
            Some(ck),
            vec![
                CellOperation::DeleteRow,
                CellOperation::ComplexDeletion {
                    column: "tags".to_string(),
                    marked_for_delete_at: 9_000_000,
                    local_deletion_time: 1_500,
                },
                CellOperation::WriteComplexElement {
                    column: "tags".to_string(),
                    cell_path: b"warm".to_vec(),
                    value: None,
                    timestamp_micros: 2_000_000,
                    ttl_seconds: Some(600),
                    local_deletion_time: Some(1_300),
                    is_deleted: false,
                },
            ],
            5_000_000,
            None,
        )
        .with_local_deletion_time(1_700);

        let (min_ts, min_ldt, min_ttl) = SSTableWriter::compute_mutations_baseline_stats(
            std::slice::from_ref(&mutation),
            &create_test_schema(),
        );

        assert_eq!(
            min_ts, 2_000_000,
            "baseline min_timestamp must reflect the per-element timestamp below the row ts"
        );
        assert_eq!(
            min_ldt, 1_300,
            "baseline min_ldt must reflect the lowest complex LDT (the element's 1_300)"
        );
        assert_eq!(
            min_ttl, 600,
            "baseline min_ttl must reflect the per-element TTL"
        );
    }

    /// Issue #1018 (roborev finding 1): a simple `Write` cell may carry its OWN
    /// (lower) write timestamp in `Mutation::cell_write_timestamps`. The DataWriter
    /// emits that cell with an explicit `min_timestamp` delta, so the PRE-SEEDED
    /// baseline path (`compute_mutations_baseline_stats`, issue #729 two-pass flush)
    /// must fold every per-cell timestamp into `min_timestamp`. RED before the fix:
    /// the baseline only saw the row `timestamp_micros` (the row max), so it could
    /// be locked ABOVE the surviving cell's lower timestamp and the delta underflows.
    #[test]
    fn test_compute_baseline_folds_per_cell_write_timestamps_1018() {
        let table_id = TableId::new("test_ks", "test_table");
        let pk = PartitionKey::single("id", Value::Integer(1));

        const ROW_TS: i64 = 5_000_000;
        const CELL_TS: i64 = 3_000_000;

        let mut mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::Write {
                column: "name".to_string(),
                value: Value::text("survivor".to_string()),
            }],
            ROW_TS,
            None,
        );
        let mut cell_ts = HashMap::new();
        cell_ts.insert("name".to_string(), CELL_TS);
        mutation.cell_write_timestamps = Some(cell_ts);

        let (min_ts, _min_ldt, _min_ttl) = SSTableWriter::compute_mutations_baseline_stats(
            std::slice::from_ref(&mutation),
            &create_test_schema(),
        );

        assert_eq!(
            min_ts, CELL_TS,
            "#1018: baseline min_timestamp must cover the per-cell write timestamp, \
             not just the row max — else the locked delta underflows on the cell"
        );
    }

    /// Issue #1018 (roborev finding 1): the NON-preseeded (incremental)
    /// `write_partition` stats path must also fold per-cell write timestamps before
    /// emitting cells, so `min_timestamp` never exceeds an emitted cell's own
    /// (lower) timestamp. RED before the fix: the write underflows the unsigned-VInt
    /// timestamp delta (cell ts below the row-max baseline) and errors.
    #[tokio::test]
    async fn test_per_cell_write_timestamp_no_underflow_on_write_1018() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();
        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        const ROW_TS: i64 = 5_000_000;
        const CELL_TS: i64 = 3_000_000;

        let table_id = TableId::new("test_ks", "test_table");
        let pk = PartitionKey::single("id", Value::Integer(7));
        let mut mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::Write {
                column: "name".to_string(),
                value: Value::text("survivor".to_string()),
            }],
            ROW_TS,
            None,
        );
        let mut cell_ts = HashMap::new();
        cell_ts.insert("name".to_string(), CELL_TS);
        mutation.cell_write_timestamps = Some(cell_ts);
        let key = mutation.decorated_key(&schema).unwrap();

        // The write must SUCCEED: the per-cell ts (3_000_000) is below the row max
        // (5_000_000), so if stats only recorded the row ts the cell-ts delta
        // underflows.
        writer
            .write_partition(key, vec![mutation])
            .expect("#1018: per-cell write ts below the row ts must not underflow the baseline");

        assert_eq!(
            writer.stats.min_timestamp, CELL_TS,
            "#1018: min_timestamp must reflect the lower per-cell write timestamp"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// #921 finding 2 (roborev Medium): a `CellOperation::Delete` carrying an
    /// explicit per-cell `local_deletion_time: Some(L)` is stamped with `L`
    /// VERBATIM by `DataWriter` (via `op_cell_local_deletion_time`). The writer's
    /// STATS collection must record that SAME `L`, not just
    /// `mutation.effective_local_deletion_time()`:
    ///   * an `L` BELOW the mutation-derived value must (a) let the Data.db write
    ///     SUCCEED (no LDT-below-baseline delta underflow) and (b) lower
    ///     `min_local_deletion_time` to `L`;
    ///   * an `L` ABOVE the mutation-derived value must lift
    ///     `max_local_deletion_time` to `L`.
    /// RED before the fix: stats used the mutation LDT only, so the lower-`L`
    /// tombstone underflowed the baseline (write fails) and min/max were wrong.
    #[tokio::test]
    async fn test_per_cell_delete_ldt_drives_stats_and_write() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();
        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // Mutation timestamp 5_000_000 micros => effective LDT = 5 seconds.
        // Per-cell LDTs straddle that: 2 (below) and 9_000 (above).
        const ROW_TS_MICROS: i64 = 5_000_000;
        const LOWER_LDT: i32 = 2;
        const HIGHER_LDT: i32 = 9_000;

        let table_id = TableId::new("test_ks", "test_table");
        let pk = PartitionKey::single("id", Value::Integer(7));
        let mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![
                CellOperation::Delete {
                    column: "name".to_string(),
                    local_deletion_time: Some(LOWER_LDT),
                },
                CellOperation::Delete {
                    column: "name".to_string(),
                    local_deletion_time: Some(HIGHER_LDT),
                },
            ],
            ROW_TS_MICROS,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();

        // (a) The write must SUCCEED: the per-cell LDT of 2 is below the
        // mutation-derived baseline of 5, so if stats recorded 5 the Data.db
        // delta (cell LDT 2 - baseline 5) underflows and the write errors.
        writer
            .write_partition(key, vec![mutation])
            .expect("per-cell Delete LDT below the mutation LDT must not underflow the baseline");

        // (b) Stats must describe the tombstones actually written.
        assert_eq!(
            writer.stats.min_local_deletion_time, LOWER_LDT,
            "min_local_deletion_time must reflect the lower per-cell Delete LDT"
        );
        assert_eq!(
            writer.stats.max_local_deletion_time, HIGHER_LDT,
            "max_local_deletion_time must reflect the higher per-cell Delete LDT"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #1728: a MIXED SSTable (an older cell tombstone at a real, smaller
    /// local-deletion-time PLUS a live non-TTL `Write` cell) must finalize
    /// `max_local_deletion_time` at Cassandra's live `NO_DELETION_TIME` sentinel
    /// (`i32::MAX`), NOT the tombstone LDT. Cassandra stamps every live non-TTL
    /// cell with `Cell.NO_DELETION_TIME` and its MetadataCollector folds that into
    /// `maxLocalDeletionTime`, so any SSTable containing a live cell reports the
    /// sentinel there. The tombstone chokepoint invariants (issue #851) must
    /// still hold: `min_local_deletion_time` and the tombstone drop-time histogram
    /// describe the REAL tombstone only, never the live sentinel.
    /// RED before the fix: the live `Write` arm was a no-op, so a mixed SSTable
    /// kept `max_local_deletion_time` at the tombstone LDT and diverged from
    /// Cassandra.
    #[tokio::test]
    async fn test_live_write_plus_tombstone_max_ldt_is_live_sentinel() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_two_regular_schema();
        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // A real (non-sentinel) tombstone LDT, well below i32::MAX.
        const TOMBSTONE_LDT: i32 = 1_500_000_000;
        const ROW_TS_MICROS: i64 = 5_000_000;

        let table_id = TableId::new("test_ks", "test_two_regular");
        let pk = PartitionKey::single("id", Value::Integer(7));
        let mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![
                // An older cell tombstone at a real LDT.
                CellOperation::Delete {
                    column: "name".to_string(),
                    local_deletion_time: Some(TOMBSTONE_LDT),
                },
                // A live, non-TTL cell in the SAME (mixed) SSTable.
                CellOperation::Write {
                    column: "age".to_string(),
                    value: Value::Integer(42),
                },
            ],
            ROW_TS_MICROS,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(
            writer.stats.max_local_deletion_time,
            i32::MAX,
            "a live non-TTL cell must lift max_local_deletion_time to the NO_DELETION_TIME \
             sentinel even alongside an older tombstone with a smaller real LDT"
        );
        assert_eq!(
            writer.stats.min_local_deletion_time, TOMBSTONE_LDT,
            "the live sentinel must not poison min_local_deletion_time (issue #851 chokepoint)"
        );
        assert_eq!(
            writer.stats.tombstone_histogram.size(),
            1,
            "only the real tombstone enters the drop-time histogram, not the live cell"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #1728 (roborev finding 1): a plain `Write` under a ROW-LEVEL TTL is
    /// emitted as an EXPIRING cell with a real `now + ttl` local-deletion-time,
    /// NOT a live cell. The mutation-TTL block folds that real expiring LDT into
    /// `max_local_deletion_time`; the live-cell fold must NOT run and clobber it
    /// with the `i32::MAX` sentinel. With ONLY a TTL'd write (no live non-TTL cell,
    /// no tombstone), the finalized max must equal the real expiring LDT, which is
    /// strictly below the sentinel.
    #[tokio::test]
    async fn test_ttl_row_write_does_not_fold_live_sentinel() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_two_regular_schema();
        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let table_id = TableId::new("test_ks", "test_two_regular");
        let pk = PartitionKey::single("id", Value::Integer(7));
        // Row-level TTL: the plain `Write` becomes an expiring cell.
        let mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::Write {
                column: "age".to_string(),
                value: Value::Integer(42),
            }],
            5_000_000,
            Some(3600),
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert!(
            writer.stats.max_local_deletion_time < i32::MAX,
            "a row-TTL Write is an expiring cell: its real LDT must NOT be clobbered \
             by the live NO_DELETION_TIME sentinel (got {})",
            writer.stats.max_local_deletion_time
        );
        assert!(
            writer.stats.max_local_deletion_time > 0,
            "the expiring cell's real (now+ttl) LDT must be recorded"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// #921 finding 2: the PRE-SEEDED baseline path
    /// (`compute_mutations_baseline_stats`, issue #729 two-pass flush) must lock
    /// `min_local_deletion_time` to the EXACT LDT the tombstone is written with.
    /// A per-cell `Delete` LDT below the mutation-derived value must drag the
    /// baseline down to it, else the locked delta underflows at write time.
    #[test]
    fn test_compute_baseline_uses_per_cell_delete_ldt() {
        let table_id = TableId::new("test_ks", "test_table");
        let pk = PartitionKey::single("id", Value::Integer(7));

        // Mutation LDT = 5 (5_000_000 micros). Per-cell LDT of 2 is lower.
        let mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::Delete {
                column: "name".to_string(),
                local_deletion_time: Some(2),
            }],
            5_000_000,
            None,
        );

        let (_min_ts, min_ldt, _min_ttl) = SSTableWriter::compute_mutations_baseline_stats(
            std::slice::from_ref(&mutation),
            &create_test_schema(),
        );

        assert_eq!(
            min_ldt, 2,
            "baseline min_ldt must reflect the per-cell Delete LDT (2), not the mutation LDT (5)"
        );
    }

    #[tokio::test]
    async fn test_sstable_writer_digest_crc32() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let mutation = create_test_mutation("test_ks", "test_table", 1, "Alice", 1000000);
        let key = mutation.decorated_key(&schema).unwrap();

        writer.write_partition(key, vec![mutation]).unwrap();
        let info = writer.finish().await.unwrap();

        // Verify Digest.crc32 was created and contains a number
        let digest_contents = std::fs::read_to_string(&info.digest_path).unwrap();
        assert!(!digest_contents.is_empty());
        assert!(digest_contents.parse::<u32>().is_ok());
    }

    /// Issue #851 review: a pure primary-key insert (a mutation with no cell
    /// operations and no tombstone payload, in a schema with NO static columns)
    /// is a LIVE row. `DataWriter::merge_row_group` emits it to Data.db via the
    /// `pure_pk_insert` liveness path, so Statistics must count it as
    /// `row_count == 1`, `column_count == 0`. Suppressing it (the rejected
    /// `operations.is_empty()` guard) undercounted `totalRows`.
    #[tokio::test]
    async fn test_pure_primary_key_insert_counts_as_live_row() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema(); // no static columns

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // INSERT of only the primary key: no cell operations, no tombstone.
        let table_id = TableId::new("test_ks", "test_table");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let pure_pk = Mutation::new(table_id, pk, None, vec![], 1_000_000, None);
        let key = pure_pk.decorated_key(&schema).unwrap();

        writer.write_partition(key, vec![pure_pk]).unwrap();

        assert_eq!(
            writer.stats.row_count, 1,
            "pure primary-key insert is a live row"
        );
        assert_eq!(
            writer.stats.column_count, 0,
            "pure primary-key insert sets no columns"
        );
        assert_eq!(writer.stats.partition_count, 1);

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #851 / Cassandra `1502b0a9`: a partition that declares static
    /// columns but writes none produces an EMPTY static-row prelude. Cassandra
    /// emits the prelude for structural reasons but `Row.isEmpty()` is true, so
    /// it must NOT inflate `totalRows` (`row_count`) or `totalColumnsSet`
    /// (`column_count`). This requires a schema that actually HAS static columns;
    /// the no-static-column schema would make this a pure-PK live row instead.
    #[tokio::test]
    async fn test_empty_static_row_prelude_not_counted() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_static_schema(); // has a static column `s`

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // A static-row mutation (no clustering key) that writes NO static cells:
        // the empty static-row prelude.
        let table_id = TableId::new("test_ks", "test_static");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let empty_static = Mutation::new(table_id, pk, None, vec![], 1_000_000, None);
        let key = empty_static.decorated_key(&schema).unwrap();

        writer.write_partition(key, vec![empty_static]).unwrap();

        assert_eq!(
            writer.stats.row_count, 0,
            "empty static-row prelude must not inflate totalRows"
        );
        assert_eq!(
            writer.stats.column_count, 0,
            "empty static-row prelude must not inflate totalColumnsSet"
        );
        // The partition itself is still tracked.
        assert_eq!(writer.stats.partition_count, 1);

        let _info = writer.finish().await.unwrap();
    }

    /// A non-empty row is still counted normally after the empty-row guard.
    #[tokio::test]
    async fn test_non_empty_row_still_counted() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let mutation = create_test_mutation("test_ks", "test_table", 1, "Alice", 1_000_000);
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(writer.stats.row_count, 1);
        assert_eq!(writer.stats.column_count, 1);

        let _info = writer.finish().await.unwrap();
    }

    /// A `DeleteRow` row tombstone is a non-empty row (counted) but sets no
    /// columns (mirrors Cassandra `Row.columnCount()`).
    #[tokio::test]
    async fn test_row_tombstone_counts_row_not_columns() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let table_id = TableId::new("test_ks", "test_table");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let row_tombstone = Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::DeleteRow],
            1_000_000,
            None,
        );
        let key = row_tombstone.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![row_tombstone]).unwrap();

        assert_eq!(
            writer.stats.row_count, 1,
            "row tombstone is a non-empty row"
        );
        assert_eq!(
            writer.stats.column_count, 0,
            "row tombstone sets no columns"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #851 review finding #1: a mutation whose ONLY op writes a
    /// clustering-key column must count as `row_count == 1`, `column_count == 0`.
    /// `DataWriter::merge_row_group` drops partition/clustering-key columns from
    /// the emitted cells (they are encoded positionally in the clustering
    /// prefix), but the write still confers row liveness. The stats are now
    /// derived from the emitter's `PartitionEmitCounts`, so they cannot inflate
    /// `totalColumnsSet` for a key-only write.
    #[tokio::test]
    async fn test_clustering_key_only_write_counts_row_zero_columns() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_clustered_schema(); // no static columns

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // The only op writes the clustering-key column `ck`.
        let table_id = TableId::new("test_ks", "test_clustered");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let ck = ClusteringKey::single("ck", Value::Integer(7));
        let mutation = Mutation::new(
            table_id,
            pk,
            Some(ck),
            vec![CellOperation::Write {
                column: "ck".to_string(),
                value: Value::Integer(7),
            }],
            1_000_000,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(
            writer.stats.row_count, 1,
            "a clustering-key-only write is a live row"
        );
        assert_eq!(
            writer.stats.column_count, 0,
            "clustering-key columns are not emitted as cells, so set no columns"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #851 review finding #2: a single clustered mutation carrying BOTH a
    /// static write and a regular write produces TWO physical rows in Data.db —
    /// the non-empty static prelude (collected from all mutations) AND the
    /// clustering row (emitted after skipping the static op). The stats, derived
    /// from the emitter, must report `row_count == 2` and one column per row.
    #[tokio::test]
    async fn test_static_plus_regular_in_one_mutation_counts_two_rows() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_static_and_regular_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let table_id = TableId::new("test_ks", "test_static_regular");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let ck = ClusteringKey::single("ck", Value::Integer(7));
        let mutation = Mutation::new(
            table_id,
            pk,
            Some(ck),
            vec![
                CellOperation::Write {
                    column: "s".to_string(),
                    value: Value::text("static-val".to_string()),
                },
                CellOperation::Write {
                    column: "name".to_string(),
                    value: Value::text("regular-val".to_string()),
                },
            ],
            1_000_000,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(
            writer.stats.row_count, 2,
            "static prelude + clustering row are two physical rows"
        );
        assert_eq!(
            writer.stats.column_count, 2,
            "one static cell + one regular cell"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #851: multiple mutations sharing one clustering key are merged into
    /// a SINGLE row by `DataWriter::merge_row_group`. The stats must follow the
    /// emitter and count one row, with one column per distinct surviving cell.
    #[tokio::test]
    async fn test_multiple_mutations_same_clustering_key_merge_to_one_row() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_clustered_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let table_id = TableId::new("test_ks", "test_clustered");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let make = |ts: i64, val: &str| {
            Mutation::new(
                table_id.clone(),
                pk.clone(),
                Some(ClusteringKey::single("ck", Value::Integer(7))),
                vec![CellOperation::Write {
                    column: "name".to_string(),
                    value: Value::text(val.to_string()),
                }],
                ts,
                None,
            )
        };
        let m1 = make(1_000_000, "first");
        let m2 = make(2_000_000, "second");
        let key = m1.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![m1, m2]).unwrap();

        assert_eq!(
            writer.stats.row_count, 1,
            "two mutations on the same clustering key merge to one row"
        );
        assert_eq!(
            writer.stats.column_count, 1,
            "both writes target the same column `name`, so one surviving cell"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #851 review (this fix): an INSERT that writes one non-null column
    /// and one null-valued column must count only the cell that is physically
    /// serialized. `write_merged_cells` skips the null `Write`, so Statistics'
    /// `column_count` must equal 1 (not `row.ops.len() == 2`). The row stays
    /// live (`row_count == 1`).
    #[tokio::test]
    async fn test_insert_with_null_column_counts_only_non_null_cells() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_two_regular_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let table_id = TableId::new("test_ks", "test_two_regular");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![
                CellOperation::Write {
                    column: "name".to_string(),
                    value: Value::text("Alice".to_string()),
                },
                CellOperation::Write {
                    column: "age".to_string(),
                    value: Value::Null,
                },
            ],
            1_000_000,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(writer.stats.row_count, 1, "the insert is a live row");
        assert_eq!(
            writer.stats.column_count, 1,
            "only the non-null `name` cell is serialized; the null `age` write is skipped"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #851 review (this fix): a row whose ONLY write is null-valued
    /// serializes no cell, yet the write still confers row liveness. Statistics
    /// must report `row_count == 1` and `column_count == 0`, matching Data.db
    /// (the previous `row.ops.len()` count over-reported one column).
    #[tokio::test]
    async fn test_row_with_only_null_write_counts_row_zero_columns() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_two_regular_schema();

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        let table_id = TableId::new("test_ks", "test_two_regular");
        let pk = PartitionKey::single("id", Value::Integer(2));
        let mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::Write {
                column: "name".to_string(),
                value: Value::Null,
            }],
            1_000_000,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(
            writer.stats.row_count, 1,
            "a null-valued write is still a live row"
        );
        assert_eq!(
            writer.stats.column_count, 0,
            "the null write serializes no cell, so sets no columns"
        );

        let _info = writer.finish().await.unwrap();
    }

    /// Issue #851 review (this fix): the static path applies the same rule. A
    /// static null write serializes no static cell, so the non-empty static
    /// prelude (one row) must count ZERO columns. Here one static column is
    /// written non-null and one regular write follows, so the static prelude
    /// contributes 1 column and the clustering row contributes 1 — but a null
    /// static write must not be counted.
    #[tokio::test]
    async fn test_static_null_write_not_counted() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_static_schema(); // partition id, clustering ck, static s

        let mut writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // A static-only mutation (no clustering key) writing the static column
        // `s` as NULL: the static prelude is present but serializes no cell.
        let table_id = TableId::new("test_ks", "test_static");
        let pk = PartitionKey::single("id", Value::Integer(1));
        let mutation = Mutation::new(
            table_id,
            pk,
            None,
            vec![CellOperation::Write {
                column: "s".to_string(),
                value: Value::Null,
            }],
            1_000_000,
            None,
        );
        let key = mutation.decorated_key(&schema).unwrap();
        writer.write_partition(key, vec![mutation]).unwrap();

        assert_eq!(
            writer.stats.column_count, 0,
            "a null static write serializes no static cell, so sets no columns"
        );

        let _info = writer.finish().await.unwrap();
    }

    #[tokio::test]
    async fn test_sstable_writer_empty_sstable() {
        let temp_dir = TempDir::new().unwrap();
        let schema = create_test_schema();

        let writer = SSTableWriter::new(temp_dir.path().to_path_buf(), 1, &schema).unwrap();

        // Finish without writing any partitions
        let info = writer.finish().await.unwrap();

        assert_eq!(info.partition_count, 0);
        assert!(info.data_path.exists());
        assert!(info.toc_path.exists());
    }
}
