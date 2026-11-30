//! Salvage corruption corpus, bounds and parity (issue #4196).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(any(
    feature = "all-compression",
    all(feature = "write-support", not(feature = "tombstones"))
))]
#[path = "support/datasets_root.rs"]
mod datasets_root;
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/corrupt_byte_fixture.rs"]
mod fixture;
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/partition_start.rs"]
mod partition_start;
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/salvage_corpus.rs"]
mod salvage_corpus;

#[path = "medium_salvage/issue_4196_round16_chunk_size_ceiling.rs"]
mod issue_4196_round16_chunk_size_ceiling;
#[path = "medium_salvage/issue_4196_salvage_corruption_corpus.rs"]
mod issue_4196_salvage_corruption_corpus;
#[path = "medium_salvage/issue_4196_salvage_effective_schema.rs"]
mod issue_4196_salvage_effective_schema;
#[path = "medium_salvage/issue_4196_salvage_healthy_parity.rs"]
mod issue_4196_salvage_healthy_parity;
#[path = "medium_salvage/issue_4196_salvage_oom_bounds.rs"]
mod issue_4196_salvage_oom_bounds;
#[path = "medium_salvage/issue_4196_salvage_output_input_contracts.rs"]
mod issue_4196_salvage_output_input_contracts;
#[path = "medium_salvage/issue_4196_salvage_partition_atomicity.rs"]
mod issue_4196_salvage_partition_atomicity;
#[path = "medium_salvage/issue_4196_salvage_round15_bounds.rs"]
mod issue_4196_salvage_round15_bounds;
