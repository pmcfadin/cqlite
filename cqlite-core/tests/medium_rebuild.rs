//! SSTable component rebuild: byte, index, statistics and summary parity (issue #4197).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/datasets_root.rs"]
mod datasets_root;
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/rebuild_fixtures.rs"]
mod rebuild_fixtures;

#[path = "medium_rebuild/issue_4197_rebuild_bti_scope.rs"]
mod issue_4197_rebuild_bti_scope;
#[path = "medium_rebuild/issue_4197_rebuild_byte_parity.rs"]
mod issue_4197_rebuild_byte_parity;
#[path = "medium_rebuild/issue_4197_rebuild_index_parity.rs"]
mod issue_4197_rebuild_index_parity;
#[path = "medium_rebuild/issue_4197_rebuild_refusal.rs"]
mod issue_4197_rebuild_refusal;
#[path = "medium_rebuild/issue_4197_rebuild_statistics_recompute.rs"]
mod issue_4197_rebuild_statistics_recompute;
#[path = "medium_rebuild/issue_4197_rebuild_summary_classification.rs"]
mod issue_4197_rebuild_summary_classification;
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "medium_rebuild/issue_4745_marker_less_compaction.rs"]
mod issue_4745_marker_less_compaction;
