//! Diagnose: cheap tier, deep scan, provenance and compaction oracle (issue #4204).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/datasets_root.rs"]
mod datasets_root;
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/partition_start.rs"]
mod partition_start;
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/rebuild_fixtures.rs"]
mod rebuild_fixtures;

#[path = "medium_diagnose/issue_4204_diagnose_cheap_tier.rs"]
mod issue_4204_diagnose_cheap_tier;
#[path = "medium_diagnose/issue_4204_diagnose_deep_scan.rs"]
mod issue_4204_diagnose_deep_scan;
#[path = "medium_diagnose/issue_4204_diagnose_major_compaction_oracle.rs"]
mod issue_4204_diagnose_major_compaction_oracle;
#[path = "medium_diagnose/issue_4204_diagnose_provenance.rs"]
mod issue_4204_diagnose_provenance;
#[path = "medium_diagnose/issue_4204_diagnose_review_fixes.rs"]
mod issue_4204_diagnose_review_fixes;
#[path = "medium_diagnose/issue_4204_diagnose_token_overlap.rs"]
mod issue_4204_diagnose_token_overlap;
