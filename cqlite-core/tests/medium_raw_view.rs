//! Raw SSTable view (issue #4222): point read, correlation, deltas metadata, budget, lowering, classification, fail-closed.
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[cfg(all(feature = "state_machine", feature = "cli-helpers"))]
#[path = "support/datasets_root.rs"]
mod datasets_root;
#[cfg(all(feature = "state_machine", feature = "cli-helpers"))]
#[path = "support/partition_start.rs"]
mod partition_start;

#[path = "medium_raw_view/issue_4222_raw_view_bti_point_read_test.rs"]
mod issue_4222_raw_view_bti_point_read_test;
#[path = "medium_raw_view/issue_4222_raw_view_correlation_test.rs"]
mod issue_4222_raw_view_correlation_test;
#[path = "medium_raw_view/issue_4222_raw_view_deltas_metadata_parity_test.rs"]
mod issue_4222_raw_view_deltas_metadata_parity_test;
#[path = "medium_raw_view/issue_4222_raw_view_full_scan_budget_test.rs"]
mod issue_4222_raw_view_full_scan_budget_test;
#[path = "medium_raw_view/issue_4222_raw_view_partial_in_lowering_test.rs"]
mod issue_4222_raw_view_partial_in_lowering_test;
#[path = "medium_raw_view/issue_4222_raw_view_point_read_test.rs"]
mod issue_4222_raw_view_point_read_test;
#[path = "medium_raw_view/issue_4222_raw_view_type_classification_test.rs"]
mod issue_4222_raw_view_type_classification_test;
#[path = "medium_raw_view/issue_4222_raw_view_uncompressed_failclosed_test.rs"]
mod issue_4222_raw_view_uncompressed_failclosed_test;
