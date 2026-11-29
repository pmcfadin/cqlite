//! Streaming, materializing and range-bound parity (issue #957).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[path = "small_range_bound_parity/issue_957_metadata_range_bound_parity.rs"]
mod issue_957_metadata_range_bound_parity;
#[path = "small_range_bound_parity/issue_957_streaming_materializing_parity.rs"]
mod issue_957_streaming_materializing_parity;
#[path = "small_range_bound_parity/issue_957_streaming_range_bound_parity.rs"]
mod issue_957_streaming_range_bound_parity;
