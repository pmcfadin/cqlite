//! LIMIT pushdown and BTI scan-stream prefix parity (issue #1577).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[path = "medium_limit_pushdown/issue_1577_bti_scan_stream_prefix_parity.rs"]
mod issue_1577_bti_scan_stream_prefix_parity;
#[path = "medium_limit_pushdown/issue_1577_limit_pushdown.rs"]
mod issue_1577_limit_pushdown;
