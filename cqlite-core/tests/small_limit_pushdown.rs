//! LIMIT decode-stop and capped fallback branches (issue #1577).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[path = "small_limit_pushdown/issue_1577_capped_fallback_branches.rs"]
mod issue_1577_capped_fallback_branches;
#[path = "small_limit_pushdown/issue_1577_limit_decode_stop.rs"]
mod issue_1577_limit_decode_stop;
