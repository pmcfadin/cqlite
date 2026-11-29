//! Streaming aggregate parity, O(1) memory and LIMIT exemption (issue #1578).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[path = "small_streaming_aggregate/issue_1578_aggregate_o1_memory.rs"]
mod issue_1578_aggregate_o1_memory;
#[path = "small_streaming_aggregate/issue_1578_limit_exempts_max_results.rs"]
mod issue_1578_limit_exempts_max_results;
#[path = "small_streaming_aggregate/issue_1578_streaming_aggregate_multigen_parity.rs"]
mod issue_1578_streaming_aggregate_multigen_parity;
#[path = "small_streaming_aggregate/issue_1578_streaming_aggregate_parity.rs"]
mod issue_1578_streaming_aggregate_parity;
