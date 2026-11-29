//! Parquet export parity harness: declarations, JSONL parity, fail-closed and spelling (issue #1490).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(feature = "state_machine")]
#[path = "support/parquet_parity/mod.rs"]
mod parquet_parity;

#[path = "medium_parquet_parity/issue_1490_parquet_column_isolation.rs"]
mod issue_1490_parquet_column_isolation;
#[path = "medium_parquet_parity/issue_1490_parquet_declaration_and_keys.rs"]
mod issue_1490_parquet_declaration_and_keys;
#[path = "medium_parquet_parity/issue_1490_parquet_failclosed_tests.rs"]
mod issue_1490_parquet_failclosed_tests;
#[path = "medium_parquet_parity/issue_1490_parquet_harness_units.rs"]
mod issue_1490_parquet_harness_units;
#[path = "medium_parquet_parity/issue_1490_parquet_jsonl_parity.rs"]
mod issue_1490_parquet_jsonl_parity;
#[path = "medium_parquet_parity/issue_1490_parquet_preconditions.rs"]
mod issue_1490_parquet_preconditions;
#[path = "medium_parquet_parity/issue_1490_parquet_timestamp_spelling.rs"]
mod issue_1490_parquet_timestamp_spelling;
