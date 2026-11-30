//! Salvage through the compiled CLI: publication barrier, table validation, write guard (issue #4196).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "../../cqlite-core/tests/support/partition_start.rs"]
mod partition_start;

#[path = "medium_salvage_cli/issue_4196_salvage_publication_barrier.rs"]
mod issue_4196_salvage_publication_barrier;
#[path = "medium_salvage_cli/issue_4196_salvage_table_validation.rs"]
mod issue_4196_salvage_table_validation;
#[path = "medium_salvage_cli/issue_4196_salvage_write_guard.rs"]
mod issue_4196_salvage_write_guard;
