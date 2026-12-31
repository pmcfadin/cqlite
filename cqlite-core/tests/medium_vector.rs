//! Vector type decoding: Cassandra-written float golden, UDT and collection nesting (issue #4114).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[path = "medium_vector/issue_4114_vector_float_cassandra_golden.rs"]
mod issue_4114_vector_float_cassandra_golden;
#[path = "medium_vector/issue_4114_vector_in_udt_and_collection.rs"]
mod issue_4114_vector_in_udt_and_collection;
#[cfg(feature = "write-support")]
#[path = "medium_vector/vector_rewrite.rs"]
mod vector_rewrite;
