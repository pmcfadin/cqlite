//! SSTable header and vint parsing against malformed and hostile input (bad magic, bad version, truncated header, vint overflow, bounds).
//!
//! Themed binary (issue #4259 task 2.4): the former root `cqlite` binary `sstable_security_test`,
//! moved unchanged. Hermetic: no datasets.

#[path = "small_header_security/sstable_security_test.rs"]
mod sstable_security_test;
