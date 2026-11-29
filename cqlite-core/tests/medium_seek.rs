//! Within-SSTable seek (issue #953): multichunk cells, multirow parity, window bound.
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[path = "medium_seek/issue_953_multichunk_cell_seek.rs"]
mod issue_953_multichunk_cell_seek;
#[path = "medium_seek/issue_953_multirow_seek_parity.rs"]
mod issue_953_multirow_seek_parity;
#[path = "medium_seek/issue_953_seek_window_bound.rs"]
mod issue_953_seek_window_bound;
#[path = "medium_seek/issue_953_within_sstable_seek.rs"]
mod issue_953_within_sstable_seek;
