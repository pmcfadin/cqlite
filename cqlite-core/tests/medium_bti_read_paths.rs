//! BTI (`da`) read paths: successor walk, compaction read, batched scan shadowing (issues #2058, #2372, #3109).
//!
//! Themed binary (issue #4259 task 2.2): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-small-a.md.

#[path = "medium_bti_read_paths/issue_2058_bti_local_successor_walk.rs"]
mod issue_2058_bti_local_successor_walk;
#[path = "medium_bti_read_paths/issue_2372_bti_compaction_read.rs"]
mod issue_2372_bti_compaction_read;
#[path = "medium_bti_read_paths/issue_3109_bti_batched_scan_shadowing.rs"]
mod issue_3109_bti_batched_scan_shadowing;
