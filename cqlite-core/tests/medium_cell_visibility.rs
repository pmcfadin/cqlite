//! Row-liveness and cell-visibility fixes (issue #4524).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[cfg(any(
    all(feature = "state_machine", feature = "cli-helpers", feature = "lz4"),
    all(feature = "state_machine", feature = "write-support", feature = "lz4")
))]
#[path = "support/datasets_root.rs"]
mod datasets_root;

#[path = "medium_cell_visibility/issue_4524_compaction_split.rs"]
mod issue_4524_compaction_split;
#[path = "medium_cell_visibility/issue_4524_null_only_row.rs"]
mod issue_4524_null_only_row;
#[path = "medium_cell_visibility/issue_4524_rowdel_liveness.rs"]
mod issue_4524_rowdel_liveness;
#[path = "medium_cell_visibility/issue_4524_static_cell_visibility.rs"]
mod issue_4524_static_cell_visibility;
