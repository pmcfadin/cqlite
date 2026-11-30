//! SSTable component readers: Filter.db, Summary.db, Statistics row counts, snapshot completeness, verify integrity (issues #4572, #4573, #1325, #2295, #1283).
//!
//! Themed binary (issue #4259 task 2.2): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-small-a.md.

#[path = "support/datasets_root.rs"]
mod datasets_root;

#[path = "medium_sstable_components/issue_1283_integrity_single_source.rs"]
mod issue_1283_integrity_single_source;
#[path = "medium_sstable_components/issue_1325_nb_rowstatistics_counts.rs"]
mod issue_1325_nb_rowstatistics_counts;
#[path = "medium_sstable_components/issue_2295_snapshot_component_completeness.rs"]
mod issue_2295_snapshot_component_completeness;
#[path = "medium_sstable_components/issue_4572_empty_filter_db.rs"]
mod issue_4572_empty_filter_db;
#[path = "medium_sstable_components/issue_4573_summary_entries_size.rs"]
mod issue_4573_summary_entries_size;
