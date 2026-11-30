//! Compaction and cross-generation reconcile: TTL/tombstone shadowing, static presence, dropped-column purge, budget honesty (issues #1535, #1743, #848, #1849, #883, #885, #850, #947, #921, #922, #1667).
//!
//! Themed binary (issue #4259 task 2.2): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-small-a.md.

#[path = "small_compaction_reconcile/issue_1535_writetime_ttl_tombstones.rs"]
mod issue_1535_writetime_ttl_tombstones;
#[path = "small_compaction_reconcile/issue_1667_budget_honesty.rs"]
mod issue_1667_budget_honesty;
#[path = "small_compaction_reconcile/issue_1743_row_ttl_expiring_cell.rs"]
mod issue_1743_row_ttl_expiring_cell;
#[path = "small_compaction_reconcile/issue_1849_multigen_tombstone_ttl_shadow.rs"]
mod issue_1849_multigen_tombstone_ttl_shadow;
#[path = "small_compaction_reconcile/issue_848_tombstone_beats_expiring_roundtrip.rs"]
mod issue_848_tombstone_beats_expiring_roundtrip;
#[path = "small_compaction_reconcile/issue_850_static_presence.rs"]
mod issue_850_static_presence;
#[path = "small_compaction_reconcile/issue_883_cross_generation_read_merge.rs"]
mod issue_883_cross_generation_read_merge;
#[path = "small_compaction_reconcile/issue_885_cross_generation_metadata_merge.rs"]
mod issue_885_cross_generation_metadata_merge;
#[path = "small_compaction_reconcile/issue_921_purge_decision_consistency.rs"]
mod issue_921_purge_decision_consistency;
#[path = "small_compaction_reconcile/issue_922_per_cell_dropped_purge.rs"]
mod issue_922_per_cell_dropped_purge;
#[path = "small_compaction_reconcile/issue_947_reconcile_parity.rs"]
mod issue_947_reconcile_parity;
