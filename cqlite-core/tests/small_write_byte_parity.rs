//! Writer byte parity: promoted-index headers, compression write guard, row-tombstone column subsets, TTL cell local deletion time, collection round trip (issues #1186, #993, #1406, #717, #1538, #2035).
//!
//! Themed binary (issue #4259 task 2.2): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-small-a.md.

#[path = "small_write_byte_parity/issue_1186_promoted_index_clustering_prefix_parity.rs"]
mod issue_1186_promoted_index_clustering_prefix_parity;
#[path = "small_write_byte_parity/issue_1186_promoted_index_marker_bound_kind_parity.rs"]
mod issue_1186_promoted_index_marker_bound_kind_parity;
#[path = "small_write_byte_parity/issue_1406_compression_write_guard.rs"]
mod issue_1406_compression_write_guard;
#[path = "small_write_byte_parity/issue_1538_ttl_cell_ldt_parity.rs"]
mod issue_1538_ttl_cell_ldt_parity;
#[path = "small_write_byte_parity/issue_2035_collection_roundtrip.rs"]
mod issue_2035_collection_roundtrip;
#[path = "small_write_byte_parity/issue_717_row_tombstone_columns_subset.rs"]
mod issue_717_row_tombstone_columns_subset;
#[path = "small_write_byte_parity/issue_993_promoted_index_parity.rs"]
mod issue_993_promoted_index_parity;
