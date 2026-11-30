//! UUID clustering-key order, separator bytes and slices (issue #4531).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(any(
    feature = "write-support",
    all(
        feature = "state_machine",
        feature = "cli-helpers",
        feature = "lz4",
        not(feature = "tombstones")
    )
))]
#[path = "support/datasets_root.rs"]
mod datasets_root;

#[path = "medium_uuid_clustering/issue_4531_clustering_key_order.rs"]
mod issue_4531_clustering_key_order;
#[path = "medium_uuid_clustering/issue_4531_separator_bytes.rs"]
mod issue_4531_separator_bytes;
#[path = "medium_uuid_clustering/issue_4531_uuid_clustering_slice.rs"]
mod issue_4531_uuid_clustering_slice;
