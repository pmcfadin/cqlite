//! Column-decode error surface and range-marker refusal (issue #3721).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[path = "support/datasets_root.rs"]
mod datasets_root;

#[path = "medium_column_decode_surface/issue_3721_column_decode_error_surface.rs"]
mod issue_3721_column_decode_error_surface;
#[path = "medium_column_decode_surface/issue_3721_range_marker_refusal_surface.rs"]
mod issue_3721_range_marker_refusal_surface;
