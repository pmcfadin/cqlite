//! Generation module: unresolved inputs and verify over generations (issue #4626).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/datasets_root.rs"]
mod datasets_root;
#[cfg(all(feature = "write-support", not(feature = "tombstones")))]
#[path = "support/generation_fixtures.rs"]
mod generation_fixtures;

#[path = "medium_generation_resolution/issue_4626_unresolved_inputs.rs"]
mod issue_4626_unresolved_inputs;
#[path = "medium_generation_resolution/issue_4626_verify_generation.rs"]
mod issue_4626_verify_generation;
