//! Generation module: next-id allocation, forensics and rebuild over Cassandra-written generation fixtures (issue #4626).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(feature = "write-support")]
#[path = "support/datasets_root.rs"]
mod datasets_root;
#[cfg(feature = "write-support")]
#[path = "support/generation_fixtures.rs"]
mod generation_fixtures;
#[cfg(feature = "write-support")]
#[path = "support/raw_dump.rs"]
mod raw_dump;

#[cfg(feature = "write-support")]
#[path = "medium_generations/issue_4774_cell_fidelity.rs"]
mod issue_4774_cell_fidelity;
#[path = "medium_generations/issue_4626_forensics_core.rs"]
mod issue_4626_forensics_core;
#[path = "medium_generations/issue_4626_rebuild_generations.rs"]
mod issue_4626_rebuild_generations;
#[path = "medium_generations/issue_4626_write_engine_ids.rs"]
mod issue_4626_write_engine_ids;
