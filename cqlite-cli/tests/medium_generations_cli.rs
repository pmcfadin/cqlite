//! Generation module through the compiled CLI: compact, explain/find/diagnose/diff, rebuild and salvage (issue #4626).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-part2.md.

#[cfg(feature = "write-support")]
#[path = "../../cqlite-core/tests/support/datasets_root.rs"]
mod datasets_root;
#[cfg(feature = "write-support")]
#[path = "../../cqlite-core/tests/support/generation_fixtures.rs"]
mod generation_fixtures;

#[path = "medium_generations_cli/compact_schema_selection.rs"]
mod compact_schema_selection;
#[path = "medium_generations_cli/compact_schema_types.rs"]
mod compact_schema_types;
#[path = "medium_generations_cli/compact_schema_udt.rs"]
mod compact_schema_udt;
#[path = "medium_generations_cli/issue_4626_compact_generations.rs"]
mod issue_4626_compact_generations;
#[path = "medium_generations_cli/issue_4626_forensics_generations.rs"]
mod issue_4626_forensics_generations;
#[path = "medium_generations_cli/issue_4626_rebuild_salvage_generations.rs"]
mod issue_4626_rebuild_salvage_generations;
