//! EXPLAIN resolution, tie rules, UDT registry, verdict fixtures (issue #4193).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[cfg(any(
    all(feature = "write-support", feature = "cli-helpers"),
    feature = "write-support"
))]
#[path = "support/datasets_root.rs"]
mod datasets_root;

#[path = "medium_explain/issue_4193_review_fixes.rs"]
mod issue_4193_review_fixes;
#[path = "medium_explain/issue_4193_tie_rules.rs"]
mod issue_4193_tie_rules;
#[path = "medium_explain/issue_4193_traced_equals_untraced.rs"]
mod issue_4193_traced_equals_untraced;
#[path = "medium_explain/issue_4193_udt_registry.rs"]
mod issue_4193_udt_registry;
#[path = "medium_explain/issue_4193_verdict_fixtures.rs"]
mod issue_4193_verdict_fixtures;
