//! S-tier admission guard for shared test helpers (issue #4259, OpenSpec change `testing-pipeline`, D3).
//!
//! An S ("small") test is hermetic and in-process: it reads no committed Cassandra fixture and spawns no
//! process. The S lane runs with `CQLITE_TIER=small` (and `CQLITE_DATASETS_ROOT` unset), and every shared
//! helper that reaches a fixture or spawns the CLI calls [`refuse_under_small`] first, so a test registered
//! as S that uses one fails loudly, naming the helper AND the calling test line (`#[track_caller]`).
//!
//! Outside `CQLITE_TIER=small` (unset, `medium`, `large`, `campaign`, anything else) the guard is a no-op:
//! behaviour of every helper is unchanged. The decision is a PURE function of the raw value
//! ([`refusal_for`]) so it is testable without `set_var`, which would race the other tests of a binary.
//!
//! Included with `#[path = ".../test-data/support/tier_guard.rs"] mod tier_guard;` (a self-contained file).
#![allow(dead_code)]

use std::ffi::OsStr;
use std::panic::Location;

/// The environment variable that names the running tier (`small`, `medium`, `large`, `campaign`).
pub const TIER_ENV: &str = "CQLITE_TIER";

/// PURE: the refusal message when `raw_tier` is `small` (surrounding whitespace and ASCII case ignored),
/// else `None`. `what` names the refused helper; `at` is the caller's location.
pub fn refusal_for(raw_tier: Option<&OsStr>, what: &str, at: &Location<'_>) -> Option<String> {
    let raw = raw_tier?;
    // Fail closed: a non-UTF-8 tier value cannot be proven not to be `small`, so it refuses.
    let shown = match raw.to_str() {
        Some(t) if !t.trim().eq_ignore_ascii_case("small") => return None,
        Some(_) => "small".to_string(),
        None => format!("{raw:?} (non-UTF-8; refused fail-closed)"),
    };
    Some(format!(
        "{TIER_ENV}={shown}: `{what}` is refused in an S (small) test (S tests are hermetic: no committed \
         fixtures, no spawned processes); called from {}:{}:{}. Register this test as medium in \
         test-data/test-tiers.yml, or stop using the fixture/CLI.",
        at.file(),
        at.line(),
        at.column()
    ))
}

/// Panic with a message naming `what` and the caller when `CQLITE_TIER=small`; otherwise do nothing.
#[track_caller]
pub fn refuse_under_small(what: &str) {
    let raw = std::env::var_os(TIER_ENV);
    if let Some(msg) = refusal_for(raw.as_deref(), what, Location::caller()) {
        panic!("{msg}");
    }
}
