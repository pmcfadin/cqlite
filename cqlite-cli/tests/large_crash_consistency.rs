//! Issue #4498 / #4259 task 2.6 — the L-tier half of the crash-consistency harness.
//!
//! Holds the five tests the duration rules place in L (over 10 s each): the two full
//! fault-at-every-boundary sweeps (about 23 s each), the two #4529 CassandraStrict sweeps (4-13 s,
//! over 10 s under parallel load) and the release-build fault-hook scan (a cold `cargo build --release`,
//! minutes). The fast cases stay in `issue_4498_crash_consistency` (M). Both
//! binaries `include!` the same harness body, `tests/support/crash_consistency_harness.rs`.

// Same platform/feature gate as `issue_4498_crash_consistency`.
#![cfg(all(
    feature = "write-support",
    not(feature = "tombstones"),
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]

#[path = "issue_4498_crash_consistency/fault_sweeps.rs"]
mod issue_4498_fault_sweeps;
