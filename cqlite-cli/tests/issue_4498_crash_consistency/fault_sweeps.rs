//! The L-tier tests of the #4498 harness (the full sweeps, the #4529 CassandraStrict sweeps at 10-13 s under
//! parallel load, and the release-build scan) (see `large_crash_consistency.rs`).
#![allow(dead_code, unused_imports)]

include!("../support/crash_consistency_harness.rs");

// The sweep reads `strict_publish`, shared with the M binary's module tree.
#[path = "strict_publish.rs"]
mod strict_publish;

#[test]
fn rebuild_survives_a_fault_at_every_boundary() {
    check(Verb::Rebuild, Scope::Enforced, fixtures());
}

#[test]
fn salvage_survives_a_fault_at_every_boundary() {
    check(Verb::Salvage, Scope::Enforced, fixtures());
}

#[test]
fn issue_4529_cassandra_discoverable_partial_sets_rebuild() {
    check(Verb::Rebuild, Scope::CassandraStrict, fixtures());
}

#[test]
fn issue_4529_cassandra_discoverable_partial_sets_salvage() {
    check(Verb::Salvage, Scope::CassandraStrict, fixtures());
}

// ---- AC7: the shipped CLI contains no fault hook ----------------------------------------

/// Env-var names of the fault protocol (`tests/support/crash_fault_shim.c`). The product has no
/// fault code at all (the shim interposes libc from outside), so none of these may appear in
/// the `cqlite` binary. A hook added to the product later would have to read some env var or
/// name a symbol; the scan catches the protocol names, and the positive control proves the scan
/// CAN see them (it finds them in the shim itself).
const HOOK_MARKERS: &[&str] = &[
    "CQLITE_FAULT_ROOT",
    "CQLITE_FAULT_AT",
    "CQLITE_FAULT_MODE",
    "CQLITE_FAULT_LOG",
    "crash_fault_shim",
];

fn contains(haystack: &[u8], needle: &str) -> bool {
    let n = needle.as_bytes();
    haystack.windows(n.len()).any(|w| w == n)
}

fn assert_no_markers(bin: &Path) {
    let bytes = std::fs::read(bin).unwrap_or_else(|e| panic!("read {}: {e}", bin.display()));
    for m in HOOK_MARKERS {
        assert!(
            !contains(&bytes, m),
            "{} contains fault-hook marker {m:?}",
            bin.display()
        );
    }
}

/// The RELEASE `cqlite` the AC7 scan reads, resolved deterministically and never skipped:
/// 1. `CQLITE_RELEASE_CLI_BINARY` (a CI job that already built it), else
/// 2. `<target dir>/release/cqlite` built NOW with `cargo build --release -p cqlite-cli --bin
///    cqlite` (incremental after the first build; default features = what ships).
fn release_cli_binary() -> PathBuf {
    if let Ok(p) = std::env::var("CQLITE_RELEASE_CLI_BINARY") {
        let p = PathBuf::from(p);
        assert!(
            p.is_file(),
            "CQLITE_RELEASE_CLI_BINARY={} is not a file",
            p.display()
        );
        return p;
    }
    let cli = PathBuf::from(env!("CARGO_BIN_EXE_cqlite"));
    // <target>/<profile>/cqlite -> <target>
    let target = cli
        .parent()
        .and_then(Path::parent)
        .expect("CARGO_BIN_EXE_cqlite has a target dir")
        .to_path_buf();
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .args(["build", "--release", "-p", "cqlite-cli", "--bin", "cqlite"])
        .env("CARGO_TARGET_DIR", &target)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .unwrap_or_else(|e| panic!("AC7: could not run cargo to build the release CLI: {e}"));
    assert!(
        status.success(),
        "AC7: `cargo build --release -p cqlite-cli --bin cqlite` failed; set \
         CQLITE_RELEASE_CLI_BINARY to a release build to skip building"
    );
    let bin = target.join("release").join("cqlite");
    assert!(
        bin.is_file(),
        "AC7: release CLI not found at {} after building",
        bin.display()
    );
    bin
}

#[test]
fn shipped_cli_contains_no_fault_hook() {
    // Positive control: the scan must find every marker in the shim, or it proves nothing.
    let shim_bytes = std::fs::read(shim()).expect("read shim");
    for m in HOOK_MARKERS.iter().filter(|m| **m != "crash_fault_shim") {
        assert!(
            contains(&shim_bytes, m),
            "scan positive control: {m} not found in the shim"
        );
    }
    // The CLI under test (test profile) AND the release build: both MANDATORY.
    assert_no_markers(&PathBuf::from(env!("CARGO_BIN_EXE_cqlite")));
    assert_no_markers(&release_cli_binary());
}
