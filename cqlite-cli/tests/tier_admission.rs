//! Tier admission guards for the CLI test helpers (issue #4259, task 1.4).
//!
//! `tests/common/mod.rs` (fixture helpers) and `tests/test_helpers.rs` (CLI spawn helpers) REFUSE under
//! `CQLITE_TIER=small`, naming the helper and the calling line, and behave as before otherwise.
//!
//! The refusals are proven in a SUBPROCESS of this test binary (the `#[ignore]`d `probe` test, run with
//! `CQLITE_TIER` set only on the child), never by `set_var` in this multi-threaded process. It spawns a
//! process and the CLI, so it is registered as medium.

mod common;
#[allow(dead_code)] // this binary exercises only the spawn helpers of the shared module
#[path = "test_helpers.rs"]
mod test_helpers;

use std::process::Command;

const PROBE_ENV: &str = "CQLITE_4259_PROBE";
const HELPERS: &[&str] = &[
    "cli common::datasets_root",
    "cli common::schemas_dir",
    "cli common::find_simple_table_data_db",
    "cli test_helpers::cqlite_bin",
    "cli test_helpers::run_cli",
    "cli test_helpers::run_cli_with_timeout",
];

#[test]
#[ignore = "subprocess probe driven by helpers_refuse_under_small_and_are_unchanged_otherwise"]
fn probe() {
    let which = std::env::var(PROBE_ENV).expect("probe needs CQLITE_4259_PROBE");
    match which.as_str() {
        "cli common::datasets_root" => drop(common::datasets_root()),
        "cli common::schemas_dir" => drop(common::schemas_dir()),
        "cli common::find_simple_table_data_db" => drop(common::find_simple_table_data_db()),
        "cli test_helpers::cqlite_bin" => drop(test_helpers::cqlite_bin()),
        "cli test_helpers::run_cli" => assert!(test_helpers::run_cli(&["--version"])
            .expect("spawn")
            .status
            .success()),
        "cli test_helpers::run_cli_with_timeout" => assert!(test_helpers::run_cli_with_timeout(
            &["--version"],
            std::time::Duration::from_secs(30)
        )
        .expect("spawn")
        .status
        .success()),
        other => panic!("unknown probe {other}"),
    }
}

fn run_probe(which: &str, tier: Option<&str>) -> (bool, String) {
    let mut cmd = Command::new(std::env::current_exe().expect("current_exe"));
    cmd.args([
        "--ignored",
        "--exact",
        "probe",
        "--nocapture",
        "--test-threads=1",
    ])
    .env(PROBE_ENV, which)
    .env_remove("CQLITE_TIER");
    if let Some(t) = tier {
        cmd.env("CQLITE_TIER", t);
    }
    let out = cmd.output().expect("spawn the probe subprocess");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn helpers_refuse_under_small_and_are_unchanged_otherwise() {
    for helper in HELPERS {
        let (ok, text) = run_probe(helper, Some("small"));
        assert!(
            !ok,
            "{helper} must refuse under CQLITE_TIER=small; output: {text}"
        );
        assert!(
            text.contains(&format!("`{helper}`")),
            "refusal names the helper {helper}; got: {text}"
        );
        assert!(
            text.contains("tier_admission.rs:"),
            "refusal names the calling file:line for {helper}; got: {text}"
        );
        for tier in [None, Some("medium"), Some("large")] {
            let (ok, text) = run_probe(helper, tier);
            assert!(
                ok,
                "{helper} must be unchanged under tier {tier:?}; output: {text}"
            );
        }
    }
}
