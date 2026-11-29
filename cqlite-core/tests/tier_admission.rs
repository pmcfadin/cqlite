//! Tier admission guards of the S/M/L pipeline (issue #4259, tasks 1.4 and 1.5).
//!
//! * The shared fixture helpers (`support/datasets_root.rs`, `test-data/support/fixture_roots.rs`) REFUSE
//!   under `CQLITE_TIER=small`, naming the helper and the calling line, and are unchanged otherwise.
//! * `support/proptest_cfg.rs` is deterministic: with no env it returns the same committed seed and case count
//!   every call; `large` honours a seed variable; `small`/`medium` refuse one, naming it.
//!
//! The refusals are proven in a SUBPROCESS of this very test binary (the `#[ignore]`d `probe` test run with
//! `CQLITE_TIER` set only on the child), never by `set_var` in this multi-threaded process. This binary spawns
//! a process, so it is registered as medium, not S.

#[path = "support/datasets_root.rs"]
mod datasets_root;
#[path = "support/proptest_cfg.rs"]
mod proptest_cfg;

use std::process::Command;

const PROBE_ENV: &str = "CQLITE_4259_PROBE";
const HELPERS: &[&str] = &[
    "fixture_roots::datasets_root",
    "fixture_roots::datasets_root_if_present",
    "fixture_roots::sstables_root",
    "datasets_root::sstables_root_candidates",
    "datasets_root::sstables_root_for_table",
    "datasets_root::resolve_table_generation_dir",
    "datasets_root::describe_roots",
    "datasets_root::describe_search",
    "fixture_roots::schemas_root_resolved",
    "fixture_roots::schemas_root",
    "fixture_roots::schema_path",
    "datasets_root::schema_path",
];

/// Child-side: call the helper named by `CQLITE_4259_PROBE`. Ignored so it only runs when the parent asks.
#[test]
#[ignore = "subprocess probe driven by helpers_refuse_under_small_and_are_unchanged_otherwise"]
fn probe() {
    let which = std::env::var(PROBE_ENV).expect("probe needs CQLITE_4259_PROBE");
    match which.as_str() {
        "fixture_roots::datasets_root" => drop(datasets_root::fixture_roots::datasets_root()),
        "fixture_roots::datasets_root_if_present" => {
            drop(datasets_root::fixture_roots::datasets_root_if_present())
        }
        "fixture_roots::sstables_root" => drop(datasets_root::fixture_roots::sstables_root()),
        "datasets_root::sstables_root_candidates" => {
            drop(datasets_root::sstables_root_candidates())
        }
        "datasets_root::sstables_root_for_table" => {
            drop(datasets_root::sstables_root_for_table("ks", "tbl"))
        }
        "datasets_root::resolve_table_generation_dir" => {
            drop(datasets_root::resolve_table_generation_dir("ks", "tbl"))
        }
        "datasets_root::describe_roots" => drop(datasets_root::describe_roots()),
        "datasets_root::describe_search" => drop(datasets_root::describe_search("ks", "tbl")),
        "fixture_roots::schemas_root_resolved" => {
            drop(datasets_root::fixture_roots::schemas_root_resolved())
        }
        "fixture_roots::schemas_root" => drop(datasets_root::fixture_roots::schemas_root()),
        "fixture_roots::schema_path" => {
            drop(datasets_root::fixture_roots::schema_path("basic-types.cql"))
        }
        "datasets_root::schema_path" => drop(datasets_root::schema_path("basic-types.cql")),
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

#[test]
fn refusal_is_a_pure_decision_of_the_raw_tier() {
    use datasets_root::fixture_roots::tier_guard::refusal_for;
    let at = std::panic::Location::caller();
    for small in ["small", " Small ", "SMALL"] {
        assert!(
            refusal_for(Some(small.as_ref()), "h", at).is_some(),
            "{small:?} is the small tier"
        );
    }
    for other in [
        None,
        Some("medium"),
        Some("large"),
        Some("campaign"),
        Some(""),
        Some("smaller"),
    ] {
        assert!(
            refusal_for(other.map(AsRef::as_ref), "h", at).is_none(),
            "{other:?} must not refuse"
        );
    }
}

// ---- proptest_cfg determinism (task 1.5) ----

#[test]
fn no_env_gives_the_same_committed_seed_and_config() {
    let a = proptest_cfg::resolve("laws", None, None, None, None).expect("no env resolves");
    let b = proptest_cfg::resolve("laws", None, None, None, None).expect("no env resolves");
    assert_eq!(a, b, "two calls with no env must agree");
    assert_eq!(a.1, proptest_cfg::PR_TIER_CASES);
    assert!(
        proptest_cfg::COMMITTED_SEEDS.contains(&a.0),
        "the seed comes from the committed set"
    );
    // Same tier-unset answer for the S and M tiers: they differ only in refusing overrides.
    assert_eq!(
        a,
        proptest_cfg::resolve("laws", Some("small"), None, None, None).unwrap()
    );
    assert_eq!(
        a,
        proptest_cfg::resolve("laws", Some("medium"), None, None, None).unwrap()
    );
    // The real config() with whatever ambient env agrees with itself too when no override is set.
    if [
        "CQLITE_TIER",
        "LAWS_SEED",
        "PROPTEST_RNG_SEED",
        "PROPTEST_CASES",
    ]
    .iter()
    .all(|k| std::env::var_os(k).is_none())
    {
        let (x, y) = (proptest_cfg::config("laws"), proptest_cfg::config("laws"));
        assert_eq!(
            (x.cases, format!("{:?}", x.rng_seed)),
            (y.cases, format!("{:?}", y.rng_seed))
        );
    }
}

#[test]
fn large_and_campaign_honour_a_seed_and_case_count() {
    for tier in ["large", "campaign", "LARGE"] {
        let r = proptest_cfg::resolve("laws", Some(tier), Some("12345"), None, Some("20000"));
        assert_eq!(r, Ok((12345, 20000)), "tier {tier}");
    }
    assert_eq!(
        proptest_cfg::resolve("laws", Some("large"), None, Some("7"), None),
        Ok((7, proptest_cfg::PR_TIER_CASES))
    );
    // A local rerun (tier unset) keeps the documented `LAWS_SEED=n PROPTEST_CASES=c` recipe.
    assert_eq!(
        proptest_cfg::resolve("laws", None, Some("9"), None, Some("5")),
        Ok((9, 5))
    );
    assert!(
        proptest_cfg::resolve("laws", Some("large"), Some("nope"), None, None)
            .unwrap_err()
            .contains("LAWS_SEED")
    );
}

#[test]
fn small_and_medium_refuse_any_override_naming_the_variable() {
    for tier in ["small", "medium"] {
        for (args, var) in [
            ((Some("1"), None, None), "LAWS_SEED"),
            ((None, Some("1"), None), "PROPTEST_RNG_SEED"),
            ((None, None, Some("1000")), "PROPTEST_CASES"),
        ] {
            let err =
                proptest_cfg::resolve("laws", Some(tier), args.0, args.1, args.2).unwrap_err();
            assert!(
                err.contains(var) && err.contains(&format!("CQLITE_TIER={tier}")),
                "{tier}/{var}: {err}"
            );
        }
    }
    // Blank is "unset", not an override.
    assert!(proptest_cfg::resolve("laws", Some("medium"), Some("  "), None, Some("")).is_ok());
}

#[test]
fn an_unknown_tier_is_refused_naming_the_value() {
    for bad in ["smal", "Mediumm", "l arge", "ci"] {
        let err = proptest_cfg::resolve("laws", Some(bad), None, None, None).unwrap_err();
        assert!(
            err.contains(&format!("{:?}", bad.to_ascii_lowercase())) && err.contains("CQLITE_TIER"),
            "{bad}: {err}"
        );
    }
    // Even with an override variable: the tier is validated first.
    assert!(proptest_cfg::resolve("laws", Some("smal"), Some("1"), None, None).is_err());
    for good in ["small", "medium", "large", "campaign", "  Large "] {
        assert!(
            proptest_cfg::resolve("laws", Some(good), None, None, None).is_ok(),
            "{good}"
        );
    }
}

#[test]
fn the_rerun_hint_for_a_refused_tier_says_to_unset_the_tier() {
    for tier in [Some("small"), Some("medium"), Some(" Medium ")] {
        assert!(proptest_cfg::rerun_hint(tier, 5, 64)
            .contains("unset CQLITE_TIER (or set CQLITE_TIER=large) and run LAWS_SEED=5"));
    }
    for tier in [None, Some("large"), Some("campaign")] {
        let h = proptest_cfg::rerun_hint(tier, 5, 64);
        assert!(
            !h.contains("unset CQLITE_TIER") && h.contains("(rerun: LAWS_SEED=5 PROPTEST_CASES=64"),
            "{h}"
        );
    }
}

#[test]
fn distinct_groups_may_pick_distinct_committed_seeds_but_each_is_stable() {
    for name in ["reconcile-laws", "reconcile-ties", "uuid_order_preserved"] {
        assert_eq!(
            proptest_cfg::committed_seed(name),
            proptest_cfg::committed_seed(name)
        );
    }
}
