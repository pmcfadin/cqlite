//! Shared proptest harness configuration (issue #4497; reusable by #4257).
//!
//! * **Bounded PR tier, higher-volume nightly.** The case count is [`PR_TIER_CASES`]
//!   unless `PROPTEST_CASES` overrides it; the nightly sweep sets that variable
//!   (`.github/workflows/gate.yml (job `property-laws-sweep`)`).
//! * **Deterministic (issue #4259, spec "S and M are deterministic").** With no seed given the run uses a
//!   COMMITTED seed from [`COMMITTED_SEEDS`] (picked by a stable hash of the property-group name), never the
//!   clock: two runs execute identical cases. `LAWS_SEED` (or `PROPTEST_RNG_SEED`) chooses a seed and
//!   `PROPTEST_CASES` raises the case count only when `CQLITE_TIER` is `large` or `campaign`, or unset (a
//!   developer's local rerun). Under `CQLITE_TIER=small` or `medium` any of those variables REFUSES to start,
//!   naming the variable. The seed is printed: the libtest harness only shows captured output for a FAILING
//!   test, so a failure always carries the line
//!   `[<name>] seed=<n> cases=<c> (rerun: LAWS_SEED=<n> PROPTEST_CASES=<c> ...)`.
//! * **Regression files.** proptest persists a failing case as a `cc <hex>` line under
//!   `cqlite-core/proptest-regressions/`; those files are committed and replayed first.
//!
//! Included by `#[path]` from both the in-crate reconcile laws and the integration
//! byte-comparable test, so there is exactly one copy.
#![allow(dead_code)]

use proptest::test_runner::{Config, RngAlgorithm, RngSeed};

/// Cases per property on a PR (fixed and small: the property suite shares the gate's budget).
pub const PR_TIER_CASES: u32 = 64;

/// The committed seed set: a property group runs the seed `COMMITTED_SEEDS[fnv1a(name) % len]`. Changing
/// this list changes which cases every PR run executes, so it is a reviewed diff.
pub const COMMITTED_SEEDS: [u64; 4] = [0x4259_0001, 0x4259_0002, 0x4259_0003, 0x4259_0004];

pub const TIER_ENV: &str = "CQLITE_TIER";
pub const SEED_ENV: &str = "LAWS_SEED";
pub const RNG_SEED_ENV: &str = "PROPTEST_RNG_SEED";
pub const CASES_ENV: &str = "PROPTEST_CASES";

/// The committed seed for property group `name` (stable across runs, machines and Rust versions).
pub fn committed_seed(name: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.bytes() {
        h = (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    COMMITTED_SEEDS[(h % COMMITTED_SEEDS.len() as u64) as usize]
}

fn set(v: Option<&str>) -> Option<&str> {
    v.map(str::trim).filter(|s| !s.is_empty())
}

/// PURE resolution of `(seed, cases)` from the raw tier and override values (no environment access, so it is
/// testable without `set_var`). `Err` names the offending variable.
pub fn resolve(
    name: &str,
    tier: Option<&str>,
    laws_seed: Option<&str>,
    rng_seed: Option<&str>,
    cases: Option<&str>,
) -> Result<(u64, u32), String> {
    let tier = set(tier).map(str::to_ascii_lowercase);
    if let Some(t) = tier.as_deref() {
        if !matches!(t, "small" | "medium" | "large" | "campaign") {
            return Err(format!(
                "[{name}] {TIER_ENV}={t:?} is not a tier: the only valid values are small, medium, large, campaign (or unset)"
            ));
        }
    }
    let overrides = [
        (SEED_ENV, set(laws_seed)),
        (RNG_SEED_ENV, set(rng_seed)),
        (CASES_ENV, set(cases)),
    ];
    if matches!(tier.as_deref(), Some("small" | "medium")) {
        if let Some((var, _)) = overrides.iter().find(|(_, v)| v.is_some()) {
            return Err(format!(
                "[{name}] {var} is set while {TIER_ENV}={}: S and M property tests are deterministic and \
                 refuse a seed or case-count override (only large or campaign may set one); unset {var}",
                tier.as_deref().unwrap_or_default()
            ));
        }
    }
    let seed = match set(laws_seed)
        .map(|v| (SEED_ENV, v))
        .or(set(rng_seed).map(|v| (RNG_SEED_ENV, v)))
    {
        Some((var, v)) => v
            .parse::<u64>()
            .map_err(|_| format!("[{name}] {var}={v:?} is not a u64 seed"))?,
        None => committed_seed(name),
    };
    let cases = match set(cases) {
        Some(v) => v
            .parse::<u32>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| format!("[{name}] {CASES_ENV}={v:?} is not a positive integer"))?,
        None => PR_TIER_CASES,
    };
    Ok((seed, cases))
}

/// The `seed=... cases=... (rerun: ...)` line. Under `small`/`medium` a bare `LAWS_SEED=n` rerun would be
/// REFUSED, so the hint says to unset (or raise) the tier first.
pub fn rerun_hint(tier: Option<&str>, seed: u64, cases: u32) -> String {
    let pre = match tier.map(|t| t.trim().to_ascii_lowercase()).as_deref() {
        Some("small" | "medium") => "unset CQLITE_TIER (or set CQLITE_TIER=large) and run ",
        _ => "",
    };
    format!("seed={seed} cases={cases} (rerun: {pre}LAWS_SEED={seed} PROPTEST_CASES={cases} cargo test ...)")
}

/// The `proptest!` config for property group `name`; prints the seed (see module docs). Panics (refusing to
/// start) when [`resolve`] refuses.
pub fn config(name: &str) -> Config {
    // A non-UTF-8 value is kept (lossily) rather than treated as unset, so it is refused, not ignored.
    let get = |k: &str| std::env::var_os(k).map(|v| v.to_string_lossy().into_owned());
    let tier = get(TIER_ENV);
    let (seed, cases) = resolve(
        name,
        tier.as_deref(),
        get(SEED_ENV).as_deref(),
        get(RNG_SEED_ENV).as_deref(),
        get(CASES_ENV).as_deref(),
    )
    .unwrap_or_else(|e| panic!("{e}"));
    eprintln!("[{name}] {}", rerun_hint(tier.as_deref(), seed, cases));
    Config {
        cases,
        rng_algorithm: RngAlgorithm::default(),
        rng_seed: RngSeed::Fixed(seed),
        ..Config::default()
    }
}
