//! Single-source resolution of the `test-data/` roots used by tests and benches
//! (issues #3131 / #3148).
//!
//! # Why this file exists, and why it lives here
//!
//! Two distinct roots were historically conflated:
//!
//! | Root | Nature | Owner |
//! |------|--------|-------|
//! | `test-data/datasets` | **fetched, relocatable** binary corpus (`fetch-datasets.sh`) | `CQLITE_DATASETS_ROOT` |
//! | `test-data/schemas`  | **committed source** (23 files incl. `legacy/`, `udts/`) | the checkout |
//!
//! Four independently-written call sites used to derive the *schemas* root from the
//! *datasets* root by climbing `..` (`datasets_root().join("../schemas")`). That is
//! wrong in two ways:
//!
//! 1. It makes committed source's location depend on an env var whose entire purpose
//!    is to point at *relocatable fetched data*. A machine whose corpus lives at
//!    `/data/datasets` then needs a `/data/schemas` that no `git checkout` ever
//!    creates — the #3131 failure ("no single `CQLITE_DATASETS_ROOT` works").
//! 2. `join("..")` is **not** a lexical parent at the syscall level: the kernel
//!    resolves `datasets/..` against the *symlink target's* parent. So
//!    `ln -s <checkout>/test-data/datasets /data/datasets` makes
//!    `/data/datasets/../schemas` silently resolve to `<checkout>/test-data/schemas`,
//!    while a real `/data/datasets` directory resolves to `/data/schemas`. Two
//!    visually identical layouts, opposite outcomes, no error explaining why
//!    (#3148, "the symlink trap").
//!
//! **Owner decision (#3148 AC (h), proposed fix 4): the schemas root is resolved
//! CHECKOUT-RELATIVE, never from `CQLITE_DATASETS_ROOT`.** A checkout always has
//! these files, so the failure mode is structurally impossible and the symlink trap
//! disappears rather than being papered over — nothing here climbs `..` from the
//! datasets root, so there is nothing left to mis-resolve.
//!
//! # Two rules that keep the resolution honest
//!
//! * **The checkout is identified by a checkout MARKER, not by the fixtures.** Keying
//!   the ancestor walk on `test-data/schemas` looked convenient and was wrong: a sparse
//!   checkout, or a worktree created *inside* another checkout, would skip past its own
//!   root and silently resolve BOTH roots to the OUTER checkout's `test-data` —
//!   wrong-but-existing fixtures, reported as `Checkout`, no warning. That is exactly
//!   the failure class this module exists to eliminate, so the walk keys on the
//!   workspace-root `Cargo.toml` (the nearest ancestor manifest declaring
//!   `[workspace]`) and a missing `test-data/schemas` under it fails LOUDLY at
//!   [`schema_path`] instead of being papered over by a neighbour's copy.
//! * **A `CQLITE_SCHEMAS_ROOT` override MUST be absolute.** A *relative* override is
//!   rejected fail-closed rather than resolved, because it cannot mean the same thing on
//!   both sides of the contract: `scripts/agent-gate.sh` evaluates it with CWD =
//!   repository root, while cargo runs each test binary with CWD = the *package*
//!   directory. A relative value therefore let the gate stamp
//!   `schemas: 6/6 … under packaged/schemas` while the tests silently read the
//!   checkout's schemas — the block certifying root A for a run that used root B, i.e.
//!   the "positively misleading `STATUS: OK`" defect of #3148 reintroduced by its own
//!   fix. Rejecting relative values removes the one input class on which the two
//!   mirrors could not possibly agree.
//!
//! To be precise about how strong that guarantee is: the shell mirror in
//! `scripts/agent-gate.sh` and this module are two HAND-WRITTEN implementations kept
//! EQUIVALENT and PINNED BY SELF-TESTS — not equivalent by construction. They have been
//! walked case by case over the whole input table (unset / `""` / whitespace-only /
//! `"  /abs  "` / absolute-non-dir / absolute-dir / relative) and agree on every one, and
//! `scripts/tests/test_agent_gate_schemas_preflight.sh` asserts each case against the real
//! gate. Claiming "by construction" would be exactly the unearned reassurance that stops
//! the next reader from re-checking after a change to either side.
//!
//! This file is deliberately hosted under `test-data/` rather than inside either
//! crate: it encodes the layout of `test-data/` itself, it is owned by neither
//! `cqlite-core` nor `cqlite-cli`, and the include path is symmetric (`../../` from
//! any `<crate>/tests/` or `<crate>/benches/` directory). It is pulled in with
//! `#[path = "…/test-data/support/fixture_roots.rs"] mod fixture_roots;`, so it
//! compiles into each consuming test/bench target with no new crate or dependency.
//!
//! # The `datasets_root()` contract (#3148 AC (e))
//!
//! There is ONE resolution rule with TWO documented shapes. The distinction is a
//! real, deliberate behavioral choice — not an accident:
//!
//! * [`datasets_root()`] — **infallible**, with a checkout-relative fallback when
//!   `CQLITE_DATASETS_ROOT` is unset. For benches and for tests that *must* have the
//!   corpus: they proceed and fail later with an actionable per-fixture message. This
//!   is the shape that lets `cargo bench` work from a plain checkout with no env setup.
//! * [`datasets_root_if_present()`] — **fallible**, `Some` only when
//!   `CQLITE_DATASETS_ROOT` is set AND names a directory; **no checkout fallback**.
//!   For SKIP-gated tests: with no env var they must skip, not silently run against
//!   the checkout's ~19 committed byte-parity reference files (which do not contain
//!   the canonical `test_basic` corpus) and report a 0-row pass.
//!
//! Both shapes derive from [`checkout_test_data_dir()`] and the same env var, so the
//! two cannot drift apart the way the three hand-written copies did.

#![allow(dead_code)]

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

/// S-tier admission guard (#4259): the env-reading dataset helpers below refuse under `CQLITE_TIER=small`.
#[path = "tier_guard.rs"]
pub mod tier_guard;

/// Environment override for the **fetched** dataset corpus.
pub const DATASETS_ROOT_ENV: &str = "CQLITE_DATASETS_ROOT";

/// Environment override for the **committed** schema fixtures. Exists only for
/// out-of-tree runs (a packaged corpus + schemas shipped together); the default is
/// checkout-relative and needs no environment at all.
pub const SCHEMAS_ROOT_ENV: &str = "CQLITE_SCHEMAS_ROOT";

/// How [`schemas_root_resolved`] arrived at its path — carried into panic messages so
/// an operator can tell an override apart from the checkout default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemasRootSource {
    /// `CQLITE_SCHEMAS_ROOT` was set, ABSOLUTE, and named a readable directory.
    EnvOverride,
    /// Checkout-relative: the `test-data/schemas` of the enclosing checkout.
    Checkout,
}

impl SchemasRootSource {
    /// `pub` because the failure message it composes is now ASSERTED by
    /// `cqlite-core/tests/issue_3148_fixture_roots_contract.rs` (#3148 requirement 5).
    pub fn describe(self) -> String {
        match self {
            Self::EnvOverride => format!("{SCHEMAS_ROOT_ENV} override"),
            Self::Checkout => format!(
                "checkout-relative (CARGO_MANIFEST_DIR={})",
                env!("CARGO_MANIFEST_DIR")
            ),
        }
    }
}

/// The raw OS value of an env var, or `None` when unset or empty.
///
/// `var_os`, deliberately — NOT `var` with a catch-all `_ => None` (roborev job 11, BLOCKER).
/// `std::env::var` maps a NON-UTF-8 value to `Err(NotUnicode)`, and collapsing that to `None`
/// made a malformed override silently resolve to the checkout while the Bash mirror validated
/// the same BYTE path as a legitimate override — the gate certifying one schemas root while
/// Rust used another. That is the same certify-A-use-B split already pinned for
/// control-character and relative values, so it must not survive as the third, unpinned
/// instance. Returning the `OsString` keeps the non-UTF-8 case REPRESENTABLE, so each consumer
/// makes an explicit decision about it instead of inheriting a lossy conversion.
///
/// Blankness is judged only where the value IS valid text; a non-UTF-8 value is never blank.
fn env_os(key: &str) -> Option<std::ffi::OsString> {
    match std::env::var_os(key) {
        Some(v) if !v.is_empty() => Some(v),
        _ => None,
    }
}

/// True when `p` is a regular file that can actually be OPENED for reading.
///
/// `Path::is_file()` alone answers the type question, not the permission question: a
/// mode-000 fixture is `is_file() == true` and then fails inside ingestion, bypassing the
/// actionable message this module exists to produce — and disagreeing with the gate's
/// `[ -f ] && [ -r ]` check, which is the drift the whole change is meant to prevent
/// (roborev job 8, finding 2). Both sides now answer "readable regular file".
pub fn readable_file(p: &Path) -> bool {
    p.is_file() && std::fs::File::open(p).is_ok()
}

/// The workspace root: the NEAREST ancestor of `CARGO_MANIFEST_DIR` whose `Cargo.toml`
/// declares `[workspace]`.
///
/// A checkout MARKER, deliberately — not the fixtures themselves. Keying the walk on
/// `test-data/schemas` (the first cut of this module) meant a sparse checkout or a
/// worktree nested inside another checkout resolved to the OUTER checkout's `test-data`:
/// wrong-but-existing fixtures, no warning. `[workspace]` is present in the repository
/// root manifest and absent from every member manifest, so the NEAREST match is the
/// enclosing checkout's own root — nesting depth and fixture presence are both irrelevant
/// to it.
///
/// KNOWN EXCEPTION: `fuzz/Cargo.toml` declares its own `[workspace]` (deliberately — the
/// fuzz crate is excluded from the main workspace, #1614), so a caller anchored inside
/// `fuzz/` would resolve `fuzz/test-data`, which does not exist. Benign: the outcome is a
/// LOUD failure naming that absent path, never a silent borrow of a wrong tree — and no
/// `#[path]`-including target lives under `fuzz/`. Named so the "nearest `[workspace]`"
/// rule is not read as exception-free.
pub fn workspace_root() -> Option<PathBuf> {
    workspace_root_from(Path::new(env!("CARGO_MANIFEST_DIR")))
}

/// [`workspace_root`] parameterized on the starting directory.
///
/// Split out purely so the marker rule has a DISCRIMINATING test: in a healthy checkout the
/// retired fixtures-keyed walk returns the same answer as the marker walk, so a test that
/// can only run from `CARGO_MANIFEST_DIR` still passes if the rule is reverted — an
/// assertion that cannot fail. Given an explicit start, a synthetic
/// `outer/{Cargo.toml,test-data/schemas}` + `outer/inner/{Cargo.toml,member}` layout
/// separates the two rules: the marker walk answers `outer/inner`, the fixtures-keyed walk
/// answers `outer`.
pub fn workspace_root_from(start: &Path) -> Option<PathBuf> {
    for ancestor in start.ancestors() {
        let manifest = ancestor.join("Cargo.toml");
        if let Ok(text) = std::fs::read_to_string(&manifest) {
            if text
                .lines()
                .any(|l| l.trim_start().starts_with("[workspace]"))
            {
                return Some(ancestor.to_path_buf());
            }
        }
    }
    None
}

/// The `test-data` directory of the enclosing checkout.
///
/// Anchored on [`workspace_root`]. The result is returned **whether or not it exists**,
/// so a checkout missing its fixtures fails LOUDLY at [`schema_path`] — naming its OWN
/// absolute path — rather than being silently satisfied by a neighbouring checkout's copy.
///
/// Falls back to the manifest's parent only when no `[workspace]` manifest is found at
/// all (not reachable from a cargo-built target in this repository). Both branches use
/// `Path::parent`/`join` on the absolute `CARGO_MANIFEST_DIR`, so no `..` component is
/// ever constructed and nothing handed to the kernel can be re-rooted by a symlink.
pub fn checkout_test_data_dir() -> PathBuf {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root =
        workspace_root().unwrap_or_else(|| manifest.parent().unwrap_or(manifest).to_path_buf());
    root.join("test-data")
}

/// The **fetched** dataset corpus root — infallible shape. See the module docs for
/// the contract; prefer [`datasets_root_if_present`] in a SKIP-gated test.
#[track_caller]
pub fn datasets_root() -> PathBuf {
    tier_guard::refuse_under_small("fixture_roots::datasets_root");
    resolve_datasets_root(env_os(DATASETS_ROOT_ENV).as_deref())
}

/// PURE form of [`datasets_root`] — the infallible shape, parameterized on the raw value.
///
/// Factored for the same reason as [`resolve_schemas_root`]: the two shapes' DIFFERENCE **is**
/// the contract (#3148 AC (e)), and a test that can only read the ambient environment cannot
/// assert it without `set_var`, which races every other test in the binary. Before this the
/// only guard was a grep for the function NAME, so giving the fallible shape a checkout
/// fallback — collapsing the two shapes into one — reddened nothing (spec-auditor,
/// requirement 6 partial).
pub fn resolve_datasets_root(raw: Option<&OsStr>) -> PathBuf {
    match raw.filter(|v| v.to_str().map(|t| !t.trim().is_empty()).unwrap_or(true)) {
        // `unwrap_or(true)`: a NON-UTF-8 value is never blank, and it is HONORED rather than
        // silently replaced by the checkout — see the note on this hazard below.
        Some(v) => PathBuf::from(v),
        None => checkout_test_data_dir().join("datasets"),
    }
}

/// The **fetched** dataset corpus root — fallible shape, for SKIP-gated tests.
///
/// `Some` only when `CQLITE_DATASETS_ROOT` is set and names a directory. Deliberately
/// has **no** checkout fallback: a test that skips when the corpus is unavailable must
/// not instead run against a checkout that carries only committed byte-parity
/// references and report a vacuous 0-row pass.
#[track_caller]
pub fn datasets_root_if_present() -> Option<PathBuf> {
    tier_guard::refuse_under_small("fixture_roots::datasets_root_if_present");
    resolve_datasets_root_if_present(env_os(DATASETS_ROOT_ENV).as_deref())
}

/// PURE form of [`datasets_root_if_present`] — the fallible shape.
///
/// `None` unless the value is present AND names a directory. Deliberately has **no** checkout
/// fallback; see [`datasets_root_if_present`] for why that difference is load-bearing.
pub fn resolve_datasets_root_if_present(raw: Option<&OsStr>) -> Option<PathBuf> {
    let p =
        PathBuf::from(raw.filter(|v| v.to_str().map(|t| !t.trim().is_empty()).unwrap_or(true))?);
    p.is_dir().then_some(p)
}

/// The `sstables/` subtree of the dataset corpus.
#[track_caller]
pub fn sstables_root() -> PathBuf {
    tier_guard::refuse_under_small("fixture_roots::sstables_root");
    datasets_root().join("sstables")
}

/// PURE resolution of the schemas root from a raw override value.
///
/// Separated from the environment read so the contract is testable without mutating
/// process-global state (an env-mutating test races every other test in the binary).
/// Mirrors `_gate_schemas_root` in `scripts/agent-gate.sh` rule for rule:
///
/// | raw override | result |
/// |---|---|
/// | absent / blank | `Ok(checkout)` — an exported-but-empty var is a scripting accident |
/// | **contains a control char** | **`Err`** — see below |
/// | **relative** | **`Err`** — cannot mean the same thing under two CWDs (see module docs) |
/// | absolute + readable dir | `Ok(override)` |
/// | absolute, not a dir | `Ok(checkout)` — a stale export degrades instead of breaking every load |
///
/// The control-character rejection is not hygiene theatre (roborev job 10, finding 2): the
/// shell mirror could only obtain the value through `$( )`, which **strips trailing
/// newlines**. Measured with `CQLITE_SCHEMAS_ROOT=$'/abs/dir\n'`, the gate reported
/// `STATUS: OK` for `/abs/dir` while this resolver kept the newline, got
/// `is_dir() == false`, and degraded to the checkout — two different roots, the gate
/// certifying the one the run did not use. The shell no longer uses command substitution on
/// the value path, AND both sides reject such a value, so the class is closed twice over.
pub fn resolve_schemas_root(
    raw_override: Option<&OsStr>,
) -> Result<(PathBuf, SchemasRootSource), String> {
    let checkout = || {
        (
            checkout_test_data_dir().join("schemas"),
            SchemasRootSource::Checkout,
        )
    };
    let Some(raw_os) = raw_override else {
        return Ok(checkout());
    };
    // NON-UTF-8 is rejected, not degraded. The Bash mirror treats the value as bytes and would
    // validate this same path as a usable override; silently falling back here is exactly the
    // divergence this module exists to prevent (roborev job 11).
    let Some(raw) = raw_os.to_str() else {
        return Err(format!(
            "{SCHEMAS_ROOT_ENV} is not valid UTF-8: {raw_os:?}.\n\
             \x20 why    : the gate's shell mirror handles the value as raw BYTES and would accept\n\
             \x20          it, while this resolver cannot represent it as text — so the gate would\n\
             \x20          certify one schemas root while the tests resolved another.\n\
             \x20 remedy : export a UTF-8 absolute path, or unset {SCHEMAS_ROOT_ENV} to use the\n\
             \x20          checkout's test-data/schemas."
        ));
    };
    if raw.trim().is_empty() {
        return Ok(checkout());
    }
    if raw.chars().any(char::is_control) {
        return Err(format!(
            "{SCHEMAS_ROOT_ENV} must not contain control characters (newline/CR/tab), got {raw:?}.\n\
             \x20 why    : the gate's shell mirror cannot round-trip such a value (command\n\
             \x20          substitution strips trailing newlines), so the gate would validate and\n\
             \x20          certify one root while the tests resolved another.\n\
             \x20 remedy : export a clean absolute path, or unset {SCHEMAS_ROOT_ENV}."
        ));
    }
    let p = PathBuf::from(raw);
    if !p.is_absolute() {
        return Err(format!(
            "{SCHEMAS_ROOT_ENV} must be an ABSOLUTE path, got '{raw}'.\n\
             \x20 why    : a relative value cannot mean the same thing on both sides of the\n\
             \x20          contract — scripts/agent-gate.sh evaluates it with CWD = repository\n\
             \x20          root, while cargo runs each test binary with CWD = the package dir.\n\
             \x20          The gate would certify one schemas root while the tests read another.\n\
             \x20 remedy : export an absolute path, or unset {SCHEMAS_ROOT_ENV} to use the\n\
             \x20          checkout's test-data/schemas."
        ));
    }
    if p.is_dir() {
        return Ok((p, SchemasRootSource::EnvOverride));
    }
    Ok(checkout())
}

/// The **committed** schema-fixture root plus the provenance of that decision.
///
/// Reads `CQLITE_SCHEMAS_ROOT` and applies [`resolve_schemas_root`]. Panics on a
/// REJECTED override (a relative path) — fail-closed is the point: silently resolving it
/// is what would let the gate certify a root the run never used.
#[track_caller]
pub fn schemas_root_resolved() -> (PathBuf, SchemasRootSource) {
    tier_guard::refuse_under_small("fixture_roots::schemas_root_resolved");
    match resolve_schemas_root(env_os(SCHEMAS_ROOT_ENV).as_deref()) {
        Ok(v) => v,
        Err(e) => panic!("{e}"),
    }
}

/// The **committed** schema-fixture root (`test-data/schemas`).
///
/// NEVER derived from [`datasets_root`] — see the module docs (#3148 AC (h)).
#[track_caller]
pub fn schemas_root() -> PathBuf {
    tier_guard::refuse_under_small("fixture_roots::schemas_root");
    schemas_root_resolved().0
}

/// Absolute path to a committed `.cql`/`.json` schema fixture, verified readable.
///
/// Panics with an actionable message naming the resolved **absolute** path, how the
/// root was chosen, and the remedy — never a bare `Path does not exist:` from deep
/// inside ingestion, which is the diagnosis-free failure #3148 was filed for. Test
/// and bench code may panic; this file is never compiled into the library.
#[track_caller]
pub fn schema_path(schema_file: &str) -> PathBuf {
    tier_guard::refuse_under_small("fixture_roots::schema_path");
    let (root, source) = schemas_root_resolved();
    match resolve_schema_path(&root, source, schema_file) {
        Ok(p) => p,
        Err(e) => panic!("{e}"),
    }
}

/// PURE form of [`schema_path`]: resolve + verify a fixture under an EXPLICIT root, returning
/// the actionable message as `Err` instead of panicking.
///
/// Factored because the message TEXT is the deliverable (#3148 requirement 5) and it was
/// asserted by **nothing**: the only coverage was the happy path, so reverting `schema_path` to
/// a bare `expect` deep inside ingest left every test green (spec-auditor, requirement 5
/// UNCOVERED). A message nobody asserts is a message that silently rots back into
/// `Path does not exist:` — the diagnosis-free failure #3148 was filed for.
pub fn resolve_schema_path(
    root: &Path,
    source: SchemasRootSource,
    schema_file: &str,
) -> Result<PathBuf, String> {
    let path = root.join(schema_file);
    if readable_file(&path) {
        return Ok(path);
    }
    // `git -C <workspace root>`, not a bare `git restore` (roborev job 11, nit 2): cargo runs
    // each test binary with CWD = the PACKAGE dir, so a CWD-relative command FAILS when pasted
    // — the same CWD asymmetry this module rejects relative overrides for. A remedy line that
    // does not work when followed is not a remedy.
    let restore = match workspace_root() {
        Some(ws) => format!(
            "git -C {} restore --source=HEAD -- test-data/schemas",
            ws.display()
        ),
        None => "git restore --source=HEAD -- test-data/schemas (run from the repository root)"
            .to_string(),
    };
    Err(format!(
        "committed schema fixture '{schema_file}' is not readable at {}\n\
         \x20 schemas root : {} ({})\n\
         \x20 note         : test-data/schemas is COMMITTED SOURCE — it is NOT part of the fetched\n\
         \x20                dataset corpus and is NOT derived from {DATASETS_ROOT_ENV} (#3148).\n\
         \x20 remedy       : unset {SCHEMAS_ROOT_ENV} to use the checkout default, or restore the\n\
         \x20                committed fixtures:  {restore}",
        path.display(),
        root.display(),
        source.describe(),
    ))
}
