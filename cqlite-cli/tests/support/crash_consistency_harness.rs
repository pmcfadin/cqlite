// Shared body of the #4498 crash-consistency harness (fixtures, shim build, the per-boundary sweep).
// `include!`d by `issue_4498_crash_consistency` (M) and `large_crash_consistency` (L) so both run the
// same code; it is not a module (no visibility changes) and carries no `cfg` (each includer has it).
use std::collections::BTreeMap;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::OnceLock;

use tempfile::TempDir;

#[derive(Clone, Copy)]
struct Fixture {
    /// Directory under `sstables/` (committed generation directory).
    relative: &'static str,
    schema_file: &'static str,
    table: &'static str,
    /// The Data.db to rebuild.
    data_db: &'static str,
    /// `rebuild --components` for this format (BTI has no Index/Summary/CRC here).
    rebuild_components: &'static str,
}

const BIG_SMALL: Fixture = Fixture {
    relative: "sstables/test_comp/lz4_table-25801a0071a911f19b3225f9984c6a77",
    schema_file: "compression-parity.cql",
    table: "lz4_table",
    data_db: "nb-1-big-Data.db",
    rebuild_components: "index,summary,filter,digest,toc,statistics",
};
const BTI_SMALL: Fixture = Fixture {
    relative: "sstables/test_da/multiclustering_table-fd74ad508d2311f1a29b6d2c15dcffdf",
    schema_file: "multiclustering-table-bti.cql",
    table: "multiclustering_table",
    data_db: "da-2-bti-Data.db",
    rebuild_components: "filter,digest,toc,statistics",
};
const BIG_LARGE: Fixture = Fixture {
    relative: "sstables/test_big/wide_partition-ffe2ee50733111f19e8f6d08b8e7a294",
    schema_file: "wide-partition-big.cql",
    table: "wide_partition",
    data_db: "nb-2-big-Data.db",
    rebuild_components: "index,summary,filter,digest,toc,statistics",
};

/// Nightly tier knob: `CQLITE_CRASH_CONSISTENCY_LARGE=1` adds the large fixtures.
fn fixtures() -> Vec<Fixture> {
    let mut v = vec![BIG_SMALL, BTI_SMALL];
    if std::env::var("CQLITE_CRASH_CONSISTENCY_LARGE").as_deref() == Ok("1") {
        v.push(BIG_LARGE);
    }
    v
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verb {
    Salvage,
    Rebuild,
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("repo root")
        .to_path_buf()
}

/// COMMITTED fixture: absence is a broken checkout and fails closed unconditionally (#3220).
fn fixture_dir(f: &Fixture) -> PathBuf {
    let mut roots = Vec::new();
    if let Ok(r) = std::env::var("CQLITE_DATASETS_ROOT") {
        roots.push(PathBuf::from(r));
    }
    roots.push(repo_root().join("test-data/datasets"));
    for r in roots {
        let d = r.join(f.relative);
        if d.join(f.data_db).is_file() {
            return d;
        }
    }
    panic!(
        "COMMITTED fixture {} is absent under every candidate root",
        f.relative
    );
}

/// Compile the fault shim once per test process (fails closed: no `cc`, no harness).
fn shim() -> &'static Path {
    static SHIM: OnceLock<(TempDir, PathBuf)> = OnceLock::new();
    &SHIM
        .get_or_init(|| {
            let dir = TempDir::new().expect("shim tempdir");
            let so = dir.path().join("crash_fault_shim.so");
            let src =
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/support/crash_fault_shim.c");
            let out = Command::new("cc")
                .args(["-shared", "-fPIC", "-O1", "-o"])
                .arg(&so)
                .arg(&src)
                .arg("-ldl")
                .output()
                .unwrap_or_else(|e| {
                    panic!(
                        "FAIL CLOSED: the C compiler `cc` is required to build the #4498 crash-fault \
                         shim and could not be run ({e}); install a C toolchain (gcc/clang)"
                    )
                });
            assert!(
                out.status.success(),
                "crash_fault_shim.c failed to compile:\n{}",
                String::from_utf8_lossy(&out.stderr)
            );
            (dir, so)
        })
        .1
}

/// The staged INPUT, created once per fixture and shared by every run. Sharing matters for
/// determinism: `rebuild` copies the untouched components in `read_dir` order, which depends on
/// the directory's on-disk state, so re-staging per run would renumber the boundaries.
struct Staged {
    _tmp: TempDir,
    input: PathBuf,
}

fn stage_input(f: &Fixture) -> Staged {
    let tmp = TempDir::new().expect("tempdir");
    // canonicalize: the shim compares the process's real (/proc) paths against the root.
    let base = tmp.path().canonicalize().expect("canonical tempdir");
    let input = base.join("input").join(f.table);
    std::fs::create_dir_all(&input).expect("mkdir input");
    for e in std::fs::read_dir(fixture_dir(f))
        .expect("read fixture")
        .flatten()
    {
        if e.path().is_file() {
            std::fs::copy(e.path(), input.join(e.file_name())).expect("stage copy");
        }
    }
    Staged { _tmp: tmp, input }
}

/// One run's work area: `work/` is the fault root (holds `--out` and the manifest); the
/// boundary log sits next to it, outside the root.
struct Area<'a> {
    _tmp: TempDir,
    input: &'a Path,
    work: PathBuf,
}

fn new_area(staged: &Staged) -> Area<'_> {
    let tmp = TempDir::new().expect("tempdir");
    let base = tmp.path().canonicalize().expect("canonical tempdir");
    let work = base.join("work");
    std::fs::create_dir_all(&work).expect("mkdir work");
    Area {
        _tmp: tmp,
        input: &staged.input,
        work,
    }
}

/// Every file under `dir` (recursive) -> bytes. Used for input immutability and output sets.
fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(base, &p, out);
            } else {
                out.insert(
                    p.strip_prefix(base).unwrap().to_path_buf(),
                    std::fs::read(&p).unwrap_or_default(),
                );
            }
        }
    }
    let mut m = BTreeMap::new();
    walk(dir, dir, &mut m);
    m
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Crash,
    Enospc,
    Short,
}

impl Mode {
    fn env(self) -> &'static str {
        match self {
            Mode::Crash => "crash",
            Mode::Enospc => "enospc",
            Mode::Short => "short",
        }
    }
}

struct Run {
    out: Output,
}

impl Run {
    fn code(&self) -> Option<i32> {
        self.out.status.code()
    }
    fn signal(&self) -> Option<i32> {
        self.out.status.signal()
    }
    fn text(&self) -> String {
        format!(
            "{}{}",
            String::from_utf8_lossy(&self.out.stdout),
            String::from_utf8_lossy(&self.out.stderr)
        )
    }
}

fn out_dir(area: &Area<'_>) -> PathBuf {
    area.work.join("out")
}

/// Run `verb` on the staged fixture into `work/out` (+ `work/manifest.json`), optionally under
/// the shim.
fn run_verb(
    verb: Verb,
    f: &Fixture,
    area: &Area<'_>,
    shim_env: Option<(&Path, Option<(usize, Mode)>)>,
) -> Run {
    let schema = repo_root().join("test-data/schemas").join(f.schema_file);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_cqlite"));
    cmd.arg("--schema").arg(&schema);
    match verb {
        Verb::Salvage => {
            cmd.arg("salvage").arg(area.input);
        }
        Verb::Rebuild => {
            cmd.arg("rebuild")
                .arg(area.input.join(f.data_db))
                .args(["--components", f.rebuild_components]);
        }
    }
    cmd.args(["--table", f.table, "--out"])
        .arg(out_dir(area))
        .arg("--manifest")
        .arg(area.work.join("manifest.json"))
        .args(["--out-format", "json"]);
    if let Some((so, fault)) = shim_env {
        cmd.env("LD_PRELOAD", so)
            .env("CQLITE_FAULT_ROOT", &area.work)
            .env(
                "CQLITE_FAULT_LOG",
                area.work.parent().unwrap().join("boundaries.log"),
            );
        if let Some((at, mode)) = fault {
            cmd.env("CQLITE_FAULT_AT", at.to_string())
                .env("CQLITE_FAULT_MODE", mode.env());
        }
    }
    Run {
        out: cmd.output().expect("run cqlite"),
    }
}

/// Whether boundary `i` is at or after the first `rename` boundary (the #4529 publish window).
/// The `--manifest` write (its unique `.manifest.json.<pid>-<n>.wtmp` and the rename) follows publication and is not
/// part of the window.
fn in_publish_window(bounds: &[(String, String)], i: usize) -> bool {
    !bounds[i].1.contains("manifest.json")
        && bounds
            .iter()
            .position(|(k, _)| k == "rename")
            .is_some_and(|r| i >= r)
}

/// Collapse the per-run unique temp name of an atomic single-file publish
/// (`<dir>/.<name>.<pid>-<counter>.wtmp`, from `write_file_atomic_with`) to `.<name>.<tmp>.wtmp`
/// so boundary identity is comparable across runs. EXACT: only a final path component of that
/// shape with a purely numeric `<pid>-<counter>` is rewritten; everything else is unchanged.
fn normalise_unique_temp(path: String) -> String {
    let (dir, file) = match path.rfind('/') {
        Some(i) => (&path[..=i], &path[i + 1..]),
        None => ("", path.as_str()),
    };
    let Some(inner) = file.strip_prefix('.').and_then(|f| f.strip_suffix(".wtmp")) else {
        return path;
    };
    let Some((name, ids)) = inner.rsplit_once('.') else {
        return path;
    };
    let numeric = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    match ids.split_once('-') {
        Some((pid, ctr)) if numeric(pid) && numeric(ctr) => format!("{dir}.{name}.<tmp>.wtmp"),
        _ => path,
    }
}

/// The `(kind, path-relative-to-work)` the shim logged for boundary number `n` in THIS run, if
/// any. Lenient (no contiguity requirement): a fault run stops mid-sequence.
fn boundary_hit(area: &Area<'_>, n: usize) -> Option<(String, String)> {
    let log = area.work.parent().unwrap().join("boundaries.log");
    let text = std::fs::read_to_string(&log).ok()?;
    let prefix = area.work.display().to_string();
    text.lines().find_map(|l| {
        let mut it = l.splitn(3, ' ');
        let num: usize = it.next()?.parse().ok()?;
        if num != n {
            return None;
        }
        let kind = it.next()?.to_string();
        let path = it
            .next()?
            .replace(&prefix, "")
            .trim_start_matches('/')
            .to_string();
        Some((kind, normalise_unique_temp(path)))
    })
}

/// The boundary list of an uninterrupted run: `(kind, path-relative-to-work)`, indexed by the
/// boundary NUMBER the shim assigned (`CQLITE_FAULT_AT` addresses that number). The shim assigns
/// numbers atomically but appends log lines separately, so concurrent threads can write lines out
/// of numeric order; the parser therefore sorts by the RECORDED number and requires the sequence
/// to be exactly `1..=N` (a gap or duplicate means a lost or doubled log line, and would let a
/// fault index point at the wrong operation), failing loudly otherwise.
fn boundaries(area: &Area<'_>) -> Vec<(String, String)> {
    let log = area.work.parent().unwrap().join("boundaries.log");
    let text = std::fs::read_to_string(&log).unwrap_or_default();
    let prefix = area.work.display().to_string();
    let mut rows: Vec<(usize, String, String)> = text
        .lines()
        .map(|l| {
            let mut it = l.splitn(3, ' ');
            let n: usize = it
                .next()
                .and_then(|x| x.parse().ok())
                .unwrap_or_else(|| panic!("unparseable boundary log line: {l:?}"));
            let kind = it.next().unwrap_or("?").to_string();
            let path = it
                .next()
                .unwrap_or("?")
                .replace(&prefix, "")
                .trim_start_matches('/')
                .to_string();
            (n, kind, normalise_unique_temp(path))
        })
        .collect();
    rows.sort_by_key(|(n, _, _)| *n);
    for (i, (n, _, _)) in rows.iter().enumerate() {
        assert_eq!(
            *n,
            i + 1,
            "boundary log numbers must be contiguous 1..=N (line {} carries number {n}): a lost or \
             duplicated log line would misattribute faults",
            i + 1
        );
    }
    rows.into_iter().map(|(_, k, p)| (k, p)).collect()
}

/// The `--manifest` JSON of a run, normalised for comparison across runs. Exactly two things are
/// normalised, each provably not a property of the tool's output: (1) the run-specific temp
/// directories (`<WORK>`/`<INPUT>`), which differ per harness area by construction, and (2) every
/// `"now"` field, the wall-clock RFC 3339 timestamp the report stamps at run time
/// (verified by diffing two clean runs: it is the only differing field). `None` = no manifest.
fn manifest_normalised(area: &Area<'_>) -> Option<String> {
    let text = std::fs::read_to_string(area.work.join("manifest.json")).ok()?;
    let mut v: serde_json::Value = serde_json::from_str(&text).ok()?;
    fn scrub(v: &mut serde_json::Value) {
        match v {
            serde_json::Value::Object(m) => {
                for (k, x) in m.iter_mut() {
                    if k == "now" {
                        *x = serde_json::Value::String("<now>".into());
                    } else {
                        scrub(x);
                    }
                }
            }
            serde_json::Value::Array(a) => a.iter_mut().for_each(scrub),
            _ => {}
        }
    }
    scrub(&mut v);
    let out = serde_json::to_string_pretty(&v).ok()?;
    Some(
        out.replace(&area.work.display().to_string(), "<WORK>")
            .replace(&area.input.display().to_string(), "<INPUT>"),
    )
}

/// `None` when the post-fault manifest is acceptable: absent, or complete valid JSON equal to the
/// reference. `Some(reason)` for a truncated/malformed file or a complete-but-different one.
fn manifest_violation(area: &Area<'_>, reference: &Option<String>) -> Option<String> {
    let path = area.work.join("manifest.json");
    let Ok(raw) = std::fs::read_to_string(&path) else {
        return if path.exists() {
            Some("manifest.json exists but is unreadable".to_string())
        } else {
            None
        };
    };
    match manifest_normalised(area) {
        None => Some(format!(
            "manifest.json is TORN/malformed ({} bytes, not valid JSON)",
            raw.len()
        )),
        Some(m) if reference.as_ref() != Some(&m) => {
            Some("manifest.json is valid JSON but differs from the uninterrupted run's".to_string())
        }
        Some(_) => None,
    }
}

/// Component files (not the manifest) of the output tree, relative to `out/`.
fn output_set(area: &Area<'_>) -> BTreeMap<PathBuf, Vec<u8>> {
    snapshot(&out_dir(area))
}

/// Whether the `--out` directory holds NO entry at all (a missing directory counts as empty).
/// Unlike [`output_set`], which lists files only, this sees directory-only debris, so a fault that
/// left an empty sub-directory behind is not mistaken for a clean slate (roborev r5).
fn out_is_genuinely_empty(area: &Area<'_>) -> bool {
    match std::fs::read_dir(out_dir(area)) {
        Ok(mut rd) => rd.next().is_none(),
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    }
}

fn tocs(set: &BTreeMap<PathBuf, Vec<u8>>) -> Vec<PathBuf> {
    set.keys()
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with("-TOC.txt"))
        })
        .cloned()
        .collect()
}

fn verify_clean(dir: &Path, f: &Fixture) -> bool {
    Command::new(env!("CARGO_BIN_EXE_cqlite"))
        .arg("--schema")
        .arg(repo_root().join("test-data/schemas").join(f.schema_file))
        .args(["verify"])
        .arg(dir)
        .args(["--mode", "full"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// Which slice of the boundary x mode matrix a sweep exercises.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    /// Everything EXCEPT the listed [`DEFECTS`]: the property the CLI must hold today. Any
    /// failure not listed there reds the test.
    Enforced,
    /// Only the `write` boundaries on paths ending in this suffix, in this mode (a named
    /// regression for a fixed defect; the cells run are NOT in [`DEFECTS`]).
    Only(&'static str, Mode),
    /// Crash mode only, against Cassandra's discoverability rule (see module doc; #4529).
    CassandraStrict,
}

/// One boundary x mode cell with a confirmed, un-fixed product defect, keyed by
/// `(verb, fixture table, boundary kind + path suffix, mode, issue)`. The enforced sweep skips
/// exactly these cells and nothing else, so an unlisted failure always reds; each listed issue is
/// reproduced by its own `#[ignore = "#<issue>"]` test below. Fixing an issue means deleting its
/// entries and its `#[ignore]`.
#[allow(dead_code)] // no entries while the registry is empty
struct Defect {
    verb: Verb,
    fixture: &'static str,
    /// `write` boundary on a path ending in this suffix.
    path_suffix: &'static str,
    modes: &'static [Mode],
    issue: u32,
}

/// Fixture tables a defect applies to (all the harness fixtures: Filter/TOC/manifest writes are
/// format-independent).
#[allow(dead_code)] // used by entries when the registry is non-empty
const ALL_FIXTURES: [&str; 3] = ["lz4_table", "multiclustering_table", "wide_partition"];

/// The registry is EMPTY: #4527, #4528 and #4549 are all fixed and pinned by their `Scope::Only`
/// regressions. A new confirmed defect is listed here with an `#[ignore]`d reproducer.
fn defects() -> Vec<Defect> {
    Vec::new()
}

fn known_defect(verb: Verb, f: &Fixture, kind: &str, path: &str, mode: Mode) -> Option<u32> {
    if !matches!(kind, "write" | "pwrite") {
        return None;
    }
    defects()
        .into_iter()
        .find(|d| {
            d.verb == verb
                && d.fixture == f.table
                && path.ends_with(d.path_suffix)
                && d.modes.contains(&mode)
        })
        .map(|d| d.issue)
}

/// The per-verb, per-fixture sweep. Returns `(boundary_count, runs, failures)`.
fn sweep(verb: Verb, f: &Fixture, scope: Scope) -> (usize, usize, Vec<String>) {
    // Reference: counting run, twice (the boundary list must be deterministic or the
    // enumeration is meaningless).
    let staged = stage_input(f);
    let area = new_area(&staged);
    let r = run_verb(verb, f, &area, Some((shim(), None)));
    assert_eq!(
        r.code(),
        Some(0),
        "uninterrupted {verb:?} must succeed: {}",
        r.text()
    );
    let bounds = boundaries(&area);
    let reference = output_set(&area);
    assert!(
        !reference.is_empty() && !tocs(&reference).is_empty(),
        "reference run produced no TOC"
    );
    let area2 = new_area(&staged);
    let r2 = run_verb(verb, f, &area2, Some((shim(), None)));
    assert_eq!(r2.code(), Some(0));
    assert_eq!(
        bounds,
        boundaries(&area2),
        "boundary enumeration must be deterministic"
    );
    assert_eq!(
        reference,
        output_set(&area2),
        "two uninterrupted runs must produce identical bytes"
    );
    let reference_manifest = manifest_normalised(&area);
    assert!(
        reference_manifest.is_some(),
        "the uninterrupted run wrote no parseable --manifest"
    );
    assert_eq!(
        reference_manifest,
        manifest_normalised(&area2),
        "two uninterrupted runs must produce the same manifest (after normalising only <now> and \
         the temp dirs)"
    );
    strict_publish::assert_expected_categories(verb, &bounds, &reference);

    let mut failures = Vec::new();
    let mut runs = 0usize;
    for (i, (kind, path)) in bounds.iter().enumerate() {
        let n = i + 1;
        let is_write = matches!(kind.as_str(), "write" | "pwrite" | "copy");
        for mode in [Mode::Crash, Mode::Enospc, Mode::Short] {
            if mode == Mode::Short && !is_write {
                continue; // identical to Enospc for a non-write boundary
            }
            let defect = known_defect(verb, f, kind, path, mode);
            match scope {
                Scope::Enforced if defect.is_some() => continue,
                Scope::Only(suffix, m) if !(is_write && path.ends_with(suffix) && mode == m) => {
                    continue
                }
                // #4529: ENOSPC / short-write faults only matter INSIDE the publish window (from
                // the first rename on); a failure there must retain the stage (AC2).
                Scope::CassandraStrict if mode != Mode::Crash && !in_publish_window(&bounds, i) => {
                    continue
                }
                _ => {}
            }
            runs += 1;
            let tag = format!("{verb:?}/{}#{n} {kind} {path} [{}]", f.table, mode.env());
            // The fault is addressed by boundary NUMBER; boundary numbering is assigned atomically
            // but the numbered operation can differ between runs if threads interleave. So the shim's
            // own log of THIS run must show boundary `n` is the same (kind, path) the reference
            // enumerated; on a mismatch the run is retried once on a fresh area, then fails closed
            // naming both (roborev r4).
            let mut attempt = 0;
            let (a, run, input_before) = loop {
                let a = new_area(&staged);
                let input_before = snapshot(a.input);
                let run = run_verb(verb, f, &a, Some((shim(), Some((n, mode)))));
                let hit = boundary_hit(&a, n);
                if hit.as_ref() == Some(&(kind.clone(), path.clone())) {
                    break (a, run, input_before);
                }
                attempt += 1;
                assert!(
                    attempt < 2,
                    "{tag}: boundary numbering is not stable: the reference enumerated boundary {n} \
                     as ({kind}, {path}) but the faulted run's own log shows {hit:?} (retried once)"
                );
            };

            // AC5 / the fault actually fired.
            match mode {
                Mode::Crash => {
                    if run.signal() != Some(9) {
                        failures.push(format!(
                            "{tag}: expected SIGKILL, got code={:?} signal={:?}",
                            run.code(),
                            run.signal()
                        ));
                    }
                }
                Mode::Enospc | Mode::Short => {
                    if run.code().is_none_or(|c| c == 0) {
                        failures.push(format!(
                            "{tag}: injected ENOSPC but exit was {:?}/{:?} (must be non-zero)",
                            run.code(),
                            run.signal()
                        ));
                    } else if !run.text().contains("No space left on device") {
                        failures.push(format!("{tag}: non-zero exit {:?} but the cause (\"No space left on device\") is not named: {}", run.code(), run.text().lines().last().unwrap_or("")));
                    }
                }
            }
            // AC3
            if snapshot(a.input) != input_before {
                failures.push(format!("{tag}: INPUT CHANGED"));
            }
            if scope == Scope::CassandraStrict {
                // ONLY the #4529 contract (nothing about the manifest or CQLite's TOC barrier):
                // (1) AC1 (owner ruling 2026-11-16): Cassandra never loads a partial set, i.e. any
                // final-named partial set lacks `Data.db` (`SSTableReaderLoadingBuilder.java:74`
                // at cassandra-5.0.8). (2) AC2: every other leftover is identifiable as a
                // `.cqlite-publish-*.tmp` stage, and a re-run into it refuses naming the cause.
                strict_publish::strict_publish_contract(
                    &tag,
                    &a,
                    &reference,
                    &mut failures,
                    verb,
                    f,
                );
                continue;
            }
            // The --manifest after a fault: absent, or a COMPLETE valid JSON document equal (after
            // the normalisation documented on `manifest_normalised`) to the uninterrupted run's.
            // Never truncated or malformed (roborev r3).
            if let Some(why) = manifest_violation(&a, &reference_manifest) {
                failures.push(format!("{tag}: {why}"));
            }
            // AC2 (CQLite publication contract)
            let after = output_set(&a);
            // "Published" = outside a stage AND a final `Data.db` (renamed LAST; owner ruling
            // 2026-11-16, #4529): a final TOC without it is a partial set Cassandra refuses.
            for toc in tocs(&after) {
                let gen = toc.parent().unwrap_or(Path::new(""));
                if strict_publish::is_stage_path(&toc)
                    || !after.keys().any(|p| {
                        p.parent() == Some(gen)
                            && p.file_name()
                                .and_then(|n| n.to_str())
                                .is_some_and(|n| n.ends_with("-Data.db"))
                    })
                {
                    continue;
                }
                let have: BTreeMap<_, _> = after
                    .iter()
                    .filter(|(p, _)| p.parent() == Some(gen))
                    .collect();
                let want: BTreeMap<_, _> = reference
                    .iter()
                    .filter(|(p, _)| p.parent() == Some(gen))
                    .collect();
                if have != want {
                    failures.push(format!("{tag}: TOC published ({}) but the generation is not the complete reference set", toc.display()));
                } else if !verify_clean(&out_dir(&a).join(gen), f) {
                    failures.push(format!("{tag}: TOC published and set complete but `verify --mode full` is not clean"));
                }
            }
            // AC4: re-run after the failure. Both verbs REFUSE a non-empty --out by contract
            // ("--out ... is not empty"), so the operator clears it first; the retry must then
            // succeed and reproduce the uninterrupted run byte-for-byte.
            let genuinely_empty = out_is_genuinely_empty(&a);
            let leftover = run_verb(verb, f, &a, Some((shim(), None)));
            if genuinely_empty {
                // Nothing at all was left behind (no file, no directory): the IMMEDIATE retry
                // must succeed on its own and reproduce the uninterrupted run -- asserted here,
                // not left to the later clean re-run.
                if leftover.code() != Some(0) {
                    failures.push(format!(
                        "{tag}: --out was genuinely empty after the fault but the immediate retry failed: code={:?} {}",
                        leftover.code(),
                        leftover.text().lines().last().unwrap_or("")
                    ));
                } else if output_set(&a) != reference {
                    failures.push(format!(
                        "{tag}: immediate retry into an empty --out differs from the uninterrupted run"
                    ));
                } else if manifest_normalised(&a) != reference_manifest {
                    failures.push(format!(
                        "{tag}: immediate retry --manifest differs from (or is missing against) the uninterrupted run's"
                    ));
                }
            } else if leftover.code() == Some(0) {
                failures.push(format!("{tag}: retry into a populated --out unexpectedly succeeded (the non-empty guard is part of the contract)"));
            } else if !leftover.text().contains("not empty") {
                failures.push(format!(
                    "{tag}: retry into a populated --out failed without naming the cause: {}",
                    leftover.text().lines().last().unwrap_or("")
                ));
            }
            let _ = std::fs::remove_dir_all(out_dir(&a));
            let _ = std::fs::remove_file(a.work.join("manifest.json"));
            let again = run_verb(verb, f, &a, Some((shim(), None)));
            if again.code() != Some(0) {
                failures.push(format!(
                    "{tag}: re-run after failure did not succeed: code={:?} {}",
                    again.code(),
                    again.text().lines().last().unwrap_or("")
                ));
            } else if output_set(&a) != reference {
                failures.push(format!(
                    "{tag}: re-run output differs from the uninterrupted run"
                ));
            } else if manifest_normalised(&a) != reference_manifest {
                failures.push(format!(
                    "{tag}: re-run --manifest differs from (or is missing against) the \
                     uninterrupted run's"
                ));
            }
        }
    }
    (bounds.len(), runs, failures)
}

fn report(verb: Verb, f: &Fixture, n: usize, runs: usize, failures: &[String]) {
    eprintln!(
        "CRASH-CONSISTENCY {verb:?} {}: {n} boundaries, {runs} injected runs, {} failure(s)",
        f.table,
        failures.len()
    );
    for x in failures {
        eprintln!("  FAIL {x}");
    }
}

fn check(verb: Verb, scope: Scope, fixtures: Vec<Fixture>) {
    check_verbs(&[verb], scope, fixtures);
}

fn check_verbs(verbs: &[Verb], scope: Scope, fixtures: Vec<Fixture>) {
    let mut all = Vec::new();
    for verb in verbs {
        for f in &fixtures {
            let (n, runs, failures) = sweep(*verb, f, scope);
            report(*verb, f, n, runs, &failures);
            if matches!(scope, Scope::Only(..)) {
                // A named regression that matches no boundary proves nothing: fail closed.
                assert!(
                    runs >= 1,
                    "{verb:?}/{}: the Only scope matched no boundary",
                    f.table
                );
            }
            all.extend(failures);
        }
    }
    assert!(all.is_empty(), "{} failure(s); see stderr", all.len());
}
