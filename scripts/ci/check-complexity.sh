#!/usr/bin/env bash
# check-complexity.sh — THE COGNITIVE-COMPLEXITY RATCHET (issue #4042).
#
# WHAT IT ENFORCES
#   `.clippy.toml` declares `cognitive-complexity-threshold = 30`, but the lint that reads it
#   (`clippy::cognitive_complexity`, a nursery lint) was never enabled, so the standard was dead
#   config. This guard turns it on BY NAME (the whole nursery group stays allowed) and ratchets it:
#     * a function over the threshold that is NOT in the committed baseline        -> FAIL (new)
#     * a baseline-listed function whose score has INCREASED                        -> FAIL (grown)
#     * a baseline-listed function whose score DECREASED                            -> PASS, reported
#     * a baseline-listed function that no longer exists / is under the threshold   -> PASS, reported stale
#   Decreases and stale entries are an invitation to run `--regenerate` and commit a tighter
#   baseline; they never fail (a ratchet that reds on an improvement is one agents route around).
#
# HOW IT MEASURES (no second heuristic, the lint IS the oracle)
#   It runs `cargo clippy --message-format=json --lib --bins` over the SAME package/feature matrix
#   as `run_clippy` in scripts/agent-gate.sh (drift is pinned by the self-test), with
#   `-W warnings -W clippy::cognitive_complexity` after `--`. Why that exact spelling:
#     * `RUSTFLAGS=-D warnings` (the gate's) upgrades EVERY warning to an error, including an
#       explicitly `-W` lint, so with it alone the baseline functions would fail the build and
#       cargo would never build the dependents of the failed crate. `-W warnings` AFTER it is the
#       documented override (measured: order matters, the later flag wins).
#     * So the lint is "enabled by name" in the ratchet pass and NOT in Cargo.toml's lint table: a
#       plain `cargo clippy -D warnings` on a developer box keeps passing on the grandfathered
#       tree. The other warnings still FAIL in the `clippy` component, which runs first.
#   The same RUSTFLAGS keep the DEPENDENCY compile artifacts shared with the `clippy` component;
#   only workspace members are re-checked (clippy args are part of their fingerprint).
#
# FUNCTION IDENTITY — the enclosing item path, never an ordinal (#4706)
#   `<repo-relative path>::<item path>` found by a token scan of the source (scripts/ci/complexity_scan.py):
#   `mod:NAME` / `trait:NAME` / `impl:HEADER` / `fn:NAME` elements joined with `/`, the last being the fn, e.g.
#   `cqlite-core/src/x.rs::impl:Foo/fn:bar`. Closures are ONE aggregate entry per fn, `<enclosing fn path>/closures:max`, scored as the
#   MAX over-threshold closure in it (no ordinal, so deletions cannot shift it; accepted trade: after the max
#   closure is deleted a remaining one may grow up to the old max unseen). Deleting a sibling fn, or any unscanned closure or macro site elsewhere, moves
#   no key. The diagnostic's (line, column) must land on a `fn NAME` / closure `|` token. REFUSED (cause
#   identity-unresolvable, naming the site) instead of guessed when: it does not (macro-generated code); two
#   items share one path+name in the file (cfg alternatives, a re-opened impl); a closure sits outside any fn;
#   the file does not lex or brace-balance. Renaming or moving a listed function shows as one NEW + one stale:
#   regenerate, deliberately. Scores are deduplicated across the matrix passes by (file, line, column) and the
#   MAX is kept.
#
# STDOUT IS JSON-ONLY (#4706)
#   cargo's `--message-format=json` writes only JSON records to stdout; stderr is a separate file. Any
#   non-empty stdout line that does not start with `{` is REFUSED (cause non-json-stdout): a diagnostic that
#   lost its opening brace must not vanish.
#
# SUPPRESSION SCAN (#4706)
#   `#[allow]`/`#[expect]` of `clippy::cognitive_complexity` or `warnings` (any level: item, module, crate,
#   inside `cfg_attr`) and `#[clippy::cognitive_complexity = "N"]` silence the lint and would let a function
#   leave the ratchet. Every .rs file the compiler read (cargo dep-info of each checked unit, so `#[path]`/`include!` targets and non-`src/` roots are covered) is scanned; an occurrence not listed in
#   scripts/ci/complexity-suppression-allowlist.txt (`<item-key> <token> <reason>`, the item key being the
#   ratchet's, or `<file>::<module>` for an inner attribute; one entry covers exactly one suppression; a stale
#   entry FAILs; starts empty) FAILs. Prints
#   `complexity: N suppression(s) RECOGNISED, A allowlisted, U unlisted, S stale allowlist entr(ies)`. Group allows (`clippy::nursery`,
#   `clippy::complexity`, `clippy::all`, `clippy::pedantic`) were measured NOT to silence the named `-W`.
#
# CLIPPY'S METRIC IS NOT SONAR'S (scoping caveat, docs/development/gate-ops.md `complexity`)
#   It is closer to cyclomatic complexity: decision points count, early returns are discounted. A
#   flat 20-arm dispatch match over type codes or flag bits scores ~20 and is readable; NESTING is
#   the lead. This list is a RATCHET and a TRIAGE POINTER, never a refactor verdict.
#
# AFFIRMATIVE MEASUREMENT
#   Prints `complexity: probe cargo clippy ... INVOKED (rc N)` per pass, a MEASURED line stating how
#   many workspace units clippy actually checked (0 units is REFUSED — an empty diagnostic stream
#   from a run that checked nothing must not read as "no function over the threshold"), and
#
#     complexity: N function(s) over T RECOGNISED, A new, B grown, C shrunk, D stale
#
#   `0 function(s) over T RECOGNISED` is the census wording for an empty set, never a bare 0.
#
# EXIT STATUS: 0 no increase; 1 INCREASE (new or grown); 2 usage; 3 REFUSED (could not measure).
#
# MODES
#   (default)              measure with cargo, compare to scripts/ci/complexity-baseline.txt
#   --regenerate           measure, then rewrite the baseline (THE one way to change it)
#   --from-json FILE...    offline: measure from saved cargo JSON streams (self-test; no cargo)
#   --baseline FILE        override the baseline path (self-test)
#   --clippy-toml FILE     override the threshold source (self-test)
#   --repo-root DIR        override the workspace root diagnostics are relativised to (self-test)
#   --suppression-allowlist FILE   override the suppression allowlist (self-test)
#   --print-flags          print the `-- ...` lint flags and exit (self-test pins them)
set -uo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../.." && pwd)
BASELINE="$SCRIPT_DIR/complexity-baseline.txt"
CLIPPY_TOML="$REPO_ROOT/.clippy.toml"
BASELINE_REL="scripts/ci/complexity-baseline.txt"
ALLOWLIST="$SCRIPT_DIR/complexity-suppression-allowlist.txt"
REGEN_CMD="bash scripts/ci/check-complexity.sh --regenerate"

# The lint flags, in ONE place. `-W warnings` must come first, then the named lint (measured).
LINT_FLAGS=(-W warnings -W clippy::cognitive_complexity)

# The package/feature matrix. KEEP IN SYNC with run_clippy in scripts/agent-gate.sh (all five arms: 1, 2, 3,
# 3b = cqlite-cli read-only build, 4). The
# self-test test_check_complexity.sh case "matrix-drift" fails if these feature lists diverge.
CORE_FEATURES="all-compression,arrow,bench-internals,benchmarks,cli-helpers,deflate,delta-scan,dhat-heap,docker-integration,enhanced-index-validation,experimental,extended-index-validation,fuzz,legacy-heuristics,lz4,parquet,pest,result-corruption-injection,scan-offload-probe,snappy,state_machine,test-infrastructure,tombstones,work-counters,write-support,zstd"
CLI_FEATURES="benchmarks,cli-helpers,delta-export,experimental,integration-tests,state_machine,tui,write-support"

# Packages carved out of arm 1 and the arm-4 selection; pinned against run_clippy by the self-test.
EXCLUDES=(cqlite-core cqlite-cli cqlite-flight cqlite-py cqlite-node)
ARM4_PACKAGES=(cqlite-flight cqlite-py cqlite-node)
ARM4_FEATURES="cqlite-node/write-support"
CLI_RO_FEATURES="tui,cli-helpers"

MODE=check
JSON_FILES=()

usage() {
  sed -n '/^# MODES/,/^set -uo/p' "${BASH_SOURCE[0]}" | sed -e 's/^# \{0,1\}//' -e '/^set -uo/d'
}

while [ $# -gt 0 ]; do
  case "$1" in
    --regenerate) MODE=regenerate ;;
    --print-flags) printf '%s\n' "${LINT_FLAGS[*]}"; printf 'core-features=%s\ncli-features=%s\nexcludes=%s\narm4-packages=%s\narm4-features=%s\ncli-ro-features=%s\n' "$CORE_FEATURES" "$CLI_FEATURES" "${EXCLUDES[*]}" "${ARM4_PACKAGES[*]}" "$ARM4_FEATURES" "$CLI_RO_FEATURES"; exit 0 ;;
    --baseline) shift; [ $# -gt 0 ] || { echo "check-complexity.sh: --baseline needs a path" >&2; exit 2; }; BASELINE="$1" ;;
    --repo-root) shift; [ $# -gt 0 ] || { echo "check-complexity.sh: --repo-root needs a path" >&2; exit 2; }; REPO_ROOT="$1" ;;
    --suppression-allowlist) shift; [ $# -gt 0 ] || { echo "check-complexity.sh: --suppression-allowlist needs a path" >&2; exit 2; }; ALLOWLIST="$1" ;;
    --clippy-toml) shift; [ $# -gt 0 ] || { echo "check-complexity.sh: --clippy-toml needs a path" >&2; exit 2; }; CLIPPY_TOML="$1" ;;
    --from-json) shift
      while [ $# -gt 0 ] && [ "${1#--}" = "$1" ]; do JSON_FILES+=("$1"); shift; done
      [ "${#JSON_FILES[@]}" -gt 0 ] || { echo "check-complexity.sh: --from-json needs >=1 file" >&2; exit 2; }
      continue ;;
    -h|--help) usage; exit 0 ;;
    *) echo "check-complexity.sh: unrecognized argument '$1'" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

refuse() { echo "complexity: REFUSED cause=$1 detail=$2"; exit 3; }

command -v python3 >/dev/null 2>&1 || refuse no-python3 "python3 is required to read cargo's JSON diagnostics"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/complexity.XXXXXX") || refuse no-workdir "mktemp -d failed"
trap 'rm -rf "$WORK"' EXIT

if [ "${#JSON_FILES[@]}" -eq 0 ]; then
  command -v cargo >/dev/null 2>&1 || refuse no-cargo "cargo is not on PATH, so nothing was measured"
  cd "$REPO_ROOT" || refuse no-repo-root "cannot cd to $REPO_ROOT"
  pass=0
  run_pass() {
    # $@ = package/feature selection. --lib --bins: tests and benches are not the subject.
    pass=$((pass + 1))
    local out="$WORK/pass$pass.json" rc=0
    env RUSTFLAGS="-D warnings" cargo clippy --message-format=json --lib --bins "$@" -- "${LINT_FLAGS[@]}" \
      >"$out" 2>"$WORK/pass$pass.err" || rc=$?
    echo "complexity: probe cargo clippy --lib --bins $* -- ${LINT_FLAGS[*]} INVOKED (rc $rc)"
    if [ "$rc" -ne 0 ]; then
      echo "--- last 30 lines of pass $pass stderr ---"; tail -30 "$WORK/pass$pass.err"
      refuse clippy-failed "clippy pass $pass exited $rc (a compile error or a deny-level lint, not a complexity finding)"
    fi
    JSON_FILES+=("$out")
  }
  ex_args=(); for e in "${EXCLUDES[@]}"; do ex_args+=(--exclude "$e"); done
  a4_args=(); for e in "${ARM4_PACKAGES[@]}"; do a4_args+=(-p "$e"); done
  run_pass --workspace --all-features "${ex_args[@]}"
  run_pass -p cqlite-core --features "$CORE_FEATURES"
  run_pass -p cqlite-cli --features "$CLI_FEATURES"
  # arm 3b (#4379 read-only build): cqlite-cli without write-support, linted by run_clippy too.
  run_pass -p cqlite-cli --no-default-features --features "$CLI_RO_FEATURES"
  run_pass "${a4_args[@]}" --features "$ARM4_FEATURES"
fi

PY_RC=0
python3 -I - "$MODE" "$BASELINE" "$CLIPPY_TOML" "$BASELINE_REL" "$REGEN_CMD" "$REPO_ROOT" "$SCRIPT_DIR" "$ALLOWLIST" "${JSON_FILES[@]}" <<'PY' || PY_RC=$?
import json, os, re, sys, tempfile

mode, baseline_path, toml_path, baseline_rel, regen_cmd, repo_root = sys.argv[1:7]
script_dir = sys.argv[7]
allowlist_path = sys.argv[8]
json_files = sys.argv[9:]
sys.path.insert(0, script_dir)
import complexity_scan
LINT = "clippy::cognitive_complexity"
SKIP_KINDS = {"test", "bench", "example", "custom-build"}


def refuse(cause, detail):
    print("complexity: REFUSED cause=%s detail=%s" % (cause, detail))
    sys.exit(3)


# ---- threshold: the single source is .clippy.toml ------------------------------------------
try:
    toml_text = open(toml_path, encoding="utf-8").read()
except OSError as e:
    refuse("clippy-toml-unreadable", "%s: %s" % (toml_path, e))
m = re.search(r"(?m)^cognitive-complexity-threshold\s*=\s*(\d+)\s*(#.*)?$", toml_text)
if not m:
    refuse("threshold-undeclared", "%s has no `cognitive-complexity-threshold = N` line" % toml_path)
threshold = int(m.group(1))

# ---- measurement ---------------------------------------------------------------------------
units = set()
rs_files = set()   # .rs files rustc read for the workspace units (cargo dep-info)
by_site = {}  # (file, line) -> [name, score]
diag_count = 0
for idx, path in enumerate(json_files, 1):
    stream_units = set()
    try:
        fh = open(path, encoding="utf-8", errors="replace")
    except OSError as e:
        refuse("json-unreadable", "%s: %s" % (path, e))
    with fh:
        for lineno, raw in enumerate(fh, 1):
            raw = raw.strip()
            if raw == "":
                continue
            if not raw.startswith("{"):
                # `--message-format=json` stdout is JSON-only (stderr is a separate file): a non-JSON
                # line is a corrupted record that may have been a diagnostic. Never skip it.
                refuse("non-json-stdout", "stream %d (%s) line %d does not start with `{` (%.80r); cargo's "
                       "JSON stdout is JSON-only, so a diagnostic may have lost its opening brace"
                       % (idx, os.path.basename(path), lineno, raw))
            try:
                msg = json.loads(raw)
            except ValueError as e:
                # A line that LOOKS like a JSON record but does not parse is a truncated or corrupt
                # stream: dropping it could drop a diagnostic and read as "clean". Refuse.
                refuse("json-malformed", "stream %d (%s): a line starting with `{` is not valid JSON "
                       "(%s); the stream is truncated or corrupt" % (idx, os.path.basename(path), e))
            reason = msg.get("reason")
            if reason == "compiler-artifact":
                tgt = msg.get("target", {})
                kinds = set(tgt.get("kind", []))
                src = tgt.get("src_path", "")
                if kinds & SKIP_KINDS or not src.startswith(repo_root + os.sep):
                    continue
                u = (msg.get("package_id"), tgt.get("name"), tuple(sorted(kinds)))
                units.add(u)
                stream_units.add(u)
                dfile = None
                for fnm in msg.get("filenames", []):
                    stem = os.path.splitext(os.path.basename(fnm))[0]
                    for cand in (stem, stem[3:] if stem.startswith("lib") else None):
                        c = os.path.join(os.path.dirname(fnm), cand + ".d") if cand else None
                        if c and os.path.isfile(c):
                            dfile = c
                            break
                    if dfile:
                        break
                if dfile is None:
                    refuse("dep-info-missing", "no cargo dep-info (.d) beside %s for the unit %s, so the set of "
                           "source files rustc read is unknown and the suppression scan cannot be exact"
                           % (msg.get("filenames"), u[1]))
                try:
                    rs_files.update(complexity_scan.read_depinfo(dfile, repo_root))
                except complexity_scan.ScanError as e:
                    refuse("dep-info-unreadable", str(e))
            elif reason == "compiler-message":
                body = msg.get("message", {})
                code = (body.get("code") or {}).get("code")
                if code != LINT:
                    continue
                tgt = msg.get("target", {})
                if set(tgt.get("kind", [])) & SKIP_KINDS:
                    continue
                sm = re.search(r"cognitive complexity of \((\d+)/(\d+)\)", body.get("message", ""))
                prim = [s for s in body.get("spans", []) if s.get("is_primary")]
                if not sm or not prim:
                    refuse("diagnostic-unparseable", "a %s diagnostic had no `(score/threshold)` or no primary span" % LINT)
                if int(sm.group(2)) != threshold:
                    refuse("threshold-mismatch", "clippy reported threshold %s but %s declares %d — the lint "
                           "is not reading .clippy.toml" % (sm.group(2), toml_path, threshold))
                sp = prim[0]
                fname = sp["file_name"]
                if os.path.isabs(fname):
                    if not fname.startswith(repo_root + os.sep):
                        continue
                    fname = os.path.relpath(fname, repo_root)
                text = (sp.get("text") or [{}])[0]
                line_text = text.get("text", "")
                ident = line_text[text.get("highlight_start", 1) - 1:text.get("highlight_end", 1) - 1]
                name = ident if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident) else "<closure>"
                score = int(sm.group(1))
                diag_count += 1
                # (file, line, column, name): two functions or closures on ONE line, including ones
                # expanded from one macro invocation, are distinct sites.
                site = (fname, sp["line_start"], sp.get("column_start", 0), name)
                prev = by_site.get(site)
                if prev is None or score > prev[1]:
                    by_site[site] = [name, score]
    if not stream_units:
        refuse("zero-units-checked", "clippy stream %d (%s) reported no workspace unit, so its (empty) "
               "diagnostic stream would read as 'nothing over the threshold' without anything having "
               "been measured" % (idx, os.path.basename(path)))

if not units:
    refuse("zero-units-checked", "no workspace unit was reported by cargo, so an empty diagnostic stream "
           "would read as 'nothing over the threshold' without anything having been measured")

# identity: enclosing item path from a token scan of the source (complexity_scan.py, #4706)
IDS = {}


def identity(fname):
    if fname not in IDS:
        try:
            with open(os.path.join(repo_root, fname), encoding="utf-8", errors="replace") as fh:
                src = fh.read()
        except OSError as e:
            refuse("source-unreadable", "%s: %s — the identity scan needs the source" % (fname, e))
        try:
            IDS[fname] = complexity_scan.FileIdentity(fname, src)
        except complexity_scan.ScanError as e:
            refuse("identity-unresolvable", str(e))
    return IDS[fname]


measured = {}
for site in sorted(by_site):
    fname, line, col, name = site
    score = by_site[site][1]
    try:
        if name == "<closure>":
            key = identity(fname).key_for_closure(line, col)
        else:
            key = identity(fname).key_for_fn(name, line, col)
    except complexity_scan.ScanError as e:
        refuse("identity-unresolvable", str(e))
    # a `<fn>/closures:max` key aggregates every over-threshold closure of the fn (MAX); fn keys are unique
    # per site (identity() refuses ambiguity), so a repeat can only be a closure or a duplicate matrix pass.
    measured[key] = max(score, measured.get(key, 0))

print("complexity: MEASURED %d workspace unit(s) checked across %d clippy stream(s); %d diagnostic(s) -> %d "
      "distinct function(s) over %d" % (len(units), len(json_files), diag_count, len(measured), threshold))

# ---- suppression scan over the files rustc actually read (#4706) -------------------------------
try:
    s_hits, s_unlisted, s_stale, _allow = complexity_scan.scan_files(repo_root, sorted(rs_files), allowlist_path)
except complexity_scan.ScanError as e:
    refuse("suppression-scan", str(e))
complexity_scan.report(s_hits, s_unlisted, s_stale, len(rs_files))
supp_fail = bool(s_unlisted or s_stale)
if supp_fail and mode == "regenerate":
    refuse("suppression-present", "an unlisted suppression or stale allowlist entry above would drop its function "
           "from the baseline or leave a dormant permission; remove it or allowlist it with a reason")

HEADER = """# scripts/ci/complexity-baseline.txt — THE COGNITIVE-COMPLEXITY RATCHET BASELINE (issue #4042).
# GENERATED FILE — do not hand-edit; regenerate with ONE command:
#
#   %s
#
# WHAT IT IS. Every function over `cognitive-complexity-threshold` (.clippy.toml) in the lib and bin code
# the gate's clippy covers, with its clippy score. The gate's `complexity` component re-measures and
# compares. A NEW function over the threshold, or an INCREASE in a listed function's score, FAILs. A
# decrease or a function that is gone is reported (regenerate to tighten) and never fails.
#
# THIS IS A RATCHET AND A TRIAGE POINTER, NEVER A REFACTOR VERDICT. Clippy's metric is closer to cyclomatic
# complexity than to Sonar's nesting-weighted one: decision points count and early returns are discounted,
# so a flat dispatch match over type codes or flag bits scores high and reads fine. NESTING is the lead.
# Justify any refactor on readability/testability, never on moving a number (docs/development/gate-ops.md).
#
# GRAMMAR (closed; the reader REFUSES rather than guesses):
#   `threshold <N>`            exactly once, and equal to .clippy.toml's cognitive-complexity-threshold
#   `<path>::<item path> <score>`  one per function, score > threshold; the item path is the enclosing
#                              `mod:`/`trait:`/`impl:`/`fn:` chain joined by `/` (closures aggregate to one
#                              `<fn path>/closures:max` entry holding their MAX score; #4706); sorted (LC_ALL=C), no duplicate keys
#   blank lines and lines whose FIRST character is `#` are skipped
""" % regen_cmd


def render(entries):
    lines = [HEADER.rstrip("\n"), "threshold %d" % threshold]
    for k in sorted(entries.keys(), key=lambda s: s.encode()):
        lines.append("%s %d" % (k, entries[k]))
    return "\n".join(lines) + "\n"


if mode == "regenerate":
    d = os.path.dirname(os.path.abspath(baseline_path))
    fd, tmp = tempfile.mkstemp(prefix=".complexity-baseline.", dir=d)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(render(measured))
    os.replace(tmp, baseline_path)
    print("complexity: REGENERATED %s with %d function(s) over %d" % (baseline_rel, len(measured), threshold))
    sys.exit(0)

# ---- baseline ------------------------------------------------------------------------------
try:
    btext = open(baseline_path, encoding="utf-8").read()
except OSError as e:
    refuse("baseline-unreadable", "%s: %s — regenerate with `%s`" % (baseline_path, e, regen_cmd))
base = {}
btheshold = None
for n, line in enumerate(btext.split("\n"), 1):
    if line == "" or line.startswith("#"):
        continue
    t = re.fullmatch(r"threshold (\d+)", line)
    if t:
        if btheshold is not None:
            refuse("baseline-malformed", "line %d: duplicate `threshold` line" % n)
        btheshold = int(t.group(1))
        continue
    e = re.fullmatch(r"(\S+::\S+) (\d+)", line)
    if not e:
        refuse("baseline-malformed", "line %d: %r matches no grammar production" % (n, line))
    if e.group(1) in base:
        refuse("baseline-malformed", "line %d: duplicate key %s" % (n, e.group(1)))
    if int(e.group(2)) <= threshold:
        refuse("baseline-malformed", "line %d: score %s is not over the threshold %d" % (n, e.group(2), threshold))
    base[e.group(1)] = int(e.group(2))
if btheshold is None:
    refuse("baseline-malformed", "no `threshold N` line")
if btheshold != threshold:
    refuse("baseline-threshold-mismatch", "baseline was generated at threshold %d but .clippy.toml says %d — "
           "regenerate with `%s`" % (btheshold, threshold, regen_cmd))

new, grown, shrunk, stale = [], [], [], []
for k, s in sorted(measured.items()):
    if k not in base:
        new.append((k, s))
    elif s > base[k]:
        grown.append((k, base[k], s))
    elif s < base[k]:
        shrunk.append((k, base[k], s))
for k, s in sorted(base.items()):
    if k not in measured:
        stale.append((k, s))

for k, s in new:
    print("complexity: NEW %s scores %d (> %d) and is not in the baseline" % (k, s, threshold))
for k, o, s in grown:
    print("complexity: GROWN %s %d -> %d" % (k, o, s))
for k, o, s in shrunk:
    print("complexity: SHRUNK %s %d -> %d (regenerate to tighten the baseline)" % (k, o, s))
for k, s in stale:
    print("complexity: STALE %s (was %d) is gone or now under the threshold (regenerate to drop it)" % (k, s))

print("complexity: %d function(s) over %d RECOGNISED, %d new, %d grown, %d shrunk, %d stale"
      % (len(measured), threshold, len(new), len(grown), len(shrunk), len(stale)))
if new or grown:
    print("complexity: verdict INCREASE")
    print("complexity: FAIL — reduce the function's complexity (split by responsibility), do not raise the "
          "baseline to fit. If a function was only RENAMED or MOVED, or the increase is deliberate and "
          "approved, run `%s` and justify it in the PR." % regen_cmd)
    sys.exit(1)
print("complexity: verdict NO-INCREASE")
if supp_fail:
    print("complexity: FAIL — an unlisted #[allow]/#[expect]/override of the lint would let a function leave the "
          "ratchet, or a stale allowlist entry is a dormant permission; remove it, or list the suppression in "
          "scripts/ci/complexity-suppression-allowlist.txt with a reason")
    sys.exit(1)
sys.exit(0)
PY
exit "$PY_RC"
