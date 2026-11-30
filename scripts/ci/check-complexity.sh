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
# FUNCTION IDENTITY — stable under line moves
#   `<repo-relative path>::<fn name>`. The name is the identifier under the diagnostic's primary
#   span. The `#k` suffix is the ORDINAL of the definition among ALL `fn <name>` definitions in that
#   file, in source order, found by a plain source scan (clippy scores only the over-threshold ones,
#   so counting those alone would let a function dropping under the threshold renumber its
#   neighbour). k=1 has no suffix. The scan is textual (comments and strings are not stripped), so
#   a `fn name` inside a comment shifts later ordinals: a conscious `--regenerate`, never a silent
#   pass. DECLARED LIMITATION: a function the scan cannot place (macro-generated, closure, or a
#   span whose line has no `fn <name>`) is keyed `<unscanned-NAME>` with an ordinal among the
#   unscanned diagnostics of the file, and the guard prints a `NOTE` line for each. Renaming or
#   moving a listed function shows as one NEW + one stale: regenerate, deliberately. Scores are
#   deduplicated across the matrix passes by (file, line) and the MAX is kept.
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
#   --print-flags          print the `-- ...` lint flags and exit (self-test pins them)
set -uo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../.." && pwd)
BASELINE="$SCRIPT_DIR/complexity-baseline.txt"
CLIPPY_TOML="$REPO_ROOT/.clippy.toml"
BASELINE_REL="scripts/ci/complexity-baseline.txt"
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

python3 -I - "$MODE" "$BASELINE" "$CLIPPY_TOML" "$BASELINE_REL" "$REGEN_CMD" "$REPO_ROOT" "${JSON_FILES[@]}" <<'PY'
import json, os, re, sys, tempfile

mode, baseline_path, toml_path, baseline_rel, regen_cmd, repo_root = sys.argv[1:7]
json_files = sys.argv[7:]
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
by_site = {}  # (file, line) -> [name, score]
diag_count = 0
for idx, path in enumerate(json_files, 1):
    stream_units = set()
    try:
        fh = open(path, encoding="utf-8", errors="replace")
    except OSError as e:
        refuse("json-unreadable", "%s: %s" % (path, e))
    with fh:
        for raw in fh:
            raw = raw.strip()
            if not raw.startswith("{"):
                continue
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

# identity: path::name, `#k` = ordinal among ALL `fn <name>` definitions in the file (source scan)
FN_CACHE = {}


def fn_lines(fname, name):
    key = (fname, name)
    if key not in FN_CACHE:
        try:
            with open(os.path.join(repo_root, fname), encoding="utf-8", errors="replace") as fh:
                src = fh.read().split("\n")
        except OSError as e:
            refuse("source-unreadable", "%s: %s — the identity ordinal needs the source" % (fname, e))
        pat = re.compile(r"(?<![A-Za-z0-9_])fn\s+%s(?![A-Za-z0-9_])" % re.escape(name))
        out = []
        for n, text in enumerate(src, 1):
            out.extend([n] * len(pat.findall(text)))
        FN_CACHE[key] = out
    return FN_CACHE[key]


measured = {}
unscanned_seen = {}
line_rank = {}
for site in sorted(by_site):
    fname, line, col, name = site
    score = by_site[site][1]
    placed = fn_lines(fname, name) if name != "<closure>" else []
    rank = line_rank.get((fname, line, name), 0)
    line_rank[(fname, line, name)] = rank + 1
    if line in placed and rank < placed.count(line):
        k = placed.index(line) + rank + 1
        key = "%s::%s" % (fname, name) + ("" if k == 1 else "#%d" % k)
    else:
        ub = "%s::<unscanned-%s>" % (fname, name.strip("<>"))
        unscanned_seen[ub] = unscanned_seen.get(ub, 0) + 1
        key = ub if unscanned_seen[ub] == 1 else "%s#%d" % (ub, unscanned_seen[ub])
        print("complexity: NOTE %s (line %d) has no `fn %s` on that line (macro-generated or closure); "
              "keyed by ordinal among the file's unscanned diagnostics" % (key, line, name))
    measured[key] = score

print("complexity: MEASURED %d workspace unit(s) checked across %d clippy stream(s); %d diagnostic(s) -> %d "
      "distinct function(s) over %d" % (len(units), len(json_files), diag_count, len(measured), threshold))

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
#   `<path>::<fn> <score>`     one per function, score > threshold; `#k` = ordinal of the definition among ALL
#                              `fn <name>` in the file (source order; k=1 has no suffix); sorted (LC_ALL=C), no duplicate keys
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
    e = re.fullmatch(r"(\S+::[^\s:]+(?:#\d+)?) (\d+)", line)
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
sys.exit(0)
PY
