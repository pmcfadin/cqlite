#!/usr/bin/env bash
# test_check_complexity.sh — SELF-TEST WITH TEETH for the cognitive-complexity ratchet
# (scripts/ci/check-complexity.sh, issue #4042 AC1/AC3).
#
# Every FAIL path has a NEGATIVE CONTROL that is shown to fail, and every PASS path has a
# positive control, so a guard that always exits 0 (or always 1) cannot satisfy this file.
#
# Offline cases drive the guard with PLANTED cargo-JSON (--from-json); one LIVE case (L1) runs the
# real `cargo clippy` over a throwaway crate holding a deliberately over-threshold function, with
# the guard's own `--print-flags` lint flags, and proves BOTH that the flags make the lint fire
# (AC1) and that without them it stays silent (so the enforcement is the flags, not luck).
#
# Hermetic: no network, no datasets, no repo mutation (the throwaway crate and every fixture live
# in a mktemp dir). L1 needs cargo and SKIPs loudly without it.
set -uo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../.." && pwd)
GUARD="$REPO_ROOT/scripts/ci/check-complexity.sh"
TMPROOT=$(mktemp -d "${TMPDIR:-/tmp}/test-complexity.XXXXXX") || { echo "FATAL: mktemp"; exit 1; }
trap 'rm -rf "$TMPROOT"' EXIT

show_out() { sed 's/^/    | /' <<<"$OUT"; }
PASS=0; FAIL=0
ok()  { printf 'ok   - %s\n' "$1"; PASS=$((PASS + 1)); }
bad() { printf 'FAIL - %s\n' "$1"; FAIL=$((FAIL + 1)); }
# expect <desc> <want-rc> <want-text-or-empty> ; uses $OUT and $RC from the last run
expect() {
  local desc="$1" want_rc="$2" want_txt="${3:-}"
  if [ "$RC" -ne "$want_rc" ]; then bad "$desc (rc=$RC want $want_rc)"; show_out; return; fi
  if [ -n "$want_txt" ] && ! grep -qF -- "$want_txt" <<<"$OUT"; then
    bad "$desc (rc ok, output lacks: $want_txt)"; show_out; return
  fi
  ok "$desc"
}

[ -f "$GUARD" ] || { echo "FATAL: $GUARD missing"; exit 1; }

# ---- fixtures ------------------------------------------------------------------------------
ROOT="$TMPROOT/ws"            # a fake workspace root: diagnostics are relativised to it
mkdir -p "$ROOT"
TOML="$TMPROOT/clippy.toml"
printf 'cognitive-complexity-threshold = 30\n' >"$TOML"

# gen <out> <units> [file:line:name:score ...] — a cargo JSON stream
gen() {
  local out="$1" units="$2"; shift 2
  python3 -I - "$out" "$units" "$ROOT" "$@" <<'PY'
import json, os, sys
out, units, root = sys.argv[1], int(sys.argv[2]), sys.argv[3]
specs = sys.argv[4:]
# the identity scan reads real source: write each file with `pub fn NAME` at its line (score 0 =
# an UNDER-threshold definition: source only, no diagnostic). `macro:` names get no `fn` line.
src, top = {}, {}
for spec in specs:
    f, line, name, score = (spec.split(":") + ["1"])[:4]
    lines = src.setdefault(f, {})
    top[f] = max(top.get(f, 0), int(line))
    if not name.startswith("macro_") and name != "closure":
        lines[int(line)] = "pub fn %s(x: u32) -> u32 {" % name
for f, lines in src.items():
    os.makedirs(os.path.dirname(os.path.join(root, f)) or root, exist_ok=True)
    with open(os.path.join(root, f), "w") as fh:
        fh.write("\n".join(lines.get(n, "") for n in range(1, top[f] + 1)) + "\n")
with open(out, "w") as fh:
    for i in range(units):
        fh.write(json.dumps({"reason": "compiler-artifact", "package_id": "p%d" % i,
                             "target": {"kind": ["lib"], "name": "u%d" % i, "src_path": root + "/u%d/src/lib.rs" % i}}) + "\n")
    for spec in specs:
        parts = spec.split(":")
        f, line, name, score = parts[:4]
        if score == "0":
            continue
        if name == "closure":      # a closure: span starts at its column, text is not an identifier
            col = int(parts[4])
            txt = " " * (col - 1) + "|x| {x}" + " " * 40
            name = "|x| {"
        else:
            txt = "pub fn %s(x: u32) -> u32 {" % name
            col = txt.index(name) + 1
        thr = 30
        if score.startswith("T"):   # T<thr>/<score>: lint reporting a different threshold
            thr, score = [int(v) for v in score[1:].split("/")]
        fh.write(json.dumps({"reason": "compiler-message", "target": {"kind": ["lib"], "name": "u0", "src_path": root + "/" + f},
            "message": {"code": {"code": "clippy::cognitive_complexity"},
                        "message": "the function has a cognitive complexity of (%s/%d)" % (score, thr),
                        "spans": [{"is_primary": True, "file_name": f, "line_start": int(line), "column_start": col,
                                   "text": [{"text": txt, "highlight_start": col, "highlight_end": col + len(name)}]}]}}) + "\n")
        # a different lint on the same function must be ignored
        fh.write(json.dumps({"reason": "compiler-message", "target": {"kind": ["lib"], "name": "u0", "src_path": root + "/" + f},
            "message": {"code": {"code": "clippy::needless_return"}, "message": "unneeded return", "spans": []}}) + "\n")
PY
}

# baseline <out> [key=score ...]
baseline() {
  local out="$1"; shift
  { printf '# test baseline\nthreshold 30\n'; local kv; for kv in "$@"; do printf '%s %s\n' "${kv%=*}" "${kv#*=}"; done; } >"$out"
}

run() { # run <json> <baseline> [extra guard args...]
  local json="$1" base="$2"; shift 2
  OUT=$(bash "$GUARD" --from-json "$json" --baseline "$base" --clippy-toml "$TOML" --repo-root "$ROOT" "$@" 2>&1); RC=$?
}

B="$TMPROOT/baseline.txt"; J="$TMPROOT/j.json"

# ---- A. PASS paths (positive controls) -----------------------------------------------------
gen "$J" 2 a/x.rs:10:alpha:40 b/y.rs:20:beta:35
baseline "$B" a/x.rs::alpha=40 b/y.rs::beta=35
run "$J" "$B"
expect "A1 matching baseline PASSes" 0 "complexity: 2 function(s) over 30 RECOGNISED, 0 new, 0 grown, 0 shrunk, 0 stale"
grep -qF "verdict NO-INCREASE" <<<"$OUT" && ok "A1b verdict token printed" || bad "A1b verdict token missing"

gen "$J" 2 a/x.rs:900:alpha:40 b/y.rs:2:beta:35     # same functions, lines moved
run "$J" "$B"
expect "A2 identity is stable under LINE MOVES (path::fn, no line numbers)" 0 "0 new, 0 grown"

gen "$J" 2 a/x.rs:10:alpha:37 b/y.rs:20:beta:35
run "$J" "$B"
expect "A3 a DECREASE passes and is REPORTED as shrunk" 0 "SHRUNK a/x.rs::alpha 40 -> 37"

gen "$J" 2 a/x.rs:10:alpha:40
run "$J" "$B"
expect "A4 a REMOVED function passes and is REPORTED stale" 0 "STALE b/y.rs::beta (was 35)"

gen "$J" 1
baseline "$TMPROOT/empty-base.txt"
run "$J" "$TMPROOT/empty-base.txt"
expect "A5 empty diagnostics over >=1 checked unit reports '0 function(s) over 30 RECOGNISED', not a bare 0" 0 "complexity: 0 function(s) over 30 RECOGNISED, 0 new, 0 grown, 0 shrunk, 0 stale"
grep -q "MEASURED 1 workspace unit" <<<"$OUT" && ok "A5b the MEASURED line states the unit count" || bad "A5b MEASURED unit count missing"

gen "$J" 1 a/x.rs:10:dup:40 a/x.rs:50:dup:33
baseline "$B" a/x.rs::dup=40 'a/x.rs::dup#2=33'
run "$J" "$B"
expect "A6 same-named functions in one file get #2 in source order" 0 "2 function(s) over 30 RECOGNISED, 0 new"

# ---- B. FAIL paths, each with a negative control shown to fail -----------------------------
gen "$J" 2 a/x.rs:10:alpha:40 b/y.rs:20:beta:35 c/z.rs:5:gamma:31
baseline "$B" a/x.rs::alpha=40 b/y.rs::beta=35
run "$J" "$B"
expect "B1 NEG-CONTROL: a NEW function over the threshold FAILs and is named" 1 "NEW c/z.rs::gamma scores 31"
grep -qF "verdict INCREASE" <<<"$OUT" && ok "B1b INCREASE verdict printed" || bad "B1b INCREASE verdict missing"

gen "$J" 2 a/x.rs:10:alpha:41 b/y.rs:20:beta:35
baseline "$B" a/x.rs::alpha=40 b/y.rs::beta=35
run "$J" "$B"
expect "B2 NEG-CONTROL: a listed function whose score GREW by 1 FAILs and is named" 1 "GROWN a/x.rs::alpha 40 -> 41"

gen "$J" 2 a/x.rs:10:alpha:40 b/y.rs:20:beta:35 a/x.rs:80:alpha:31
baseline "$B" a/x.rs::alpha=40 b/y.rs::beta=35
run "$J" "$B"
expect "B3 NEG-CONTROL: a second same-named function over the threshold is NEW (#2)" 1 "NEW a/x.rs::alpha#2"

gen "$J" 2 a/x.rs:10:renamed:40 b/y.rs:20:beta:35
baseline "$B" a/x.rs::alpha=40 b/y.rs::beta=35
run "$J" "$B"
expect "B4 a RENAMED listed function is NEW + stale (regenerate is a conscious act)" 1 "STALE a/x.rs::alpha"

# ---- C. REFUSALS (an unmeasurable run is never a pass) -------------------------------------
gen "$J" 0
baseline "$B" a/x.rs::alpha=40
run "$J" "$B"
expect "C1 NEG-CONTROL: zero checked units is REFUSED, an empty stream is not 'clean'" 3 "cause=zero-units-checked"

gen "$J" 1 a/x.rs:10:alpha:T20/40
baseline "$B" a/x.rs::alpha=40
run "$J" "$B"
expect "C2 clippy reporting a threshold other than .clippy.toml's is REFUSED" 3 "cause=threshold-mismatch"

printf '# x\nthreshold 30\ngarbage line\n' >"$TMPROOT/bad.txt"
gen "$J" 1
run "$J" "$TMPROOT/bad.txt"
expect "C3 a malformed baseline is REFUSED" 3 "cause=baseline-malformed"

printf 'threshold 15\n' >"$TMPROOT/bad.txt"
run "$J" "$TMPROOT/bad.txt"
expect "C4 a baseline at a different threshold is REFUSED" 3 "cause=baseline-threshold-mismatch"

run "$J" "$TMPROOT/does-not-exist.txt"
expect "C5 a missing baseline is REFUSED" 3 "cause=baseline-unreadable"

printf 'enum-variant-size-threshold = 200\n' >"$TMPROOT/notoml.toml"
OUT=$(bash "$GUARD" --from-json "$J" --baseline "$B" --clippy-toml "$TMPROOT/notoml.toml" --repo-root "$ROOT" 2>&1); RC=$?
expect "C6 a .clippy.toml with no cognitive threshold is REFUSED" 3 "cause=threshold-undeclared"

# ---- D. --regenerate ------------------------------------------------------------------------
gen "$J" 2 a/x.rs:10:alpha:41 c/z.rs:5:gamma:31
baseline "$B" a/x.rs::alpha=40 b/y.rs::beta=35
run "$J" "$B"; expect "D1 precondition: the stale+grown+new baseline FAILs" 1 ""
run "$J" "$B" --regenerate; expect "D2 --regenerate rewrites the baseline" 0 "REGENERATED"
run "$J" "$B"
expect "D3 after --regenerate the same input PASSes with nothing stale (the dropped function is gone)" 0 "2 function(s) over 30 RECOGNISED, 0 new, 0 grown, 0 shrunk, 0 stale"
grep -q 'b/y.rs::beta' "$B" && bad "D4 regenerated baseline still lists the removed function" || ok "D4 regenerated baseline dropped the removed function"
grep -qF "a/x.rs::alpha 41" "$B" && ok "D5 regenerated baseline carries the new score" || bad "D5 new score missing"
LC_ALL=C sort -c <(grep -v '^#\|^threshold' "$B") 2>/dev/null && ok "D6 regenerated entries are sorted" || bad "D6 regenerated baseline not sorted"

# ---- E. config honesty + drift pins ----------------------------------------------------------
if grep -q '^too-many-lines-threshold' "$REPO_ROOT/.clippy.toml"; then
  bad "E1 .clippy.toml still carries the dead too-many-lines-threshold (AC5)"
else ok "E1 .clippy.toml carries no threshold for a lint nothing enables (AC5)"; fi
grep -q '^cognitive-complexity-threshold = 30' "$REPO_ROOT/.clippy.toml" && ok "E2 .clippy.toml declares threshold 30" || bad "E2 threshold line missing"
grep -q '^nursery = "allow"' "$REPO_ROOT/Cargo.toml" && ok "E3 the whole nursery group stays allowed (only the one lint is enabled, by name)" || bad "E3 nursery group no longer allowed"
flags=$(bash "$GUARD" --print-flags | head -1)
[ "$flags" = "-W warnings -W clippy::cognitive_complexity" ] && ok "E4 lint flags pinned" || bad "E4 lint flags drifted: $flags"
core=$(bash "$GUARD" --print-flags | sed -n 's/^core-features=//p'); cli=$(bash "$GUARD" --print-flags | sed -n 's/^cli-features=//p')
gate_core=$(grep -c -F -- "\"$core\"" "$REPO_ROOT/scripts/agent-gate.sh")
gate_cli=$(grep -c -F -- "\"$cli\"" "$REPO_ROOT/scripts/agent-gate.sh")
[ "$gate_core" -ge 1 ] && ok "E5 matrix-drift: cqlite-core feature list equals run_clippy's" || bad "E5 matrix-drift: core feature list differs from run_clippy"
[ "$gate_cli" -ge 1 ] && ok "E6 matrix-drift: cqlite-cli feature list equals run_clippy's" || bad "E6 matrix-drift: cli feature list differs from run_clippy"
if [ -f "$REPO_ROOT/scripts/ci/complexity-baseline.txt" ]; then
  gen "$J" 1
  OUT=$(bash "$GUARD" --from-json "$J" --baseline "$REPO_ROOT/scripts/ci/complexity-baseline.txt" --clippy-toml "$REPO_ROOT/.clippy.toml" --repo-root "$ROOT" 2>&1); RC=$?
  [ "$RC" -ne 3 ] && ok "E7 the committed baseline parses (grammar, threshold, scores over threshold)" || { bad "E7 committed baseline REFUSED"; show_out; }
else bad "E7 committed baseline missing"; fi

# ---- F. identity: ordinal over ALL same-named definitions, not only the over-threshold ones --
gen "$J" 1 a/x.rs:5:dup:0 a/x.rs:10:dup:40
baseline "$B" 'a/x.rs::dup#2=40'
run "$J" "$B"
expect "F1 an UNDER-threshold same-named fn earlier in the file makes the flagged one dup#2 (stable identity)" 0 "1 function(s) over 30 RECOGNISED, 0 new"
baseline "$B" a/x.rs::dup=40
run "$J" "$B"
expect "F2 NEG-CONTROL: a baseline keyed as if the under-threshold sibling did not exist FAILs (NEW dup#2)" 1 "NEW a/x.rs::dup#2"

gen "$J" 1 a/x.rs:10:macro_gen:40
run "$J" "$TMPROOT/empty-base.txt"
expect "F3 NEG-CONTROL: a function the source scan cannot place is reported distinctly (NOTE) and FAILs when unbaselined" 1 "NOTE a/x.rs::<unscanned-macro_gen> (line 10)"
baseline "$B" 'a/x.rs::<unscanned-macro_gen>=40'
run "$J" "$B"
expect "F4 the unscanned key can be grandfathered (declared limitation)" 0 "1 function(s) over 30 RECOGNISED, 0 new"

gen "$J" 1 a/x.rs:10:alpha:40
rm -f "$ROOT/a/x.rs"
baseline "$B" a/x.rs::alpha=40
run "$J" "$B"
expect "F5 an unreadable source file is REFUSED, never guessed" 3 "cause=source-unreadable"

# ---- G. input integrity ----------------------------------------------------------------------
gen "$J" 1 a/x.rs:10:alpha:40
baseline "$B" a/x.rs::alpha=40
run "$J" "$B"; expect "G0 control: the intact stream PASSes" 0 "0 new, 0 grown"
cp "$J" "$TMPROOT/j-bad.json"; printf '{"reason": "compiler-mess\n' >>"$TMPROOT/j-bad.json"
run "$TMPROOT/j-bad.json" "$B"
expect "G1 NEG-CONTROL: a line starting with { that is not valid JSON is REFUSED, not dropped" 3 "cause=json-malformed"
sz=$(wc -c <"$J"); head -c "$((sz - 25))" "$J" >"$TMPROOT/j-trunc.json"
run "$TMPROOT/j-trunc.json" "$B"
expect "G2 NEG-CONTROL: a stream truncated mid-line (no final newline) is REFUSED" 3 "cause=json-malformed"
run "$TMPROOT/no-such-stream.json" "$B"
expect "G3 NEG-CONTROL: an unreadable --from-json file is REFUSED" 3 "cause=json-unreadable"
cp "$J" "$TMPROOT/j-noscore.json"
python3 -I -c '
import json,sys
print(json.dumps({"reason":"compiler-message","target":{"kind":["lib"]},"message":{"code":{"code":"clippy::cognitive_complexity"},"message":"complexity is high","spans":[{"is_primary":True,"file_name":"a/x.rs","line_start":3,"text":[]}]}}))' >>"$TMPROOT/j-noscore.json"
run "$TMPROOT/j-noscore.json" "$B"
expect "G4 NEG-CONTROL: a cognitive_complexity diagnostic with no (score/threshold) is REFUSED" 3 "cause=diagnostic-unparseable"
gen "$J" 1 a/x.rs:10:alpha:40; gen "$TMPROOT/j2.json" 0
OUT=$(bash "$GUARD" --from-json "$J" "$TMPROOT/j2.json" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" 2>&1); RC=$?
expect "G5 NEG-CONTROL: every stream must check >=1 unit; an empty second stream is REFUSED naming it" 3 "clippy stream 2 (j2.json)"
gen "$TMPROOT/j2.json" 1
OUT=$(bash "$GUARD" --from-json "$J" "$TMPROOT/j2.json" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" 2>&1); RC=$?
expect "G6 control: two streams that each checked a unit PASS" 0 "across 2 clippy stream(s)"

# ---- I. two over-threshold closures on ONE line stay distinct (dedupe key has the column) ------
gen "$J" 1 a/x.rs:10:closure:40:13 a/x.rs:10:closure:35:40
baseline "$B" 'a/x.rs::<unscanned-closure>=40' 'a/x.rs::<unscanned-closure>#2=35'
run "$J" "$B"
expect "I1 two closures on one line are TWO functions (not collapsed by a (file,line) key)" 0 "2 function(s) over 30 RECOGNISED, 0 new, 0 grown"
gen "$J" 1 a/x.rs:10:closure:41:13 a/x.rs:10:closure:35:40
run "$J" "$B"
expect "I2 NEG-CONTROL: growth of the FIRST closure FAILs" 1 "GROWN a/x.rs::<unscanned-closure> 40 -> 41"
gen "$J" 1 a/x.rs:10:closure:40:13 a/x.rs:10:closure:36:40
run "$J" "$B"
expect "I3 NEG-CONTROL: growth of the SECOND closure FAILs" 1 "GROWN a/x.rs::<unscanned-closure>#2 35 -> 36"
baseline "$B" 'a/x.rs::<unscanned-closure>=40'
gen "$J" 1 a/x.rs:10:closure:40:13 a/x.rs:10:closure:35:40
run "$J" "$B"
expect "I4 NEG-CONTROL: a second closure on the line that is not baselined is NEW" 1 "NEW a/x.rs::<unscanned-closure>#2"

# ---- H. real-mode failures -------------------------------------------------------------------
mkdir -p "$TMPROOT/stub"; printf '#!/bin/sh\nexit 101\n' >"$TMPROOT/stub/cargo"; chmod +x "$TMPROOT/stub/cargo"
OUT=$(PATH="$TMPROOT/stub:$PATH" bash "$GUARD" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" 2>&1); RC=$?
expect "H1 NEG-CONTROL: a clippy pass exiting 101 (stub cargo) is REFUSED as clippy-failed" 3 "cause=clippy-failed"

# ---- E (cont). the REST of the matrix is pinned against run_clippy ----------------------------
rc_body=$(sed -n '/^run_clippy() {/,/^}/p' "$REPO_ROOT/scripts/agent-gate.sh")
gate_ex=$(grep -o -e '--exclude [A-Za-z0-9_-]*' <<<"$rc_body" | awk '{printf "%s ", $2}'); gate_ex="${gate_ex% }"
guard_ex=$(bash "$GUARD" --print-flags | sed -n 's/^excludes=//p')
[ -n "$gate_ex" ] && [ "$gate_ex" = "$guard_ex" ] && ok "E8 matrix-drift: --exclude list equals run_clippy's ($gate_ex)" || bad "E8 matrix-drift: exclude list '$guard_ex' vs run_clippy '$gate_ex'"
a4p=$(bash "$GUARD" --print-flags | sed -n 's/^arm4-packages=//p'); a4f=$(bash "$GUARD" --print-flags | sed -n 's/^arm4-features=//p')
a4s=""; for p in $a4p; do a4s="$a4s-p $p "; done; a4s="$a4s--features $a4f"
grep -qF -- "$a4s" <<<"$rc_body" && ok "E9 matrix-drift: arm-4 packages and features equal run_clippy's ($a4s)" || bad "E9 matrix-drift: arm 4 '$a4s' not found in run_clippy"
ro=$(bash "$GUARD" --print-flags | sed -n 's/^cli-ro-features=//p')
grep -qF -- "-p cqlite-cli --all-targets" <<<"$rc_body" && grep -qF -- "--no-default-features --features \"$ro\"" <<<"$rc_body" && ok "E10 matrix-drift: arm 3b (cqlite-cli read-only build, --no-default-features --features $ro) equals run_clippy's" || bad "E10 matrix-drift: arm 3b '$ro' not found in run_clippy"

# ---- L. LIVE: real clippy over a throwaway crate (AC1) ---------------------------------------
if command -v cargo >/dev/null 2>&1; then
  CR="$TMPROOT/fixture"; mkdir -p "$CR/src"
  printf '[package]\nname = "ccfix"\nversion = "0.0.0"\nedition = "2021"\n[lib]\npath = "src/lib.rs"\n' >"$CR/Cargo.toml"
  printf 'cognitive-complexity-threshold = 30\n' >"$CR/.clippy.toml"
  {
    echo 'pub fn over_threshold(x: u32) -> u32 {'
    echo '    let mut s = 0;'
    for i in $(seq 1 40); do echo "    if x > $i { s += 1; }"; done
    echo '    s'
    echo '}'
    echo 'pub fn small(x: u32) -> u32 { if x > 1 { 1 } else { 0 } }'
  } >"$CR/src/lib.rs"
  read -r -a FLAGS <<<"$(bash "$GUARD" --print-flags | head -1)"
  # with the guard's flags
  ( cd "$CR" && CARGO_TARGET_DIR="$TMPROOT/fixture-target" env RUSTFLAGS="-D warnings" \
      cargo clippy --message-format=json --lib -- "${FLAGS[@]}" >"$TMPROOT/live-on.json" 2>"$TMPROOT/live-on.err" ); lrc=$?
  [ "$lrc" -eq 0 ] && ok "L1a RUSTFLAGS=-D warnings + the guard's flags: clippy exits 0 (warn is not escalated)" || { bad "L1a clippy exited $lrc"; tail -5 "$TMPROOT/live-on.err" | sed 's/^/    | /'; }
  baseline "$TMPROOT/empty-base.txt"
  OUT=$(bash "$GUARD" --from-json "$TMPROOT/live-on.json" --baseline "$TMPROOT/empty-base.txt" --clippy-toml "$CR/.clippy.toml" --repo-root "$CR" 2>&1); RC=$?
  expect "L1b NEG-CONTROL (AC1): the real over-threshold function FAILs the ratchet" 1 "NEW src/lib.rs::over_threshold scores"
  grep -q "src/lib.rs::small" <<<"$OUT" && bad "L1c the under-threshold function was flagged" || ok "L1c the under-threshold function is not flagged"
  baseline "$TMPROOT/live-base.txt" "src/lib.rs::over_threshold=$(sed -n 's/.*scores \([0-9]*\) .*/\1/p' <<<"$OUT" | head -1)"
  OUT=$(bash "$GUARD" --from-json "$TMPROOT/live-on.json" --baseline "$TMPROOT/live-base.txt" --clippy-toml "$CR/.clippy.toml" --repo-root "$CR" 2>&1); RC=$?
  expect "L1d grandfathering the real function in the baseline PASSes (positive control)" 0 "1 function(s) over 30 RECOGNISED, 0 new, 0 grown"
  OUT=$(CARGO_TARGET_DIR="$TMPROOT/fixture-target" bash "$GUARD" --baseline "$TMPROOT/empty-base.txt" --clippy-toml "$CR/.clippy.toml" --repo-root "$CR" 2>&1); RC=$?
  expect "H2 NEG-CONTROL: a matrix package missing from the workspace (real cargo, -p cqlite-core) is REFUSED" 3 "cause=clippy-failed"
  # without the flags the lint is silent: proves the flags, not the config, carry the enforcement
  ( cd "$CR" && CARGO_TARGET_DIR="$TMPROOT/fixture-target" env RUSTFLAGS="-D warnings" \
      cargo clippy --message-format=json --lib >"$TMPROOT/live-off.json" 2>/dev/null )
  if grep -q 'clippy::cognitive_complexity' "$TMPROOT/live-off.json"; then
    bad "L1e without the flags the lint fired (the nursery lint is no longer off by default; revisit the mechanism)"
  else ok "L1e without the flags the nursery lint is silent, so the ratchet's flags are what enforce it"; fi
else
  echo "SKIP - L1 live clippy cases (cargo not on PATH)"
fi

echo "test_check_complexity.sh: passed=$PASS failed=$FAIL"
[ "$FAIL" -eq 0 ]
