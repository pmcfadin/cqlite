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
        lines[int(line)] = "pub fn %s(x: u32) -> u32 {}" % name
for f, lines in ({} if os.environ.get("GEN_NOSRC") else src).items():
    os.makedirs(os.path.dirname(os.path.join(root, f)) or root, exist_ok=True)
    with open(os.path.join(root, f), "w") as fh:
        fh.write("\n".join(lines.get(n, "") for n in range(1, top[f] + 1)) + "\n")
with open(out, "w") as fh:
    deps = os.environ.get("GEN_DEPS", "")
    os.makedirs(root + "/_tgt/deps", exist_ok=True)
    for i in range(units):
        # cargo dep-info: <target>: <the .rs files rustc read>, beside the artifact's filenames
        with open(root + "/_tgt/deps/u%d-h.d" % i, "w") as dh:
            dh.write("%s/_tgt/deps/u%d-h.d: %s\n" % (root, i, deps if i == 0 else ""))
        rec = {"reason": "compiler-artifact", "package_id": "p%d" % i, "filenames": [root + "/_tgt/deps/libu%d-h.rmeta" % i],
               "target": {"kind": ["lib"], "name": "u%d" % i, "src_path": root + "/u%d/src/lib.rs" % i}}
        if os.environ.get("GEN_NODEPINFO"):
            del rec["filenames"]
        fh.write(json.dumps(rec) + "\n")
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
            txt = "pub fn %s(x: u32) -> u32 {}" % name
            col = txt.index(name) + 1
            if len(parts) > 4:       # explicit column (GEN_NOSRC fixtures with hand-written source)
                col = int(parts[4])
                txt = " " * (col - 1) + name + " " * 40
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
baseline "$B" a/x.rs::fn:alpha=40 b/y.rs::fn:beta=35
run "$J" "$B"
expect "A1 matching baseline PASSes" 0 "complexity: 2 function(s) over 30 RECOGNISED, 0 new, 0 grown, 0 shrunk, 0 stale"
grep -qF "verdict NO-INCREASE" <<<"$OUT" && ok "A1b verdict token printed" || bad "A1b verdict token missing"

gen "$J" 2 a/x.rs:900:alpha:40 b/y.rs:2:beta:35     # same functions, lines moved
run "$J" "$B"
expect "A2 identity is stable under LINE MOVES (path::fn, no line numbers)" 0 "0 new, 0 grown"

gen "$J" 2 a/x.rs:10:alpha:37 b/y.rs:20:beta:35
run "$J" "$B"
expect "A3 a DECREASE passes and is REPORTED as shrunk" 0 "SHRUNK a/x.rs::fn:alpha 40 -> 37"

gen "$J" 2 a/x.rs:10:alpha:40
run "$J" "$B"
expect "A4 a REMOVED function passes and is REPORTED stale" 0 "STALE b/y.rs::fn:beta (was 35)"

gen "$J" 1
baseline "$TMPROOT/empty-base.txt"
run "$J" "$TMPROOT/empty-base.txt"
expect "A5 empty diagnostics over >=1 checked unit reports '0 function(s) over 30 RECOGNISED', not a bare 0" 0 "complexity: 0 function(s) over 30 RECOGNISED, 0 new, 0 grown, 0 shrunk, 0 stale"
grep -q "MEASURED 1 workspace unit" <<<"$OUT" && ok "A5b the MEASURED line states the unit count" || bad "A5b MEASURED unit count missing"

gen "$J" 1 a/x.rs:10:dup:40 a/x.rs:50:dup:33
baseline "$B" a/x.rs::fn:dup=40
run "$J" "$B"
expect "A6 two fns with ONE path+name in a file are AMBIGUOUS and REFUSED (never an ordinal guess)" 3 "cause=identity-unresolvable"
grep -qF "AMBIGUOUS" <<<"$OUT" && ok "A6b the refusal names the ambiguity" || bad "A6b ambiguity not named"

# ---- B. FAIL paths, each with a negative control shown to fail -----------------------------
gen "$J" 2 a/x.rs:10:alpha:40 b/y.rs:20:beta:35 c/z.rs:5:gamma:31
baseline "$B" a/x.rs::fn:alpha=40 b/y.rs::fn:beta=35
run "$J" "$B"
expect "B1 NEG-CONTROL: a NEW function over the threshold FAILs and is named" 1 "NEW c/z.rs::fn:gamma scores 31"
grep -qF "verdict INCREASE" <<<"$OUT" && ok "B1b INCREASE verdict printed" || bad "B1b INCREASE verdict missing"

gen "$J" 2 a/x.rs:10:alpha:41 b/y.rs:20:beta:35
baseline "$B" a/x.rs::fn:alpha=40 b/y.rs::fn:beta=35
run "$J" "$B"
expect "B2 NEG-CONTROL: a listed function whose score GREW by 1 FAILs and is named" 1 "GROWN a/x.rs::fn:alpha 40 -> 41"

gen "$J" 2 a/x.rs:10:alpha:40 b/y.rs:20:beta:35 a/x.rs:80:alpha2:31
baseline "$B" a/x.rs::fn:alpha=40 b/y.rs::fn:beta=35
run "$J" "$B"
expect "B3 NEG-CONTROL: a second flagged function in the same file is NEW" 1 "NEW a/x.rs::fn:alpha2"

gen "$J" 2 a/x.rs:10:renamed:40 b/y.rs:20:beta:35
baseline "$B" a/x.rs::fn:alpha=40 b/y.rs::fn:beta=35
run "$J" "$B"
expect "B4 a RENAMED listed function is NEW + stale (regenerate is a conscious act)" 1 "STALE a/x.rs::fn:alpha"

# ---- C. REFUSALS (an unmeasurable run is never a pass) -------------------------------------
gen "$J" 0
baseline "$B" a/x.rs::fn:alpha=40
run "$J" "$B"
expect "C1 NEG-CONTROL: zero checked units is REFUSED, an empty stream is not 'clean'" 3 "cause=zero-units-checked"

gen "$J" 1 a/x.rs:10:alpha:T20/40
baseline "$B" a/x.rs::fn:alpha=40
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
baseline "$B" a/x.rs::fn:alpha=40 b/y.rs::fn:beta=35
run "$J" "$B"; expect "D1 precondition: the stale+grown+new baseline FAILs" 1 ""
run "$J" "$B" --regenerate; expect "D2 --regenerate rewrites the baseline" 0 "REGENERATED"
run "$J" "$B"
expect "D3 after --regenerate the same input PASSes with nothing stale (the dropped function is gone)" 0 "2 function(s) over 30 RECOGNISED, 0 new, 0 grown, 0 shrunk, 0 stale"
grep -q 'b/y.rs::fn:beta' "$B" && bad "D4 regenerated baseline still lists the removed function" || ok "D4 regenerated baseline dropped the removed function"
grep -qF "a/x.rs::fn:alpha 41" "$B" && ok "D5 regenerated baseline carries the new score" || bad "D5 new score missing"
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

# ---- F. identity: enclosing item path, no ordinals (#4706 item 1) -------------------------------
wsrc() { mkdir -p "$ROOT/$(dirname "$1")"; printf '%s\n' "$2" >"$ROOT/$1"; }
colof() { python3 -I -c 'import sys; l = open(sys.argv[1]).read().split("\n")[int(sys.argv[2]) - 1]; print(l.index(sys.argv[3]) + 1)' "$ROOT/$1" "$2" "$3"; }
gen_at() { # gen_at <out> <file> <line> <marker> <name> <score>: one diagnostic at <marker> on <line> of hand-written source
  GEN_NOSRC=1 gen "$1" 1 "$2:$3:$5:$6:$(colof "$2" "$3" "$4")"
}
SRC_TWO='struct A;
struct B;
impl A { fn run(&self) -> u32 { 1 } }
impl B { fn run(&self) -> u32 { 2 } }'
wsrc a/x.rs "$SRC_TWO"
gen_at "$J" a/x.rs 4 'run(' run 40
baseline "$B" 'a/x.rs::impl:B/fn:run=40'
run "$J" "$B"
expect "F1 same-named fns in different impls are keyed by their impl (impl:B/fn:run)" 0 "1 function(s) over 30 RECOGNISED, 0 new"
wsrc a/x.rs "$SRC_TWO"
GEN_NOSRC=1 gen "$J" 1 a/x.rs:3:run:50:$(colof a/x.rs 3 'run(') a/x.rs:4:run:35:$(colof a/x.rs 4 'run(')
baseline "$B" 'a/x.rs::impl:A/fn:run=50' 'a/x.rs::impl:B/fn:run=35'
run "$J" "$B"
expect "F2 positive control: both impls flagged and baselined PASS" 0 "2 function(s) over 30 RECOGNISED, 0 new, 0 grown"
# the drift scenario (#4706): the EARLIER same-named sibling is deleted and the later one grows 35 -> 45
wsrc a/x.rs 'struct B;
impl B { fn run(&self) -> u32 { 2 } }'
gen_at "$J" a/x.rs 2 'run(' run 45
run "$J" "$B"
expect "F3 NEG-CONTROL (drift): deleting the earlier same-named sibling does not let the later fn inherit its higher score; the growth FAILs" 1 "GROWN a/x.rs::impl:B/fn:run 35 -> 45"
grep -qF "STALE a/x.rs::impl:A/fn:run" <<<"$OUT" && ok "F3b the deleted sibling is reported stale" || bad "F3b stale sibling not reported"
# an UNSCANNED site (a closure / macro) before the function must not move its key either
wsrc a/x.rs 'fn pre() { let c = |q: u32| q; c(1); }
mod m { pub fn go(x: u32) -> u32 { x } }'
gen_at "$J" a/x.rs 2 'go(' go 40
baseline "$B" 'a/x.rs::mod:m/fn:go=40'
run "$J" "$B"; expect "F4 a closure/fn earlier in the file moves no key (mod:m/fn:go)" 0 "0 new, 0 grown"
wsrc a/x.rs 'mod m { pub fn go(x: u32) -> u32 { x } }'
gen_at "$J" a/x.rs 1 'go(' go 41
run "$J" "$B"; expect "F5 NEG-CONTROL: after the earlier closure fn is deleted the later fn growing 40 -> 41 still FAILs" 1 "GROWN a/x.rs::mod:m/fn:go 40 -> 41"
wsrc a/x.rs 'impl<T: Clone> From<T> for X where T: Copy { fn from(t: T) -> X { X } }'
gen_at "$J" a/x.rs 1 'from(' from 40
baseline "$B" 'a/x.rs::impl:From<T>_for_X/fn:from=40'
run "$J" "$B"; expect "F6 a trait impl is keyed by its header without generics or where clause" 0 "0 new, 0 grown"
wsrc a/x.rs 'fn outer() { fn inner(x: u32) -> u32 { if x > 0 { 1 } else { 0 } } inner(1); }'
gen_at "$J" a/x.rs 1 'inner(' inner 40
baseline "$B" 'a/x.rs::fn:outer/fn:inner=40'
run "$J" "$B"; expect "F7 a nested fn is keyed by its outer fn" 0 "0 new, 0 grown"
wsrc a/x.rs 'const A: &str = "}{"; const C: char = '"'"'{'"'"';
fn lt<'"'"'a>(s: &'"'"'a str) -> &'"'"'a str { /* } */ s } // {
fn tgt(x: u32) -> u32 { x }'
gen_at "$J" a/x.rs 3 'tgt(' tgt 40
baseline "$B" 'a/x.rs::fn:tgt=40'
run "$J" "$B"; expect "F8 braces inside strings, chars, comments and lifetimes do not derail the scan" 0 "0 new, 0 grown"
wsrc a/x.rs '#[cfg(unix)]
fn plat(x: u32) -> u32 { x }
#[cfg(not(unix))]
fn plat(x: u32) -> u32 { x + 1 }'
gen_at "$J" a/x.rs 2 'plat(' plat 40
baseline "$B" 'a/x.rs::fn:plat@cfg(unix)=40'
run "$J" "$B"
expect "F9 cfg alternatives with one name are told apart by their #[cfg] (fn:plat@cfg(unix))" 0 "0 new, 0 grown"
gen_at "$J" a/x.rs 4 'plat(' plat 40
baseline "$B" 'a/x.rs::fn:plat@cfg(not(unix))=40'
run "$J" "$B"
expect "F9b the other alternative has its own key" 0 "0 new, 0 grown"
wsrc a/x.rs '#[cfg(unix)]
fn plat(x: u32) -> u32 { x }
#[cfg(unix)]
fn plat(x: u32) -> u32 { x + 1 }'
gen_at "$J" a/x.rs 2 'plat(' plat 40
run "$J" "$B"
expect "F9c NEG-CONTROL: two same-named fns with IDENTICAL cfg are REFUSED as ambiguous, not guessed" 3 "AMBIGUOUS"
wsrc a/x.rs 'macro_rules! mk { () => { fn made(x: u32) -> u32 { x } } }
mk!();'
gen_at "$J" a/x.rs 1 'made(' made 40
baseline "$B" 'a/x.rs::macro:mk/fn:made=40'
run "$J" "$B"
expect "F10 a fn written inside a macro_rules body is keyed by the macro (macro:mk/fn:made)" 0 "0 new, 0 grown"
GEN_NOSRC=1 gen "$J" 1 a/x.rs:1:made:40:$(( $(colof a/x.rs 1 'made(') + 1 ))
run "$J" "$B"
expect "F10b NEG-CONTROL: a diagnostic not at a fn-name token (macro-expanded code) is REFUSED, not keyed <unscanned>" 3 "cause=identity-unresolvable"
wsrc a/x.rs 'fn f() -> Foo<{ N + 1 }> { fn inner(x: u32) -> u32 { x } inner(1) }'
gen_at "$J" a/x.rs 1 'inner(' inner 40
baseline "$B" 'a/x.rs::fn:f/fn:inner=40'
run "$J" "$B"; expect "F13 NEG-CONTROL: a const-generic brace in the signature is not the fn body (nested fn keyed fn:f/fn:inner)" 0 "0 new, 0 grown"
wsrc a/x.rs 'impl<const N: usize> Foo<{ N * 2 }> where [(); N]: Sized { fn m(&self, x: u32) -> u32 { x } }'
gen_at "$J" a/x.rs 1 'm(&self' m 40
baseline "$B" 'a/x.rs::impl:Foo<{N*2}>/fn:m=40'
run "$J" "$B"; expect "F14 a const-generic brace in an impl header is not the impl body" 0 "0 new, 0 grown"
wsrc a/x.rs 'fn g(a: u32) -> bool { a < 3 && a > 1 }
fn h(x: u32) -> u32 { x }'
gen_at "$J" a/x.rs 2 'h(' h 40
baseline "$B" 'a/x.rs::fn:h=40'
run "$J" "$B"; expect "F15 comparison operators in a body leave the scan balanced" 0 "0 new, 0 grown"
wsrc a/x.rs 'fn a() {
'
gen_at "$J" a/x.rs 1 'a()' a 40
run "$J" "$B"
expect "F11 NEG-CONTROL: source that does not brace-balance is REFUSED" 3 "cause=identity-unresolvable"
wsrc a/x.rs 'fn alpha(x: u32) -> u32 { x }'
gen_at "$J" a/x.rs 1 'alpha(' alpha 40
rm -f "$ROOT/a/x.rs"
baseline "$B" a/x.rs::fn:alpha=40
run "$J" "$B"
expect "F12 an unreadable source file is REFUSED, never guessed" 3 "cause=source-unreadable"

# ---- I. closures: ONE aggregate `<enclosing fn>/closures:max` entry per fn (#4706) ---------------
SRC_CL='fn host() {
    let a = |a1: u32| a1 + 1; let b = move |b1: u32| { b1 };
}'
wsrc a/x.rs "$SRC_CL"
CA=$(colof a/x.rs 2 '|a1'); CB=$(colof a/x.rs 2 '|b1')
GEN_NOSRC=1 gen "$J" 1 a/x.rs:2:closure:40:$CA a/x.rs:2:closure:35:$CB
baseline "$B" 'a/x.rs::fn:host/closures:max=40'
run "$J" "$B"
expect "I1 two over-threshold closures of one fn are ONE entry scored by their MAX (40)" 0 "1 function(s) over 30 RECOGNISED, 0 new, 0 grown"
GEN_NOSRC=1 gen "$J" 1 a/x.rs:2:closure:41:$CA a/x.rs:2:closure:35:$CB
run "$J" "$B"; expect "I2 NEG-CONTROL: growth of the max closure FAILs" 1 "GROWN a/x.rs::fn:host/closures:max 40 -> 41"
GEN_NOSRC=1 gen "$J" 1 a/x.rs:2:closure:40:$CA a/x.rs:2:closure:41:$CB
run "$J" "$B"; expect "I3 NEG-CONTROL: the OTHER closure growing past the max FAILs too" 1 "GROWN a/x.rs::fn:host/closures:max 40 -> 41"
GEN_NOSRC=1 gen "$J" 1 a/x.rs:2:closure:40:$CA a/x.rs:2:closure:36:$CB
run "$J" "$B"; expect "I3b positive control: the other closure growing but staying under the max passes" 0 "0 new, 0 grown"
# (a) the baselined closure is deleted, a remaining one grows ABOVE the old max
wsrc a/x.rs 'fn host() {
    let b = move |b1: u32| { b1 };
}'
CB=$(colof a/x.rs 2 '|b1')
GEN_NOSRC=1 gen "$J" 1 a/x.rs:2:closure:45:$CB
run "$J" "$B"
expect "I4a NEG-CONTROL (drift): delete the baselined closure, grow a remaining one above the old max (40 -> 45): FAILs" 1 "GROWN a/x.rs::fn:host/closures:max 40 -> 45"
# (b) the same growth staying BELOW the old max: the accepted precision trade
GEN_NOSRC=1 gen "$J" 1 a/x.rs:2:closure:38:$CB
run "$J" "$B"
expect "I4b ACCEPTED TRADE: after the max closure is deleted, a remaining one growing but staying below the old max (38 < 40) does not FAIL" 0 "SHRUNK a/x.rs::fn:host/closures:max 40 -> 38"
# a new over-threshold closure in a fn with no entry is NEW
baseline "$B"
run "$J" "$B"
expect "I5 NEG-CONTROL: an over-threshold closure in a fn with no entry is NEW" 1 "NEW a/x.rs::fn:host/closures:max"
grep -q 'closure-ordinal' "$GUARD" && bad "I5b the ordinal-shift refusal is gone (no ordinals remain)" || ok "I5b no closure ordinal machinery remains"
wsrc a/x.rs 'const K: fn() = || {};'
GEN_NOSRC=1 gen "$J" 1 a/x.rs:1:closure:40:$(colof a/x.rs 1 '||')
run "$J" "$B"
expect "I6 NEG-CONTROL: a closure outside any fn is REFUSED" 3 "cause=identity-unresolvable"
wsrc a/x.rs 'fn host() { let a = 1 | 2; let t = true || false; let c = |z: u32| z; }'
GEN_NOSRC=1 gen "$J" 1 a/x.rs:1:closure:40:$(colof a/x.rs 1 '|z')
baseline "$B" 'a/x.rs::fn:host/closures:max=40'
run "$J" "$B"
expect "I7 binary | and || are not closures" 0 "0 new, 0 grown"

# ---- G. input integrity ----------------------------------------------------------------------
gen "$J" 1 a/x.rs:10:alpha:40
baseline "$B" a/x.rs::fn:alpha=40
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

# ---- J. stdout is JSON-only (#4706 item 2) -----------------------------------------------------
gen "$J" 1 a/x.rs:10:alpha:40
baseline "$B" a/x.rs::fn:alpha=40
run "$J" "$B"; expect "J0 control: the intact stream PASSes" 0 "0 new, 0 grown"
cp "$J" "$TMPROOT/j-text.json"; printf 'warning: unused variable\n' >>"$TMPROOT/j-text.json"
run "$TMPROOT/j-text.json" "$B"
expect "J1 NEG-CONTROL: a plain-text stdout line is REFUSED, not skipped" 3 "cause=non-json-stdout"
cp "$J" "$TMPROOT/j-nobrace.json"; sed -n '2p' "$J" | sed 's/^{//' >>"$TMPROOT/j-nobrace.json"
run "$TMPROOT/j-nobrace.json" "$B"
expect "J2 NEG-CONTROL: a diagnostic that LOST its opening brace is REFUSED (it would have vanished)" 3 "cause=non-json-stdout"
grep -qF "line " <<<"$OUT" && ok "J2b the refusal names the line" || bad "J2b line not named"
cp "$J" "$TMPROOT/j-blank.json"; printf '\n   \n' >>"$TMPROOT/j-blank.json"
run "$TMPROOT/j-blank.json" "$B"
expect "J3 positive control: blank lines are still ignored" 0 "0 new, 0 grown"
# real mode: stderr is a separate file, so cargo's stderr chatter never reaches the parser
mkdir -p "$TMPROOT/stub2"
cat >"$TMPROOT/stub2/cargo" <<STUB
#!/bin/sh
echo "    Checking foo v0.0.0 (warning: not json)" >&2
echo '{"reason":"compiler-artifact","package_id":"p0","filenames":["$TMPROOT/stub2/libu0-h.rmeta"],"target":{"kind":["lib"],"name":"u0","src_path":"$ROOT/u0/src/lib.rs"}}'
exit 0
STUB
chmod +x "$TMPROOT/stub2/cargo"
printf 'x: \n' >"$TMPROOT/stub2/u0-h.d"
baseline "$TMPROOT/empty-base.txt"
OUT=$(PATH="$TMPROOT/stub2:$PATH" bash "$GUARD" --baseline "$TMPROOT/empty-base.txt" --clippy-toml "$TOML" --repo-root "$ROOT" 2>&1); RC=$?
expect "J4 stderr is NOT mixed into stdout: a cargo that chats on stderr and emits JSON on stdout PASSes through all five passes" 0 "0 function(s) over 30 RECOGNISED"
printf '#!/bin/sh\necho "Compiling foo"\necho "{\\"reason\\":\\"compiler-artifact\\"}" >/dev/null\nexit 0\n' >"$TMPROOT/stub2/cargo"
OUT=$(PATH="$TMPROOT/stub2:$PATH" bash "$GUARD" --baseline "$TMPROOT/empty-base.txt" --clippy-toml "$TOML" --repo-root "$ROOT" 2>&1); RC=$?
expect "J5 NEG-CONTROL: a cargo that prints text on STDOUT is REFUSED in real mode" 3 "cause=non-json-stdout"

# ---- S. suppression scan (#4706 item 3) ------------------------------------------------------
SR="$TMPROOT/supp"; ALLOW="$TMPROOT/allow.txt"; : >"$ALLOW"
srun() { local files; files=$(find "$SR" -name '*.rs' | sort)
  OUT=$(python3 -I "$REPO_ROOT/scripts/ci/complexity_scan.py" suppressions "$SR" "$ALLOW" $files 2>&1); RC=$?; }
mkdir -p "$SR/crate/src/m" "$SR/crate/tests"
printf '#![allow(clippy::all)]\n#![allow(clippy::nursery)]\n#[allow(clippy::complexity, dead_code)]\nfn ok() {}\n// #[allow(clippy::cognitive_complexity)] in a comment\nconst S: &str = "#[allow(warnings)]";\n#[warn(clippy::cognitive_complexity)]\n#[deny(warnings)]\nfn x() {}\n' >"$SR/crate/src/lib.rs"
srun; expect "S0 positive control: group allows, comments, strings, warn and deny are not suppressions" 0 "0 suppression(s) RECOGNISED, 0 allowlisted, 0 unlisted"
i=0
for attr in '#[allow(clippy::cognitive_complexity)]' '#![expect(clippy::cognitive_complexity)]' '#[allow(dead_code, clippy::cognitive_complexity)]' \
            '#[allow(clippy :: cognitive_complexity)]' '#![allow(warnings)]' '#[cfg_attr(feature = "x", allow(clippy::cognitive_complexity))]' \
            '#[allow(clippy::cognitive_complexity, reason = "r")]' '#[expect(
    clippy::cognitive_complexity,
    reason = "multi-line"
)]' '#[clippy::cognitive_complexity = "99"]'; do
  i=$((i + 1)); printf '%s\nfn f() {}\n' "$attr" >"$SR/crate/src/m/s$i.rs"
  label=${attr//$'\n'/ }
  srun; expect "S$i NEG-CONTROL: ${label:0:60} FAILs the scan" 1 "1 suppression(s) RECOGNISED, 0 allowlisted, 1 unlisted"
  rm -f "$SR/crate/src/m/s$i.rs"
done
printf '#[allow(clippy::cognitive_complexity)]\nfn f() {}\n' >"$SR/crate/tests/t.rs"
srun; expect "S10 NEG-CONTROL: a file OUTSIDE src/ that the compiler read (dep-info) is scanned too" 1 "1 suppression(s) RECOGNISED, 0 allowlisted, 1 unlisted"
rm -f "$SR/crate/tests/t.rs"
# nested cfg_attr at depth, multi-line overrides (#4706 review)
i=20
for attr in '#[cfg_attr(a, cfg_attr(b, allow(clippy::cognitive_complexity)))]' '#[cfg_attr(a, clippy::cognitive_complexity = "99")]' \
            '#[cfg_attr(a, cfg_attr(b, cfg_attr(c, expect(warnings))))]' '#[clippy::cognitive_complexity
    = "99"]' '#[cfg_attr(
    feature = "x",
    clippy::cognitive_complexity = "99",
)]' '#[allow(::clippy::cognitive_complexity)]'; do
  i=$((i + 1)); printf '%s\nfn f() {}\n' "$attr" >"$SR/crate/src/m/s$i.rs"
  label=${attr//$'\n'/ }
  srun; expect "S$i NEG-CONTROL: ${label:0:60} FAILs the scan" 1 "1 suppression(s) RECOGNISED, 0 allowlisted, 1 unlisted"
  rm -f "$SR/crate/src/m/s$i.rs"
done
K=crate/src/m/s.rs
printf '#[allow(clippy::cognitive_complexity)]\nfn f() {}\n' >"$SR/$K"
printf '%s::fn:f clippy::cognitive_complexity grandfathered by #9999, owner-approved\n' "$K" >"$ALLOW"
srun; expect "S11 an allowlisted suppression, keyed by item identity with a reason, PASSes and is counted" 0 "1 suppression(s) RECOGNISED, 1 allowlisted, 0 unlisted, 0 stale"
printf '%s::fn:f clippy::cognitive_complexity\n' "$K" >"$ALLOW"
srun; expect "S12 NEG-CONTROL: an allowlist entry without a reason is REFUSED" 3 "cause=suppression-scan"
printf '%s clippy::cognitive_complexity because\n' "$K" >"$ALLOW"
srun; expect "S12b NEG-CONTROL: a bare file path is not an item key and is REFUSED" 3 "cause=suppression-scan"
printf 'other.rs::fn:f clippy::cognitive_complexity because\n' >"$ALLOW"
srun; expect "S13 NEG-CONTROL: an entry for another item does not cover it" 1 "1 unlisted"
grep -qF "STALE-ALLOWLIST other.rs::fn:f" <<<"$OUT" && ok "S14 the entry matching nothing is reported stale" || bad "S14 stale entry not reported"
expect "S14b NEG-CONTROL: a stale allowlist entry FAILs (dormant permissions cannot accumulate)" 1 "1 stale allowlist"
rm -f "$SR/$K"
printf '%s::fn:f clippy::cognitive_complexity was needed once\n' "$K" >"$ALLOW"
srun; expect "S14c NEG-CONTROL: with NO suppression left, a leftover entry alone FAILs" 1 "0 suppression(s) RECOGNISED, 0 allowlisted, 0 unlisted, 1 stale"
# one entry authorizes exactly ONE suppression, never a second in the same file
printf '#[allow(clippy::cognitive_complexity)]\nfn f() {}\n#[allow(clippy::cognitive_complexity)]\nfn g() {}\n' >"$SR/$K"
srun; expect "S14d NEG-CONTROL: the entry for f does NOT authorize the second suppression (g) in the same file" 1 "2 suppression(s) RECOGNISED, 1 allowlisted, 1 unlisted"
grep -qF "SUPPRESSED crate/src/m/s.rs::fn:g" <<<"$OUT" && ok "S14e the uncovered one is g, named by item key" || bad "S14e wrong site named"
printf '#[allow(clippy::cognitive_complexity)]\nmod a { #[allow(clippy::cognitive_complexity)] fn f() {} }\nmod b { #[allow(clippy::cognitive_complexity)] fn f() {} }\n' >"$SR/$K"
printf '%s::mod:a/fn:f clippy::cognitive_complexity r\n' "$K" >"$ALLOW"
srun; expect "S14f same-named fns in different modules are different identities (only mod:a/fn:f is covered)" 1 "3 suppression(s) RECOGNISED, 1 allowlisted, 2 unlisted"
printf '#![allow(warnings)]\nfn f() {}\n' >"$SR/$K"
printf '%s::<module> warnings crate-wide for a generated file\n' "$K" >"$ALLOW"
srun; expect "S14g an inner attribute is keyed <file>::<module> and can be covered" 0 "1 suppression(s) RECOGNISED, 1 allowlisted, 0 unlisted, 0 stale"
rm -f "$SR/$K"
: >"$ALLOW"
# wired into the guard: the whole run FAILs and --regenerate refuses
mkdir -p "$ROOT/a/src"; printf '#[allow(clippy::cognitive_complexity)]\nfn f() {}\n' >"$ROOT/a/src/lib.rs"
GEN_DEPS="$ROOT/a/src/lib.rs" gen "$J" 1
baseline "$B"
OUT=$(bash "$GUARD" --from-json "$J" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" --suppression-allowlist "$ALLOW" 2>&1); RC=$?
expect "S15 NEG-CONTROL: the guard FAILs on a suppression even when every measured function is within the baseline" 1 "SUPPRESSED a/src/lib.rs::fn:f (a/src/lib.rs:1)"
grep -qF "verdict NO-INCREASE" <<<"$OUT" && ok "S15b the measurement itself still reported" || bad "S15b measurement missing"
cp "$B" "$TMPROOT/b-before.txt"
OUT=$(bash "$GUARD" --from-json "$J" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" --suppression-allowlist "$ALLOW" --regenerate 2>&1); RC=$?
expect "S16 NEG-CONTROL: --regenerate REFUSES while an unlisted suppression exists" 3 "cause=suppression-present"
cmp -s "$B" "$TMPROOT/b-before.txt" && ok "S16b the baseline was not rewritten" || bad "S16b baseline modified"
printf 'a/src/lib.rs::fn:f clippy::cognitive_complexity test fixture\n' >"$ALLOW"
OUT=$(bash "$GUARD" --from-json "$J" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" --suppression-allowlist "$ALLOW" 2>&1); RC=$?
expect "S17 positive control: allowlisted, the guard PASSes" 0 "1 suppression(s) RECOGNISED, 1 allowlisted, 0 unlisted"
rm -rf "$ROOT/a/src"
# the file set is dep-info, not a directory guess (#4706 review)
mkdir -p "$ROOT/a/other"; printf '#[allow(clippy::cognitive_complexity)]\nfn g() {}\n' >"$ROOT/a/other/gen.rs"
GEN_DEPS="$ROOT/a/other/gen.rs" gen "$J" 1
: >"$TMPROOT/none.txt"
OUT=$(bash "$GUARD" --from-json "$J" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" --suppression-allowlist "$TMPROOT/none.txt" 2>&1); RC=$?
expect "S17b NEG-CONTROL: a #[path]/include!-style file outside src/ listed by dep-info is scanned and FAILs" 1 "SUPPRESSED a/other/gen.rs::fn:g (a/other/gen.rs:1)"
gen "$J" 1
OUT=$(bash "$GUARD" --from-json "$J" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" --suppression-allowlist "$TMPROOT/none.txt" 2>&1); RC=$?
expect "S17c positive control: the same file NOT read by the compiler (absent from dep-info) is not scanned" 0 "0 suppression(s) RECOGNISED"
GEN_NODEPINFO=1 gen "$J" 1
OUT=$(bash "$GUARD" --from-json "$J" --baseline "$B" --clippy-toml "$TOML" --repo-root "$ROOT" --suppression-allowlist "$TMPROOT/none.txt" 2>&1); RC=$?
expect "S17d NEG-CONTROL: a unit with no dep-info is REFUSED, never scanned as empty" 3 "cause=dep-info-missing"
rm -rf "$ROOT/a/other"
# cfg alternatives: allowlistable and distinct, through the SAME key function as the ratchet
mkdir -p "$SR/crate/src/m"; K=crate/src/m/c.rs
printf '#[cfg(unix)]\n#[allow(clippy::cognitive_complexity)]\nfn f() {}\n#[cfg(not(unix))]\n#[allow(clippy::cognitive_complexity)]\nfn f() {}\n' >"$SR/$K"
printf '%s::fn:f@cfg(unix) clippy::cognitive_complexity r1\n%s::fn:f@cfg(not(unix)) clippy::cognitive_complexity r2\n' "$K" "$K" >"$ALLOW"
srun; expect "S27 cfg-alternative fns are allowlisted separately by their @cfg(..) item key" 0 "2 suppression(s) RECOGNISED, 2 allowlisted, 0 unlisted, 0 stale"
printf '%s::fn:f@cfg(unix) clippy::cognitive_complexity r1\n' "$K" >"$ALLOW"
srun; expect "S27b NEG-CONTROL: the entry for the unix alternative does NOT cover the not(unix) one" 1 "2 suppression(s) RECOGNISED, 1 allowlisted, 1 unlisted"
printf '%s::fn:f clippy::cognitive_complexity r\n' "$K" >"$ALLOW"
srun; expect "S27c NEG-CONTROL: the unqualified key no longer matches cfg alternatives (and is stale)" 1 "2 unlisted, 1 stale"
python3 -I -c '
import sys; sys.path.insert(0, sys.argv[1]); import complexity_scan as c
src = open(sys.argv[2]).read(); i = c.FileIdentity("x.rs", src)
ratchet = sorted(i.key_for_fn(f["name"], f["line"], f["col"]) for f in i.scan.fns)
supp = sorted(i.key_for_supp(sp) for sp in i.scan.supps)
sys.exit(0 if ratchet == supp and len(set(ratchet)) == 2 else 1)' "$REPO_ROOT/scripts/ci" "$SR/$K" && ok "S27d the suppression key IS the ratchet's fn key (one shared function)" || bad "S27d suppression and ratchet keys diverge"
rm -f "$SR/$K"; : >"$ALLOW"
if [ -f "$REPO_ROOT/scripts/ci/complexity-suppression-allowlist.txt" ]; then
  grep -v '^#\|^$' "$REPO_ROOT/scripts/ci/complexity-suppression-allowlist.txt" | grep -q . && bad "S18 the committed allowlist is not empty" || ok "S18 the committed allowlist starts empty"
else bad "S18 committed allowlist missing"; fi
OUT=$(cd "$REPO_ROOT" && python3 -I scripts/ci/complexity_scan.py suppressions "$REPO_ROOT" "$REPO_ROOT/scripts/ci/complexity-suppression-allowlist.txt" $(git ls-files '*/src/*.rs' | sed "s#^#$REPO_ROOT/#") 2>&1); RC=$?
expect "S19 the real tree has no suppression of the lint" 0 "0 suppression(s) RECOGNISED"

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
  expect "L1b NEG-CONTROL (AC1): the real over-threshold function FAILs the ratchet" 1 "NEW src/lib.rs::fn:over_threshold scores"
  grep -q "src/lib.rs::fn:small" <<<"$OUT" && bad "L1c the under-threshold function was flagged" || ok "L1c the under-threshold function is not flagged"
  baseline "$TMPROOT/live-base.txt" "src/lib.rs::fn:over_threshold=$(sed -n 's/.*scores \([0-9]*\) .*/\1/p' <<<"$OUT" | head -1)"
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
  # L2: the measured facts the suppression scan rests on (rustc/clippy of THIS toolchain)
  lbody() { echo "pub fn f(x: u32) -> u32 {"; echo "    let mut s = 0;"; for i in $(seq 1 40); do echo "    if x > $i { s += 1; }"; done; echo "    s"; echo "}"; }
  lfires() { { printf '%s\n' "$1"; lbody; } >"$CR/src/lib.rs"
    ( cd "$CR" && CARGO_TARGET_DIR="$TMPROOT/fixture-target" env RUSTFLAGS="-D warnings" cargo clippy --message-format=json --lib -- "${FLAGS[@]}" 2>/dev/null ) | grep -c '"clippy::cognitive_complexity"'; }
  for sup in '#[allow(clippy::cognitive_complexity)]' '#![expect(clippy::cognitive_complexity)]' '#![allow(warnings)]' '#[clippy::cognitive_complexity = "99"]'; do
    [ "$(lfires "$sup")" = 0 ] && ok "L2 $sup silences the lint (so the scan must catch it)" || bad "L2 $sup did NOT silence the lint (scan token list is stale)"
    printf '%s\n' "$sup" >"$TMPROOT/sup.rs"
    python3 -I -c 'import sys; sys.path.insert(0, sys.argv[1]); import complexity_scan as c; sys.exit(0 if c.suppressions_in(open(sys.argv[2]).read()) else 1)' "$REPO_ROOT/scripts/ci" "$TMPROOT/sup.rs" && ok "L2b the scan recognises $sup" || bad "L2b the scan misses $sup"
  done
  for grp in '#![allow(clippy::nursery)]' '#![allow(clippy::complexity)]' '#![allow(clippy::all)]' '#[allow(clippy::nursery)]'; do
    [ "$(lfires "$grp")" = 1 ] && ok "L2c $grp does NOT silence the explicit -W (not a suppression)" || bad "L2c $grp silenced the lint (the scan must list it)"
  done
  # L3: a real over-threshold closure: the span anchor is the first `|`, and the scan resolves it
  {
    echo 'pub fn host(x: u32) -> u32 {'
    PIPE='|'; echo "    let c = move ${PIPE}y: u32${PIPE} {"
    echo '        let mut s = 0;'
    for i in $(seq 1 40); do echo "        if y > $i { s += 1; }"; done
    echo '        s'
    echo '    };'
    echo '    c(x)'
    echo '}'
  } >"$CR/src/lib.rs"
  ( cd "$CR" && CARGO_TARGET_DIR="$TMPROOT/fixture-target" env RUSTFLAGS="-D warnings" cargo clippy --message-format=json --lib -- "${FLAGS[@]}" >"$TMPROOT/live-cl.json" 2>/dev/null )
  OUT=$(bash "$GUARD" --from-json "$TMPROOT/live-cl.json" --baseline "$TMPROOT/empty-base.txt" --clippy-toml "$CR/.clippy.toml" --repo-root "$CR" 2>&1); RC=$?
  expect "L3 a REAL closure diagnostic resolves to <fn>/closures:max (the span anchor matches the scan)" 1 "NEW src/lib.rs::fn:host/closures:max scores"
else
  echo "SKIP - L1 live clippy cases (cargo not on PATH)"
fi

echo "test_check_complexity.sh: passed=$PASS failed=$FAIL"
[ "$FAIL" -eq 0 ]
