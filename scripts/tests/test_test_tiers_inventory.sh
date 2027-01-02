#!/usr/bin/env bash
# test_test_tiers_inventory.sh -- self-test with teeth for scripts/ci/check_test_tiers.py (#4259, tasks 1.1/1.2/1.7).
# Every NEGATIVE control must be shown to FAIL (non-zero exit AND the named cause in the output); the positive
# controls prove the same fixture passes without the planted defect. Hermetic: hand-made `cargo metadata` JSON and
# temp registries (dates are fixed far-past/far-future literals, never wall-clock relative); only the last case
# runs the real `cargo metadata --no-deps`.
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
CHECK="$ROOT/scripts/ci/check_test_tiers.py"
command -v python3 >/dev/null 2>&1 || { echo "test-tiers self-test: python3 is mandatory" >&2; exit 2; }
python3 -c 'import yaml' 2>/dev/null || { echo "test-tiers self-test: PyYAML is mandatory" >&2; exit 2; }
W="$(mktemp -d "${TMPDIR:-/tmp}/test-tiers-selftest.XXXXXX")" || exit 2
trap 'rm -rf "$W"' EXIT
PASS=0; FAILN=0
ok()  { PASS=$((PASS+1)); echo "ok   $*"; }
bad() { FAILN=$((FAILN+1)); echo "FAIL $*"; }

cat >"$W/meta.json" <<'JSON'
{"workspace_members":["p1"],"packages":[{"id":"p1","name":"pk","features":{"default":["a"],"a":[],"opt":[]},
 "targets":[{"kind":["lib"],"name":"pk","test":true},
            {"kind":["test"],"name":"t_one","test":true},
            {"kind":["test"],"name":"t_opt","test":true,"required-features":["opt"]},
            {"kind":["bench"],"name":"b","test":false}]}]}
JSON
BASE_SETS='version: 1
feature_sets:
  pk:
    default: {tiers: [small, medium]}
    with-opt: {tiers: [medium], features: [opt]}
tests:'
GOOD_TESTS='
  - {target: "pk", tier: small}
  - {target: "pk::t_one", tier: medium}
  - {target: "pk::t_opt", tier: medium, feature_sets: [with-opt]}'
write_nextest() { printf '# fixture\n' >"$W/nextest.toml"; }
# run <case> <registry-text> -> sets $OUT, $RC ; nextest freshly generated unless NO_GEN=1
run() {
  printf '%s\n' "$2" >"$W/reg.yml"
  [ -n "${NO_GEN:-}" ] || write_nextest
  [ -n "${NO_GEN:-}" ] || python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" --write >/dev/null 2>&1
  OUT="$(TEST_TIERS_TODAY=2030-01-01 python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?
}
expect_fail() { # name regex
  if [ "$RC" -ne 0 ] && grep -qE "$3" <<<"$OUT"; then ok "$1 FAILs naming: $2"; else bad "$1 rc=$RC, wanted FAIL naming $2; got: $(grep FAIL <<<"$OUT" | head -3)"; fi
}
expect_pass() { if [ "$RC" -eq 0 ]; then ok "$1 PASSes"; else bad "$1 rc=$RC: $(grep FAIL <<<"$OUT" | head -3)"; fi; }

# P1 positive control
run P1 "$BASE_SETS$GOOD_TESTS"; expect_pass "P1 complete registry"
grep -q 'small: 1 RECOGNISED, medium: 2 RECOGNISED, large: 0 RECOGNISED' <<<"$OUT" && ok "P1 counts read 'large: 0 RECOGNISED', never a bare 0" || bad "P1 count line: $(tail -1 <<<"$OUT")"
grep -q 'binary_id(=pk::t_one)' "$W/nextest.toml" && grep -q 'none()' "$W/nextest.toml" && ok "P1 profiles generated (medium selects t_one, empty large is none())" || bad "P1 profile content"

# N1 unregistered target
run N1 "$BASE_SETS
  - {target: \"pk\", tier: small}
  - {target: \"pk::t_one\", tier: medium}"; expect_fail N1 "pk::t_opt" 'unregistered target pk::t_opt'
# N2 stale entry
run N2 "$BASE_SETS$GOOD_TESTS
  - {target: \"pk::gone\", tier: small}"; expect_fail N2 "pk::gone" 'stale entry: pk::gone'
# N3 expired quarantine, and P3 an unexpired one that is excluded from every profile
run N3 "$BASE_SETS
  - {target: \"pk\", tier: small}
  - {target: \"pk::t_one\", tier: medium, disposition: quarantined, issue: 4259, expires: 2000-01-01}
  - {target: \"pk::t_opt\", tier: medium, feature_sets: [with-opt]}"; expect_fail N3 "pk::t_one + issue 4259" 'pk::t_one: QUARANTINE EXPIRED 2000-01-01 \(issue #4259\)|entry pk::t_one: QUARANTINE EXPIRED 2000-01-01 \(issue #4259\)'
run P3 "$BASE_SETS
  - {target: \"pk\", tier: small}
  - {target: \"pk::t_one\", tier: medium, disposition: quarantined, issue: 4259, expires: 2999-01-01}
  - {target: \"pk::t_opt\", tier: medium, feature_sets: [with-opt]}"; expect_pass "P3 unexpired quarantine"
grep -q 'binary_id(=pk::t_one)' "$W/nextest.toml" && bad "P3 quarantined target leaked into a profile" || ok "P3 quarantined target is selected by no profile"
grep -q '1 quarantined' <<<"$OUT" && ok "P3 quarantine counted" || bad "P3 quarantine count"
# N4 duplicate
run N4 "$BASE_SETS$GOOD_TESTS
  - {target: \"pk::t_one\", tier: medium}"; expect_fail N4 "pk::t_one" 'duplicate entries: pk::t_one'
# N5 empty registry
run N5 "version: 1
feature_sets:
  pk:
    default: {tiers: [small, medium]}
tests: []"; expect_fail N5 "unregistered lib" 'unregistered target pk '
grep -q 'small: 0 RECOGNISED, medium: 0 RECOGNISED, large: 0 RECOGNISED' <<<"$OUT" && ok "N5 empty registry reports '0 RECOGNISED' per tier" || bad "N5 count line: $(tail -1 <<<"$OUT")"
# N6 a compiling feature set of the tier left uncovered (medium default + with-opt, only with-opt registered for t_one)
run N6 "$BASE_SETS
  - {target: \"pk\", tier: small}
  - {target: \"pk::t_one\", tier: medium, feature_sets: [with-opt]}
  - {target: \"pk::t_opt\", tier: medium, feature_sets: [with-opt]}"; expect_fail N6 "pk::t_one under default" 'pk::t_one under feature set `default` has no medium entry'
# N7 unknown feature set / tier mismatch
run N7 "$BASE_SETS
  - {target: \"pk\", tier: small, feature_sets: [with-opt]}
  - {target: \"pk::t_one\", tier: medium}
  - {target: \"pk::t_opt\", tier: medium, feature_sets: [with-opt]}"; expect_fail N7 "tier/set mismatch" 'does not run in small'
# N8 stale nextest profile (registry gained a target the generated block lacks)
run P8 "$BASE_SETS$GOOD_TESTS"; expect_pass "P8 fresh profiles"
python3 - "$W" <<'PY'
import sys,re
p=sys.argv[1]+"/nextest.toml"; s=open(p).read()
open(p,"w").write(s.replace("binary_id(=pk::t_one)","none()"))
PY
NO_GEN=1 run N8 "$BASE_SETS$GOOD_TESTS"; expect_fail N8 "a stale profile" 'differs from the registry \(byte-for-byte'
# N8b profiles absent entirely
write_nextest; NO_GEN=1 run N8b "$BASE_SETS$GOOD_TESTS"; : >"$W/nextest.toml"
OUT="$(TEST_TIERS_TODAY=2030-01-01 python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?
expect_fail N8b "missing profiles" 'exactly one BEGIN and one END marker, found 0 and 0'
# N9 compiled-not-executed is reported but never fails
run P9 "$BASE_SETS$GOOD_TESTS"
grep -q 'compiled-not-executed' <<<"$OUT" && ok "P9 compiled-not-executed line reported" || bad "P9 no compiled-not-executed line"

# ---- review round 1 additions ----
# P10/N10 the generated block is verified BYTE FOR BYTE (a comment edit inside the markers has the same binary ids)
run P10 "$BASE_SETS$GOOD_TESTS"; expect_pass "P10 fresh profiles"
sed -i 's/^# Binary ids are nextest.s:.*/# tampered comment/' "$W/nextest.toml"
NO_GEN=1 run N10 "$BASE_SETS$GOOD_TESTS"; expect_fail N10 "a same-ids edit inside the markers" 'differs from the registry \(byte-for-byte'
# N11 duplicated markers
run P11 "$BASE_SETS$GOOD_TESTS"; cp "$W/nextest.toml" "$W/dup.tmp"; cat "$W/dup.tmp" >>"$W/nextest.toml"
NO_GEN=1 run N11 "$BASE_SETS$GOOD_TESTS"; expect_fail N11 "duplicated markers" 'exactly one BEGIN and one END marker, found 2 and 2'
# N11b a profile defined outside the markers
run P11b "$BASE_SETS$GOOD_TESTS"; printf '\n[profile.small]\ndefault-filter = "all()"\n' >>"$W/nextest.toml"
NO_GEN=1 run N11b "$BASE_SETS$GOOD_TESTS"; expect_fail N11b "a profile outside the markers" 'defined outside the generated markers'
# N12 `deleted` is not a disposition: a live target cannot be silently excluded
run N12 "$BASE_SETS
  - {target: \"pk\", tier: small}
  - {target: \"pk::t_one\", tier: medium, disposition: deleted}
  - {target: \"pk::t_opt\", tier: medium, feature_sets: [with-opt]}"; expect_fail N12 "pk::t_one deleted" 'pk::t_one: `disposition` must be `quarantined`'
# N13 package with tests but no feature_sets entry
run N13 "version: 1
feature_sets:
  other: {default: {tiers: [small]}}
tests:
  - {target: \"pk\", tier: small}
  - {target: \"pk::t_one\", tier: medium}
  - {target: \"pk::t_opt\", tier: medium}"; expect_fail N13 "package pk without a matrix" 'package pk has test targets but no feature_sets entry'
# bin/example/bench ids and an unmapped kind
cat >"$W/meta2.json" <<'JSON'
{"workspace_members":["p1"],"packages":[{"id":"p1","name":"pk","features":{"default":[]},
 "targets":[{"kind":["lib"],"name":"pk","test":true},
            {"kind":["bin"],"name":"tool","test":true},
            {"kind":["example"],"name":"demo","test":true},
            {"kind":["bench"],"name":"bch","test":true},
            {"kind":["bench"],"name":"off","test":false}]}]}
JSON
SETS2='version: 1
feature_sets:
  pk: {default: {tiers: [small]}}
tests:'
run_meta() { # meta registry
  printf '%s\n' "$2" >"$W/reg.yml"; write_nextest
  python3 "$CHECK" --metadata "$1" --registry "$W/reg.yml" --nextest "$W/nextest.toml" --write >/dev/null 2>&1
  OUT="$(python3 "$CHECK" --metadata "$1" --registry "$W/reg.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?
}
run_meta "$W/meta2.json" "$SETS2
  - {target: \"pk\", tier: small}
  - {target: \"pk::bin/tool\", tier: small}
  - {target: \"pk::example/demo\", tier: small}
  - {target: \"pk::bench/bch\", tier: small}"; expect_pass "P12 bin/example/bench ids"
grep -q 'binary_id(=pk::bench/bch)' "$W/nextest.toml" && grep -q 'binary_id(=pk::example/demo)' "$W/nextest.toml" && ok "P12 bin/example/bench ids reach the small profile" || bad "P12 ids missing from profile"
run_meta "$W/meta2.json" "$SETS2
  - {target: \"pk\", tier: small}
  - {target: \"pk::bin/tool\", tier: small}
  - {target: \"pk::example/demo\", tier: small}"; expect_fail N12b "unregistered bench" 'unregistered target pk::bench/bch'
sed 's/"kind":\["bench"\],"name":"bch"/"kind":["weird"],"name":"bch"/' "$W/meta2.json" >"$W/meta3.json"
run_meta "$W/meta3.json" "$SETS2
  - {target: \"pk\", tier: small}
  - {target: \"pk::bin/tool\", tier: small}
  - {target: \"pk::example/demo\", tier: small}"; expect_fail N14 "an unmapped kind" 'pk/bch has an unmapped kind'
# P15 provisional is counted; compiled-not-executed target NAMES are printed
run P15 "$BASE_SETS
  - {target: \"pk\", tier: small, provisional: true}
  - {target: \"pk::t_one\", tier: medium}
  - {target: \"pk::t_opt\", tier: small, feature_sets: []}"; expect_pass "P15 provisional entry"
grep -q '1 provisional' <<<"$OUT" && ok "P15 summary line counts provisional entries" || bad "P15 provisional count: $(tail -1 <<<"$OUT")"
grep -q 'compiled-not-executed targets: 1 .*: pk::t_opt(small)' <<<"$OUT" && ok "P15 compiled-not-executed target is NAMED" || bad "P15 cne names: $(grep 'cne\|compiled-not-executed targets' <<<"$OUT")"
# N16 malformed inputs fail cleanly (no traceback)
clean_fail() { # name regex
  if [ "$RC" -ne 0 ] && grep -qE "$2" <<<"$OUT" && ! grep -q Traceback <<<"$OUT"; then ok "$1 FAILs cleanly: $2"; else bad "$1 rc=$RC out=$(head -3 <<<"$OUT")"; fi
}
write_nextest
OUT="$(python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/nope.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?; clean_fail N16a 'cannot read the registry'
printf 'version: 1\nfeature_sets: [oops\n' >"$W/bad.yml"
OUT="$(python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/bad.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?; clean_fail N16b 'not valid YAML'
printf 'version: 1\nfeature_sets: [a, b]\ntests: []\n' >"$W/bad.yml"
OUT="$(python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/bad.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?; clean_fail N16c '`feature_sets` must be a non-empty mapping'
printf 'version: 1\nfeature_sets: {pk: {default: {tiers: [small]}}}\ntests: [{tier: small}, 5]\n' >"$W/bad.yml"
OUT="$(python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/bad.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?; clean_fail N16d 'an entry needs `target`'
OUT="$(python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nope.toml" 2>&1)"; RC=$?; clean_fail N16e 'cannot read .*nope.toml'
# N17 --write refuses on an invalid registry and leaves nextest.toml untouched
write_nextest; cp "$W/nextest.toml" "$W/before.toml"
OUT="$(python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/bad.yml" --nextest "$W/nextest.toml" --write 2>&1)"; RC=$?
if [ "$RC" -ne 0 ] && grep -q 'refusing --write' <<<"$OUT" && cmp -s "$W/before.toml" "$W/nextest.toml"; then ok "N17 --write refuses an invalid registry and writes nothing"; else bad "N17 rc=$RC"; fi
# N18 missing PyYAML (simulated by a shadowing module) is a named refusal, never a traceback
mkdir -p "$W/noyaml"; printf 'raise ImportError("simulated")\n' >"$W/noyaml/yaml.py"
OUT="$(PYTHONPATH="$W/noyaml" python3 "$CHECK" --metadata "$W/meta.json" 2>&1)"; RC=$?
[ "$RC" -eq 2 ] && grep -q 'PyYAML is a MANDATORY prerequisite' <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ok "N18 missing PyYAML refuses (exit 2) with the remedy" || bad "N18 rc=$RC out=$OUT"
# N19 cargo metadata failing is a named failure
mkdir -p "$W/shim"; printf '#!/bin/sh\necho "error: simulated metadata failure" >&2\nexit 101\n' >"$W/shim/cargo"; chmod +x "$W/shim/cargo"
OUT="$(PATH="$W/shim:$PATH" python3 "$CHECK" --registry "$W/reg.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?
[ "$RC" -ne 0 ] && grep -q 'cargo metadata --no-deps --locked. failed: error: simulated metadata failure' <<<"$OUT" && ok "N19 failing cargo metadata FAILs naming the cause" || bad "N19 rc=$RC out=$OUT"
# N20 --verify-nextest (opt-in) FAILs when nextest does not list a registered target; passes when it does
run P20 "$BASE_SETS$GOOD_TESTS"
mkdir -p "$W/nx"; printf '#!/bin/sh\necho "{\\"rust-binaries\\":{}}"\n' >"$W/nx/cargo"; chmod +x "$W/nx/cargo"
OUT="$(PATH="$W/nx:$PATH" python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" --verify-nextest --verify-package pk 2>&1)"; RC=$?
[ "$RC" -ne 0 ] && grep -q 'does not list registered target pk::t_one' <<<"$OUT" && ok "N20 --verify-nextest FAILs naming an unlisted target" || bad "N20 rc=$RC out=$OUT"
printf '#!/bin/sh\necho "{\\"rust-binaries\\":{\\"a\\":{\\"binary-id\\":\\"pk\\"},\\"b\\":{\\"binary-id\\":\\"pk::t_one\\"},\\"c\\":{\\"binary-id\\":\\"pk::t_opt\\"}}}"\n' >"$W/nx/cargo"
OUT="$(PATH="$W/nx:$PATH" python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" --verify-nextest --verify-package pk 2>&1)"; RC=$?
[ "$RC" -eq 0 ] && ok "P20 --verify-nextest PASSes when nextest lists the targets" || bad "P20 rc=$RC out=$(grep FAIL <<<"$OUT" | head -2)"

# ---- review round 2 additions ----
# N21 --write refuses on SEMANTIC failures too and leaves nextest.toml untouched
write_nextest_ro() { printf '# fixture\n[profile.default]\nretries = 0\n' >"$W/nextest.toml"; cp "$W/nextest.toml" "$W/before.toml"; }
refuse_write() { # name registry regex
  printf '%s\n' "$2" >"$W/reg.yml"; write_nextest_ro
  OUT="$(TEST_TIERS_TODAY=2030-01-01 python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" --write 2>&1)"; RC=$?
  if [ "$RC" -ne 0 ] && grep -qE "$3" <<<"$OUT" && grep -q 'refusing --write' <<<"$OUT" && cmp -s "$W/before.toml" "$W/nextest.toml" && ! grep -q Traceback <<<"$OUT"; then ok "$1 --write refuses ($3) and writes nothing"; else bad "$1 rc=$RC out=$(head -3 <<<"$OUT")"; fi
}
refuse_write N21a "$BASE_SETS
  - {target: \"pk\", tier: small}
  - {target: \"pk::t_one\", tier: medium}" 'unregistered target pk::t_opt'
refuse_write N21b "$BASE_SETS$GOOD_TESTS
  - {target: \"pk::gone\", tier: small}" 'stale entry: pk::gone'
refuse_write N21c "$BASE_SETS$GOOD_TESTS
  - {target: \"pk::t_one\", tier: medium}" 'duplicate entries: pk::t_one'
refuse_write N21d "$BASE_SETS
  - {target: \"pk\", tier: small}
  - {target: \"pk::t_one\", tier: medium, disposition: quarantined, issue: 4259, expires: 2000-01-01}
  - {target: \"pk::t_opt\", tier: medium, feature_sets: [with-opt]}" 'QUARANTINE EXPIRED 2000-01-01'
# N22 markers absent but a profile table already exists outside them: refuse, never duplicate the table
printf '%s\n' "$BASE_SETS$GOOD_TESTS" >"$W/reg.yml"
printf '[profile.small]\ndefault-filter = "all()"\n' >"$W/nextest.toml"; cp "$W/nextest.toml" "$W/before.toml"
OUT="$(TEST_TIERS_TODAY=2030-01-01 python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" --write 2>&1)"; RC=$?
if [ "$RC" -ne 0 ] && grep -q 'outside the generated markers; writing would create duplicate tables' <<<"$OUT" && cmp -s "$W/before.toml" "$W/nextest.toml"; then ok "N22 --write refuses when [profile.small] exists outside absent markers"; else bad "N22 rc=$RC out=$OUT"; fi
# N23 strict types: a clean FAIL naming the field, never a traceback
type_fail() { # name registry regex
  printf '%s\n' "$2" >"$W/reg.yml"; write_nextest
  OUT="$(TEST_TIERS_TODAY=2030-01-01 python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?
  clean_fail "$1" "$3"
}
type_fail N23a "$BASE_SETS
  - {target: 7, tier: small}" '`target` must be a string'
type_fail N23b "version: 1
feature_sets:
  pk:
    1: {tiers: [small]}
    default: {tiers: [small, medium]}
tests: []" 'feature-set name 1 must be a string'
type_fail N23c "version: 1
feature_sets:
  pk:
    default: {tiers: [small], features: opt}
tests: []" '`features` must be a list of strings'
type_fail N23d "version: 1
feature_sets:
  pk:
    default: {tiers: [small], features: [1, 2]}
tests: []" '`features` must be a list of strings'
type_fail N23e "version: 1
feature_sets:
  pk:
    default: {tiers: [small], no_default_features: \"false\"}
tests: []" '`no_default_features` must be a boolean'
type_fail N23f "$BASE_SETS
  - {target: \"pk\", tier: small, feature_sets: [1]}" '`feature_sets` must be a list of strings'
type_fail N23g "$BASE_SETS
  - {target: \"pk\", tier: [small]}" '`tier` must be one of'
type_fail N23h "version: 1
feature_sets:
  5: {default: {tiers: [small]}}
tests: []" 'package key 5 must be a string'
# ---- duration mode (task 1.3): `--durations <junit.xml>...`, advisory unless --strict ----
printf '%s\n' "$BASE_SETS$GOOD_TESTS
  - {target: \"pk::t_big\", tier: large}" >"$W/dreg.yml"
printf 'version: 1\ndurations:\n  small_test_max_seconds: 1\n  nonlarge_test_max_seconds: 10\n  nonlarge_binary_max_seconds: 30\n' >"$W/budgets.yml"
junit() { # file then classname|name|time ...
  local f="$1"; shift; { echo '<?xml version="1.0" encoding="UTF-8"?><testsuites name="nextest-run">'; local c
    for t in "$@"; do IFS="|" read -r c n s <<<"$t"; echo "<testsuite name=\"$c\"><testcase name=\"$n\" classname=\"$c\" time=\"$s\"/></testsuite>"; done; echo '</testsuites>'; } >"$f"
}
dur() { # args = extra flags; sets OUT RC
  OUT="$(python3 "$CHECK" --registry "$W/dreg.yml" --budgets "$W/budgets.yml" "$@" 2>&1)"; RC=$?
}
junit "$W/ok.xml" "pk|fast|0.2" "pk::t_one|medium_ok|9.9" "pk::t_big|long_but_large|600"
dur --durations "$W/ok.xml"; [ "$RC" -eq 0 ] && grep -q 'duration: 0 breach(es) RECOGNISED' <<<"$OUT" && ok "D1 clean JUnit: 0 breach(es) RECOGNISED" || bad "D1 rc=$RC: $OUT"
dur --strict --durations "$W/ok.xml"; [ "$RC" -eq 0 ] && ok "D1s clean JUnit passes --strict (L is exempt)" || bad "D1s rc=$RC: $OUT"
junit "$W/s15.xml" "pk|slow_small|1.5"
dur --durations "$W/s15.xml"; [ "$RC" -eq 0 ] && grep -qE 'BREACH small test pk slow_small took 1\.500s > 1s \(registered tier: small' <<<"$OUT" && grep -q 'duration: 1 breach(es) RECOGNISED' <<<"$OUT" && ok "D2 small test at 1.5s is reported (advisory: rc 0)" || bad "D2 rc=$RC: $OUT"
dur --strict --durations "$W/s15.xml"; [ "$RC" -eq 1 ] && grep -q 'slow_small' <<<"$OUT" && ok "D2s small test at 1.5s FAILs --strict naming the test" || bad "D2s rc=$RC: $OUT"
junit "$W/m11.xml" "pk::t_one|slow_medium|11"
dur --durations "$W/m11.xml"; [ "$RC" -eq 0 ] && grep -qE 'BREACH non-large test pk::t_one slow_medium took 11\.000s > 10s \(registered tier: medium' <<<"$OUT" && ok "D3 medium test at 11s is reported" || bad "D3 rc=$RC: $OUT"
dur --strict --durations "$W/m11.xml"; [ "$RC" -eq 1 ] && ok "D3s medium test at 11s FAILs --strict" || bad "D3s rc=$RC: $OUT"
junit "$W/b31.xml" "pk::t_one|a|8" "pk::t_one|b|8" "pk::t_one|c|8" "pk::t_one|d|7"
dur --durations "$W/b31.xml"; [ "$RC" -eq 0 ] && grep -qE 'BREACH non-large binary pk::t_one totals 31\.000s serial > 30s \(registered tier: medium' <<<"$OUT" && ok "D4 binary totalling 31s is reported" || bad "D4 rc=$RC: $OUT"
dur --strict --durations "$W/b31.xml"; [ "$RC" -eq 1 ] && ok "D4s binary totalling 31s FAILs --strict" || bad "D4s rc=$RC: $OUT"
printf '<testsuites><testsuite name="pk"><testcase name="x" classname="pk" time="0.1"></testsuite>' >"$W/bad.xml"
dur --durations "$W/bad.xml"; [ "$RC" -eq 1 ] && grep -q 'malformed JUnit file' <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ok "D5 malformed JUnit is a clean FAIL (no traceback)" || bad "D5 rc=$RC: $OUT"
: >"$W/empty.xml"
dur --durations "$W/empty.xml"; [ "$RC" -eq 0 ] && grep -q '0 tests in 0 binaries across 1 JUnit file(s) RECOGNISED' <<<"$OUT" && grep -q 'duration: 0 breach(es) RECOGNISED' <<<"$OUT" && ok "D6 empty file reports 0 RECOGNISED" || bad "D6 rc=$RC: $OUT"
dur --strict --durations "$W/empty.xml"; [ "$RC" -eq 1 ] && grep -q 'measured nothing' <<<"$OUT" && ok "D6s empty file FAILs --strict (a vacuous run is not a verdict)" || bad "D6s rc=$RC: $OUT"
dur --durations "$W/nonexistent.xml"; [ "$RC" -eq 1 ] && grep -q 'cannot read JUnit file' <<<"$OUT" && ok "D7 missing JUnit file is a clean FAIL" || bad "D7 rc=$RC: $OUT"
printf '<html/>' >"$W/html.xml"
dur --durations "$W/html.xml"; [ "$RC" -eq 1 ] && grep -q 'root element must be <testsuites> or <testsuite>, got <html>' <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ok "D14 well-formed non-JUnit XML (<html/>) is a clean FAIL" || bad "D14 rc=$RC: $OUT"
printf '<testsuite name="pk"><testcase name="x" classname="pk" time="0.1"/></testsuite>' >"$W/single.xml"
dur --durations "$W/single.xml"; [ "$RC" -eq 0 ] && grep -q '1 tests in 1 binaries' <<<"$OUT" && ok "D15 a bare <testsuite> root is accepted" || bad "D15 rc=$RC: $OUT"
# partial / invalid thresholds and bad times: clean FAIL, never a traceback (review round 1)
printf 'version: 1\ndurations:\n  small_test_max_seconds: 1\n' >"$W/b_partial.yml"
OUT="$(python3 "$CHECK" --registry "$W/dreg.yml" --budgets "$W/b_partial.yml" --durations "$W/s15.xml" 2>&1)"; RC=$?
[ "$RC" -eq 1 ] && grep -q 'nonlarge_test_max_seconds must be' <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ok "D10 partial thresholds FAIL cleanly (no KeyError)" || bad "D10 rc=$RC: $OUT"
printf 'version: 1\ndurations:\n  small_test_max_seconds: -1\n  nonlarge_test_max_seconds: .inf\n  nonlarge_binary_max_seconds: 30\n  typo_seconds: 3\n' >"$W/b_bad.yml"
OUT="$(python3 "$CHECK" --registry "$W/dreg.yml" --budgets "$W/b_bad.yml" --durations "$W/s15.xml" 2>&1)"; RC=$?
[ "$RC" -eq 1 ] && grep -q 'small_test_max_seconds must be a finite positive' <<<"$OUT" && grep -q 'nonlarge_test_max_seconds must be a finite positive' <<<"$OUT" && grep -q "unknown durations key 'typo_seconds'" <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ok "D11 negative/inf/unknown threshold keys FAIL cleanly" || bad "D11 rc=$RC: $OUT"
for tv in nan inf -1 abc; do
  junit "$W/t.xml" "pk|x|$tv"
  dur --durations "$W/t.xml"; [ "$RC" -eq 1 ] && grep -q 'finite non-negative `time`' <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ok "D12 JUnit time '$tv' FAILs cleanly" || bad "D12 '$tv' rc=$RC: $OUT"
done
# a target registered in two tiers (disjoint sets) is judged by the strictest: small, so 1.5s breaches
printf '%s\n' "$BASE_SETS
  - {target: \"pk\", tier: medium, feature_sets: [with-opt]}
  - {target: \"pk\", tier: small, feature_sets: [default]}" >"$W/dreg2.yml"
OUT="$(python3 "$CHECK" --registry "$W/dreg2.yml" --budgets "$W/budgets.yml" --durations "$W/s15.xml" 2>&1)"
grep -q 'registered tier: small' <<<"$OUT" && ok "D13 multi-tier target uses the strictest tier (order-independent)" || bad "D13: $OUT"

# generated profiles carry the junit path (task 1.3), byte-for-byte verified like the rest of the block
grep -q '^\[profile.small.junit\]' "$ROOT/.config/nextest.toml" && grep -q '^path = "junit.xml"' "$ROOT/.config/nextest.toml" && ok "D8 generated profiles enable JUnit output" || bad "D8 junit block missing"
# the committed thresholds file parses (the real budgets, the real registry)
dur --budgets "$ROOT/scripts/ci/test-budgets.yml" --registry "$ROOT/test-data/test-tiers.yml" --durations "$W/ok.xml"; [ "$RC" -eq 0 ] && ok "D9 committed test-budgets.yml parses" || bad "D9 rc=$RC: $OUT"

# ---- plan modes (task 4.1): the M check's matrix and per-set target selection ----
mkdir -p "$W/pl/src" "$W/pl/tests/sup"
printf 'pub fn f() {}\n' >"$W/pl/src/lib.rs"
printf '#[cfg(feature = "extra")]\npub fn g() {}\n' >"$W/pl/src/inner.rs"
printf 'mod sup;\n#[test] fn a() {}\n' >"$W/pl/tests/t_mod.rs"
printf '#[cfg(not(feature = "extra"))]\npub fn h() {}\n' >"$W/pl/tests/sup/mod.rs"
printf '// feature = "extra" in prose only\n#[test] fn a() {}\n' >"$W/pl/tests/t_plain.rs"
printf '#[cfg(not(feature = "a"))]\n#[test] fn a() {}\n' >"$W/pl/tests/t_off.rs"
printf '#[cfg(all(unix, feature = "a"))]\n#[test] fn a() {}\n' >"$W/pl/tests/t_gone.rs"
printf '#[test] fn a() { if cfg!(feature = "a") {} }\n' >"$W/pl/tests/t_macro.rs"
printf '#[cfg(all(miri, feature = "a"))]\n#[test] fn a() {}\n' >"$W/pl/tests/t_unsure.rs"
python3 - "$W" <<'PY'
import json,sys
w=sys.argv[1]+"/pl"
t=lambda k,n,src,req=None: {"kind":[k],"name":n,"test":True,"src_path":f"{w}/{src}",**({"required-features":req} if req else {})}
json.dump({"workspace_members":["p1"],"packages":[{"id":"p1","name":"pk","manifest_path":w+"/Cargo.toml",
  "features":{"default":["a"],"a":[],"extra":[]},
  "targets":[t("lib","pk","src/lib.rs"),t("test","t_mod","tests/t_mod.rs"),t("test","t_plain","tests/t_plain.rs"),
             t("test","t_req","tests/t_plain.rs",["extra"]),t("test","t_off","tests/t_off.rs"),
             *[t("test",n,f"tests/{n}.rs") for n in ("t_gone","t_macro","t_unsure")]]}]}, open(w+"/meta.json","w"))
PY
printf '%s\n' 'version: 1
feature_sets:
  pk:
    default: {tiers: [small, medium]}
    extra: {tiers: [small, medium], features: [extra]}
    noop: {tiers: [medium]}
    heavy: {tiers: [large], features: [extra]}
    swap: {tiers: [medium], features: [extra], no_default_features: true}
tests:
  - {target: "pk", tier: small}
  - {target: "pk::t_mod", tier: medium}
  - {target: "pk::t_plain", tier: medium}
  - {target: "pk::t_req", tier: medium, feature_sets: [extra]}
  - {target: "pk::t_off", tier: medium}
  - {target: "pk::t_gone", tier: medium}
  - {target: "pk::t_macro", tier: medium}
  - {target: "pk::t_unsure", tier: medium}' >"$W/pl/reg.yml"
plan() { OUT="$(python3 "$CHECK" --metadata "$W/pl/meta.json" --registry "$W/pl/reg.yml" "$@" 2>&1)"; RC=$?; }
plan --list-sets
[ "$RC" -eq 0 ] && [ "$OUT" = '{"include":[{"set":"default","datasets":true},{"set":"extra","datasets":true},{"set":"noop","datasets":true},{"set":"swap","datasets":true}]}' ] && ok "L1 matrix lists default first, every S/M set, no large-only set" || bad "L1 rc=$RC: $OUT"
plan --plan-set default
[ "$RC" -eq 0 ] && [ "$OUT" = $'medium\t--workspace --exclude cqlite-py\t-\nsmall\t--workspace --exclude cqlite-py\t-' ] && ok "L2 default runs the whole workspace" || bad "L2 rc=$RC: $OUT"
plan --plan-set extra
[ "$RC" -eq 0 ] && [ "$OUT" = $'medium\t-p pk --features extra --test t_mod --test t_req\t-\nsmall\t-p pk --features extra --lib\t-' ] && ok "L3 only changed targets: cfg site in src/, in a test's mod tree, or required-features; prose is not a site" || bad "L3 rc=$RC: $OUT"
plan --plan-set swap
[ "$RC" -eq 0 ] && [ "$OUT" = $'medium\t-p pk --no-default-features --features extra --test t_mod --test t_off --test t_macro --test t_unsure\t-' ] && ok "L6 on and off: code switched in or unsure is selected, code that only disappears (t_gone) is not" || bad "L6 rc=$RC: $OUT"
plan --plan-set noop
[ "$RC" -eq 1 ] && grep -q 'selects no target' <<<"$OUT" && ok "L4 a set that changes nothing FAILs (never an empty green job)" || bad "L4 rc=$RC: $OUT"
plan --list-sets --plan-set extra
[ "$RC" -eq 2 ] && [ "$OUT" = 'test-tiers: FAIL: --plan-set cannot be combined with --list-sets' ] && ok "L7 --list-sets with --plan-set is refused, neither is run" || bad "L7 rc=$RC: $OUT"
plan --plan-set ''
[ "$RC" -eq 1 ] && grep -q 'no package runs a feature set named ``' <<<"$OUT" && ok "L8 an empty set name is refused by name, not run as the inventory check" || bad "L8 rc=$RC: $OUT"
plan --plan-set heavy
[ "$RC" -eq 1 ] && grep -q 'no package runs a feature set named' <<<"$OUT" && ok "L5 a large-only set is refused" || bad "L5 rc=$RC: $OUT"

# the default set runs the tiers it declares, no others
sed 's/default: {tiers: \[small, medium\]}/default: {tiers: [medium]}/' "$W/pl/reg.yml" >"$W/pl/reg-m.yml"
OUT="$(python3 "$CHECK" --metadata "$W/pl/meta.json" --registry "$W/pl/reg-m.yml" --plan-set default 2>&1)"; RC=$?
[ "$RC" -eq 0 ] && [ "$OUT" = $'medium\t--workspace --exclude cqlite-py\t-' ] && ok "L9 default honours its declared tiers" || bad "L9 rc=$RC: $OUT"
printf '\377\n' >"$W/pl/tests/sup/mod.rs"
plan --plan-set extra
[ "$RC" -eq 1 ] && grep -q 'FAIL: cannot plan `extra`: .*sup/mod.rs is not UTF-8' <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ok "L10 a non-UTF-8 source is a named FAIL" || bad "L10 rc=$RC: $OUT"

# real tree
if command -v cargo >/dev/null 2>&1; then
  ROUT="$(cd "$ROOT" && python3 "$CHECK" 2>&1)"; RRC=$?
  # which real runs deny warnings: exactly the shapes the gate denies them on
  DENY="$(cd "$ROOT" && for s in default delta-scan legacy-heuristics minimal parquet; do python3 "$CHECK" --plan-set "$s" 2>/dev/null |
    awk -F'\t' -v s="$s" '$3 == "deny" { split($2, a, " "); print s " " a[2] }'; done | sort -u)"
  [ "$DENY" = $'delta-scan cqlite-core\nlegacy-heuristics cqlite-core\nminimal cqlite-cli' ] && ok "R2 real tree denies warnings only on gate-denied shapes" || bad "R2 deny set: $DENY"
  if [ "$RRC" -eq 0 ] && grep -qE 'RECOGNISED' <<<"$ROUT"; then ok "R1 real tree PASSes ($(tail -1 <<<"$ROUT" | sed 's/.*enumerated from cargo metadata; //'))"; else bad "R1 real tree rc=$RRC: $(grep FAIL <<<"$ROUT" | head -3)"; fi
fi
# Z1-Z5 check_tier_ran.py: a registered target that executed no test fails unless a reason is DERIVED.
RAN="$ROOT/scripts/ci/check_tier_ran.py"
mkdir -p "$W/r/src" "$W/r/tests" "$W/r/junit/junit-default" "$W/r/junit/junit-with-opt"
printf '#[test]\nfn a() {}\n' >"$W/r/src/lib.rs"
printf '#![cfg(all(\n    feature = "nobody",\n    unix\n))]\n#[test]\nfn a() {}\n' >"$W/r/tests/t_one.rs"
printf '#[test]\nfn a() {}\n' >"$W/r/tests/t_opt.rs"
python3 - "$W" <<'PY'
import json, sys
w = sys.argv[1]
meta = json.load(open(w + "/meta.json"))
pkg = meta["packages"][0]
pkg["manifest_path"] = w + "/r/Cargo.toml"
for t, src in zip(pkg["targets"], ["src/lib.rs", "tests/t_one.rs", "tests/t_opt.rs", "src/lib.rs"]):
    t["src_path"] = w + "/r/" + src
meta["resolve"] = {"nodes": [{"id": "p1", "features": ["a", "default"]}]}
json.dump(meta, open(w + "/r/meta.json", "w"))
PY
printf '%s\n' "$BASE_SETS$GOOD_TESTS" >"$W/r/reg.yml"
report() { # <file> <suite>...
  local out=$1; shift
  { echo '<testsuites>'; for s in "$@"; do echo "<testsuite name=\"$s\"><testcase name=\"c\"/></testsuite>"; done; echo '</testsuites>'; } >"$out"
}
ran() { OUT="$(python3 "$RAN" --junit "$W/r/junit" --metadata "$W/r/meta.json" --registry "$W/r/reg.yml" 2>&1)"; RC=$?; }
report "$W/r/junit/junit-default/medium-1.xml" pk
report "$W/r/junit/junit-with-opt/medium-1.xml" pk::t_opt
ran; expect_pass "Z1 a crate-root multi-line cfg no set enables is a derived reason"
grep -q 'gated: 1' <<<"$OUT" && ok "Z1 the empty target is printed by reason" || bad "Z1 report: $OUT"
report "$W/r/junit/junit-with-opt/medium-1.xml" pk
ran; expect_fail Z2 "pk::t_opt" 'pk::t_opt executed no test and nothing explains it'
report "$W/r/junit/junit-with-opt/medium-1.xml" pk::t_opt
: >"$W/r/tests/t_one.rs"
ran; expect_fail Z3 "an empty integration test" 'pk::t_one executed no test .*an integration test with no test attribute'
printf '#[test]\n#[ignore]\nfn a() {}\n' >"$W/r/tests/t_one.rs"
ran; expect_pass "Z4 every test ignored is a derived reason"
rm "$W/r/junit/junit-with-opt/medium-1.xml"
ran; expect_fail Z5 "a missing set report" 'no JUnit report for feature set `with-opt`'
report "$W/r/junit/junit-with-opt/medium-1.xml" pk::t_opt

# a named FAIL, never a traceback and never a pass
named_fail() { # name regex
  if [ "$RC" -eq 1 ] && grep -qE "$2" <<<"$OUT" && ! grep -q Traceback <<<"$OUT"; then ok "$1"; else bad "$1 rc=$RC: $OUT"; fi
}
cp "$W/r/reg.yml" "$W/r/reg.good"
n=0
for broken in \
  'feature_sets: {}' \
  $'version: 1\nfeature_set: {}\ntests: []' \
  $'version: 1\nfeature_sets: {pk: {default: {tiers: [small]}}}\ntests: {pk: small}' \
  $'version: 1\nfeature_sets: {pk: {default: {tiers: [small]}}}\ntests: [{tier: small}]' \
  $'version: 1\nfeature_sets: {pk: {default: {features: [a]}}}\ntests: [{target: pk, tier: small}]' \
  $'version: 1\nfeature_sets: {pk: {default: {tiers: [small], 1: x, y: z}}}\ntests: []' \
  '[' ''; do
  n=$(( n + 1 ))
  printf '%s\n' "$broken" >"$W/r/reg.yml"
  ran; named_fail "Z6.$n a malformed registry is a named FAIL" 'tier-ran: FAIL: '
done
printf '\377\376\n' >"$W/r/reg.yml"
ran; named_fail "Z6 a non-UTF-8 registry is a named FAIL" 'tier-ran: FAIL: .*not UTF-8'
rm "$W/r/reg.yml"
ran; named_fail "Z6 a missing registry is a named FAIL" 'tier-ran: FAIL: cannot read the registry'
cp "$W/r/reg.good" "$W/r/reg.yml"

mv "$W/r/tests/t_one.rs" "$W/r/t_one.keep"
report "$W/r/junit/junit-default/medium-1.xml" pk
ran; named_fail "Z7 a missing source file is a named FAIL" 'pk::t_one executed no test .*source file not found'
mv "$W/r/t_one.keep" "$W/r/tests/t_one.rs"

# no-tests: excused for a lib without a test attribute, refused once a module of that lib holds one
report "$W/r/junit/junit-default/medium-1.xml" pk::t_one
printf 'pub fn f() {}\n' >"$W/r/src/lib.rs"
ran; expect_pass "Z8 a lib with no test attribute is a derived reason"
grep -q 'no-tests: 1' <<<"$OUT" && ok "Z8 the lib is printed as no-tests" || bad "Z8 report: $OUT"
printf 'mod m;\n' >"$W/r/src/lib.rs"
printf '#[test]\nfn a() {}\n' >"$W/r/src/m.rs"
ran; expect_fail Z9 "no-tests claimed over a test in a module" '^tier-ran: FAIL: pk executed no test'
printf '#[test]\nfn a() {}\n' >"$W/r/src/lib.rs"

# unrunnable: cqlite-py's extension-module lib only
mkdir -p "$W/u/junit/junit-default" "$W/u/src" "$W/u/tests"
printf '#[test]\nfn a() {}\n' >"$W/u/src/lib.rs"
printf '#[test]\nfn a() {}\n' >"$W/u/tests/t.rs"
py_fixture() { # <package> <registry test entries>
  python3 - "$W/u" "$1" <<'PY'
import json, sys
w, name = sys.argv[1:]
json.dump({"workspace_members": ["p"], "resolve": {"nodes": [{"id": "p", "features": []}]}, "packages": [
    {"id": "p", "name": name, "manifest_path": w + "/Cargo.toml", "features": {}, "targets": [
        {"kind": ["cdylib"], "name": "cqlite", "test": True, "src_path": w + "/src/lib.rs"},
        {"kind": ["test"], "name": "t", "test": True, "src_path": w + "/tests/t.rs"}]}]}, open(w + "/meta.json", "w"))
PY
  printf 'version: 1\nfeature_sets:\n  %s:\n    default: {tiers: [small]}\ntests:\n%s\n' "$1" "$2" >"$W/u/reg.yml"
}
pyran() { OUT="$(python3 "$RAN" --junit "$W/u/junit" --metadata "$W/u/meta.json" --registry "$W/u/reg.yml" 2>&1)"; RC=$?; }
report "$W/u/junit/junit-default/small-1.xml" other
py_fixture cqlite-py '  - {target: "cqlite-py", tier: small}'
pyran; expect_pass "Z10 cqlite-py's extension-module lib is a derived reason"
grep -q 'unrunnable: 1' <<<"$OUT" && ok "Z10 the lib is printed as unrunnable" || bad "Z10 report: $OUT"
py_fixture cqlite-py '  - {target: "cqlite-py::t", tier: small}'
pyran; expect_fail Z11 "unrunnable claimed for an integration test" 'cqlite-py::t executed no test'
py_fixture cqlite-pyx '  - {target: "cqlite-pyx", tier: small}'
pyran; expect_fail Z12 "unrunnable claimed by another package" 'cqlite-pyx executed no test'

# P-cases: check_tier_ran.py --plan, every planned run executed a test
mkdir -p "$W/p/junit"
printf 'medium\t-p pk --features x --test t\t-\nsmall\t-p pk --features x --lib\tdeny\nsmall\t-p qk --features x --lib\t-\n' >"$W/p/plan.tsv"
xml() { printf '<testsuites><testsuite name="s">%s</testsuite></testsuites>\n' "$2" >"$W/p/junit/$1.xml"; }
planned() { OUT="$(python3 "$RAN" --plan "$W/p/plan.tsv" --junit "$W/p/junit" --set x 2>&1)"; RC=$?; }
allran() { xml medium-1 '<testcase name="a"/>'; xml small-2 '<testcase name="a"/><testcase name="b"><skipped/></testcase>'; xml small-3 '<testcase name="a"><failure/></testcase>'; }
allran; planned; expect_pass "P1 every planned run executed a test"
grep -q 'small run 2 (pk): 1' <<<"$OUT" && ok "P1 skipped testcases are not counted" || bad "P1 report: $OUT"
printf '<testsuites></testsuites>\n' >"$W/p/junit/small-3.xml"
planned; named_fail "P2 an empty report fails its run, though the tier's other run executed tests" 'FAIL: feature set `x`, tier small, run 3 \(qk\): executed no test'
: >"$W/p/junit/small-3.xml"
planned; named_fail "P3 a zero-byte report is a named FAIL" 'run 3 \(qk\): cannot read its JUnit report'
allran; rm "$W/p/junit/medium-1.xml"
planned; named_fail "P4 a missing report fails" 'tier medium, run 1 \(pk\): no JUnit report'
allran; xml small-2 '<testcase name="a"><skipped/></testcase>'
planned; named_fail "P5 a report of only skipped tests fails" 'tier small, run 2 \(pk\): executed no test'
: >"$W/p/plan.tsv"
planned; named_fail "P6 an empty plan fails" 'feature set `x`: the plan holds no run'

echo "test-tiers self-test: $PASS passed, $FAILN failed"
[ "$FAILN" -eq 0 ]
