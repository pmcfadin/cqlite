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
NO_GEN=1 run N8 "$BASE_SETS$GOOD_TESTS"; expect_fail N8 "a stale profile" 'nextest profile `medium` is stale vs the registry'
# N8b profiles absent entirely
write_nextest; NO_GEN=1 run N8b "$BASE_SETS$GOOD_TESTS"; : >"$W/nextest.toml"
OUT="$(TEST_TIERS_TODAY=2030-01-01 python3 "$CHECK" --metadata "$W/meta.json" --registry "$W/reg.yml" --nextest "$W/nextest.toml" 2>&1)"; RC=$?
expect_fail N8b "missing profiles" 'has no generated default-filter'
# N9 compiled-not-executed is reported but never fails
run P9 "$BASE_SETS$GOOD_TESTS"
grep -q 'compiled-not-executed' <<<"$OUT" && ok "P9 compiled-not-executed line reported" || bad "P9 no compiled-not-executed line"
# real tree
if command -v cargo >/dev/null 2>&1; then
  ROUT="$(cd "$ROOT" && python3 "$CHECK" 2>&1)"; RRC=$?
  if [ "$RRC" -eq 0 ] && grep -qE 'RECOGNISED' <<<"$ROUT"; then ok "R1 real tree PASSes ($(tail -1 <<<"$ROUT" | sed 's/.*enumerated from cargo metadata; //'))"; else bad "R1 real tree rc=$RRC: $(grep FAIL <<<"$ROUT" | head -3)"; fi
fi
echo "test-tiers self-test: $PASS passed, $FAILN failed"
[ "$FAILN" -eq 0 ]
