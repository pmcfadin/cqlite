#!/usr/bin/env bash
# test_budget_advisory.sh -- self-test for scripts/ci/budget-advisory.sh (#4259). Hermetic: a fake `date`.
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SUT="$HERE/../ci/budget-advisory.sh"
W="$(mktemp -d "${TMPDIR:-/tmp}/budget-advisory-selftest.XXXXXX")" || exit 2
trap 'rm -rf "$W"' EXIT
PASS=0; FAILN=0
ok()  { PASS=$((PASS+1)); echo "ok   $*"; }
bad() { FAILN=$((FAILN+1)); echo "FAIL $*"; }
printf '#!/bin/sh\necho 1000\n' >"$W/date"
chmod +x "$W/date"
run() { : >"$W/summary"; OUT="$(PATH="$W:$PATH" GITHUB_STEP_SUMMARY="$W/summary" bash "$SUT" "$@" 2>&1)"; RC=$?; }
is() { # name expected-rc expected-line
  if [ "$RC" -eq "$2" ] && [ "$OUT" = "$3" ] && [ "$(cat "$W/summary")" = "$3" ]; then ok "$1"; else bad "$1 rc=$RC: $OUT"; fi
}
T='(advisory, never fails)'

run L 900 600;          is "B1 within budget"             0 "test-budget: L wall 100s, within the 600 s budget $T"
run L 300 600;          is "B2 over budget still exits 0" 0 "test-budget: L wall 700s, OVER the 600 s budget $T"
run L 900 600 930;      is "B3 setup only"                0 "test-budget: L wall 100s (setup 30s, then 70s), within the 600 s budget $T"
run L 900 600 930 980;  is "B4 setup, build, run"         0 "test-budget: L wall 100s (setup 30s, build 50s, run 20s), within the 600 s budget $T"
run L 900 600 "";       is "B5 empty setup epoch"         0 "test-budget: L wall 100s, within the 600 s budget $T"
run L 900 600 930 "";   is "B6 empty build epoch"         0 "test-budget: L wall 100s (setup 30s, then 70s), within the 600 s budget $T"
n=0
for start in "" abc 09 -5 2000; do
  n=$(( n + 1 ))
  run L "$start" 600 930; is "B7.$n unusable start '$start' is not measured" 0 "test-budget: L wall not measured (no usable start time), the 600 s budget $T"
done
run L 900 600 abc;      is "B8 unusable setup epoch"      0 "test-budget: L wall 100s (phases not measured), within the 600 s budget $T"
run L 900 600 930 abc;  is "B9 unusable build epoch"      0 "test-budget: L wall 100s (setup 30s, build and run not measured), within the 600 s budget $T"
n=0
for budget in "" abc 09 -5 1.5; do
  n=$(( n + 1 ))
  run L 900 "$budget"; is "B11.$n unusable budget '$budget' gives no verdict" 0 "test-budget: L wall 100s, no usable budget $T"
done
run L "" abc;           is "B12 neither start nor budget"  0 "test-budget: L wall not measured (no usable start time), no usable budget $T"
run L 900
[ "$RC" -eq 2 ] && grep -q '^usage:' <<<"$OUT" && ok "B10 too few arguments is a usage error" || bad "B10 rc=$RC: $OUT"

echo "budget-advisory self-test: $PASS passed, $FAILN failed"
[ "$FAILN" -eq 0 ]
