#!/usr/bin/env bash
# test_run_tier.sh -- self-test for scripts/ci/run-tier.sh (#4259, task 1.4). Hermetic: a fake `cargo` (and a fake
# `unshare` where a case needs one) are put first on PATH; nothing builds and nothing needs a namespace.
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
W="$(mktemp -d "${TMPDIR:-/tmp}/run-tier-selftest.XXXXXX")" || exit 2
trap 'rm -rf "$W"' EXIT
PASS=0; FAILN=0
ok()  { PASS=$((PASS+1)); echo "ok   $*"; }
bad() { FAILN=$((FAILN+1)); echo "FAIL $*"; }
mkdir -p "$W/bin" "$W/nounshare"
# The runner resolves its budgets file and the JUnit path from its own location, and has NO override for either,
# so every case runs a COPY of the scripts in a throwaway tree (breach cases edit that copy's budgets file).
T="$W/tree"; mkdir -p "$T/scripts/ci"
cp "$ROOT/scripts/ci/run-tier.sh" "$ROOT/scripts/ci/check_test_tiers.py" "$ROOT/scripts/ci/test-budgets.yml" "$T/scripts/ci/"
cp "$ROOT/scripts/ci/tier_budget.py" "$T/scripts/ci/" 2>/dev/null
RUN="$T/scripts/ci/run-tier.sh"
export FAKE_JUNIT_ROOT="$T/target/nextest"
# junit <file> "binary|test|seconds"... : a nextest-shaped JUnit file
junit() { local f="$1" r b n t; shift; { echo '<testsuites>'; for r in "$@"; do IFS='|' read -r b n t <<<"$r"
  echo "<testsuite name=\"$b\"><testcase name=\"$n\" classname=\"$b\" time=\"$t\"/></testsuite>"; done; echo '</testsuites>'; } >"$f"; }
junit "$W/ok.xml" 'pk::a|x|0.2' 'pk::b|y|0.4'
export FAKE_JUNIT="$W/ok.xml"
cat >"$W/bin/cargo" <<'SH'
#!/usr/bin/env bash
echo "CARGO-ARGS: $*"
echo "CARGO-TIER: ${CQLITE_TIER-unset}"
echo "CARGO-DATASETS: ${CQLITE_DATASETS_ROOT-unset}"
echo "CARGO-OFFLINE: ${CARGO_NET_OFFLINE-unset}"
case " $* " in *" --no-run "*) exit "${FAKE_BUILD_RC:-0}" ;; esac
prof=""; prev=""; for a in "$@"; do [ "$prev" = --profile ] && prof="$a"; prev="$a"; done
if [ -n "${FAKE_JUNIT:-}" ]; then mkdir -p "$FAKE_JUNIT_ROOT/$prof"; cp "$FAKE_JUNIT" "$FAKE_JUNIT_ROOT/$prof/junit.xml"; fi
exit "${FAKE_CARGO_RC:-0}"
SH
chmod +x "$W/bin/cargo"
# fake unshare: succeeds as a probe (`unshare -n true`), and as a wrapper prints what it was asked and runs the command
cat >"$W/bin/unshare" <<'SH'
#!/usr/bin/env bash
if [ "${FAKE_UNSHARE_DENY:-}" = 1 ]; then exit 1; fi
if [ "${FAKE_UNSHARE_N_DENY:-}" = 1 ] && [ "$1" = -n ]; then exit 1; fi
flags="$1"; shift
[ "${1:-}" = "--" ] && shift
if [ "${1:-}" = true ]; then exit 0; fi
echo "FAKE-UNSHARE: $flags"
exec "$@"
SH
chmod +x "$W/bin/unshare"
# RUN_TIER_UNAME=Linux by default: the self-test must not depend on the host OS (macOS has no netns).
# CI is unset by default: in CI a missing netns is a refusal (cases S9*), and the gate may itself run with CI set.
run() { OUT="$(env -u CI -u GITHUB_ACTIONS RUN_TIER_UNAME=Linux "$@" 2>&1)"; RC=$?; }
P="$W/bin:$PATH"

run PATH="$P" CQLITE_DATASETS_ROOT=/some/root "$RUN" small -p cqlite-core
[ "$RC" -eq 0 ] && grep -q '^isolation: netns$' <<<"$OUT" && grep -q 'FAKE-UNSHARE: -n' <<<"$OUT" && ok "S1 small runs under unshare -n and prints isolation: netns" || bad "S1 rc=$RC: $OUT"
grep -q 'CARGO-ARGS: nextest run --profile small -p cqlite-core' <<<"$OUT" && grep -q 'CARGO-TIER: small' <<<"$OUT" && ok "S2 small passes the profile and extra args through, CQLITE_TIER=small" || bad "S2: $OUT"
grep -q 'CARGO-DATASETS: unset' <<<"$OUT" && ok "S3 small UNSETS CQLITE_DATASETS_ROOT" || bad "S3: $OUT"
# S3b: the BUILD (--no-run) runs OUTSIDE the namespace and online; the EXECUTION runs inside, offline
nb="$(grep -n 'CARGO-ARGS: nextest run --no-run --profile small -p cqlite-core' <<<"$OUT" | head -1 | cut -d: -f1)"
nu="$(grep -n 'FAKE-UNSHARE' <<<"$OUT" | head -1 | cut -d: -f1)"
{ [ -n "$nb" ] && [ -n "$nu" ] && [ "$nb" -lt "$nu" ]; } && ok "S3b the --no-run build precedes (is outside) the unshare" || bad "S3b build/unshare order (nb=$nb nu=$nu): $OUT"
[ "$(grep -c 'CARGO-OFFLINE: unset' <<<"$OUT")" -eq 1 ] && [ "$(grep -c 'CARGO-OFFLINE: true' <<<"$OUT")" -eq 1 ] && ok "S3c build online, execution CARGO_NET_OFFLINE=true" || bad "S3c: $OUT"
run PATH="$P" FAKE_UNSHARE_N_DENY=1 "$RUN" small
[ "$RC" -eq 0 ] && grep -q 'FAKE-UNSHARE: -rn' <<<"$OUT" && grep -q '^isolation: netns (user namespace; tests run as uid 0' <<<"$OUT" && ok "S3d -n denied falls back to -rn and says it runs as uid 0" || bad "S3d rc=$RC: $OUT"
FB="$W/failbin"; mkdir -p "$FB"; cp "$W/bin/unshare" "$FB/unshare"
printf '#!/usr/bin/env bash\ncase "$*" in *--no-run*) echo BUILD-BROKE; exit 101;; esac\necho EXECUTED\n' >"$FB/cargo"; chmod +x "$FB/cargo"
run PATH="$FB:$PATH" "$RUN" small
[ "$RC" -eq 101 ] && grep -q BUILD-BROKE <<<"$OUT" && ! grep -q EXECUTED <<<"$OUT" && ok "S3e a failed build stops before executing, keeping its status" || bad "S3e rc=$RC: $OUT"
run PATH="$P" FAKE_UNSHARE_DENY=1 "$RUN" small
[ "$RC" -eq 0 ] && grep -qE '^isolation: none \(unshare -n and -rn are not permitted' <<<"$OUT" && grep -q 'CARGO-ARGS: nextest run --profile small' <<<"$OUT" && ok "S4 denied unshare degrades to 'isolation: none (reason)' and still runs" || bad "S4 rc=$RC: $OUT"
# no unshare at all: a PATH with only a fake cargo and the basic tools
for t in bash uname env dirname rm mkdir cp python3; do ln -sf "$(command -v $t)" "$W/nounshare/$t"; done
cp "$W/bin/cargo" "$W/nounshare/cargo"
run PATH="$W/nounshare" "$(command -v bash)" "$RUN" small
[ "$RC" -eq 0 ] && grep -q '^isolation: none (unshare not installed)$' <<<"$OUT" && ok "S5 missing unshare is named" || bad "S5 rc=$RC: $OUT"
run PATH="$P" CQLITE_DATASETS_ROOT=/some/root "$RUN" medium
[ "$RC" -eq 0 ] && grep -q '^isolation: none (medium tier needs the network)$' <<<"$OUT" && grep -q 'CARGO-TIER: medium' <<<"$OUT" && grep -q 'CARGO-DATASETS: /some/root' <<<"$OUT" && ! grep -q FAKE-UNSHARE <<<"$OUT" && ok "S6 medium: no namespace, datasets root kept, CQLITE_TIER=medium" || bad "S6 rc=$RC: $OUT"
run PATH="$P" "$RUN" large --no-fail-fast
[ "$RC" -eq 0 ] && grep -q 'CARGO-ARGS: nextest run --profile large --no-fail-fast' <<<"$OUT" && grep -q 'CARGO-TIER: large' <<<"$OUT" && ok "S7 large" || bad "S7 rc=$RC: $OUT"
run PATH="$P" FAKE_CARGO_RC=7 "$RUN" medium
[ "$RC" -eq 7 ] && ok "S8 the nextest exit code is propagated" || bad "S8 rc=$RC"
run PATH="$P" "$RUN" huge
[ "$RC" -eq 2 ] && grep -q usage <<<"$OUT" && ok "S9 an unknown tier is a usage error (exit 2)" || bad "S9 rc=$RC: $OUT"
run PATH="$P" "$RUN"
[ "$RC" -eq 2 ] && ok "S10 no tier is a usage error (exit 2)" || bad "S10 rc=$RC"
run PATH="$P" RUN_TIER_UNAME=Darwin "$RUN" small
[ "$RC" -eq 0 ] && grep -q '^isolation: none (not linux)$' <<<"$OUT" && ! grep -q FAKE-UNSHARE <<<"$OUT" && grep -q 'CARGO-ARGS: nextest run --profile small' <<<"$OUT" && ok "S11 non-Linux uname prints 'isolation: none (not linux)' and runs without a namespace" || bad "S11 rc=$RC: $OUT"
# S12: --archive-file (both spellings) skips the --no-run pre-build and still runs inside the namespace
run PATH="$P" "$RUN" small --archive-file /x/a.tar.zst --workspace-remap .
[ "$RC" -eq 0 ] && ! grep -q -- '--no-run' <<<"$OUT" && grep -q 'FAKE-UNSHARE: -n' <<<"$OUT" && grep -q 'CARGO-ARGS: nextest run --profile small --archive-file /x/a.tar.zst --workspace-remap \.' <<<"$OUT" && [ "$(grep -c '^CARGO-ARGS:' <<<"$OUT")" -eq 1 ] && ok "S12 --archive-file skips the pre-build, one cargo run inside the namespace" || bad "S12 rc=$RC: $OUT"
run PATH="$P" "$RUN" small --archive-file=/x/a.tar.zst
[ "$RC" -eq 0 ] && ! grep -q -- '--no-run' <<<"$OUT" && ok "S12b --archive-file=PATH form also skips the pre-build" || bad "S12b rc=$RC: $OUT"
run PATH="$P" "$RUN" small -- --archive-file
[ "$RC" -eq 0 ] && grep -q -- '--no-run' <<<"$OUT" && ok "S12c --archive-file after -- is a test argument: the pre-build still runs" || bad "S12c rc=$RC: $OUT"
# ---- #4700: a failed small-tier prebuild exits with nextest's own status
run PATH="$P" FAKE_BUILD_RC=96 "$RUN" small
[ "$RC" -eq 96 ] && ! grep -q 'FAKE-UNSHARE' <<<"$OUT" && ok "P1 prebuild failure keeps nextest's exit status" || bad "P1 rc=$RC: $OUT"
# nextest REJECTS --no-fail-fast / --fail-fast / --max-fail with --no-run: the prebuild must not receive them
run PATH="$P" "$RUN" small -p pk --no-fail-fast --max-fail 3 --max-fail=2 --fail-fast
pre="$(grep -- '--no-run' <<<"$OUT")"
[ "$RC" -eq 0 ] && [ "$pre" = 'CARGO-ARGS: nextest run --no-run --profile small -p pk' ] && grep -q 'CARGO-ARGS: nextest run --profile small -p pk --no-fail-fast --max-fail 3 --max-fail=2 --fail-fast' <<<"$OUT" && ok "P2 run-only options are kept for the run and dropped from the prebuild" || bad "P2 rc=$RC: $OUT"

# ---- #4697: in CI (or with --require-isolation) a small tier without a netns does not run
run PATH="$P" FAKE_UNSHARE_DENY=1 CI=true "$RUN" small
[ "$RC" -eq 6 ] && ! grep -q 'CARGO-ARGS' <<<"$OUT" && grep -q '^isolation: none (' <<<"$OUT" && grep -q 'refusing' <<<"$OUT" && ok "S9a CI=true without a netns refuses (exit 6), nothing built or run" || bad "S9a rc=$RC: $OUT"
run PATH="$P" FAKE_UNSHARE_DENY=1 GITHUB_ACTIONS=true "$RUN" small
[ "$RC" -eq 6 ] && ok "S9b GITHUB_ACTIONS=true refuses too" || bad "S9b rc=$RC: $OUT"
run PATH="$P" FAKE_UNSHARE_DENY=1 "$RUN" small --require-isolation
[ "$RC" -eq 6 ] && ok "S9c --require-isolation refuses outside CI" || bad "S9c rc=$RC: $OUT"
run PATH="$P" FAKE_UNSHARE_DENY=1 "$RUN" small
[ "$RC" -eq 0 ] && grep -q 'NOT certified as hermetic' <<<"$OUT" && grep -q '^test-budget: tier=small' <<<"$OUT" && ok "S9d a local host without a netns runs, says not certified, still gives a budget verdict" || bad "S9d rc=$RC: $OUT"
run PATH="$P" CI=true "$RUN" small
[ "$RC" -eq 0 ] && grep -q '^isolation: netns$' <<<"$OUT" && ok "S9e CI with a netns runs" || bad "S9e rc=$RC: $OUT"

# ---- budgets (tasks 3.1/3.2)
now() { date +%s; }
for kv in 'small 60s 300' 'medium none 600' 'large none 1800'; do
  read -r tier rmax tmax <<<"$kv"
  run PATH="$P" "$RUN" "$tier" --since "$(now)"
  [ "$RC" -eq 0 ] && [ "$(grep -c "^test-budget: tier=$tier verdict=PASS " <<<"$OUT")" -eq 1 ] && grep -qE "total=[0-9]+\.[0-9]{3}s/${tmax}s" <<<"$OUT" && grep -qE "run=(<0\.001|[0-9]+\.[0-9]{3})s/$rmax " <<<"$OUT" && grep -q 'binaries=2 tests=2 slowest-binary=pk::b 0.400s' <<<"$OUT" && ok "B1 $tier passes with a measured test-budget line at the committed budget" || bad "B1 $tier rc=$RC: $OUT"
done
run PATH="$P" "$RUN" medium
[ "$RC" -eq 0 ] && grep -q '^test-budget: tier=medium verdict=PASS-RUN-ONLY ' <<<"$OUT" && grep -q 'total=unmeasured(no --since)/600s' <<<"$OUT" && ok "B2 without --since only the run is reported as measured" || bad "B2 rc=$RC: $OUT"

junit "$W/slow.xml" 'pk::s1|a|20' 'pk::s1|b|11' 'pk::s2|x|9' 'pk::s3|x|8' 'pk::s4|x|7' 'pk::s5|x|6' 'pk::s6|x|0.1'
for tier in small medium; do
  run PATH="$P" FAKE_JUNIT="$W/slow.xml" "$RUN" "$tier" --since "$(now)"
  [ "$RC" -eq 3 ] && grep -q "^test-budget: tier=$tier verdict=BREACH " <<<"$OUT" && grep -q "^test-budget: BREACH binary pk::s1 31.000s serial > budget 30s (tier $tier total " <<<"$OUT" && [ "$(grep -c '^test-budget: slowest ' <<<"$OUT")" -eq 5 ] && grep -q '^test-budget: slowest 5: pk::s5 6.000s serial' <<<"$OUT" && grep -q '^test-budget: remedies: .*test-budgets.yml' <<<"$OUT" && ok "B3 $tier binary breach: exit 3, names binary, time, budget, total, five slowest, remedies" || bad "B3 $tier rc=$RC: $OUT"
done
run PATH="$P" FAKE_JUNIT="$W/slow.xml" "$RUN" large --since "$(now)"
[ "$RC" -eq 0 ] && ok "B4 large has no per-binary budget" || bad "B4 rc=$RC: $OUT"
run PATH="$P" "$RUN" medium --since "$(( $(now) - 700 ))"
[ "$RC" -eq 3 ] && grep -qE '^test-budget: BREACH tier medium total 7[0-9]{2}\.[0-9]{3}s > budget 600s' <<<"$OUT" && [ "$(grep -c '^test-budget: slowest ' <<<"$OUT")" -eq 2 ] && ok "B5 total breach from a caller start time" || bad "B5 rc=$RC: $OUT"
run PATH="$P" "$RUN" small --require-isolation --since "$(( $(now) - 301 ))"
[ "$RC" -eq 3 ] && grep -q 'BREACH tier small total .*budget 300s' <<<"$OUT" && ok "B6 small total breach, runner options in either order" || bad "B6 rc=$RC: $OUT"
for bad_since in "$(( $(now) + 3600 ))" abc 0 -5 nan inf ''; do
  run PATH="$P" "$RUN" medium --since "$bad_since"
  [ "$RC" -eq 2 ] && ! grep -q 'CARGO-ARGS' <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ok "B7 --since '$bad_since' is refused before anything runs" || bad "B7 '$bad_since' rc=$RC: $OUT"
done
run PATH="$P" "$RUN" medium -p pk --since 5
[ "$RC" -eq 2 ] && ! grep -q 'CARGO-ARGS' <<<"$OUT" && ok "B8 a misplaced --since is refused, not forwarded or dropped" || bad "B8 rc=$RC: $OUT"

# no environment variable moves a budget
run PATH="$P" FAKE_JUNIT="$W/slow.xml" TEST_BUDGETS=/dev/null TEST_BUDGET_SECONDS=99999 CQLITE_TEST_BUDGET=99999 TIER_BUDGET_MEDIUM=99999 BINARY_MAX_SECONDS=99999 "$RUN" medium --since "$(( $(now) - 700 ))"
[ "$RC" -eq 3 ] && grep -q 'budget 600s' <<<"$OUT" && grep -q 'budget 30s' <<<"$OUT" && ok "B9 override variables change nothing" || bad "B9 rc=$RC: $OUT"

# missing / empty / malformed JUnit, including a stale file left by an earlier run
: >"$W/empty.xml"; echo '<testsuites/>' >"$W/none.xml"; echo '<testsuites><x>' >"$W/broken.xml"
for case_ in missing: empty:"$W/empty.xml" zero-tests:"$W/none.xml" malformed:"$W/broken.xml"; do
  name="${case_%%:*}"; file="${case_#*:}"
  mkdir -p "$T/target/nextest/medium"; cp "$W/ok.xml" "$T/target/nextest/medium/junit.xml"
  run PATH="$P" FAKE_JUNIT="$file" "$RUN" medium
  [ "$RC" -eq 5 ] && grep -q '^test-budget: tier=medium verdict=UNMEASURED ' <<<"$OUT" && ! grep -q Traceback <<<"$OUT" && ! grep -qE '(tests|binaries)=0( |$)' <<<"$OUT" && ok "B11 $name JUnit is UNMEASURED (exit 5), never a pass" || bad "B11 $name rc=$RC: $OUT"
done

# a test failure's exit code wins over any budget result
run PATH="$P" FAKE_CARGO_RC=100 FAKE_JUNIT="$W/slow.xml" "$RUN" medium --since "$(( $(now) - 700 ))"
[ "$RC" -eq 100 ] && grep -q 'verdict=BREACH' <<<"$OUT" && ok "B12 failed tests + breach exits nextest's code and still reports the breach" || bad "B12 rc=$RC: $OUT"
run PATH="$P" FAKE_CARGO_RC=101 FAKE_JUNIT= "$RUN" medium
[ "$RC" -eq 101 ] && grep -q 'verdict=UNMEASURED' <<<"$OUT" && ok "B13 failed run without JUnit exits nextest's code" || bad "B13 rc=$RC: $OUT"

# an unusable budgets file stops the run before anything is built
B="$T/scripts/ci/test-budgets.yml"; cp "$B" "$W/budgets.keep"
sed 's/total_max_seconds: 600/total_max_seconds: -1/' "$W/budgets.keep" >"$B"
run PATH="$P" "$RUN" medium
[ "$RC" -eq 5 ] && ! grep -q 'CARGO-ARGS' <<<"$OUT" && grep -q 'medium.total_max_seconds' <<<"$OUT" && ok "B14 an invalid budget fails before the run" || bad "B14 rc=$RC: $OUT"
# the run budget is enforced: a copy with a tiny committed value (no 60 s sleep, no override knob)
sed 's/run_max_seconds: 60/run_max_seconds: 0.000001/' "$W/budgets.keep" >"$B"
run PATH="$P" "$RUN" small --since "$(now)"
[ "$RC" -eq 3 ] && grep -q '^test-budget: BREACH tier small run ' <<<"$OUT" && ok "B15 run budget breach" || bad "B15 rc=$RC: $OUT"
cp "$W/budgets.keep" "$B"
# the committed values are the D4 table
python3 -c '
import sys, yaml
b = yaml.safe_load(open(sys.argv[1]))["budgets"]
assert b == {"small": {"run_max_seconds": 60, "total_max_seconds": 300}, "medium": {"total_max_seconds": 600},
             "large": {"total_max_seconds": 1800}, "python_lane": {"total_max_seconds": 420}, "node_lane": {"total_max_seconds": 420}}, b
' "$ROOT/scripts/ci/test-budgets.yml" && ok "B16 committed budgets equal design D4" || bad "B16 committed budgets differ from D4"

echo "run-tier self-test: $PASS passed, $FAILN failed"
[ "$FAILN" -eq 0 ]
