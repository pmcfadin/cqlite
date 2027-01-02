#!/usr/bin/env bash
# run-tier.sh -- run one S/M/L tier's nextest profile with the tier's isolation (issue #4259, task 1.4).
#
#   scripts/ci/run-tier.sh small|medium|large [--since EPOCH] [--require-isolation] [nextest run args...]
#
# The two runner options come directly after the tier; everything else goes to nextest.
#   --since EPOCH        when this tier's work started (build and setup included), in epoch seconds. Needed for a
#                        `total` measurement; a value after the runner's own start is refused.
#   --require-isolation  small only: refuse to run without a network namespace (always on when CI or
#                        GITHUB_ACTIONS is set, #4697).
#
# Sets CQLITE_TIER=<tier> and runs `cargo nextest run --profile <tier> [args]` (the profiles are generated from
# test-data/test-tiers.yml by scripts/ci/check_test_tiers.py).
#   small : also UNSETS CQLITE_DATASETS_ROOT (an S test reads no committed fixture). Builds first
#           (`nextest run --no-run`, skipped with --archive-file), then, on Linux, executes in a network
#           namespace with no interfaces (`unshare -n`, else `unshare -rn`) with CARGO_NET_OFFLINE=true, so any
#           socket use fails. Prints `isolation: netns` or `isolation: none (<reason>)`; it never silently skips
#           the question. `-rn` (only when plain `-n` is not permitted) runs the tests as uid 0 in a user namespace.
#           Without a namespace a local run proceeds and says it is not certified as hermetic.
#   medium/large : no namespace (M uses loopback); prints `isolation: none (<tier> tier needs the network)`.
# Every run that reaches the tests ends with `test-budget:` lines (scripts/ci/tier_budget.py, budgets in
# scripts/ci/test-budgets.yml, times of the nextest run read from target/nextest/<tier>/junit.xml).
# Nothing in the gate calls this yet (phase 4). Self-test: scripts/tests/test_run_tier.sh.
# Exit: nextest's own code when it fails (it always wins over a budget result); else 3 budget breach,
# 5 no budget verdict could be measured, 6 isolation required but unavailable; 2 on usage.
set -u
tier="${1:-}"
case "$tier" in
  small|medium|large) shift ;;
  *) echo "usage: run-tier.sh <small, medium or large> [--since EPOCH] [--require-isolation] [nextest run args...]" >&2; exit 2 ;;
esac
since=()
require_isolation=""
while [ $# -gt 0 ]; do
  case "$1" in
    --since) [ $# -ge 2 ] || { echo "run-tier: --since needs a value" >&2; exit 2; }; since=(--since="$2"); shift 2 ;;
    --since=*) since=("$1"); shift ;;
    --require-isolation) require_isolation=1; shift ;;
    *) break ;;
  esac
done
# A runner option further along would reach nextest, or be silently lost: refuse it.
for a in "$@"; do
  case "$a" in
    --) break ;;
    --since|--since=*|--require-isolation) echo "run-tier: $a must come directly after the tier" >&2; exit 2 ;;
  esac
done
if [ "${GITHUB_ACTIONS:-}" = true ] || { [ -n "${CI:-}" ] && [ "$CI" != false ] && [ "$CI" != 0 ]; }; then
  require_isolation=1
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# nextest keeps its store under the workspace root, not under CARGO_TARGET_DIR.
junit="$root/target/nextest/$tier/junit.xml"
now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
start="$(now)" || { echo "test-budget: UNMEASURED python3 is required to measure the tier" >&2; exit 5; }
budget() { python3 "$root/scripts/ci/tier_budget.py" --tier "$tier" --start "$start" ${since[@]+"${since[@]}"} "$@"; }
# Fail before building if the verdict could not be produced at the end.
budget --check; rc=$?
if [ "$rc" -ne 0 ]; then
  [ "$rc" -eq 2 ] && [ "${#since[@]}" -gt 0 ] && exit 2
  exit 5
fi

export CQLITE_TIER="$tier"
cmd=(cargo nextest run --profile "$tier" "$@")

# run_and_judge <command...>: run the tests, then the budget verdict. A nextest failure's status wins.
run_and_judge() {
  local run_start end rc brc
  rm -f "$junit" || exit 5   # never judge an earlier run's report
  run_start="$(now)"
  "$@"; rc=$?
  end="$(now)"
  budget --junit "$junit" --run-start "$run_start" --end "$end"; brc=$?
  [ "$rc" -ne 0 ] && exit "$rc"
  case "$brc" in 0|3) exit "$brc" ;; *) exit 5 ;; esac
}

if [ "$tier" != small ]; then
  echo "isolation: none ($tier tier needs the network)"
  run_and_judge "${cmd[@]}"
fi
unset CQLITE_DATASETS_ROOT
reason=""
ns=""
# RUN_TIER_UNAME overrides `uname -s` so the self-test is hermetic on any host OS.
if [ "${RUN_TIER_UNAME:-$(uname -s)}" != Linux ]; then
  reason="not linux"
elif ! command -v unshare >/dev/null 2>&1; then
  reason="unshare not installed"
elif unshare -n true >/dev/null 2>&1; then
  ns="-n"; echo "isolation: netns"
elif unshare -rn true >/dev/null 2>&1; then
  # -r maps the caller to uid 0 INSIDE a user namespace: tests then run as (namespaced) root, so
  # permission-denied expectations behave differently there. Only reached when plain `-n` is not permitted.
  ns="-rn"; echo "isolation: netns (user namespace; tests run as uid 0 inside it)"
else
  reason="unshare -n and -rn are not permitted here (no CAP_SYS_ADMIN / user namespaces)"
fi
if [ -z "$ns" ]; then
  echo "isolation: none ($reason)"
  if [ -n "$require_isolation" ]; then
    echo "run-tier: refusing to run the small tier without a network namespace (CI or --require-isolation): it could not certify that no test uses the network" >&2
    exit 6
  fi
  echo "run-tier: this run is NOT certified as hermetic (network access was possible)"
fi
# BUILD OUTSIDE the namespace (cargo may need the network for the registry, and compiling is not under test),
# and before the run clock starts, so `run` is execution only. With --archive-file (a prebuilt nextest archive)
# there is nothing to build. nextest rejects the fail-fast options with --no-run, so the pre-build drops them.
from_archive=""
build=()
skip=""
opts=1
for a in "$@"; do
  if [ -n "$skip" ]; then skip=""; continue; fi
  if [ -n "$opts" ]; then
    case "$a" in
      --) opts="" ;;  # options end at `--`
      --archive-file|--archive-file=*) from_archive=1 ;;
      --no-fail-fast|--fail-fast|--nff|--ff|--max-fail=*) continue ;;
      --max-fail) skip=1; continue ;;
    esac
  fi
  build+=("$a")
done
if [ -z "$from_archive" ]; then
  cargo nextest run --no-run --profile small ${build[@]+"${build[@]}"}; rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "run-tier: the build failed with status $rc (outside the namespace); nothing was run" >&2
    exit "$rc"
  fi
fi
[ -n "$ns" ] || run_and_judge "${cmd[@]}"
export CARGO_NET_OFFLINE=true
run_and_judge unshare "$ns" -- "${cmd[@]}"
