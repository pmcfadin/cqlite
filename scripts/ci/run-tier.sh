#!/usr/bin/env bash
# run-tier.sh -- run one S/M/L tier's nextest profile with the tier's isolation (issue #4259, task 1.4).
#
#   scripts/ci/run-tier.sh small|medium|large [nextest run args...]
#
# Sets CQLITE_TIER=<tier> and runs `cargo nextest run --profile <tier> [args]` (the profiles are generated from
# test-data/test-tiers.yml by scripts/ci/check_test_tiers.py).
#   small : also UNSETS CQLITE_DATASETS_ROOT (an S test reads no committed fixture) and, on Linux, runs in a
#           network namespace with no interfaces (`unshare -n`, else `unshare -rn`) so any socket use fails.
#           Builds (`nextest run --no-run`, skipped with --archive-file) OUTSIDE the namespace, then executes INSIDE it with CARGO_NET_OFFLINE=true.
#           Prints `isolation: netns` or `isolation: none (<reason>)`; it never silently skips the question.
#           `-rn` (only when plain `-n` is not permitted) makes the tests run as uid 0 inside a user namespace.
#   medium/large : no namespace (M uses loopback); prints `isolation: none (<tier> tier needs the network)`.
# Nothing in the gate calls this yet (phase 4). Self-test: scripts/tests/test_run_tier.sh.
# Exit: the nextest exit code; 2 on usage.
set -u
tier="${1:-}"
case "$tier" in
  small|medium|large) shift ;;
  *) echo "usage: run-tier.sh <small, medium or large> [nextest run args...]" >&2; exit 2 ;;
esac
export CQLITE_TIER="$tier"
cmd=(cargo nextest run --profile "$tier" "$@")
if [ "$tier" != small ]; then
  echo "isolation: none ($tier tier needs the network)"
  exec "${cmd[@]}"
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
  exec "${cmd[@]}"
fi
# BUILD OUTSIDE the namespace (cargo may need the network for the registry, and compiling is not under test);
# only the test EXECUTION runs inside it, offline. With --archive-file (a prebuilt nextest archive) there is
# nothing to build, so the pre-build step is skipped.
from_archive=""
for a in "$@"; do
  case "$a" in --) break ;; --archive-file|--archive-file=*) from_archive=1 ;; esac  # options end at `--`
done
if [ -z "$from_archive" ] && ! cargo nextest run --no-run --profile small "$@"; then
  echo "run-tier: the build failed (outside the namespace); nothing was run" >&2
  exit 1
fi
export CARGO_NET_OFFLINE=true
exec unshare "$ns" -- "${cmd[@]}"
