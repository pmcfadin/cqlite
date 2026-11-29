#!/usr/bin/env bash
# run-tier.sh -- run one S/M/L tier's nextest profile with the tier's isolation (issue #4259, task 1.4).
#
#   scripts/ci/run-tier.sh small|medium|large [nextest run args...]
#
# Sets CQLITE_TIER=<tier> and runs `cargo nextest run --profile <tier> [args]` (the profiles are generated from
# test-data/test-tiers.yml by scripts/ci/check_test_tiers.py).
#   small : also UNSETS CQLITE_DATASETS_ROOT (an S test reads no committed fixture) and, on Linux, runs in a
#           network namespace with no interfaces (`unshare -n`, else `unshare -rn`) so any socket use fails.
#           Prints `isolation: netns` or `isolation: none (<reason>)`; it never silently skips the question.
#   medium/large : no namespace (M uses loopback); prints `isolation: none (<tier> tier needs the network)`.
# Nothing in the gate calls this yet (phase 4). Self-test: scripts/tests/test_run_tier.sh.
# Exit: the nextest exit code; 2 on usage.
set -u
tier="${1:-}"
case "$tier" in
  small|medium|large) shift ;;
  *) echo "usage: run-tier.sh small|medium|large [nextest run args...]" >&2; exit 2 ;;
esac
export CQLITE_TIER="$tier"
cmd=(cargo nextest run --profile "$tier" "$@")
if [ "$tier" != small ]; then
  echo "isolation: none ($tier tier needs the network)"
  exec "${cmd[@]}"
fi
unset CQLITE_DATASETS_ROOT
reason=""
if [ "$(uname -s)" != Linux ]; then
  reason="not Linux"
elif ! command -v unshare >/dev/null 2>&1; then
  reason="unshare not installed"
elif unshare -n true >/dev/null 2>&1; then
  echo "isolation: netns"
  exec unshare -n -- "${cmd[@]}"
elif unshare -rn true >/dev/null 2>&1; then
  echo "isolation: netns"
  exec unshare -rn -- "${cmd[@]}"
else
  reason="unshare -n and -rn are not permitted here (no CAP_SYS_ADMIN / user namespaces)"
fi
echo "isolation: none ($reason)"
exec "${cmd[@]}"
