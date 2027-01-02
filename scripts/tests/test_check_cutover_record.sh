#!/usr/bin/env bash
# test_check_cutover_record.sh — self-test for scripts/ci/check_cutover_record.py (issue #4259, task 5.1).
# The REAL tree passes; fixture copies missing a gate row, missing a CI job row, carrying a stale row, a
# duplicate row, a bad status, no markers or an empty source each FAIL (rc 1) and name the offender; an
# unreadable source is rc 2. Hermetic: no cargo, no network. Needs python3 with PyYAML.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
GUARD="$REPO_ROOT/scripts/ci/check_cutover_record.py"
DOC=docs/development/testing-pipeline-cutover.md

tmp="$(mktemp -d "${TMPDIR:-/tmp}/cutover-record-test-XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

fail() { echo "FAIL: $*"; exit 1; }
run() { rc=0; out="$(python3 "$GUARD" "$1" 2>&1)" || rc=$?; }

run "$REPO_ROOT"
[ "$rc" -eq 0 ] || fail "the real tree must pass: $out"
case "$out" in *"gate-components RECOGNISED"*"ci-jobs RECOGNISED"*) ;; *) fail "no counts: $out" ;; esac

# fixture <name>: a root holding only the guard's inputs.
fixture() {
  local root="$tmp/$1"
  mkdir -p "$root/scripts" "$root/.github/workflows" "$root/docs/development"
  cp "$REPO_ROOT/scripts/agent-gate.components" "$root/scripts/"
  cp "$REPO_ROOT/.github/ci-gating-tiers.yml" "$root/.github/"
  cp "$REPO_ROOT"/.github/workflows/*.yml "$root/.github/workflows/"
  cp "$REPO_ROOT/$DOC" "$root/$DOC"
  echo "$root"
}

# expect_fail <root> <needle> [rc, default 1]
cases=0
CASE_FLOOR=12
expect_fail() {
  cases=$((cases + 1))
  run "$1"
  [ "$rc" -eq "${3:-1}" ] || fail "$2: expected rc ${3:-1}, got $rc: $out"
  case "$out" in *"$2"*) ;; *) fail "missing '$2' in: $out" ;; esac
}

r=$(fixture missing-component); sed -i.bak '/^| `smoke` |/d' "$r/$DOC"
expect_fail "$r" "no row for smoke"

r=$(fixture new-component); echo brand-new-component >> "$r/scripts/agent-gate.components"
expect_fail "$r" "no row for brand-new-component"

r=$(fixture missing-job); sed -i.bak '/^| `flight-ci.yml\/full` |/d' "$r/$DOC"
expect_fail "$r" "no row for flight-ci.yml/full"

r=$(fixture stale-row); sed -i.bak '/^smoke$/d' "$r/scripts/agent-gate.components"
expect_fail "$r" "row for smoke, which does not exist"

r=$(fixture duplicate); sed -i.bak '/^| `smoke` |/p' "$r/$DOC"
expect_fail "$r" "duplicate row for smoke"

# Replaces whatever the last cell says, so the fixture survives edits to the row's status text.
r=$(fixture bad-status); sed -i.bak '/^| `smoke` |/s/|[^|]*|$/| fine |/' "$r/$DOC"
expect_fail "$r" "smoke has status 'fine'"

r=$(fixture no-markers); sed -i.bak '/<!-- BEGIN ci-jobs -->/d' "$r/$DOC"
expect_fail "$r" 'missing the `ci-jobs` markers'

r=$(fixture no-markers-gate); sed -i.bak '/<!-- BEGIN gate-components -->/d' "$r/$DOC"
expect_fail "$r" 'missing the `gate-components` markers'

r=$(fixture padded-name); sed -i.bak 's/^smoke$/smoke /' "$r/scripts/agent-gate.components"
expect_fail "$r" "has surrounding whitespace"

r=$(fixture empty-source); echo '# no components' > "$r/scripts/agent-gate.components"
expect_fail "$r" "gate-components: 0 RECOGNISED"

r=$(fixture missing-workflow); rm "$r/.github/workflows/flight-ci.yml"
expect_fail "$r" "cannot read an input" 2

r=$(fixture bad-registry); echo 'version: 1' > "$r/.github/ci-gating-tiers.yml"
expect_fail "$r" "cannot read an input" 2

[ "$cases" -ge "$CASE_FLOOR" ] || fail "only $cases negative cases ran, floor is $CASE_FLOOR"
echo "PASS: cutover-record guard self-test ($cases negative cases)"
