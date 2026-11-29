#!/usr/bin/env bash
# test_check_cassandra_image_pin.sh — self-test for scripts/ci/check-cassandra-image-pin.sh
# (issue #4259: every Cassandra leg pins 5.0.8 by image digest).
#
# Positive: a clean fixture tree and the REAL tree PASS and report `N RECOGNISED` (N >= 1).
# Negative controls, each shown to FAIL and to name file:line plus the offending reference:
#   floating `cassandra:5.0`, an older `cassandra:5.0.2` tag, a tag with no digest, a wrong
#   digest, a bare `image: cassandra`, a non-5.0.8 CQLITE_CASSANDRA_RELEASE assignment, and a
#   tree where nothing is recognised (0 RECOGNISED must FAIL, not pass vacuously).
# Also: a comment mentioning a floating tag is exempt. Hermetic: temp fixtures, no docker/network.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
GUARD="$REPO_ROOT/scripts/ci/check-cassandra-image-pin.sh"
LIB="$REPO_ROOT/test-data/scripts/lib/cassandra-image.sh"
[ -f "$GUARD" ] || { echo "FAIL: guard not found at $GUARD"; exit 1; }

tmp="$(mktemp -d "${TMPDIR:-/tmp}/cassandra-pin-test-XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

DIGEST="sha256:259578bbeac315a7326c2a99e60eab86f3415e9e895207bf2a032af4de8c16b5"
PIN="cassandra:5.0.8@$DIGEST"
WRONG="cassandra:5.0.8@sha256:0000000000000000000000000000000000000000000000000000000000000000"

fail() { echo "FAIL: $*"; exit 1; }

# mk <name> <workflow-line...>: a fixture root = the real lib + one workflow carrying the lines.
mk() {
  local root="$tmp/$1"; shift
  mkdir -p "$root/test-data/scripts/lib" "$root/.github/workflows"
  cp "$LIB" "$root/test-data/scripts/lib/cassandra-image.sh"
  printf '%s\n' "$@" > "$root/.github/workflows/leg.yml"
  echo "$root"
}

# run <root>: capture combined output + status into $out / $rc without tripping set -e.
run() { rc=0; out="$(bash "$GUARD" "$1" 2>&1)" || rc=$?; }

# expect_fail <name> <needle> <workflow-line...>
expect_fail() {
  local name="$1" needle="$2"; shift 2
  run "$(mk "$name" "$@")"
  [ "$rc" -ne 0 ] || fail "$name: guard PASSed a violation"
  case "$out" in *"leg.yml:"*) ;; *) fail "$name: output names no file:line: $out" ;; esac
  case "$out" in *"$needle"*) ;; *) fail "$name: output does not name '$needle': $out" ;; esac
  echo "OK: $name is caught"
}

run "$(mk clean "  image: $PIN" "  CASSANDRA_IMAGE: $PIN")"
[ "$rc" -eq 0 ] || fail "clean fixture rejected: $out"
case "$out" in *"2 RECOGNISED"*) ;; *) fail "clean fixture did not report '2 RECOGNISED': $out" ;; esac
echo "OK: clean pinned fixture PASSes with 2 RECOGNISED"

run "$(mk comment "  image: $PIN" "  # was cassandra:5.0 and cassandra:5.0.2")"
[ "$rc" -eq 0 ] || fail "a comment naming a floating tag was flagged: $out"
echo "OK: comments are exempt"

expect_fail floating 'cassandra:5.0' "  image: $PIN" "  image: cassandra:5.0"
expect_fail older-tag 'cassandra:5.0.2' "  image: $PIN" "  image: cassandra:5.0.2"
expect_fail no-digest 'cassandra:5.0.8' "  image: $PIN" "  CASSANDRA_IMAGE: cassandra:5.0.8"
expect_fail wrong-digest 'sha256:0000' "  image: $PIN" "  image: $WRONG"
expect_fail latest 'cassandra:latest' "  image: $PIN" "  run: docker pull cassandra:latest"
expect_fail bare-image 'image: cassandra' "  image: $PIN" "  image: cassandra"
expect_fail audit-release 'CQLITE_CASSANDRA_RELEASE=5.0.2' "  image: $PIN" "  run: CQLITE_CASSANDRA_RELEASE=5.0.2 bash gen.sh"

run "$(mk empty "  name: nothing here")"
[ "$rc" -ne 0 ] || fail "a tree with 0 recognised references PASSed"
case "$out" in *"0 RECOGNISED"*) ;; *) fail "0-recognised run did not say '0 RECOGNISED': $out" ;; esac
echo "OK: 0 RECOGNISED fails (never a bare 0)"

# The lib must still default to 5.0.8 and keep 5.0.2 as an audit entry naming carried_over.
broken="$tmp/broken"; mkdir -p "$broken/test-data/scripts/lib"
sed 's/^CQLITE_CASSANDRA_DEFAULT_RELEASE="5.0.8"/CQLITE_CASSANDRA_DEFAULT_RELEASE="5.0.2"/' "$LIB" > "$broken/test-data/scripts/lib/cassandra-image.sh"
run "$broken"
[ "$rc" -ne 0 ] || fail "a lib defaulting to 5.0.2 PASSed"
echo "OK: a lib whose default is not 5.0.8 is rejected"

run "$REPO_ROOT"
[ "$rc" -eq 0 ] || fail "the REAL tree violates the pin: $out"
case "$out" in *" RECOGNISED"*) ;; *) fail "real tree reported no RECOGNISED count: $out" ;; esac
echo "OK: the real tree PASSes ($out)"
echo "PASS: check-cassandra-image-pin self-test"
