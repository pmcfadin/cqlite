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

expect_fail docker-io-prefix 'docker.io/cassandra:5.0' "  image: $PIN" "  image: docker.io/cassandra:5.0"
expect_fail ghcr-prefix 'ghcr.io/x/cassandra:5.0' "  image: $PIN" "  image: ghcr.io/x/cassandra:5.0"
expect_fail mirror-latest 'mirror/cassandra:latest' "  image: $PIN" "  run: docker pull mirror/cassandra:latest"
expect_fail single-quoted "image: 'cassandra'" "  image: $PIN" "  image: 'cassandra'"
expect_fail docker-run-bare 'untagged image' "  image: $PIN" "  run: docker run --name c1 -d cassandra"
expect_fail docker-pull-bare 'untagged image' "  image: $PIN" "  run: docker pull cassandra"
expect_fail variable-tag 'cassandra:${V}' "  image: $PIN" '  run: docker run cassandra:${V}'
expect_fail digest-only 'cassandra@sha256:' "  image: $PIN" "  image: cassandra@sha256:$(printf '1%.0s' $(seq 64))"

expect_fail gha-expression 'cassandra:${{' "  image: $PIN" '  image: cassandra:${{ env.CASSANDRA_TAG }}'
expect_fail release-spaced 'CQLITE_CASSANDRA_RELEASE' "  image: $PIN" '  run: CQLITE_CASSANDRA_RELEASE = "5.0.2" bash gen.sh'
expect_fail release-export 'CQLITE_CASSANDRA_RELEASE' "  image: $PIN" '  run: export CQLITE_CASSANDRA_RELEASE=5.0.2'
expect_fail release-squote 'CQLITE_CASSANDRA_RELEASE' "  image: $PIN" "  run: CQLITE_CASSANDRA_RELEASE: '5.0.2'"

expect_fail override-default 'IMAGE:-' "  image: $PIN" '  run: IMAGE="${IMAGE:-$CQLITE_CASSANDRA_IMAGE}"'
expect_fail override-assign 'CASSANDRA_IMAGE:=' "  image: $PIN" '  run: : "${CASSANDRA_IMAGE:=$CQLITE_CASSANDRA_IMAGE}"'

# --name cassandra is a container NAME, not an image: must not false-positive.
run "$(mk named "  image: $PIN" "  run: docker run --name cassandra -d $PIN")"
[ "$rc" -eq 0 ] || fail "a container named cassandra was flagged: $out"
echo "OK: --name cassandra is not an image reference"

# Rust tests / scripts/tests / .py / Dockerfile / .toml / .json are scanned too.
scan_other() { # <relpath> <content> <label>
  local root; root="$(mk "other-$3" "  image: $PIN")"
  mkdir -p "$root/$(dirname "$1")"; printf '%s\n' "$2" > "$root/$1"
  run "$root"
  [ "$rc" -ne 0 ] || fail "$3: floating tag in $1 PASSed"
  case "$out" in *"$1:1"*) ;; *) fail "$3: no file:line for $1: $out" ;; esac
  echo "OK: $3 is scanned"
}
scan_other cqlite-core/tests/x.rs '        if line == "cassandra:5.0" {' rs-core
scan_other cqlite-cli/tests/x.rs '    let i = "cassandra:latest";' rs-cli
scan_other tools/foo/tests/x.rs '    let i = "cassandra:5.0.2";' rs-tools
scan_other cqlite-core/tests/y.rs '    let i = format!("cassandra:{}", v);' rs-format-empty
scan_other cqlite-cli/tests/y.rs '    let i = format!("cassandra:{ver}");' rs-format-named
scan_other scripts/tests/x.sh 'docker run cassandra:5.0' scripts-tests
scan_other test-data/scripts/x.py 'IMG = "cassandra:5.0"' py
scan_other tools/foo/Dockerfile.test 'FROM cassandra:5.0' dockerfile
scan_other tools/foo/Dockerfile.bare 'FROM cassandra' dockerfile-bare
scan_other tools/foo/x.toml 'image = "cassandra:5.0"' toml
scan_other tools/foo/x.json '{"image": "cassandra:latest"}' json
# compat harness: only the deliberate multi-version services pass.
run "$(mk compat-ok "  image: $PIN")"; mkdir -p "$tmp/compat-ok/cqlite-cli/tests/compatibility"
printf '  image: cassandra:4.1\n' > "$tmp/compat-ok/cqlite-cli/tests/compatibility/c.yml"; run "$tmp/compat-ok"
[ "$rc" -eq 0 ] || fail "compat 4.1 service was flagged: $out"
printf '  image: cassandra:5.0.8\n' > "$tmp/compat-ok/cqlite-cli/tests/compatibility/c.yml"; run "$tmp/compat-ok"
[ "$rc" -ne 0 ] || fail "compat 5.0.8 without digest PASSed"
printf '  let i = format!("cassandra:{}", v);\n' > "$tmp/compat-ok/cqlite-cli/tests/compatibility/c.rs"; run "$tmp/compat-ok"
[ "$rc" -ne 0 ] || fail "compat 5.0.8 without digest PASSed (rc masked by c.yml)"
printf '  image: cassandra:4.1\n' > "$tmp/compat-ok/cqlite-cli/tests/compatibility/c.yml"; run "$tmp/compat-ok"
[ "$rc" -eq 0 ] || fail "compat format!(cassandra:{}) arm was flagged: $out"
echo "OK: compat harness allows only 4.0/4.1/5.1/6.0 (and its dynamic fallback arm)"

run "$(mk empty "  name: nothing here")"
[ "$rc" -ne 0 ] || fail "a tree with 0 recognised references PASSed"
case "$out" in *"0 RECOGNISED"*) ;; *) fail "0-recognised run did not say '0 RECOGNISED': $out" ;; esac
echo "OK: 0 RECOGNISED fails (never a bare 0)"

# The lib's helper: empty and the exact pin pass; any other value is rejected AND named.
helper_out="$(bash -c '. "$0"; cqlite_cassandra_require_pinned "" x && cqlite_cassandra_require_pinned "$CQLITE_CASSANDRA_IMAGE" x && echo ACCEPTED; cqlite_cassandra_require_pinned "mirror/cass:1" IMG' "$LIB" 2>&1)" || true
case "$helper_out" in *ACCEPTED*"IMG override 'mirror/cass:1'"*) echo "OK: require_pinned accepts empty/pin and names a rejected value" ;; *) fail "require_pinned misbehaves: $helper_out" ;; esac

# A lib without the audit opt-in gate is rejected by the check.
nogate="$tmp/nogate"; mkdir -p "$nogate/test-data/scripts/lib"
sed 's/CQLITE_CASSANDRA_AUDIT_CARRIED_OVER/X_REMOVED/g' "$LIB" > "$nogate/test-data/scripts/lib/cassandra-image.sh"
run "$nogate"
[ "$rc" -ne 0 ] || fail "a lib with no audit opt-in gate PASSed"
echo "OK: a lib without the CQLITE_CASSANDRA_AUDIT_CARRIED_OVER gate is rejected"

# Lib behaviour (#4691): an inherited release alone FAILs naming both variables; with the
# explicit opt-in it selects the 5.0.2 digest and prints a notice.
alone="$(CQLITE_CASSANDRA_RELEASE=5.0.2 bash -c 'set -e; . "$0"; echo SOURCED' "$LIB" 2>&1)" || true
case "$alone" in *SOURCED*) fail "inherited CQLITE_CASSANDRA_RELEASE=5.0.2 alone was accepted: $alone" ;;
  *CQLITE_CASSANDRA_RELEASE*CQLITE_CASSANDRA_AUDIT_CARRIED_OVER*) echo "OK: inherited release alone FAILs, naming both variables" ;;
  *) fail "release-alone failure does not name both variables: $alone" ;; esac
opted="$(CQLITE_CASSANDRA_AUDIT_CARRIED_OVER=1 CQLITE_CASSANDRA_RELEASE=5.0.2 bash -c 'set -e; . "$0"; echo "$CQLITE_CASSANDRA_IMAGE"' "$LIB" 2>&1)"
case "$opted" in *"NOTICE"*"cassandra:5.0.2@sha256:9945dafdc759800f1e129ee871e45c9d3aa304fb5149148bde8685ae9812b81b"*) echo "OK: release + opt-in selects the 5.0.2 digest with a notice" ;;
  *) fail "release + opt-in did not select the 5.0.2 digest with a notice: $opted" ;; esac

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
