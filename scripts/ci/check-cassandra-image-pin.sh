#!/usr/bin/env bash
# check-cassandra-image-pin.sh — every test leg that runs Cassandra code pins the authority
# release by image DIGEST (issue #4259, spec "Every Cassandra leg pins the authority version";
# tasks 1.6 / 4.5).
#
# The pin lives ONCE, in test-data/scripts/lib/cassandra-image.sh
# (`_CQLITE_CASSANDRA_DIGESTS`, default release 5.0.8). This check derives the canonical
# `cassandra:5.0.8@sha256:<digest>` from that lib and FAILs, naming file:line and the
# reference, on any other Cassandra image reference in the scanned executable surface:
#   * a floating tag (`cassandra:5.0`, `cassandra:latest`) or a bare `cassandra`,
#   * an older/other release (`cassandra:5.0.2`),
#   * a tag with no digest (`cassandra:5.0.8`),
#   * a wrong digest.
# Comment lines and the sanctioned lib itself are exempt. The lib's 5.0.2 entry is the ONLY
# place 5.0.2 may appear: an explicit CQLITE_CASSANDRA_RELEASE=5.0.2 audit path whose reason
# is the parity manifest's `cassandra_source.carried_over` (#4482); any other assignment of
# CQLITE_CASSANDRA_RELEASE in the scanned surface FAILs too.
#
# Scanned (sh / yml / yaml / Makefile, plus the one Rust strict-mode test that carries a
# default image): .github, scripts (not scripts/tests, whose fixtures are deliberately fake),
# test-data/scripts, test-data/docker, tools, trino-connector/docker. NOT scanned, by design:
# cqlite-cli/tests/compatibility (a multi-version harness that exercises 4.x/5.1/6.0 on
# purpose) and Rust unit-test strings that exercise the provenance parser.
#
# Reports `N RECOGNISED` pinned references and FAILs on 0 (a census that matched nothing
# proves nothing).
#
# Usage: check-cassandra-image-pin.sh [ROOT]   (default: the repository root)
# Exit 0 = every reference is the pin; 1 = violation(s); 2 = usage/lib error.
set -euo pipefail

ROOT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
LIB="$ROOT/test-data/scripts/lib/cassandra-image.sh"
[ -f "$LIB" ] || { echo "::error::check-cassandra-image-pin: lib not found at $LIB" >&2; exit 2; }

want_ver="$(sed -nE 's/^CQLITE_CASSANDRA_DEFAULT_RELEASE="([^"]+)".*/\1/p' "$LIB")"
digest="$(sed -nE 's/^[[:space:]]*"5\.0\.8 (sha256:[0-9a-f]{64})".*/\1/p' "$LIB")"
if [ "$want_ver" != "5.0.8" ] || [ -z "$digest" ]; then
  echo "::error::check-cassandra-image-pin: $LIB must default to release 5.0.8 and carry its 64-hex index digest (default='$want_ver', digest='$digest')" >&2
  exit 2
fi
if ! grep -q 'carried_over' "$LIB"; then
  echo "::error::check-cassandra-image-pin: the lib's 5.0.2 audit entry must name the manifest's cassandra_source.carried_over as its reason" >&2
  exit 2
fi
PIN="cassandra:5.0.8@$digest"

files="$(
  cd "$ROOT"
  for d in .github scripts test-data/scripts test-data/docker tools trino-connector/docker; do
    [ -d "$d" ] && find "$d" -type f \( -name '*.sh' -o -name '*.yml' -o -name '*.yaml' -o -name 'Makefile' \) \
      -not -path 'scripts/tests/*' -not -path '*/node_modules/*' -not -path '*/target/*' \
      -not -path 'test-data/scripts/lib/cassandra-image.sh' -not -path 'scripts/ci/check-cassandra-image-pin.sh'
  done
  f=cqlite-core/tests/issue_911_bti_sstabledump_parity.rs
  [ -f "$f" ] && echo "$f"
  true
)"
files="$(printf '%s\n' "$files" | LC_ALL=C sort)"

scan="$(
  cd "$ROOT"
  printf '%s\n' "$files" | while IFS= read -r f; do
    [ -n "$f" ] || continue
    awk -v F="$f" -v PIN="$PIN" '
      function emit(kind, ref) { printf "%s\t%s:%d\t%s\n", kind, F, NR, ref }
      {
        line = $0
        if (line ~ /^[ \t]*(#|\/\/)/) next
        sub(/[ \t]#.*$/, "", line)
        if (F ~ /\.rs$/) sub(/[ \t]\/\/.*$/, "", line)
        rest = line
        while (match(rest, /(^|[^A-Za-z0-9_.\/-])(docker\.io\/library\/)?cassandra:([0-9][A-Za-z0-9._-]*|latest)(@sha256:[0-9a-f]*)?/)) {
          ref = substr(rest, RSTART, RLENGTH)
          if (ref !~ /^(docker|cassandra)/) ref = substr(ref, 2)
          rest = substr(rest, RSTART + RLENGTH)
          canon = ref; sub(/^docker\.io\/library\//, "", canon)
          if (F ~ /\.rs$/ && canon !~ /@sha256:/) continue   # Rust: prose/messages mention tags; only digest refs count
          emit(canon == PIN ? "OK" : "BAD", ref)
        }
        if (F !~ /\.rs$/ && (match(line, /image:[ \t]*"?cassandra"?[ \t]*$/) || match(line, /FROM[ \t]+cassandra([ \t]|$)/) || match(line, /ancestor=cassandra([^:A-Za-z0-9_.@-]|$)/)))
          emit("BAD", substr(line, RSTART, RLENGTH))
        if (match(line, /CQLITE_CASSANDRA_RELEASE[=:][ \t]*"?[0-9][0-9.]*/)) {
          rel = substr(line, RSTART, RLENGTH); sub(/^[^0-9]*/, "", rel)
          if (rel != "5.0.8") emit("BAD", substr(line, RSTART, RLENGTH) " (audit-only release; sanctioned solely by the lib)")
        }
      }' "$f"
  done
)"

ok=0; bad=0; okfiles=""
while IFS=$'\t' read -r kind loc ref; do
  [ -n "$kind" ] || continue
  if [ "$kind" = OK ]; then
    ok=$((ok + 1)); okfiles="$okfiles${loc%%:*}"$'\n'
  else
    bad=$((bad + 1))
    echo "::error::check-cassandra-image-pin: $loc: '$ref' is not the pinned $PIN"
  fi
done <<<"$scan"

nfiles="$(printf '%s' "$okfiles" | sort -u | grep -c . || true)"
echo "check-cassandra-image-pin: $ok RECOGNISED pinned references in $nfiles files; $bad violations (pin $PIN)"
if [ "$bad" -ne 0 ]; then
  echo "         Source test-data/scripts/lib/cassandra-image.sh (\$CQLITE_CASSANDRA_IMAGE) or use the full literal; workflows/compose files that cannot source the lib carry the literal." >&2
  exit 1
fi
if [ "$ok" -eq 0 ]; then
  echo "::error::check-cassandra-image-pin: 0 RECOGNISED references — the scan matched nothing, so it proves nothing" >&2
  exit 1
fi
