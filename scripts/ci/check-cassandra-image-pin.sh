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
# An inherited image override (`${IMAGE:-..}`, `${CASSANDRA_IMAGE:=..}` ...) also FAILs: such sites
# must call cqlite_cassandra_require_pinned (lib), which accepts only the exact pin. (A flag value
# such as `--image) IMAGE="$2"` is not statically detectable and is reviewed by hand.)
# Comment lines and the sanctioned lib itself are exempt. The lib's 5.0.2 entry is the ONLY
# place 5.0.2 may appear: an explicit CQLITE_CASSANDRA_RELEASE=5.0.2 audit path whose reason
# is the parity manifest's `cassandra_source.carried_over` (#4482); any other assignment of
# CQLITE_CASSANDRA_RELEASE in the scanned surface FAILs too.
#
# Scanned (sh/yml/yaml/Makefile/py/toml/json/Dockerfile*): .github, scripts (including
# scripts/tests), test-data/scripts, test-data/docker, tools, trino-connector/docker,
# cqlite-cli/tests/compatibility; plus every .rs under cqlite-core/tests, cqlite-cli/tests and
# tools/*/tests. Exempt: this guard, its self-test, scripts/tests/fixtures/, the provenance-
# parser data tests tools/cassandra-parity/tests/corpus_audit*.rs, and the compatibility
# scripts/tests/{cassandra_image_lib_smoke,test_cassandra_driver_requirements}.sh (they test the
# lib's own tuples). In cqlite-cli/tests/compatibility ONLY the deliberate multi-version
# services cassandra:4.0 / 4.1 / 5.1 / 6.0 are allowed; its 5.0.x service is held to the pin.
# Registry-prefixed names, quoted/bare untagged names, variable tags (`cassandra:${V}`) and
# digest-only refs (`cassandra@sha256:..`) and DYNAMIC tags (`cassandra:${{ .. }}`, Rust/Python
# `cassandra:{}` / `cassandra:{v}`) all count as references and must be the pin.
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
if ! grep -q 'CQLITE_CASSANDRA_AUDIT_CARRIED_OVER' "$LIB"; then
  echo "::error::check-cassandra-image-pin: the lib must gate a non-default release behind CQLITE_CASSANDRA_AUDIT_CARRIED_OVER=1 (an inherited CQLITE_CASSANDRA_RELEASE alone must not switch the image)" >&2
  exit 2
fi
PIN="cassandra:5.0.8@$digest"

files="$(
  cd "$ROOT"
  for d in .github scripts test-data/scripts test-data/docker tools trino-connector/docker cqlite-cli/tests/compatibility; do
    [ -d "$d" ] && find "$d" -type f \( -name '*.sh' -o -name '*.yml' -o -name '*.yaml' -o -name 'Makefile' \
      -o -name '*.py' -o -name '*.toml' -o -name '*.json' -o -name 'Dockerfile*' -o -name '*.dockerfile' \) \
      -not -path '*/node_modules/*' -not -path '*/target/*' \
      -not -path 'test-data/scripts/lib/cassandra-image.sh' \
      -not -path 'scripts/ci/check-cassandra-image-pin.sh' \
      -not -path 'scripts/tests/test_check_cassandra_image_pin.sh' \
      -not -path 'scripts/tests/cassandra_image_lib_smoke.sh' \
      -not -path 'scripts/tests/test_cassandra_driver_requirements.sh' \
      -not -path 'scripts/tests/fixtures/*'
  done
  # Rust integration tests that can start a container: every .rs under these test dirs.
  # tools/cassandra-parity/tests/corpus_audit*.rs deliberately feed the provenance parser
  # fake images (5.0.3, 6.6.6, ...) as DATA, so they are the one dedicated fixture exemption.
  for d in cqlite-core/tests cqlite-cli/tests; do
    [ -d "$d" ] && find "$d" -type f -name '*.rs'
  done
  for d in tools/*/tests; do
    [ -d "$d" ] && find "$d" -type f -name '*.rs' -not -path 'tools/cassandra-parity/tests/corpus_audit*'
  done
  true
)"
files="$(LC_ALL=C sort -u <<<"$files")"

scan="$(
  cd "$ROOT"
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    awk -v F="$f" -v PIN="$PIN" '
      function emit(kind, ref) { printf "%s\t%s:%d\t%s\n", kind, F, NR, ref }
      {
        line = $0
        if (line ~ /^[ \t]*(#|\/\/)/) next
        if (F !~ /\.json$/) sub(/[ \t]#.*$/, "", line)
        if (F ~ /\.rs$/) sub(/[ \t]\/\/.*$/, "", line)
        rest = line
        # <optional registry/path prefix>cassandra with a tag, a variable tag, or a digest only
        while (match(rest, /(^|[^A-Za-z0-9_.\/-])(([A-Za-z0-9._-]+(:[0-9]+)?\/)+)?cassandra(:([0-9][A-Za-z0-9._-]*|latest|\$\{\{|\$\{?[A-Za-z_][A-Za-z0-9_]*\}?|\{[^}]*\})|@sha256:)(@?sha256:[0-9a-f]*)?/)) {
          ref = substr(rest, RSTART, RLENGTH)
          if (ref !~ /^[A-Za-z0-9._-]/ ) ref = substr(ref, 2)
          rest = substr(rest, RSTART + RLENGTH)
          canon = ref; sub(/^docker\.io\/library\//, "", canon)
          if (F ~ /^cqlite-cli\/tests\/compatibility\// && canon ~ /^cassandra:(4\.0|4\.1|5\.1|6\.0|\{[^}]*\})$/) { emit("ALLOWED", ref); continue }
          emit(canon == PIN ? "OK" : "BAD", ref)
        }
        # untagged names: image: cassandra / FROM cassandra / ancestor=cassandra (any quoting/prefix)
        if (match(line, /image:[ \t]*["\x27]?([A-Za-z0-9._-]+(:[0-9]+)?\/)*cassandra["\x27]?[ \t]*$/) || match(line, /FROM[ \t]+([A-Za-z0-9._-]+(:[0-9]+)?\/)*cassandra([ \t]|$)/) || match(line, /ancestor=([A-Za-z0-9._-]+\/)*cassandra([^:A-Za-z0-9_.@-]|$)/))
          emit("BAD", substr(line, RSTART, RLENGTH))
        # bare `docker|podman ... run|pull|create ... cassandra` (untagged image token)
        if (line ~ /(docker|podman|ENGINE[A-Za-z_}"\]\[@]*)[ \t]+(run|pull|create)[ \t]/) {
          n = split(line, tok, /[ \t]+/)
          for (i = 2; i <= n; i++) {
            t = tok[i]; gsub(/["\x27;)]/, "", t)
            if (t !~ /(^|\/)cassandra$/) continue
            pv = tok[i-1]
            if (pv ~ /^(--name|-n|--hostname|-h|-e|--env|--network|--net|-u|--user|-l|--label|-v|--volume|--entrypoint|-w|--workdir)$/) continue
            emit("BAD", "docker run/pull/create ... " t " (untagged image)")
          }
        }
        # an inherited image override: ${IMAGE:-x} / ${CASSANDRA_IMAGE:=x} / ${CQLITE_CASSANDRA_IMAGE-x}
        if (match(line, /\$\{(CASSANDRA_IMAGE|CQLITE_CASSANDRA_IMAGE|DOCKER_IMAGE|IMAGE)(:-|:=|-|=)[^}]/))   # an EMPTY default (${X:-}) is the helper-call form, allowed
          emit("BAD", substr(line, RSTART, RLENGTH) " (inherited image override; use cqlite_cassandra_require_pinned)")
        if (match(line, /CQLITE_CASSANDRA_RELEASE[ \t]*[=:][ \t]*["\x27]?[0-9][0-9.]*/)) {
          rel = substr(line, RSTART, RLENGTH); sub(/^[^0-9]*/, "", rel)
          if (rel != "5.0.8") emit("BAD", substr(line, RSTART, RLENGTH) " (audit-only release; sanctioned solely by the lib)")
        }
      }' "$f"
  done <<<"$files"
)"

ok=0; bad=0; okfiles=""
while IFS=$'\t' read -r kind loc ref; do
  [ -n "$kind" ] || continue
  if [ "$kind" = ALLOWED ]; then
    continue   # deliberate multi-version service of the compatibility harness
  elif [ "$kind" = OK ]; then
    ok=$((ok + 1)); okfiles="$okfiles${loc%%:*}"$'\n'
  else
    bad=$((bad + 1))
    echo "::error::check-cassandra-image-pin: $loc: '$ref' is not the pinned $PIN"
  fi
done <<<"$scan"

nfiles="$(sort -u <<<"$okfiles" | wc -l)"
nfiles=$((nfiles - 1))   # the here-string always carries one trailing empty record
echo "check-cassandra-image-pin: $ok RECOGNISED pinned references in $nfiles files; $bad violations (pin $PIN)"
if [ "$bad" -ne 0 ]; then
  echo "         Source test-data/scripts/lib/cassandra-image.sh (\$CQLITE_CASSANDRA_IMAGE) or use the full literal; workflows/compose files that cannot source the lib carry the literal." >&2
  exit 1
fi
if [ "$ok" -eq 0 ]; then
  echo "::error::check-cassandra-image-pin: 0 RECOGNISED references — the scan matched nothing, so it proves nothing" >&2
  exit 1
fi
