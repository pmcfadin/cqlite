# shellcheck shell=bash
# cassandra-image.sh — the ONE place that names the Cassandra release every fixture
# generator runs against, and how the Python driver reaches the generator container
# (issue #4482 stage 2, owner decision 2026-11-02: Cassandra 5.0.8 is canonical).
#
# Source it; do not execute it:
#   . "$(dirname "${BASH_SOURCE[0]}")/lib/cassandra-image.sh"
#   CASSANDRA_IMAGE="$CQLITE_CASSANDRA_IMAGE"
#
# Committed fixtures and oracles were generated with cassandra:5.0.2 and stay valid
# until they are regenerated; each fixture's own provenance (manifest
# `evidence.cassandra_version`) declares which release produced it. Changing the
# release is a ONE-LINE change here plus the matching manifest `cassandra_source`
# entry (the corpus audit's provenance check fails when they diverge).

# The releases a generator may run against: exactly the primary pin and the declared
# additional pins of test-data/cassandra-parity-manifest.yml `cassandra_source` (the guard
# scripts/tests/test_cassandra_driver_requirements.sh checks the two agree). Each entry is
# one COHERENT "<version> <git commit the tag points at>" tuple; a release is selected as a
# whole, never field by field.
_CQLITE_CASSANDRA_RELEASES=(
  "5.0.8 172227094626d50d4bc9a3d9de2e3659a7844386"
  "5.0.2 f278f6774fc76465c182041e081982105c3e7dbb"
)
CQLITE_CASSANDRA_DEFAULT_RELEASE="5.0.8"

# THE image pin (issue #4259, spec "Every Cassandra leg pins the authority version"): each
# release is run by its multi-arch INDEX digest, never by a floating or re-pushable tag.
# Resolved 2026-11-29 from Docker Hub (library/cassandra) with
#   GET https://registry-1.docker.io/v2/library/cassandra/manifests/<version>
#   (Accept: application/vnd.oci.image.index.v1+json) -> `docker-content-digest` header;
# equivalent: `docker buildx imagetools inspect cassandra:<version>` (the "Digest:" line).
# test-data/fixtures/issue_4201/README.md independently records the 5.0.8 digest.
# Format "<version> <index digest>"; scripts/ci/check-cassandra-image-pin.sh holds every
# other Cassandra image reference in the repo to the 5.0.8 entry.
# The 5.0.2 entry is an AUDIT/COMPARE path ONLY: it is reachable solely through an explicit
# CQLITE_CASSANDRA_RELEASE=5.0.2 and exists because the parity manifest's
# `cassandra_source.carried_over` still declares committed fixtures written by 5.0.2 (#4482).
_CQLITE_CASSANDRA_DIGESTS=(
  "5.0.8 sha256:259578bbeac315a7326c2a99e60eab86f3415e9e895207bf2a032af4de8c16b5"
  "5.0.2 sha256:9945dafdc759800f1e129ee871e45c9d3aa304fb5149148bde8685ae9812b81b"
)

# CQLITE_CASSANDRA_RELEASE selects the release (default 5.0.8). 5.0.2 is kept for an explicit
# audit of carried-over fixtures (manifest `cassandra_source.carried_over`), and ONLY together with CQLITE_CASSANDRA_AUDIT_CARRIED_OVER=1; no caller in tree
# as of 2026-11-29. Anything else is rejected, so a typo can never select a release the
# manifest does not declare.
CQLITE_CASSANDRA_RELEASE="${CQLITE_CASSANDRA_RELEASE:-$CQLITE_CASSANDRA_DEFAULT_RELEASE}"
CQLITE_CASSANDRA_VERSION=""
for _cqlite_rel in "${_CQLITE_CASSANDRA_RELEASES[@]}"; do
  if [ "${_cqlite_rel%% *}" = "$CQLITE_CASSANDRA_RELEASE" ]; then
    CQLITE_CASSANDRA_VERSION="${_cqlite_rel%% *}"
    CQLITE_CASSANDRA_GIT_SHA="${_cqlite_rel##* }"
  fi
done
unset _cqlite_rel
CQLITE_CASSANDRA_DIGEST=""
for _cqlite_dg in "${_CQLITE_CASSANDRA_DIGESTS[@]}"; do
  [ "${_cqlite_dg%% *}" = "$CQLITE_CASSANDRA_VERSION" ] && CQLITE_CASSANDRA_DIGEST="${_cqlite_dg##* }"
done
unset _cqlite_dg
if [ -n "$CQLITE_CASSANDRA_VERSION" ] && [ -z "$CQLITE_CASSANDRA_DIGEST" ]; then
  echo "cassandra-image.sh: release ${CQLITE_CASSANDRA_VERSION} has no pinned image digest" >&2
  return 1 2>/dev/null || exit 1
fi
if [ -z "$CQLITE_CASSANDRA_VERSION" ]; then
  echo "cassandra-image.sh: CQLITE_CASSANDRA_RELEASE='${CQLITE_CASSANDRA_RELEASE}' is not a declared release (declared: ${_CQLITE_CASSANDRA_RELEASES[*]%% *})" >&2
  return 1 2>/dev/null || exit 1
fi
# A non-default release is an AUDIT of carried-over fixtures, never an ambient choice: an
# inherited CQLITE_CASSANDRA_RELEASE alone must not switch the image (#4691, #4259). It takes
# effect only with CQLITE_CASSANDRA_AUDIT_CARRIED_OVER=1 (reason: the parity manifest's
# `cassandra_source.carried_over`); otherwise fail loudly, never fall back to the default.
if [ "$CQLITE_CASSANDRA_VERSION" != "$CQLITE_CASSANDRA_DEFAULT_RELEASE" ]; then
  if [ "${CQLITE_CASSANDRA_AUDIT_CARRIED_OVER:-}" != "1" ]; then
    echo "cassandra-image.sh: CQLITE_CASSANDRA_RELEASE='${CQLITE_CASSANDRA_RELEASE}' is not the default ${CQLITE_CASSANDRA_DEFAULT_RELEASE}; selecting it also requires CQLITE_CASSANDRA_AUDIT_CARRIED_OVER=1 (an explicit audit of the manifest's cassandra_source.carried_over fixtures). Unset CQLITE_CASSANDRA_RELEASE to use the pin." >&2
    return 1 2>/dev/null || exit 1
  fi
  echo "cassandra-image.sh: NOTICE: non-default Cassandra ${CQLITE_CASSANDRA_VERSION} selected for a carried-over fixture audit (CQLITE_CASSANDRA_AUDIT_CARRIED_OVER=1)" >&2
fi
CQLITE_CASSANDRA_REF="cassandra-${CQLITE_CASSANDRA_VERSION}"
CQLITE_CASSANDRA_IMAGE="cassandra:${CQLITE_CASSANDRA_VERSION}@${CQLITE_CASSANDRA_DIGEST}"

# cqlite_cassandra_require_pinned <value> [<what>]: the ONE gate for an inherited or flag-given
# image (#4259). Empty (unset) is fine; a value equal to the exact pin is fine; anything else is
# an error that NAMES the rejected value, because an environment override must never swap the
# image a leg runs. Call as `cqlite_cassandra_require_pinned "${IMAGE:-}" IMAGE || exit 1`
# and then assign from "$CQLITE_CASSANDRA_IMAGE".
cqlite_cassandra_require_pinned() {
  [ -z "${1:-}" ] || [ "$1" = "$CQLITE_CASSANDRA_IMAGE" ] && return 0
  echo "cassandra-image.sh: ${2:-image} override '$1' is not the pinned image '$CQLITE_CASSANDRA_IMAGE'; overrides are rejected (#4259)" >&2
  return 1
}

# The Python driver the generators insert rows with. PINNED: an unpinned
# `pip3 install cassandra-driver` made two runs of the same generator differ by
# whatever PyPI served that day.
CQLITE_CASSANDRA_DRIVER_VERSION="3.30.1"
_CQLITE_LIB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Hash-locked requirements: every published file's sha256 for each of the 4 pinned
# packages (see the file's header for provenance). The ONLY source of install truth.
CQLITE_CASSANDRA_DRIVER_REQUIREMENTS="${_CQLITE_LIB_DIR}/cassandra-driver-requirements.txt"

# Host-fetchable wheels for the platforms the stock cassandra image ships on (python3.11 on
# x86_64 and on aarch64): used (1) to install into a container with pip but no network and
# (2) to unpack into a container with NO pip. The pure-python wheels are shared; only the
# driver wheel is per architecture, chosen by the container's `uname -m`. Each sha256 below
# must appear in cassandra-driver-requirements.txt (scripts/tests/
# test_cassandra_driver_requirements.sh checks it). Format: "<url> <sha256>".
_CQLITE_DRIVER_WHEELS_COMMON=(
  "https://files.pythonhosted.org/packages/af/90/3bc780df088d439714af8295196a4332a26559ae66fd99865e36f92efa9e/geomet-1.1.0-py3-none-any.whl 4372fe4e286a34acc6f2e9308284850bd8c4aa5bc12065e2abbd4995900db12f"
  "https://files.pythonhosted.org/packages/31/7d/164b7ffc8624fe9efb4221bf9af485d5c1e41b9ae118045d2b6dc5457d8b/click-8.5.1-py3-none-any.whl 8bb5376d2006950386f8c6427613334a2acadc5f559cb80e638d00b4df957e37"
  "https://files.pythonhosted.org/packages/b7/ce/149a00dd41f10bc29e5921b496af8b574d8413afcd5e30dfa0ed46c2cc5e/six-1.17.0-py2.py3-none-any.whl 4721f391ed90541fddacab5acf947aa0d3dc7d27b2e1e8eda2be8970586c3274"
)
_CQLITE_DRIVER_WHEEL_x86_64="https://files.pythonhosted.org/packages/0e/68/dd77df0e56a275f763ee38598c21abc4fd585b8319dc38eaee398433c231/cassandra_driver-3.30.1-cp311-cp311-manylinux2014_x86_64.manylinux_2_17_x86_64.manylinux_2_28_x86_64.whl 6c5ae0218e52944f92ddde07a03cfa941fa4a10097d501a18cfa1b525c92d013"
_CQLITE_DRIVER_WHEEL_aarch64="https://files.pythonhosted.org/packages/01/28/2cef7840b2065d6053ab46347a6f9e149719e4980937df3ec7bca75125ca/cassandra_driver-3.30.1-cp311-cp311-manylinux2014_aarch64.manylinux_2_17_aarch64.manylinux_2_28_aarch64.whl 187bd1457e414bc019a0635603ea0001baada914942198ed23993198e44dec74"
# Every wheel in the table, for the guard test.
_CQLITE_DRIVER_WHEELS=("${_CQLITE_DRIVER_WHEELS_COMMON[@]}" "$_CQLITE_DRIVER_WHEEL_x86_64" "$_CQLITE_DRIVER_WHEEL_aarch64")

# Portable sha256 of a file (HOST side): sha256sum, else shasum -a 256 (macOS), else python3.
_cqlite_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  elif command -v shasum >/dev/null 2>&1; then shasum -a 256 "$1" | cut -d' ' -f1
  else python3 -c 'import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$1"
  fi
}

# _cqlite_cached_wheel <cache-dir> <url> <sha256>
# Makes sure <cache-dir>/<wheel> exists and matches the sha256, safe against concurrent
# generators sharing the cache (roborev job 181):
#   * a cached file is trusted only after its sha256 is re-verified;
#   * otherwise the wheel is fetched into a UNIQUE temp file in the SAME directory (so the
#     final rename is atomic), verified BEFORE it is published, then `mv -f`'d into place;
#   * a failure removes only this call's own temp file (the trap lives in a subshell and
#     names that one path), never a peer's. If a peer published first, either verified copy
#     is the same bytes, so the last rename winning is fine.
# CQLITE_DRIVER_FETCH overrides the downloader (default `curl -fsSL`; called as
# `$CQLITE_DRIVER_FETCH <url> -o <file>`), which the guard test uses to simulate slow peers.
_cqlite_cached_wheel() {
  local cache="$1" url="$2" sha="$3" name
  name="${url##*/}"
  if [ -f "$cache/$name" ] && [ "$(_cqlite_sha256 "$cache/$name")" = "$sha" ]; then
    return 0
  fi
  (
    tmp="$(mktemp "$cache/.${name}.XXXXXX")" || exit 1
    trap 'rm -f "$tmp"' EXIT INT TERM
    # shellcheck disable=SC2086  # the downloader is a command line, split on purpose
    ${CQLITE_DRIVER_FETCH:-curl -fsSL} "$url" -o "$tmp" || { echo "[driver] cannot download $name" >&2; exit 1; }
    if [ "$(_cqlite_sha256 "$tmp")" != "$sha" ]; then
      echo "[driver] sha256 mismatch for $name (expected $sha)" >&2
      exit 1
    fi
    mv -f "$tmp" "$cache/$name" && tmp=""
  )
}

# True when the container already has ALL FOUR hash-locked distributions at their exact
# pinned versions. The (name, version) pairs are read from the requirements file, so there
# is no second copy of the pins. `$1` is the engine command, possibly several words
# (`sudo -n docker`), split once here.
_cqlite_driver_present() {
  local -a eng pins
  read -r -a eng <<<"$1"
  pins=()   # bash 3.2 (macOS) has no array-slurp builtin: read the pins line by line
  while IFS= read -r _cqlite_pin; do
    [ -n "$_cqlite_pin" ] && pins+=("$_cqlite_pin")
  done < <(grep -E '^[A-Za-z0-9._-]+==' "$CQLITE_CASSANDRA_DRIVER_REQUIREMENTS" | sed -E 's/[[:space:]\\].*$//')
  unset _cqlite_pin
  [ "${#pins[@]}" -gt 0 ] || return 1
  "${eng[@]}" exec "$2" python3 -c '
import sys
from importlib import metadata
for pin in sys.argv[1:]:
    name, _, want = pin.partition("==")
    try:
        if metadata.version(name) != want:
            sys.exit(1)
    except metadata.PackageNotFoundError:
        sys.exit(1)
import cassandra
' "${pins[@]}" >/dev/null 2>&1
}

# cqlite_install_cassandra_driver <engine> <container>
# Idempotent. Every route installs only packages whose sha256 is listed in
# cassandra-driver-requirements.txt (all four pinned packages, `--no-deps`), so any
# platform pip supports gets the exact pinned set:
#   1. container has pip3: `pip3 install --no-deps --require-hashes -r <requirements>`
#      from the package index (works on any architecture / python version);
#   2. that failed (container offline) and the container is python3.11 on x86_64/aarch64: the same
#      requirements installed `--no-index --find-links` from wheels the HOST downloaded
#      and sha256-verified;
#   3. container has NO pip (the stock cassandra image) and is python3.11 / x86_64: those
#      same verified wheels are unpacked into dist-packages;
#   4. otherwise: a clear error naming route 1.
cqlite_install_cassandra_driver() {
  local engine="$1" container="$2" spec url sha name cache dir pyver arch have_pip=0 verified=0 wheels=()
  local -a eng
  read -r -a eng <<<"$engine"   # ENGINE may be several words, e.g. "sudo -n docker"
  _cqlite_driver_present "$engine" "$container" && return 0

  pyver="$("${eng[@]}" exec "$container" python3 -c 'import sys; print("%d.%d" % sys.version_info[:2])' 2>/dev/null)"
  arch="$("${eng[@]}" exec "$container" uname -m 2>/dev/null)"
  [ "$arch" = "arm64" ] && arch="aarch64"
  if [ "$pyver" = "3.11" ] && [ "$arch" = "x86_64" ]; then
    verified=1; wheels=("$_CQLITE_DRIVER_WHEEL_x86_64" "${_CQLITE_DRIVER_WHEELS_COMMON[@]}")
  elif [ "$pyver" = "3.11" ] && [ "$arch" = "aarch64" ]; then
    verified=1; wheels=("$_CQLITE_DRIVER_WHEEL_aarch64" "${_CQLITE_DRIVER_WHEELS_COMMON[@]}")
  fi
  "${eng[@]}" exec "$container" bash -c 'command -v pip3 >/dev/null 2>&1' >/dev/null 2>&1 && have_pip=1

  if [ "$have_pip" = 0 ] && [ "$verified" = 0 ]; then
    echo "[driver] container has no pip3 and is python ${pyver:-?} on ${arch:-?}: no verified wheels for this platform." >&2
    echo "[driver] use an image with pip3 (route 1: pip3 install --no-deps --require-hashes -r ${CQLITE_CASSANDRA_DRIVER_REQUIREMENTS##*/}) and rerun." >&2
    return 1
  fi

  if [ "$have_pip" = 1 ]; then
    "${eng[@]}" cp "$CQLITE_CASSANDRA_DRIVER_REQUIREMENTS" "$container:/tmp/cqlite-driver-requirements.txt" || return 1
    "${eng[@]}" exec "$container" pip3 install --quiet --no-deps --require-hashes \
        -r /tmp/cqlite-driver-requirements.txt >/dev/null 2>&1 \
      || "${eng[@]}" exec "$container" pip3 install --quiet --no-deps --require-hashes \
        --break-system-packages -r /tmp/cqlite-driver-requirements.txt >/dev/null 2>&1 || true
    _cqlite_driver_present "$engine" "$container" && return 0
    [ "$verified" = 1 ] || {
      echo "[driver] pip3 --require-hashes install failed in $container and no host-verified wheels exist for ${pyver} on ${arch}" >&2
      return 1
    }
  fi

  cache="${CQLITE_DRIVER_WHEEL_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/cqlite/driver-wheels}"
  dir="$(mktemp -d)" || return 1
  mkdir -p "$cache" "$dir/wheels"
  for spec in "${wheels[@]}"; do
    url="${spec% *}"; sha="${spec##* }"; name="${url##*/}"
    _cqlite_cached_wheel "$cache" "$url" "$sha" || { rm -rf "$dir"; return 1; }
    cp "$cache/$name" "$dir/wheels/$name"
    [ "$(_cqlite_sha256 "$dir/wheels/$name")" = "$sha" ] || { echo "[driver] $name changed under us" >&2; rm -rf "$dir"; return 1; }
  done

  if [ "$have_pip" = 1 ]; then
    "${eng[@]}" exec "$container" mkdir -p /tmp/cqlite-driver-wheels \
      && "${eng[@]}" cp "$dir/wheels/." "$container:/tmp/cqlite-driver-wheels/" \
      && { "${eng[@]}" exec "$container" pip3 install --quiet --no-deps --no-index --require-hashes \
             --find-links /tmp/cqlite-driver-wheels -r /tmp/cqlite-driver-requirements.txt >/dev/null 2>&1 \
           || "${eng[@]}" exec "$container" pip3 install --quiet --no-deps --no-index --require-hashes \
             --break-system-packages --find-links /tmp/cqlite-driver-wheels \
             -r /tmp/cqlite-driver-requirements.txt >/dev/null 2>&1; } || true
  else
    mkdir -p "$dir/unpacked"
    for name in "$dir"/wheels/*.whl; do
      python3 -c 'import sys, zipfile; zipfile.ZipFile(sys.argv[1]).extractall(sys.argv[2])' \
        "$name" "$dir/unpacked" || { rm -rf "$dir"; return 1; }
    done
    "${eng[@]}" cp "$dir/unpacked/." "$container:/usr/lib/python3/dist-packages/" || { rm -rf "$dir"; return 1; }
  fi
  rm -rf "$dir"
  _cqlite_driver_present "$engine" "$container" || {
    echo "[driver] pinned cassandra-driver ${CQLITE_CASSANDRA_DRIVER_VERSION} is not importable in $container" >&2
    return 1
  }
}
