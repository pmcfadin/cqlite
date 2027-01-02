#!/usr/bin/env bash
# The one command for the Cassandra-reads-output leg (issue #4259 D6, #4496 AC3/AC4).
#
#   bash scripts/ci/cassandra-reads-output.sh                 # CI: pinned image via docker
#   bash scripts/ci/cassandra-reads-output.sh --runner local --cassandra-home DIR   # development
#
# CQLITE_BIN overrides the cqlite binary (default: build it). CRO_WORK keeps the work directory
# (it must be new or empty); CRO_JOBS bounds parallel tool JVMs inside the container (default 4).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
bin="${CQLITE_BIN:-}"
if [ -z "$bin" ]; then
  cargo build --manifest-path "$ROOT/Cargo.toml" -p cqlite-cli --bin cqlite
  bin="${CARGO_TARGET_DIR:-$ROOT/target}/debug/cqlite"
fi
if [ -n "${CRO_WORK:-}" ]; then
  work="$CRO_WORK"
else
  work="$(mktemp -d)"
  trap 'rm -rf "$work"' EXIT
fi
python3 -I "$ROOT/scripts/ci/cassandra_reads_output.py" run --work "$work" --cqlite "$bin" "$@"
