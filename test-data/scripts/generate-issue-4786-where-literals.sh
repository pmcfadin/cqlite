#!/usr/bin/env bash
# Regenerate test-data/fixtures/issue_4786 from a running Cassandra 5.0.8 container.
#
#   CASSANDRA_CONTAINER=cassandra bash test-data/scripts/generate-issue-4786-where-literals.sh
#
# DOCKER may name a remote docker, e.g.
#   DOCKER="incus exec wintermute:cassandra -- docker"
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
out="$root/test-data/fixtures/issue_4786"
read -r -a docker <<<"${DOCKER:-docker}"
container="${CASSANDRA_CONTAINER:-cassandra}"

run() { "${docker[@]}" exec -i "$container" "$@"; }

run sh -c 'rm -rf /tmp/w4786 && mkdir -p /tmp/w4786'
run sh -c 'cat > /tmp/w4786/gen.py' <"$root/test-data/scripts/issue-4786-where-literals.py"
run python3 /tmp/w4786/gen.py /tmp/w4786/out

mkdir -p "$out"
rm -rf "$out/sstables"
mkdir -p "$out/sstables"
run sh -c 'cd /tmp/w4786/out && tar cf - schema.cql oracle.json' | tar xf - -C "$out"
# Live SSTables only (no snapshots, no backups).
run sh -c 'cd /var/lib/cassandra/data && find lit4786 -maxdepth 2 -type f | tar cf - -T -' |
  tar xf - -C "$out/sstables"
run sh -c 'cqlsh -e "DROP KEYSPACE lit4786"; rm -rf /tmp/w4786'
