#!/usr/bin/env bash
# Runs INSIDE the one Cassandra 5.0.8 container (or, for local development, against an unpacked
# 5.0.8 tarball): sstabledump and sstableverify over every staged output (issue #4259, D6).
#
#   in-container.sh <cassandra-home> <work-dir>
#
# <work-dir>/plan.tsv: one line per output: id, keyspace, table, table-uuid, ddl.
# <work-dir>/in/<id>/: that output's components. Results go to <work-dir>/out/<id>/.
# This script only records; every verdict is taken by the host checker, which fails on any
# missing file. No network, no node.
set -euo pipefail

home="$1" work="$2"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
export HOME="$tmp"

conf="$home/conf"
cp="$home/lib/*"
opts=()
while IFS= read -r line; do
  case "$line" in -*) read -r -a words <<<"$line"; opts+=("${words[@]}") ;; esac
done < "$conf/jvm17-clients.options"

# The JRE image has no javac; Cassandra ships ecj (it compiles Java UDFs with it). Compile against
# the Cassandra jar alone: with every lib jar on -classpath, ecj sees java.lang twice.
started=$(date +%s%N)
java -cp "$cp" org.eclipse.jdt.internal.compiler.batch.Main -17 -nowarn -d "$tmp/classes" \
  -classpath "$(echo "$home"/lib/apache-cassandra-*.jar)" "$here/SchemaSeed.java"
echo "compile_ms=$(( ($(date +%s%N) - started) / 1000000 ))" > "$work/out/timing.txt"

run_one() {
  local id="$1" keyspace="$2" table="$3" uuid="$4" ddl="$5"
  local out="$work/out/$id" store="$tmp/$id" dir data rc started mid
  dir="$store/data/$keyspace/$table-${uuid//-/}"
  mkdir -p "$out" "$dir" "$store/logs"
  cp "$work/in/$id"/* "$dir/"
  local jvm=(java "${opts[@]}" -Xmx256M -XX:TieredStopAtLevel=1 -Dcassandra.config="file://$conf/cassandra.yaml"
    -Dcassandra.storagedir="$store" -Dcassandra.logdir="$store/logs" -Dlogback.configurationFile=logback-tools.xml)

  started=$(date +%s%N)
  for data in "$dir"/*-Data.db; do
    rc=0
    "${jvm[@]}" -cp "$conf:$cp" org.apache.cassandra.tools.SSTableExport "$data" -t \
      > "$out/$(basename "$data").dump.json" 2> "$out/$(basename "$data").dump.err" || rc=$?
    echo "$rc" > "$out/$(basename "$data").dump.rc"
  done
  mid=$(date +%s%N)
  rc=0
  "${jvm[@]}" -cp "$conf:$tmp/classes:$cp" \
    -Dcassandra.schema.update_handler_factory.class=SchemaSeed \
    -Dcqlite.seed.keyspace="$keyspace" -Dcqlite.seed.ddl="$ddl" -Dcqlite.seed.id="$uuid" \
    org.apache.cassandra.tools.StandaloneVerifier --force --extended --verbose "$keyspace" "$table" \
    > "$out/verify.log" 2>&1 || rc=$?
  echo "$rc" > "$out/verify.rc"
  echo "dump_ms=$(( (mid - started) / 1000000 )) verify_ms=$(( ($(date +%s%N) - mid) / 1000000 ))" > "$out/timing.txt"
}

jobs_max="${CRO_JOBS:-4}"
started=$(date +%s%N)
while IFS=$'\t' read -r id keyspace table uuid ddl; do
  while [ "$(jobs -rp | wc -l)" -ge "$jobs_max" ]; do wait -n || true; done
  run_one "$id" "$keyspace" "$table" "$uuid" "$ddl" &
done < "$work/plan.tsv"
wait
echo "tools_ms=$(( ($(date +%s%N) - started) / 1000000 ))" >> "$work/out/timing.txt"
