#!/usr/bin/env bash
# Writes commitlog.wal and a11e9073-Data.db with a `cqlite` binary built from a11e9073:
#   git worktree add <dir> a11e9073 && cd <dir> && cargo build -p cqlite-cli --bin cqlite
#   make.sh <dir-of-the-build>/debug/cqlite
set -euo pipefail
cqlite=$(realpath "$1")
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

run() {
  "$cqlite" --writable --write-dir "$work/w" --schema "$here/schema.cql" "$@" >/dev/null
}

# One statement per run, unflushed. Every DELETE here is one a11e9073 records correctly.
while read -r statement; do
  run -e "$statement"
done <<'STATEMENTS'
INSERT INTO ro.c (pk, ck, t, s, l, m, v) VALUES (1, 1, 't', {'a'}, [1, 2], {'k': 1}, 'x') USING TIMESTAMP 100
INSERT INTO ro.c (pk, ck, s, l, m, v) VALUES (1, 2, {'b'}, [3], {'j': 2}, 'y') USING TIMESTAMP 100
INSERT INTO ro.c (pk, ck, v) VALUES (1, 5, 'five') USING TIMESTAMP 100
INSERT INTO ro.c (pk, ck, v) VALUES (1, 9, 'nine') USING TIMESTAMP 100
UPDATE ro.c USING TIMESTAMP 110 SET s += {'c'}, l += [4], m += {'n': 3} WHERE pk = 1 AND ck = 1
UPDATE ro.c USING TIMESTAMP 120 SET s = {'d'}, l = [7], m = {'z': 9} WHERE pk = 1 AND ck = 2
DELETE s, m FROM ro.c USING TIMESTAMP 130 WHERE pk = 1 AND ck = 1
DELETE v FROM ro.c USING TIMESTAMP 130 WHERE pk = 1 AND ck = 2
DELETE t FROM ro.c USING TIMESTAMP 140 WHERE pk = 1
DELETE FROM ro.c USING TIMESTAMP 150 WHERE pk = 1 AND ck = 5
DELETE FROM ro.c USING TIMESTAMP 160 WHERE pk = 1 AND ck > 2 AND ck < 4
DELETE FROM ro.c USING TIMESTAMP 160 WHERE pk = 1 AND ck > 8
INSERT INTO ro.c (pk, ck, s) VALUES (2, 1, {'gone'}) USING TIMESTAMP 100
DELETE FROM ro.c USING TIMESTAMP 170 WHERE pk = 2
UPDATE ro.c USING TIMESTAMP 180 SET s += {'back'} WHERE pk = 2 AND ck = 1
STATEMENTS

cp "$work/w/wal/commitlog.wal" "$here/commitlog.wal"
run --flush
data=$(find "$work/w/data" -name '*-Data.db')
cp "$data" "$here/a11e9073-Data.db"
