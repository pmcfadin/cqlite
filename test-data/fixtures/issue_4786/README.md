# issue_4786 -- WHERE literals of every CQL type, answered by Cassandra 5.0.8

Backs `cqlite-core/tests/where_literal_types.rs` (issue #4786).

## Provenance

- Generator: `test-data/scripts/generate-issue-4786-where-literals.sh` (runs
  `issue-4786-where-literals.py` inside a `cassandra:5.0.8` container), run on the
  native `cassandra` VM.
- `sstables/lit4786/` -- the SSTables Cassandra flushed, two per table (the second
  overwrites `v` of row `n = 0`), except `t_static`, which has one because of
  issue #3168. Compression is disabled.
- `schema.cql` -- the DDL.
- `oracle.json` -- per table, each WHERE clause with the rows Cassandra returned
  (by `n`) or the error it raised.
