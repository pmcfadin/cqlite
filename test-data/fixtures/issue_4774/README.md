# Compaction cell fidelity (issues #4774, #4775, #4776)

Cassandra 5.0.8 inputs and Cassandra 5.0.8's own compaction of them.

| Table    | Holds |
|----------|-------|
| `ttl`    | collection and UDT elements sharing the row's TTL, expired and not, rows with and without liveness |
| `static` | static non-frozen `map`, `set`, `list` and UDT, with TTL, element deletes and overwrites |
| `epoch`  | timestamps below, at and above the Cassandra epoch, negative ones, partition, row, cell, element and range deletes |

Each table has two origins: `node` (two flushes of a real node) and `writer`
(`CQLSSTableWriter`, one SSTable per statement, whose serialization header carries the epoch
baselines instead of the real minima).

- `<table>/<origin>/input/` - the SSTables to compact
- `<table>/<origin>/cassandra/` - `nodetool compact` of the same inputs
- `<table>/<origin>/expected.dump` - `sstabledump -d` of that output, positions removed
- `now_secs` - the time of Cassandra's compaction; the `ttl` rows with TTL 2 had expired

Regenerate with `stmts.py` (statements), `gen_fixtures.py <dir>` (writes the DDL, per-flush
statement files and writer scripts), `nodetool flush` per round, `Gen.java <outdir> <script>`
for the writer inputs, then `nodetool compact`.
