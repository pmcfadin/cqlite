# issue_4778 fixtures: clustering values written by Cassandra 5.0.8

Written with `CQLSSTableWriter` (Cassandra 5.0.8, BIG `nb`, `compression = {'enabled': false}` so
`Data.db` bytes compare directly), generated 2026-12-31. Keyspace `ro`, table `t`, one partition.

The `all_*` and `insert_*` tables have 22 clustering columns, one per type allowed there. The first
row holds a base value in every column; each further row changes one column, so every type decides
the order of some rows.

| dir | content |
|-----|---------|
| `all_asc`, `all_desc` | every column `ASC` / `DESC`, including empty values (`blobAsInt(0x)`, `''`) |
| `insert_asc`, `insert_desc` | the same without fixed-width empties, which a mutation cannot express |
| `range_asc`, `range_desc` | one range tombstone whose two bounds carry all 22 columns |
| `pk_tinyint`, `pk_smallint` | `tinyint` / `smallint` partition key |

`all_*` have no `sstabledump.json`: `sstabledump` 5.0.8 throws a `NullPointerException` on the empty
`boolean`. Consumer: `cqlite-core/tests/write_read_roundtrip/clustering_framing.rs`. `*.db` files are
force-added.
