# issue_4764 fixture: vector columns written by Cassandra 5.0.8

One row each, written with `CQLSSTableWriter` (Cassandra 5.0.8, BIG `nb`, `compression = {'enabled': false}`
so `Data.db` bytes compare directly), generated 2026-12-31. Keyspace `ro`, `CREATE TYPE uv (a int,
v vector<float, 2>, t text)`. Each directory holds `schema.cql`, `sstabledump.json` and the components.

| dir | content |
|-----|---------|
| `single_cell` | static, top-level, and frozen in list, set (negative floats), map, tuple and UDT |
| `multi_cell` | `list`, `map`, `set` and non-frozen UDT holding vectors |
| `other_elements` | int, bigint, double, text, varint, uuid, nested vector and frozen-list elements |

Consumer: `cqlite-core/tests/medium_vector/vector_rewrite.rs`. `*.db` files are force-added.
