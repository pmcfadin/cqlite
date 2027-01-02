# Write Support (M5)

CQLite v0.9.0 ships write support across the Rust core, Python bindings, Node.js
bindings, and CLI. Written data lands in portable Cassandra 5.0 BIG-format SSTables
that Cassandra can read directly via `nodetool refresh`.

For a concise list of current limitations see
[docs/write-support-limitations.md](write-support-limitations.md).

---

## Architecture

```
User call (CQL text or Mutation struct)
        |
        v
   WriteEngine
  /     |      \
WAL  Memtable  (auto-flush trigger)
               |
               v
         SSTableWriter  ──>  nb-{gen}-big-*.{ext}  (BIG format)
               |
               v
       STCS Compaction (maintenance_step)
```

1. Every write is appended to the WAL for durability.
2. The WAL entry is inserted into the memtable.
3. When the memtable exceeds the flush threshold (default 64 MB) or when you call
   `flush()` / `flush_run()` / `--flush`, the memtable is serialised to a new
   SSTable generation.
4. `maintenance_step()` runs Size-Tiered Compaction (STCS) within a time budget,
   merging small SSTables into larger ones and dropping overwritten cells.

### Downgrading

**Flush before going back to an older version.** CQLite 0.19.1 and earlier open a write-ahead log written by this version without an error, and silently lose its whole-collection assignments and static collection writes. Flush first, so the log is empty.

Records holding a delete or a range also carry a newer trailer (#4754). A development build between #4740 and #4754 cannot read such a record: it reports it as corrupt, skips it and copies the log to `commitlog.wal.corrupt.<n>`, so a later flush leaves that delete out. The same flush before downgrading avoids this:

```bash
cqlite --writable --write-dir <write-dir> --schema <schema.cql> --flush
```

**Replaying an older log.** Versions up to 0.19.1 log `+=` and `=` alike, so this version deletes nothing flushed for a logged write, and flushes what the writing version would have: after `s += {'b'}` or `s = {'b'}` followed by `s = null`, a flushed `{'a'}` stays `{'a'}`. Cassandra differs: its `= null` deletes the whole column, and its `+= null` keeps `'b'`.

**Static collections from 0.19.1.** Files with static non-frozen collections that 0.19.1 flushed are unreadable for `sstabledump` and cannot be compacted. Files written by this version are fine.

---

## Rust API

```rust
use cqlite_core::storage::write_engine::{
    CellOperation, Mutation, PartitionKey, TableId, WriteEngine, WriteEngineConfig,
};
use cqlite_core::types::Value;

// 1. Build configuration
let config = WriteEngineConfig::new(
    PathBuf::from("data"),          // SSTable output directory
    PathBuf::from("data/wal"),      // WAL directory
    schema,                         // TableSchema loaded from .cql file
);

// 2. Open engine (replays WAL on startup)
let mut engine = WriteEngine::new(config)?;

// 3a. Write via the mutation API (no parser dependency)
let mutation = Mutation::new(
    TableId::new("my_keyspace", "my_table"),
    PartitionKey::single("id", Value::Integer(1)),
    None,   // clustering key
    vec![CellOperation::Write {
        column: "name".into(),
        value: Value::Text("Alice".into()),
    }],
    chrono::Utc::now().timestamp_micros(),
    None,   // TTL
);
engine.write(mutation)?;

// 3b. Write via CQL (convenience; requires CQL parser feature)
engine.execute("INSERT INTO my_keyspace.my_table (id, name) VALUES (2, 'Bob')")?;

// 4. Flush to SSTable
let info = engine.flush().await?;
println!("Flushed to {:?}", info.map(|i| i.data_path));

// 5. Background compaction
let budget = std::time::Duration::from_millis(100);
let report = engine.maintenance_step(budget)?;
if report.pending_compaction {
    println!("More compaction work available");
}
```

---

## Python Quickstart

```python
import cqlite

# Open in writable mode
with cqlite.open(
    'test-data/datasets/sstables',
    schema='test-data/schemas/write-test.cql',
    writable=True,
    write_dir='/tmp/my-writes',
) as db:
    # Write via CQL
    db.execute(
        "INSERT INTO test_basic.simple_table (id, name, age) "
        "VALUES (11111111-1111-1111-1111-111111111111, 'Alice', 30)"
    )

    # Flush memtable to SSTable
    path = db.flush_run()
    print(f'Flushed to: {path}')

    # Optional: run background compaction
    report = db.maintenance_step(budget_ms=100)
    print(f'Merged {report.rows_merged} rows in {report.time_spent_ms:.1f} ms')

    # Write statistics
    stats = db.write_stats
    print(f'Total flushed: {stats.total_written_bytes} bytes')
```

See the full Python API in [bindings/python/README.md](../bindings/python/README.md).

---

## Node.js Quickstart

```javascript
const { Database } = require('@cqlite/node');

const db = await Database.open('test-data/datasets/sstables', {
  schema: 'test-data/schemas/write-test.cql',
  writable: true,
  writeDir: '/tmp/my-writes',
});

// Write via CQL
await db.execute(
  "INSERT INTO test_basic.simple_table (id, name, age) " +
  "VALUES (22222222-2222-2222-2222-222222222222, 'Bob', 25)"
);

// Flush to SSTable
const path = await db.flushRun();
console.log('Flushed to:', path);

// Optional: background compaction
const report = await db.maintenanceStep({ budgetMs: 100 });
console.log(`Merged ${report.rowsMerged} rows in ${report.timeSpentMs}ms`);

// Write statistics
const stats = db.writeStats;
console.log('Total bytes flushed:', stats.totalWrittenBytes);

await db.close();
```

See the full Node.js API in [bindings/node/README.md](../bindings/node/README.md).

---

## CLI Quickstart

```bash
# Build the CLI (write support is on by default as of 0.18, #4379)
cargo build --package cqlite-cli

# Write via CQL INSERT
cargo run --package cqlite-cli -- \
  --writable --write-dir /tmp/my-writes \
  --schema test-data/schemas/write-test.cql \
  --execute "INSERT INTO test_basic.simple_table (id, name, age) \
             VALUES (33333333-3333-3333-3333-333333333333, 'Carol', 28)"

# Flush memtable to SSTable
cargo run --package cqlite-cli -- \
  --writable --write-dir /tmp/my-writes \
  --schema test-data/schemas/write-test.cql \
  --flush

# Run compaction (100 ms budget)
cargo run --package cqlite-cli -- \
  maintenance --budget-ms 100 \
  --writable --write-dir /tmp/my-writes \
  --schema test-data/schemas/write-test.cql

# Print write statistics
cargo run --package cqlite-cli -- \
  write-stats \
  --writable --write-dir /tmp/my-writes \
  --schema test-data/schemas/write-test.cql
```

### JSON mutation format (CLI --mutation flag)

You can bypass the CQL parser and write mutations directly in JSON. This is the
lowest-overhead path and has no parser dependency:

```bash
cargo run --package cqlite-cli -- \
  --writable --write-dir /tmp/my-writes \
  --schema test-data/schemas/write-test.cql \
  --mutation '{
    "table":{"keyspace":"test_basic","table":"simple_table"},
    "partition_key":{"columns":[["id",{"Uuid":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16]}]]},
    "clustering_key":null,
    "operations":[{"Write":{"column":"name","value":{"Text":"Alice"}}}],
    "timestamp_micros":1704067200000000,
    "ttl_seconds":null,
    "partition_tombstone":null,
    "range_tombstones":[]
  }'
```

**Primary-key liveness.** CQL `INSERT` writes the row's primary-key liveness marker and `UPDATE`
does not, as in Cassandra, so a row created only by `UPDATE` disappears when its cells are deleted
or expire. The JSON format has no way to say which one a mutation is, so it keeps the historical
rule: a mutation that writes a cell, or has no operations, gives the row a marker (`INSERT`-like).

**Assigning `null`.** In CQL, `column = null` deletes the column. `INSERT JSON` also deletes every
non-key column it does not name, unless the statement says `DEFAULT UNSET`. On a non-frozen
collection or UDT this deletes the whole column. A non-frozen UDT needs its definition
(`WriteEngineConfig::udt_registry`); without it the statement is refused.

**Rejected statements.** As in Cassandra, only static columns can be written without the full
clustering key, key columns cannot be `null`, `INSERT JSON` must give every key column (static
columns alone are written with a column list), and nothing may follow a statement except `;` and
comments. A `BATCH` has one timestamp, shared by every statement without its own.

For bulk imports, put one JSON object per line in a `.jsonl` file and pass it with
`--mutations-file path/to/mutations.jsonl`.

---

## Recovering from a WAL record that cannot be replayed

Opening a write directory replays its WAL. A record that no current write could produce (an
incomplete clustering such as `WHERE pk = 1 AND b = 1`, a partial-key `INSERT`, a null clustering
value, or a one-sided range on a `DESC` column written before #4754) fails the open with an error
like this, and leaves that record in the log:

```text
Cannot replay the WAL: record 7 at byte 930 (118 bytes), table ro.two, partition pk=1: ...
```

To recover every other write, stop all writers and remove that one frame. With `OFFSET` and
`LENGTH` taken from the message:

<!-- wal-recovery: tested by write_read_roundtrip/prefix_delete_wal.rs -->
```bash
cd <write-dir>/wal
cp -n commitlog.wal commitlog.wal.orig    # the untouched original; never overwritten
cp commitlog.wal commitlog.wal.work
{ head -c OFFSET commitlog.wal.work; tail -c +$((OFFSET + LENGTH + 1)) commitlog.wal.work; } > commitlog.wal
```

Open again. If another record is refused, run the same commands with the offset and length from
the new message; `commitlog.wal.orig` still holds the log as it was. Each removed statement is
lost, so re-issue what it meant (for a delete, with its original `USING TIMESTAMP` if you know
it).

Refusing a range on a `DESC` column is not always about a broken statement. A `--mutation` range
written in clustering order by an older build, with one bound or with two, has the same shape as a
CQL slice whose bounds were stored in value order, including a contradictory one such as
`a > 3 AND a < 1`. The log does not say which it was, so neither is guessed.

A record that names a clustering key and ranges but no operation is refused too ("a range delete
combined with an equality it cannot keep"), when its ranges do not extend that key in the way an
old prefix `DELETE` did. It could mean either, so neither is applied. Remove the frame as above,
open, and then issue the deletes you meant: the range as
`DELETE ... WHERE <partition key> AND <clustering prefix> AND <range>`, and, if the row named by
the key was also meant to go, a second `DELETE` of that row.

## Cassandra Export Workflow

After flush, CQLite produces files named `nb-{gen}-big-*.{ext}` directly inside
`write_dir/data/{keyspace}/{table}/`. These are standard Cassandra BIG-format
SSTable components. Copy them into the Cassandra data directory and refresh:

```bash
# 1. Flush to portable SSTables
cargo run --package cqlite-cli -- \
  --writable --write-dir /tmp/my-writes \
  --schema schema.cql --flush

# 2. Copy into Cassandra table directory
# (Replace the UUID with the actual table directory name from Cassandra)
cp /tmp/my-writes/data/my_ks/my_tbl/nb-*-big-* \
   /var/lib/cassandra/data/my_ks/my_tbl-<uuid>/

# 3. Tell Cassandra to discover the new SSTables
nodetool refresh my_ks my_tbl

# 4. Verify
cqlsh -e "SELECT COUNT(*) FROM my_ks.my_tbl"
```

The `export-sstable` subcommand packages the current write directory SSTables into
a separate export path:

```bash
cargo run --package cqlite-cli -- \
  export-sstable /tmp/export --keyspace my_ks --table my_tbl \
  --writable --write-dir /tmp/my-writes \
  --schema schema.cql
```

---

## Type Support

All CQL types roundtrip through write→flush→read:

| Category | Types |
|----------|-------|
| Primitive | `boolean`, `tinyint`, `smallint`, `int`, `bigint`, `float`, `double` |
| Text | `text`, `varchar`, `ascii` |
| Binary | `blob` |
| Temporal | `timestamp`, `date`, `time`, `duration` |
| Identity | `uuid`, `timeuuid` |
| Network | `inet` |
| Numeric | `varint`, `decimal` |
| Collections | `list<T>`, `set<T>`, `map<K,V>` |
| Structured | `tuple<...>`, `frozen<T>`, UDT |

Counter columns are **not writable** — the write engine returns
`Error::InvalidOperation` when a counter cell is submitted. See
[docs/write-support-limitations.md](write-support-limitations.md) for details.
