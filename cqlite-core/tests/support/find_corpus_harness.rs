// Shared body of the #4205 find-corpus oracle (cases, golden readers, fixture resolution).
// `include!`d by `issue_4205_find_corpus` (M) and `large_find_corpus` (L); no `cfg` here, each includer has it.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cqlite_core::platform::Platform;
use cqlite_core::schema::cql_parser::split_cql_statements;
use cqlite_core::schema::{parse_cql_schema, TableSchema};
use cqlite_core::storage::partition_key_codec::encode_partition_key_columns;
use cqlite_core::storage::scan_cancel::ScanCancel;
use cqlite_core::storage::sstable::reader::{ByteLength, GenerationProbe};
use cqlite_core::storage::sstable::SSTableReader;
use cqlite_core::{Config, Value};
use serde_json::Value as Json;

struct Case {
    keyspace: &'static str,
    table: &'static str,
    schema: &'static str,
    /// `nb` BIG or `da` BTI — asserted against the fixture's file names.
    bti: bool,
}

const CASES: &[Case] = &[
    Case {
        keyspace: "test_basic",
        table: "simple_table",
        schema: "basic-types.cql",
        bti: false,
    },
    Case {
        keyspace: "test_basic",
        table: "multi_partition_table",
        schema: "basic-types.cql",
        bti: false,
    },
    Case {
        keyspace: "test_tomb",
        table: "skipped_partition_delete",
        schema: "tombstone-parity.cql",
        bti: false,
    },
    Case {
        keyspace: "test_types",
        table: "ct_multi_sstable_merge",
        schema: "cql-type-parity.cql",
        bti: false,
    },
    Case {
        keyspace: "test_da",
        table: "simple_table",
        schema: "da-test.cql",
        bti: true,
    },
];

fn load_schema(schema_file: &str, table: &str) -> TableSchema {
    let path = datasets_root::schema_path(schema_file)
        .unwrap_or_else(|| panic!("committed schema {schema_file} not found"));
    let cql = std::fs::read_to_string(&path).expect("read schema");
    for stmt in split_cql_statements(&cql) {
        if let Ok(s) = parse_cql_schema(&stmt) {
            if s.table == table {
                return s;
            }
        }
    }
    panic!("table {table} not found in {schema_file}");
}

/// ISO-8601 (`2025-10-06T01:12:05.394120Z`) to microseconds since the Unix epoch.
fn micros(iso: &str) -> i64 {
    let dt = chrono::DateTime::parse_from_rfc3339(iso)
        .unwrap_or_else(|e| panic!("golden timestamp {iso:?}: {e}"));
    dt.timestamp() * 1_000_000 + i64::from(dt.timestamp_subsec_micros())
}

/// Max of every `tstamp` / `marked_deleted` string anywhere in the partition JSON.
fn max_ts(v: &Json, acc: &mut Option<i64>) {
    match v {
        Json::Object(m) => {
            for (k, child) in m {
                if (k == "tstamp" || k == "marked_deleted") && child.is_string() {
                    let t = micros(child.as_str().unwrap_or_default());
                    *acc = Some(acc.map_or(t, |a| a.max(t)));
                } else {
                    max_ts(child, acc);
                }
            }
        }
        Json::Array(a) => a.iter().for_each(|c| max_ts(c, acc)),
        _ => {}
    }
}

fn key_value(cql_type: &str, j: &Json) -> Value {
    let s = j
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| j.to_string());
    match cql_type.to_ascii_lowercase().as_str() {
        "uuid" => Value::Uuid(*uuid::Uuid::parse_str(&s).expect("uuid key").as_bytes()),
        "int" => Value::Integer(s.parse().expect("int key")),
        "text" | "varchar" | "ascii" => Value::text(s),
        other => panic!("test does not map partition key type {other}"),
    }
}

fn encode_key(schema: &TableSchema, parts: &[Json]) -> Vec<u8> {
    assert_eq!(parts.len(), schema.partition_keys.len(), "golden key arity");
    let values: Vec<Value> = schema
        .partition_keys
        .iter()
        .zip(parts)
        .map(|(c, j)| key_value(&c.data_type, j))
        .collect();
    encode_partition_key_columns(&values, schema).expect("encode golden key")
}

struct GoldenPartition {
    key: Vec<u8>,
    start: u64,
    max_ts: i64,
    deleted: bool,
}

/// One generation's golden: partitions in file order with authoritative starts.
fn read_golden(jsonl: &Path, schema: &TableSchema, bti: bool) -> Vec<GoldenPartition> {
    let text = std::fs::read_to_string(jsonl).expect("read golden");
    // Genuine JSONL (one object per line) OR sstabledump's raw pretty-printed JSON array.
    let objs: Vec<Json> = if text.trim_start().starts_with('[') {
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{jsonl:?} as a JSON array: {e}"))
    } else {
        text.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("{jsonl:?} line: {e}")))
            .collect()
    };
    let mut out = Vec::new();
    for v in objs {
        let part = &v["partition"];
        let key_parts = part["key"].as_array().expect("key array");
        let key = encode_key(schema, key_parts);
        let position = part["position"].as_u64().expect("position");
        let deleted = part.get("deletion_info").is_some();
        // Partition header = 2-byte key length + key + DeletionTime. `nb` writes the
        // 12-byte (ldt + mfda) form; `da`/`oa` write the 1-byte LIVE flag (cassandra-5.0.8
        // `DeletionTime.Serializer`) — asserted live here because the deleted `da` form is
        // not exercised by any committed `da` golden.
        assert!(
            !(bti && deleted),
            "a deleted `da` partition has no verified header size"
        );
        let header = 2 + key.len() as u64 + if bti { 1 } else { 12 };
        let mut m = None;
        max_ts(&v, &mut m);
        out.push(GoldenPartition {
            key,
            start: position
                .checked_sub(header)
                .expect("position covers the partition header"),
            max_ts: m.expect("every golden partition carries a timestamp"),
            deleted,
        });
    }
    assert!(!out.is_empty(), "golden {jsonl:?} is empty");
    out
}

async fn open(path: &Path) -> SSTableReader {
    let config = Config::default();
    let platform = Arc::new(Platform::new(&config).await.expect("platform"));
    SSTableReader::open(path, &config, platform)
        .await
        .expect("open generation")
}

fn data_dbs(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .expect("read table dir")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.to_string_lossy().ends_with("-Data.db"))
        .collect();
    v.sort();
    v
}

/// Resolve the case's fixture table by evidence across every candidate root
/// (`sstables_root_for_table` underneath). A missing fixture PANICS: a dataset-dependent case
/// must never pass vacuously by skipping (#3220, fail-closed per case).
fn resolve(case: &Case) -> PathBuf {
    datasets_root::resolve_table_generation_dir(case.keyspace, case.table).unwrap_or_else(|e| {
        panic!(
            "{}.{}: fixture missing (no case may skip silently): {e}",
            case.keyspace, case.table
        )
    })
}
