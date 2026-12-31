//! Refuse a compaction whose schema lacks a column an input holds (issue #4753).
//!
//! The reader is schema driven: a column the `SerializationHeader` declares and the schema does not
//! is skipped, so compaction would publish an output without its cells. Cassandra 5.0.8 refuses to
//! open such an SSTable (`SerializationHeader.Component.toHeader`, `UnknownColumnException`) unless
//! the column is a recorded dropped column; a dropped column stays declared in
//! [`TableSchema::columns`] (`validate_dropped_columns`), so it passes here. One difference: a
//! static column absent from the schema is accepted, because
//! `effective_compaction_schema_in` re-adds it from the header and nothing is lost (#850).

use super::*;
use std::collections::BTreeSet;

/// Error naming every input column the merge would lose. Inputs without `Statistics.db` keep
/// their existing handling; damaged ones are refused by `InputStats::require_trusted`.
pub(crate) fn require_header_columns(schema: &TableSchema, inputs: &InputStats) -> Result<()> {
    let is_key = |name: &str| {
        schema.partition_keys.iter().any(|k| k.name == name)
            || schema.clustering_keys.iter().any(|k| k.name == name)
    };
    let mut lost = BTreeSet::new();
    for input in inputs.iter() {
        let Ok(stats) = input.statistics() else {
            continue;
        };
        for held in &stats.serialization_header_columns {
            let declared = (!is_key(&held.name))
                .then(|| schema.columns.iter().find(|c| c.name == held.name))
                .flatten();
            let kept = match declared {
                Some(column) => column.is_static == held.is_static,
                None => held.is_static && !is_key(&held.name),
            };
            if !kept {
                let kind = if held.is_static { "static" } else { "regular" };
                lost.insert(format!("'{}' ({kind})", held.name));
            }
        }
    }
    if lost.is_empty() {
        return Ok(());
    }
    Err(Error::schema(format!(
        "compaction refused: the input SSTables hold column(s) that table {}.{} does not declare, \
         and compacting would drop their data: {}. Use the schema of the inputs' own table; keep a \
         dropped column declared and list it in `dropped_columns`.",
        schema.keyspace,
        schema.table,
        lost.into_iter().collect::<Vec<_>>().join(", ")
    )))
}
