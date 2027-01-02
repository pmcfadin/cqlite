//! Refuse a compaction whose schema lacks a column an input holds (issue #4753).
//!
//! The reader is schema driven: a column the `SerializationHeader` declares and the schema does not
//! is skipped, so compaction would publish an output without its cells. Cassandra 5.0.8 refuses to
//! open such an SSTable (`SerializationHeader.Component.toHeader`, `UnknownColumnException`) unless
//! the column is a recorded dropped column; a dropped column stays declared in
//! [`TableSchema::columns`] (`validate_dropped_columns`), so it passes here. One difference: a
//! static column absent from the schema is accepted by the callers that decode with
//! `effective_compaction_schema_in`, which re-adds it from the header (#850): compaction and
//! salvage. `rebuild` writes the header from the schema as given, so it asks for every column.

use super::*;
use std::collections::BTreeSet;

/// Error naming every input column the write would lose, or the first input whose `Statistics.db`
/// is missing or unreadable: its columns cannot be checked, so nothing may be written from it.
pub(crate) fn require_header_columns(
    schema: &TableSchema,
    inputs: &InputStats,
    statics_re_added: bool,
) -> Result<()> {
    let is_key = |name: &str| {
        schema.partition_keys.iter().any(|k| k.name == name)
            || schema.clustering_keys.iter().any(|k| k.name == name)
    };
    let mut lost = BTreeSet::new();
    for input in inputs.iter() {
        let stats = input.statistics().map_err(|e| {
            Error::InvalidInput(format!(
                "refused: cannot check an input's columns against table {}.{}, its Statistics.db \
                 is missing or unusable ({e}); restore it or regenerate it with `cqlite rebuild \
                 --components statistics`",
                schema.keyspace, schema.table
            ))
        })?;
        for held in &stats.serialization_header_columns {
            let declared = (!is_key(&held.name))
                .then(|| schema.columns.iter().find(|c| c.name == held.name))
                .flatten();
            let kept = match declared {
                Some(column) => column.is_static == held.is_static,
                None => statics_re_added && held.is_static && !is_key(&held.name),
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
        "refused: the input SSTables hold column(s) that table {}.{} does not declare, and \
         writing with this schema would drop them: {}. Use the schema of the inputs' own table; keep a \
         dropped column declared and list it in `dropped_columns`.",
        schema.keyspace,
        schema.table,
        lost.into_iter().collect::<Vec<_>>().join(", ")
    )))
}

/// A `SerializationHeader` marshal type string as a [`crate::schema::CqlType`], a `UserType(..)`
/// with its name and fields. For the CLI's compaction schema check (#4753).
#[doc(hidden)]
pub fn parse_header_marshal_type(marshal: &str) -> crate::Result<crate::schema::CqlType> {
    crate::storage::sstable::reader::parsing::row_decoder::V5CompressedLegacyParser::parse_cassandra_type(marshal)
}
/// Give each partition-key column holding a UDT the exact `UserType(..)` marshal of the inputs'
/// header, as the regular UDT columns get (#929): the output header is rendered from the schema,
/// and a UDT name alone does not render to the type the key bytes are (#4753).
pub(crate) fn apply_udt_key_marshals(schema: &mut TableSchema, inputs: &InputStats) {
    let Some(stats) = inputs.iter().find_map(|input| input.statistics().ok()) else {
        return;
    };
    let held = match stats.serialization_header_partition_keys.as_slice() {
        [only] => match only
            .column_type
            .strip_prefix("composite<")
            .and_then(|s| s.strip_suffix('>'))
        {
            Some(inner) => split_components(inner),
            None => vec![only.column_type.as_str()],
        },
        many => many.iter().map(|c| c.column_type.as_str()).collect(),
    };
    if held.len() != schema.partition_keys.len() {
        return;
    }
    for key in &mut schema.partition_keys {
        let Some(marshal) = held.get(key.position).filter(|m| m.contains(".UserType(")) else {
            continue;
        };
        key.data_type = (*marshal).to_string();
        if let Some(column) = schema.columns.iter_mut().find(|c| c.name == key.name) {
            column.data_type = (*marshal).to_string();
        }
    }
}

/// `a, b<c, d>` at its top-level commas; marshal parentheses nest too.
fn split_components(list: &str) -> Vec<&str> {
    let (mut depth, mut start, mut parts) = (0i32, 0, Vec::new());
    for (i, c) in list.char_indices() {
        match c {
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(list[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(list[start..].trim());
    parts
}

/// The check for a `Statistics.db` rebuild of `data_db`. With no usable header, the usual reason
/// to rebuild one, there is nothing to compare against, so this only warns.
#[cfg(not(feature = "tombstones"))]
pub(crate) fn require_header_columns_to_rebuild(
    schema: &TableSchema,
    data_db: &std::path::Path,
    base_name: &str,
) -> Result<()> {
    let inputs = InputStats::resolve(&[data_db.to_path_buf()]);
    if inputs.iter().all(|input| input.statistics().is_ok()) {
        return require_header_columns(schema, &inputs, false);
    }
    tracing::warn!(
        "rebuilding Statistics.db of {base_name} without a usable one to compare: the header is \
         written from the schema alone, so a column the data holds and the schema does not declare \
         cannot be detected. Check the schema declares every column of the table."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::error::Error;
    use crate::schema::{Column, KeyColumn, TableSchema};
    use crate::storage::write_engine::{
        CellOperation, Mutation, PartitionKey, PartitionTombstone, TableId, WriteEngine,
        WriteEngineConfig,
    };
    use crate::types::Value;
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    /// `ks.t (id int PRIMARY KEY, <columns> text)`.
    fn schema(columns: &[&str]) -> TableSchema {
        let mut s = TableSchema::new_for_testing("ks", "t");
        s.partition_keys = vec![KeyColumn {
            name: "id".to_string(),
            data_type: "int".to_string(),
            position: 0,
        }];
        s.clustering_keys = Vec::new();
        let column = |name: &str, data_type: &str| Column {
            name: name.to_string(),
            data_type: data_type.to_string(),
            nullable: true,
            default: None,
            is_static: false,
        };
        s.columns = std::iter::once(column("id", "int"))
            .chain(columns.iter().map(|name| column(name, "text")))
            .collect();
        s
    }

    fn config(root: &Path, columns: &[&str]) -> WriteEngineConfig {
        WriteEngineConfig::new(root.join("data"), root.join("wal"), schema(columns))
    }

    /// Four flushed generations of `ks.t (id, a, b)`: enough for one maintenance bucket.
    async fn flushed(root: &Path) -> Vec<PathBuf> {
        let mut engine = WriteEngine::new(config(root, &["a", "b"])).expect("engine");
        for id in 0..4 {
            let cells = ["a", "b"]
                .map(|column| CellOperation::Write {
                    column: column.to_string(),
                    value: Value::text(format!("{column}{id}")),
                })
                .to_vec();
            let key = PartitionKey::single("id", Value::Integer(id));
            let ts = i64::from(id) + 1;
            engine
                .write(Mutation::new(
                    TableId::new("ks", "t"),
                    key,
                    None,
                    cells,
                    ts,
                    None,
                ))
                .expect("write");
            engine.flush().await.expect("flush").expect("info");
        }
        engine.close().await.expect("close");
        data_files(root)
    }

    fn data_files(root: &Path) -> Vec<PathBuf> {
        let dir = root.join("data").join("ks").join("t");
        let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
            .expect("table dir")
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.to_string_lossy().ends_with("-Data.db"))
            .collect();
        files.sort();
        files
    }

    async fn compact(inputs: Vec<PathBuf>, out: &Path, columns: &[&str]) -> Result<(), Error> {
        super::super::compact_sstables(inputs, out, &schema(columns), 9, None, None, false)
            .await
            .map(|_| ())
    }

    #[tokio::test]
    async fn compact_sstables_refuses_to_drop_a_column_and_accepts_an_added_one() {
        let tmp = tempfile::tempdir().expect("tmp");
        let inputs = flushed(tmp.path()).await;
        let out = tmp.path().join("out");

        let err = compact(inputs.clone(), &out, &["a"])
            .await
            .expect_err("'b' would be dropped");
        assert!(matches!(err, Error::Schema(_)), "{err}");
        assert!(err.to_string().contains("'b' (regular)"), "{err}");
        assert!(!out.exists(), "nothing may be written");

        compact(inputs, &out, &["a", "b", "added"])
            .await
            .expect("a column added after the inputs were written is evolution");
    }

    #[tokio::test]
    async fn an_input_without_statistics_is_not_written_from() {
        let tmp = tempfile::tempdir().expect("tmp");
        let inputs = flushed(tmp.path()).await;
        let stats = inputs[0]
            .to_string_lossy()
            .replace("-Data.db", "-Statistics.db");
        std::fs::remove_file(&stats).expect("remove Statistics.db");
        let out = tmp.path().join("out");

        let err = compact(inputs.clone(), &out, &["a", "b"])
            .await
            .expect_err("no header to check");
        assert!(
            err.to_string().contains("Statistics.db is missing"),
            "{err}"
        );
        assert!(!out.exists(), "nothing may be written");

        let mut engine = WriteEngine::new(config(tmp.path(), &["a", "b"])).expect("engine");
        let err = engine
            .maintenance_step(Duration::from_secs(30))
            .expect_err("no header to check");
        assert!(
            err.to_string().contains("Statistics.db is missing"),
            "{err}"
        );
        assert_eq!(data_files(tmp.path()), inputs, "inputs stay, no output");
    }

    #[tokio::test]
    async fn maintenance_refuses_to_drop_a_column() {
        let tmp = tempfile::tempdir().expect("tmp");
        let inputs = flushed(tmp.path()).await;
        let mut engine = WriteEngine::new(config(tmp.path(), &["a"])).expect("engine");

        let err = engine
            .maintenance_step(Duration::from_secs(30))
            .expect_err("'b' would be dropped");
        assert!(err.to_string().contains("'b' (regular)"), "{err}");
        assert_eq!(data_files(tmp.path()), inputs, "inputs stay, no output");
    }

    /// A fully expired input is dropped whole, never decoded, so its columns cannot be lost.
    #[tokio::test]
    async fn maintenance_ignores_the_columns_of_a_fully_expired_input() {
        let tmp = tempfile::tempdir().expect("tmp");
        let mut old = WriteEngine::new(config(tmp.path(), &["a", "gone"])).expect("engine");
        let key = PartitionKey::single("id", Value::Integer(9));
        let mut deletion = Mutation::new(TableId::new("ks", "t"), key, None, vec![], 1, None);
        deletion.partition_tombstone = Some(PartitionTombstone {
            deletion_time: 1,
            local_deletion_time: 1,
        });
        old.write(deletion).expect("write");
        old.flush().await.expect("flush").expect("info");
        old.close().await.expect("close");
        let mut engine = WriteEngine::new(config(tmp.path(), &["a"])).expect("engine");
        for id in 0..3 {
            let cells = vec![CellOperation::Write {
                column: "a".to_string(),
                value: Value::text(format!("a{id}")),
            }];
            let key = PartitionKey::single("id", Value::Integer(id));
            let ts = i64::from(id) + 10;
            engine
                .write(Mutation::new(
                    TableId::new("ks", "t"),
                    key,
                    None,
                    cells,
                    ts,
                    None,
                ))
                .expect("write");
            engine.flush().await.expect("flush").expect("info");
        }
        let inputs = data_files(tmp.path());
        assert_eq!(inputs.len(), 4);

        engine
            .maintenance_step(Duration::from_secs(30))
            .expect("the expired input is never read");
        assert_ne!(data_files(tmp.path()), inputs, "maintenance ran");
    }
}
