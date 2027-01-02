//! Every row and range bound the writer serializes passes here (#4754), whichever caller built it.

use super::DataWriter;
use crate::schema::TableSchema;
use crate::storage::write_engine::mutation::clustering_shape::{incomplete_row, null_bound};
use crate::storage::write_engine::mutation::ClusteringKey;
use crate::types::Value;
use crate::Result;

impl DataWriter {
    /// A row's clustering: every clustering column, or none for a table without any. The static
    /// row has no clustering and is written elsewhere.
    pub(super) fn write_row_clustering(
        &mut self,
        clustering_key: Option<&ClusteringKey>,
        schema: &TableSchema,
    ) -> Result<()> {
        let found = clustering_key.map_or(0, |key| key.columns.len());
        if found != schema.clustering_keys.len() {
            return Err(incomplete_row(schema, found));
        }
        match clustering_key {
            Some(key) => self.write_clustering_prefix(key, schema),
            None => Ok(()),
        }
    }

    /// A range bound's or boundary's clustering: a non-empty prefix.
    pub(super) fn write_bound_clustering(
        &mut self,
        key: &ClusteringKey,
        schema: &TableSchema,
    ) -> Result<()> {
        if key.columns.is_empty() || key.columns.len() > schema.clustering_keys.len() {
            return Err(incomplete_row(schema, key.columns.len()));
        }
        if key.columns.iter().any(|(_, v)| matches!(v, Value::Null)) {
            return Err(null_bound(schema));
        }
        self.write_clustering_prefix(key, schema)
    }
}
