//! What a write becomes at the moment the engine accepts it (#4739).
//!
//! An assignment to a multi-cell column is expanded here, before the WAL, into
//! its overwrite deletion and element cells. That fixes the list cell paths, the
//! deletion's `localDeletionTime` and any expiration at the statement's time, so
//! a flush and a replay write the same bytes. The flush expands nothing: a whole
//! write can only come from a WAL an older version wrote, and
//! `data_writer/legacy_wal.rs` says what becomes of it.

use std::collections::HashSet;

use crate::error::{Error, Result};
use crate::schema::TableSchema;
use crate::storage::sstable::writer::data_writer::{
    expand_legacy_writes, has_legacy_writes, is_complex_column, lower_collection_writes,
    normalize_schema_udts,
};
use crate::storage::write_engine::mutation::{CellOperation, MarkerMode, Mutation};

use super::wal::{record::payload_len, MAX_ENTRY_LENGTH};
use super::{Durability, Memtable, WriteEngine, WriteEngineConfig};

#[derive(Debug)]
pub(super) struct Acceptor {
    /// The table schema with bare UDT names resolved, as the writer sees it.
    schema: TableSchema,
    /// Its multi-cell columns, so that no other write pays for the check.
    multicell: HashSet<String>,
}

impl Acceptor {
    pub(super) fn new(config: &WriteEngineConfig) -> Self {
        let mut schema = config.schema.clone();
        if let Some(registry) = config.udt_registry.as_ref() {
            normalize_schema_udts(&mut schema, registry);
        }
        let multicell = schema
            .columns
            .iter()
            .filter(|c| is_complex_column(&c.data_type))
            .map(|c| c.name.clone())
            .collect();
        Self { schema, multicell }
    }

    /// The mutation to log and apply, or `None` when the statement writes
    /// nothing: an `UPDATE` whose only assignments are empty appends. An
    /// invalid collection value (a null element) is refused here.
    pub(super) fn accept(&self, mutation: Mutation) -> Result<Option<Mutation>> {
        let nothing = mutation.marker_mode == MarkerMode::Explicit(None)
            && mutation.operations.is_empty()
            && mutation.partition_tombstone.is_none()
            && mutation.range_tombstones.is_empty()
            && mutation.row_tombstone.is_none();
        if nothing {
            return Ok(None);
        }
        self.refuse_undefined_udt_deletion(&mutation)?;
        let touches_multicell = mutation.operations.iter().any(|op| match op {
            CellOperation::Write { column, .. }
            | CellOperation::WriteWithTtl { column, .. }
            | CellOperation::Delete { column, .. } => self.multicell.contains(column),
            _ => false,
        });
        if !touches_multicell {
            return Ok(Some(mutation));
        }
        let lowered =
            lower_collection_writes(std::slice::from_ref(&mutation), &self.schema)?.into_owned();
        Ok(lowered.into_iter().next())
    }

    /// A UDT whose definition the engine lacks is a single-cell column to the
    /// writer, so a complex deletion of it would corrupt the row.
    fn refuse_undefined_udt_deletion(&self, mutation: &Mutation) -> Result<()> {
        let undefined = mutation.operations.iter().find_map(|op| match op {
            CellOperation::ComplexDeletion { column, .. } if !self.multicell.contains(column) => {
                Some(column)
            }
            _ => None,
        });
        match undefined {
            None => Ok(()),
            Some(column) => Err(Error::UnsupportedFormat(format!(
                "Column '{column}' is not a multi-cell column the engine can delete, and nothing \
                 was applied. A non-frozen UDT needs its definition \
                 (WriteEngineConfig::udt_registry)"
            ))),
        }
    }

    /// The replayed memtable, with the whole writes of older records upgraded.
    pub(super) fn upgrade_replayed(&self, memtable: Memtable) -> Result<Memtable> {
        if self.multicell.is_empty()
            || !memtable
                .iter()
                .any(|(_, mutations)| has_legacy_writes(mutations, &self.schema))
        {
            return Ok(memtable);
        }
        let mut upgraded = Memtable::new();
        for (key, mutations) in memtable.iter() {
            let mut mutations = mutations.to_vec();
            expand_legacy_writes(&mut mutations, &self.schema);
            for mutation in mutations {
                upgraded.insert_with_key(key.clone(), mutation)?;
            }
        }
        Ok(upgraded)
    }
}

impl WriteEngine {
    /// A statement's mutations, ready to apply, and how many it had. All of a
    /// `BEGIN BATCH` is expanded and measured before any of it is applied, so
    /// a refused one leaves nothing behind (#4739). `flushes` says whether the
    /// caller flushes between mutations once the threshold is reached.
    pub(super) fn prepare_statement(
        &mut self,
        statement: &str,
        flushes: bool,
    ) -> Result<(u64, Vec<Mutation>)> {
        let mutations = self.parse_statement_to_mutations(statement)?;
        let count = mutations.len() as u64;
        let mut prepared = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            prepared.extend(self.prepare(mutation)?);
        }
        // A lone mutation is refused when it is applied, leaving nothing.
        if prepared.len() > 1 {
            self.check_batch_sizes(&prepared, flushes)?;
        }
        Ok((count, prepared))
    }

    /// The size limits applying `batch` would meet, in the order it meets them.
    fn check_batch_sizes(&self, batch: &[Mutation], flushes: bool) -> Result<()> {
        let mut held = self.memtable.size_bytes();
        for mutation in batch {
            self.check_admission(mutation, held)?;
            if self.config.durability == Durability::SyncEachWrite {
                let bytes = payload_len(mutation)?;
                if bytes > u64::from(MAX_ENTRY_LENGTH) {
                    return Err(Error::Storage(format!(
                        "WAL entry exceeds MAX_ENTRY_LENGTH (16 MiB): {bytes} bytes"
                    )));
                }
            }
            held = held.saturating_add(self.memtable.estimate_mutation_size(mutation));
            if flushes && held >= self.config.memtable_flush_threshold {
                held = 0;
            }
        }
        Ok(())
    }
}
