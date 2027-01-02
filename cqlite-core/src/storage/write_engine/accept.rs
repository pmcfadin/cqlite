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

// Nothing makes the upgrade fail today, so its test injects the failure.
#[cfg(test)]
thread_local! {
    static FAIL_UPGRADE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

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
        #[cfg(test)]
        if FAIL_UPGRADE.with(std::cell::Cell::get) {
            return Err(Error::Storage("injected upgrade failure".to_string()));
        }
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

#[cfg(test)]
mod tests {
    use std::io::{Read, Seek, SeekFrom, Write};

    use super::*;
    use crate::schema::{Column, KeyColumn};
    use crate::storage::write_engine::mutation::{PartitionKey, TableId};
    use crate::storage::write_engine::wal::WriteAheadLog;
    use crate::types::Value;

    /// A corrupt tail is preserved aside, and the live log reset, before a
    /// failure to upgrade the replayed writes is returned.
    #[test]
    fn a_failed_upgrade_still_preserves_a_corrupt_wal_tail() {
        let column = |name: &str, data_type: &str| Column {
            name: name.to_string(),
            data_type: data_type.to_string(),
            nullable: name != "id",
            default: None,
            is_static: false,
        };
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            partition_keys: vec![KeyColumn {
                name: "id".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![],
            columns: vec![column("id", "int"), column("s", "set<int>")],
            comments: Default::default(),
            dropped_columns: Default::default(),
        };
        let dir = tempfile::TempDir::new().expect("tempdir");
        let config =
            WriteEngineConfig::new(dir.path().join("data"), dir.path().join("wal"), schema);
        let mutation = |id: i32| {
            let write = CellOperation::Write {
                column: "s".to_string(),
                value: Value::Set(vec![Value::Integer(id)]),
            };
            let key = PartitionKey::single("id", Value::Integer(id));
            Mutation::new(TableId::new("ks", "t"), key, None, vec![write], 1, None)
        };
        std::fs::create_dir_all(&config.wal_dir).expect("wal dir");
        let mut wal = WriteAheadLog::create(&config.wal_dir).expect("wal");
        wal.append(&mutation(1)).expect("append");
        let valid = wal.size();
        wal.append(&mutation(2)).expect("append");
        wal.sync().expect("sync");
        drop(wal);

        // Flip a bit in the second entry's payload, past its 8-byte header.
        let path = config.wal_dir.join(WriteAheadLog::WAL_FILENAME);
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("open");
        file.seek(SeekFrom::Start(valid + 8)).expect("seek");
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte).expect("read");
        file.seek(SeekFrom::Start(valid + 8)).expect("seek");
        file.write_all(&[byte[0] ^ 0x01]).expect("write");
        file.sync_all().expect("sync");
        drop(file);

        FAIL_UPGRADE.with(|fail| fail.set(true));
        let result = WriteEngine::new(config.clone());
        FAIL_UPGRADE.with(|fail| fail.set(false));

        assert!(result.is_err(), "the injected failure must surface");
        let preserved = std::fs::read_dir(&config.wal_dir)
            .expect("wal dir")
            .filter_map(|entry| entry.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".corrupt."))
            .count();
        assert_eq!(preserved, 1, "the corrupt segment is preserved aside");
        assert_eq!(std::fs::metadata(&path).expect("wal").len(), valid);
    }
}
