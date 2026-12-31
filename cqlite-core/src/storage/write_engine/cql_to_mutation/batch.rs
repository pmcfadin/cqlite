//! `BEGIN BATCH` → one `Mutation` per member statement, each lowered exactly as it is alone (so
//! each keeps its own primary-key liveness decision, #4740).

use super::builders::{delete_to_mutation, update_to_mutation};
use super::{nulls, row_liveness};
use crate::cql::ast::{CqlBatch, CqlExpression, CqlLiteral};
use crate::schema::TableSchema;
use crate::storage::write_engine::mutation::Mutation;
use crate::Error;

/// Convert a parsed `CqlBatch` into a list of mutations.
///
/// If the batch has a `USING TIMESTAMP` clause and an inner statement does not
/// have its own, the batch timestamp is applied to the inner mutation. `default_unset` holds the
/// indices of the `INSERT JSON ... DEFAULT UNSET` statements.
pub(crate) fn batch_to_mutations(
    batch: &CqlBatch,
    default_unset: &[usize],
    schema: &TableSchema,
) -> Result<Vec<Mutation>, Error> {
    use crate::cql::ast::{CqlBatchStatement, CqlBatchType};

    if batch.batch_type == CqlBatchType::Counter {
        return Err(Error::InvalidInput(
            "COUNTER BATCH is not supported; CQLite uses last-write-wins semantics".to_string(),
        ));
    }

    let batch_timestamp = batch
        .using
        .as_ref()
        .and_then(|u| u.timestamp.as_ref())
        .and_then(|expr| {
            if let CqlExpression::Literal(CqlLiteral::Integer(ts)) = expr {
                Some(*ts)
            } else {
                None
            }
        });

    let mut mutations = Vec::with_capacity(batch.statements.len());
    for (index, stmt) in batch.statements.iter().enumerate() {
        let mut mutation = match stmt {
            CqlBatchStatement::Insert(ins) => {
                nulls::insert_with_default(ins, schema, default_unset.contains(&index))?
            }
            CqlBatchStatement::Update(upd) => update_to_mutation(upd, schema)?,
            CqlBatchStatement::Delete(del) => delete_to_mutation(del, schema)?,
        };

        // Apply batch timestamp if inner statement didn't specify its own
        if let Some(batch_ts) = batch_timestamp {
            let inner_has_timestamp = match stmt {
                CqlBatchStatement::Insert(ins) => ins
                    .using
                    .as_ref()
                    .and_then(|u| u.timestamp.as_ref())
                    .is_some(),
                CqlBatchStatement::Update(upd) => upd
                    .using
                    .as_ref()
                    .and_then(|u| u.timestamp.as_ref())
                    .is_some(),
                CqlBatchStatement::Delete(del) => del
                    .using
                    .as_ref()
                    .and_then(|u| u.timestamp.as_ref())
                    .is_some(),
            };
            if !inner_has_timestamp {
                row_liveness::restamp(&mut mutation, batch_ts);
            }
        }

        mutations.push(mutation);
    }

    Ok(mutations)
}
