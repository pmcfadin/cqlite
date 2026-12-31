//! `BEGIN BATCH` → one `Mutation` per member statement, each lowered exactly as it is alone (so
//! each keeps its own primary-key liveness decision, #4740).

use super::builders::{delete_to_mutation, update_to_mutation};
use super::delta_helpers::extract_timestamp;
use super::nulls;
use crate::cql::ast::{CqlBatch, CqlExpression, CqlLiteral, CqlUsing};
use crate::schema::TableSchema;
use crate::storage::write_engine::mutation::Mutation;
use crate::Error;

/// Convert a parsed `CqlBatch` into a list of mutations.
///
/// Statements without their own `USING TIMESTAMP` share the batch's. `default_unset` holds the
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

    // `cql3/statements/BatchStatement.java` `validate`: a TTL belongs to a statement.
    if batch.using.as_ref().is_some_and(|u| u.ttl.is_some()) {
        return Err(Error::InvalidInput(
            "Global TTL on the BATCH statement is not supported.".to_string(),
        ));
    }

    // Cassandra 5.0.8 `cql3/statements/BatchStatement.java` reads ONE timestamp for the batch and
    // gives it to every statement without its own (#4752). It goes into each statement's `USING`
    // before lowering, so every marker, cell and tombstone the statement builds carries it.
    let shared = CqlExpression::Literal(CqlLiteral::Integer(extract_timestamp(&batch.using)?));
    let timed = |using: &mut Option<CqlUsing>| {
        let using = using.get_or_insert(CqlUsing {
            timestamp: None,
            ttl: None,
        });
        using.timestamp.get_or_insert_with(|| shared.clone());
    };

    let mut mutations = Vec::with_capacity(batch.statements.len());
    for (index, stmt) in batch.statements.iter().enumerate() {
        let mut stmt = stmt.clone();
        let mutation = match &mut stmt {
            CqlBatchStatement::Insert(ins) => {
                timed(&mut ins.using);
                nulls::insert_with_default(ins, schema, default_unset.contains(&index))?
            }
            CqlBatchStatement::Update(upd) => {
                timed(&mut upd.using);
                update_to_mutation(upd, schema)?
            }
            CqlBatchStatement::Delete(del) => {
                timed(&mut del.using);
                delete_to_mutation(del, schema)?
            }
        };
        mutations.push(mutation);
    }

    Ok(mutations)
}
