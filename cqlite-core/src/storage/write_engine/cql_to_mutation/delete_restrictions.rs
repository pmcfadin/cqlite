//! What a `DELETE`'s `WHERE` clause deletes (#4754).
//!
//! Cassandra 5.0.8: `cql3/restrictions/StatementRestrictions.java` and
//! `ClusteringColumnRestrictions.java` say which restrictions are legal;
//! `cql3/statements/DeleteStatement.java` `addUpdateForKey` picks the tombstone.

use super::codec::expression_to_value;
use super::delta_helpers::{DeletePredicates, RangePredicate};
use super::type_cache::cached_parse;
use crate::cql::ast::{CqlBinaryOperator, CqlIdentifier};
use crate::schema::{ClusteringOrder, TableSchema};
use crate::storage::write_engine::mutation::{ClusteringBound, ClusteringKey};
use crate::types::Value;
use crate::Error;

#[derive(Debug)]
pub(super) enum DeleteTarget {
    /// No clustering restriction.
    Partition,
    /// Every clustering column by equality.
    Row(ClusteringKey),
    /// An equality prefix, a slice of the next column, or both; bounds in clustering order.
    Range(ClusteringBound, ClusteringBound),
    /// A slice that contains nothing: the statement writes nothing.
    Nothing,
}

fn invalid(message: String) -> Error {
    Error::InvalidInput(message)
}

/// One side of a slice: the value and whether it is inclusive.
type Side = Option<(Value, bool)>;

fn slice_sides(
    predicates: &[&RangePredicate],
    name: &str,
    data_type: &str,
) -> Result<(Side, Side), Error> {
    let (mut lower, mut upper) = (None, None);
    for pred in predicates {
        let value = expression_to_value(&pred.value, &cached_parse(data_type)?)?;
        if matches!(value, Value::Null) {
            return Err(super::row_liveness::null_key(name));
        }
        let (side, inclusive) = match pred.operator {
            CqlBinaryOperator::Gt => (&mut lower, false),
            CqlBinaryOperator::Ge => (&mut lower, true),
            CqlBinaryOperator::Lt => (&mut upper, false),
            CqlBinaryOperator::Le => (&mut upper, true),
            _ => return Err(invalid(format!("Unsupported relation on column {name}"))),
        };
        if side.replace((value, inclusive)).is_some() {
            return Err(invalid(format!(
                "More than one restriction was found for a bound on {name}"
            )));
        }
    }
    Ok((lower, upper))
}

/// What a column list allows: static columns take no clustering restriction, no column a range.
pub(super) fn check_delete_columns(
    columns: &[CqlIdentifier],
    target: &DeleteTarget,
    schema: &TableSchema,
) -> crate::Result<()> {
    if columns.is_empty() {
        return Ok(());
    }
    let only_static = columns
        .iter()
        .all(|c| schema.get_column(&c.name).is_some_and(|c| c.is_static));
    if only_static && !matches!(target, DeleteTarget::Partition) {
        return Err(Error::InvalidInput(
            "Invalid restrictions on clustering columns since the DELETE statement modifies \
             only static columns"
                .to_string(),
        ));
    }
    if matches!(target, DeleteTarget::Range(..) | DeleteTarget::Nothing) {
        return Err(Error::InvalidInput(
            "Range deletions are not supported for specific columns".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn delete_target(
    predicates: &DeletePredicates,
    clustering: &[(String, Value)],
    schema: &TableSchema,
) -> Result<DeleteTarget, Error> {
    let columns = schema.ordered_clustering_keys();
    for pred in &predicates.range_predicates {
        if !columns.iter().any(|c| c.name.to_lowercase() == pred.column) {
            return Err(invalid(format!(
                "Range predicate on non-clustering column '{}'; only clustering key columns \
                 support range deletions",
                pred.column
            )));
        }
    }
    if let Some((name, _)) = clustering.iter().find(|(_, v)| matches!(v, Value::Null)) {
        return Err(super::row_liveness::null_key(name));
    }

    let mut prefix: Vec<(String, Value)> = Vec::with_capacity(columns.len());
    let mut slice = None;
    // The first column that ends the run of equalities, and why.
    let mut gap: Option<(&str, bool)> = None;
    for column in &columns {
        let equal = clustering.iter().find(|(name, _)| *name == column.name);
        let ranged: Vec<&RangePredicate> = predicates
            .range_predicates
            .iter()
            .filter(|p| p.column == column.name.to_lowercase())
            .collect();
        if equal.is_some() && !ranged.is_empty() {
            return Err(invalid(format!(
                "{} cannot be restricted by more than one relation if it includes an Equal",
                column.name
            )));
        }
        if equal.is_none() && ranged.is_empty() {
            gap = gap.or(Some((column.name.as_str(), false)));
            continue;
        }
        if let Some((preceding, sliced)) = gap {
            return Err(invalid(if sliced {
                format!(
                    "Clustering column \"{}\" cannot be restricted (preceding column \"{preceding}\" \
                     is restricted by a non-EQ relation)",
                    column.name
                )
            } else {
                format!(
                    "PRIMARY KEY column \"{}\" cannot be restricted as preceding column \
                     \"{preceding}\" is not restricted",
                    column.name
                )
            }));
        }
        match equal {
            Some((name, value)) => prefix.push((name.clone(), value.clone())),
            None => {
                let sides = slice_sides(&ranged, &column.name, &column.data_type)?;
                slice = Some((*column, sides));
                gap = Some((column.name.as_str(), true));
            }
        }
    }

    let Some((column, (lower, upper))) = slice else {
        return Ok(if prefix.is_empty() {
            DeleteTarget::Partition
        } else if prefix.len() == columns.len() {
            DeleteTarget::Row(ClusteringKey::new(prefix))
        } else {
            let at = ClusteringBound::Inclusive(ClusteringKey::new(prefix));
            DeleteTarget::Range(at.clone(), at)
        });
    };

    // Bounds are in clustering order, so a DESC column's upper value bound is the start.
    let (first, last) = match column.order {
        ClusteringOrder::Asc => (lower, upper),
        ClusteringOrder::Desc => (upper, lower),
    };
    if let (Some((a, a_inclusive)), Some((b, b_inclusive))) = (&first, &last) {
        let key = |v: &Value| ClusteringKey::new(vec![(column.name.clone(), v.clone())]);
        let mut only = schema.clone();
        only.clustering_keys = vec![column.clone()];
        match key(a).compare(&key(b), &only)? {
            std::cmp::Ordering::Greater => return Ok(DeleteTarget::Nothing),
            std::cmp::Ordering::Equal if !(*a_inclusive && *b_inclusive) => {
                return Ok(DeleteTarget::Nothing)
            }
            _ => {}
        }
    }
    let bound = |side: Side, open: ClusteringBound| match side {
        Some((value, inclusive)) => {
            let mut key = prefix.clone();
            key.push((column.name.clone(), value));
            if inclusive {
                ClusteringBound::Inclusive(ClusteringKey::new(key))
            } else {
                ClusteringBound::Exclusive(ClusteringKey::new(key))
            }
        }
        None if prefix.is_empty() => open,
        None => ClusteringBound::Inclusive(ClusteringKey::new(prefix.clone())),
    };
    Ok(DeleteTarget::Range(
        bound(first, ClusteringBound::Bottom),
        bound(last, ClusteringBound::Top),
    ))
}
