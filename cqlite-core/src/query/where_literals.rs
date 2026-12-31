//! The WHERE rewrite of the SELECT optimizer (issue #4786).
//!
//! [`bind_where_literals`] runs once, before any predicate is pushed down, and
//! replaces every literal (or bound parameter) with a value of its column's type.
//! Point lookups, clustering seeks, scans and the residual filter all read the
//! rewritten tree, so none of them converts types itself.
//!
//! [`residual_filter`] is the part of the tree the scan does not enforce.

use super::literal;
use super::select_ast::{
    ComparisonExpression, ComparisonOperator as Op, ComparisonRightSide, FromClause,
    SelectExpression, SelectStatement, WhereExpression,
};
use crate::schema::{CqlType, SchemaManager, TableSchema};
use crate::{Error, Result, Value};

/// Convert every WHERE literal of `statement` to the type of its column.
pub(crate) async fn bind_where_literals(
    schemas: &SchemaManager,
    mut statement: SelectStatement,
) -> Result<SelectStatement> {
    let table = match &statement.from_clause {
        Some(FromClause::Table(table) | FromClause::TableAlias(table, _)) => table.name(),
        None => return Ok(statement),
    };
    let Some(expression) = statement.where_clause.as_mut() else {
        return Ok(statement);
    };
    let (keyspace, name) = match table.split_once('.') {
        Some((keyspace, name)) => (Some(keyspace.to_string()), name.to_string()),
        None => (None, table.to_string()),
    };
    let mut schema = schemas
        .find_schema_by_table(&keyspace, &name)
        .await
        .ok()
        .flatten();
    // A `_raw_sstable_data` view (#4222) has its base table's column types plus
    // columns of its own, which are not in that schema.
    let mut raw_view = false;
    if schema.is_none() {
        if let Some(base) = super::raw_view_naming::strip_raw_view_suffix(&name) {
            raw_view = true;
            schema = schemas
                .find_schema_by_table(&keyspace, base)
                .await
                .ok()
                .flatten();
        }
    }
    rewrite(expression, schema.as_ref(), raw_view)?;
    Ok(statement)
}

fn rewrite(
    expression: &mut WhereExpression,
    schema: Option<&TableSchema>,
    raw_view: bool,
) -> Result<()> {
    match expression {
        WhereExpression::Comparison(comparison) => rewrite_comparison(comparison, schema, raw_view),
        WhereExpression::And(list) | WhereExpression::Or(list) => list
            .iter_mut()
            .try_for_each(|e| rewrite(e, schema, raw_view)),
        WhereExpression::Not(inner) | WhereExpression::Parentheses(inner) => {
            rewrite(inner, schema, raw_view)
        }
    }
}

fn column_type<'a>(schema: &'a TableSchema, column: &str) -> Option<&'a str> {
    let columns = schema.columns.iter().map(|c| (&c.name, &c.data_type));
    let partition = schema
        .partition_keys
        .iter()
        .map(|c| (&c.name, &c.data_type));
    let clustering = schema
        .clustering_keys
        .iter()
        .map(|c| (&c.name, &c.data_type));
    partition
        .chain(clustering)
        .chain(columns)
        .find(|(name, _)| name.as_str() == column)
        .map(|(_, data_type)| data_type.as_str())
}

fn rewrite_comparison(
    comparison: &mut ComparisonExpression,
    schema: Option<&TableSchema>,
    raw_view: bool,
) -> Result<()> {
    // `token(...)` bounds are tokens, not column values; the operators below
    // that are left out take no value of the column's own type.
    let SelectExpression::Column(column) = &comparison.left else {
        return Ok(());
    };
    if !matches!(
        comparison.operator,
        Op::Equal
            | Op::NotEqual
            | Op::LessThan
            | Op::LessThanOrEqual
            | Op::GreaterThan
            | Op::GreaterThanOrEqual
            | Op::In
            | Op::NotIn
            | Op::Between
            | Op::NotBetween
    ) {
        return Ok(());
    }
    let name = column.column.clone();
    let declared = schema.and_then(|s| column_type(s, &name));
    if schema.is_some() && declared.is_none() && !raw_view {
        return Err(Error::query_execution(format!(
            "Undefined column name {name}"
        )));
    }
    let ty = declared.and_then(|t| CqlType::parse(t).ok());
    if matches!(ty, Some(CqlType::Duration))
        && !matches!(
            comparison.operator,
            Op::Equal | Op::NotEqual | Op::In | Op::NotIn
        )
    {
        return Err(Error::query_execution(
            "Slice restrictions are not supported on duration columns".to_string(),
        ));
    }
    let convert = |operand: &mut SelectExpression| -> Result<()> {
        let SelectExpression::Literal(value) = operand else {
            return Ok(());
        };
        if matches!(value, Value::Null) {
            return Err(Error::query_execution(format!(
                "Invalid null value in condition for column {name}"
            )));
        }
        match &ty {
            Some(ty) => {
                *value = literal::convert(value, ty).map_err(|reason| {
                    Error::query_execution(format!("{reason} (column \"{name}\")"))
                })?;
            }
            // No schema: the parser's exact decimal goes back to the `f64` it
            // was, and the row filter converts by the decoded value's type.
            None => {
                if let Value::Decimal { scale, unscaled } = value {
                    let digits = num_bigint::BigInt::from_signed_bytes_be(unscaled);
                    if let Ok(f) = format!("{digits}e{}", -i64::from(*scale)).parse() {
                        *value = Value::Float(f);
                    }
                }
            }
        }
        Ok(())
    };
    match &mut comparison.right {
        ComparisonRightSide::Value(operand) => convert(operand),
        ComparisonRightSide::ValueList(operands) => operands.iter_mut().try_for_each(convert),
        ComparisonRightSide::Range(start, end) => {
            convert(start)?;
            convert(end)
        }
    }
}

/// True when the SSTable scan enforces the whole comparison: it lowers to a
/// pushed predicate and no operand is left out of it.
fn is_pushed(comparison: &ComparisonExpression) -> bool {
    let literal = |e: &SelectExpression| matches!(e, SelectExpression::Literal(_));
    let lowers = match (&comparison.operator, &comparison.right) {
        (
            Op::Equal
            | Op::LessThan
            | Op::LessThanOrEqual
            | Op::GreaterThan
            | Op::GreaterThanOrEqual,
            ComparisonRightSide::Value(value),
        ) => literal(value),
        (Op::In, ComparisonRightSide::ValueList(values)) => {
            !values.is_empty() && values.iter().all(literal)
        }
        (Op::Between, ComparisonRightSide::Range(start, end)) => literal(start) && literal(end),
        _ => false,
    };
    lowers
        && matches!(
            comparison.left,
            SelectExpression::Column(_) | SelectExpression::Function(_)
        )
}

/// What is left to filter after the pushed predicates. Before issue #4786 any
/// pushed predicate dropped the whole filter, so `pk = 1 AND v != 2` ignored
/// `v != 2`.
pub(crate) fn residual_filter(expression: &WhereExpression) -> Option<WhereExpression> {
    match expression {
        WhereExpression::Comparison(comparison) => {
            (!is_pushed(comparison)).then(|| expression.clone())
        }
        WhereExpression::And(list) => {
            let mut rest: Vec<_> = list.iter().filter_map(residual_filter).collect();
            match rest.len() {
                0 | 1 => rest.pop(),
                _ => Some(WhereExpression::And(rest)),
            }
        }
        WhereExpression::Parentheses(inner) => residual_filter(inner),
        WhereExpression::Or(_) | WhereExpression::Not(_) => Some(expression.clone()),
    }
}
