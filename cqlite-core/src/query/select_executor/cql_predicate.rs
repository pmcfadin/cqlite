//! Row filtering with Cassandra's comparison rules (issue #4786).
//!
//! Used by every SELECT path: the pushed predicates ([`cql_matches`]) and the
//! residual WHERE tree. Each type compares as its `db/marshal` type does at
//! `cassandra-5.0.8`: `FloatType`/`DoubleType` order `-0.0` before `0.0` and
//! `NaN` last and equal to itself; `DecimalType` and `IntegerType` compare
//! numbers, not encodings.
//!
//! The public `evaluate_leaf` (`predicate.rs`) keeps the SQL `NaN` rules the
//! Flight server relies on (issue #2231).

use std::cmp::Ordering;

use num_bigint::{BigInt, Sign};

use super::super::select_ast::{
    ComparisonExpression, ComparisonOperator as Op, ComparisonRightSide, SelectExpression,
    WhereExpression,
};
use super::super::select_optimizer::{SSTableFilterOp, SSTablePredicate};
use super::predicate::{evaluate_leaf, LeafOutcome};
use super::value_ops::try_compare_values;
use super::SelectExecutor;
use crate::query::literal;
use crate::query::result::QueryRow;
use crate::schema::TableSchema;
use crate::{Error, Result, Value};

/// `java.math.BigDecimal.compareTo`, without materialising `10^scale`.
pub(super) fn decimal_cmp(a: (i32, &[u8]), b: (i32, &[u8])) -> Ordering {
    // (sign, position of the leading digit, digits without trailing zeros)
    let split = |(scale, unscaled): (i32, &[u8])| {
        let n = BigInt::from_signed_bytes_be(unscaled);
        let digits = n.magnitude().to_string();
        let leading = digits.len() as i64 - i64::from(scale);
        (n.sign(), leading, digits.trim_end_matches('0').to_string())
    };
    let (sign_a, lead_a, digits_a) = split(a);
    let (sign_b, lead_b, digits_b) = split(b);
    let rank = |s: Sign| match s {
        Sign::Minus => -1i8,
        Sign::NoSign => 0,
        Sign::Plus => 1,
    };
    let magnitude = || lead_a.cmp(&lead_b).then_with(|| digits_a.cmp(&digits_b));
    rank(sign_a).cmp(&rank(sign_b)).then_with(|| match sign_a {
        Sign::NoSign => Ordering::Equal,
        Sign::Plus => magnitude(),
        Sign::Minus => magnitude().reverse(),
    })
}

/// `IntegerType`: the numbers, whatever the lengths of their encodings.
pub(super) fn varint_cmp(a: &[u8], b: &[u8]) -> Ordering {
    BigInt::from_signed_bytes_be(a).cmp(&BigInt::from_signed_bytes_be(b))
}

/// The two operands in one representation, or `None` when either is null.
///
/// A schema-bound literal already has the column's variant. One that does not
/// (a read without a schema) is converted by the decoded value's type, so it is
/// accepted or refused exactly as with a schema.
fn aligned<'a>(column: Option<&'a Value>, operand: &Value) -> Result<Option<(&'a Value, Value)>> {
    let mut column = match column {
        Some(value) => value,
        None => return Ok(None),
    };
    while let Value::Frozen(inner) = column {
        column = inner;
    }
    if matches!(column, Value::Null | Value::Tombstone(_)) || matches!(operand, Value::Null) {
        return Ok(None);
    }
    let same = std::mem::discriminant(column) == std::mem::discriminant(operand);
    let empty = matches!(column, Value::Empty(_)) || matches!(operand, Value::Empty(_));
    if same || empty {
        return Ok(Some((column, operand.clone())));
    }
    let ty = literal::type_of(column)
        .ok_or_else(|| Error::query_execution("Cannot compare incompatible types".to_string()))?;
    let converted = literal::convert(operand, &ty).map_err(Error::query_execution)?;
    Ok(Some((column, converted)))
}

/// The numeric order of two `decimal`s or two `varint`s, else `None`.
pub(super) fn number_cmp(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (
            Value::Decimal { scale, unscaled },
            Value::Decimal {
                scale: other_scale,
                unscaled: other,
            },
        ) => Some(decimal_cmp((*scale, unscaled), (*other_scale, other))),
        (Value::Varint(a), Value::Varint(b)) => Some(varint_cmp(a, b)),
        _ => None,
    }
}

fn equal(column: &Value, operand: &Value) -> Result<bool> {
    Ok(match column {
        Value::Float(_) | Value::Float32(_) | Value::Decimal { .. } | Value::Varint(_) => {
            try_compare_values(column, operand)? == Ordering::Equal
        }
        _ => column == operand,
    })
}

/// `column <op> operand`, `None` (unknown) when either side is null.
fn compare(column: Option<&Value>, op: &Op, operand: &Value) -> Result<Option<bool>> {
    let Some((column, operand)) = aligned(column, operand)? else {
        return Ok(None);
    };
    Ok(Some(match op {
        Op::Equal => equal(column, &operand)?,
        Op::NotEqual => !equal(column, &operand)?,
        Op::LessThan => try_compare_values(column, &operand)?.is_lt(),
        Op::LessThanOrEqual => try_compare_values(column, &operand)?.is_le(),
        Op::GreaterThan => try_compare_values(column, &operand)?.is_gt(),
        Op::GreaterThanOrEqual => try_compare_values(column, &operand)?.is_ge(),
        other => {
            return Err(Error::query_execution(format!(
                "operator {other:?} is not a scalar comparison"
            )))
        }
    }))
}

/// A partition key restricted in full by `=`/`IN` is looked up by its BYTES, so
/// `decimal` `5.5` does not find the key `5.50`. A scan answering the same query
/// must not either.
fn is_key_lookup_column(
    column: &str,
    predicates: &[SSTablePredicate],
    schema: Option<&TableSchema>,
) -> bool {
    let Some(schema) = schema else {
        return false;
    };
    let restricted = |name: &str| {
        predicates.iter().any(|p| {
            !p.is_token()
                && p.column == name
                && matches!(p.operation, SSTableFilterOp::Equal | SSTableFilterOp::In)
        })
    };
    schema.partition_keys.iter().any(|k| k.name == column)
        && schema.partition_keys.iter().all(|k| restricted(&k.name))
}

fn predicate_matches(
    row: &QueryRow,
    predicate: &SSTablePredicate,
    predicates: &[SSTablePredicate],
    schema: Option<&TableSchema>,
) -> Result<bool> {
    if predicate.is_token() {
        return Ok(evaluate_leaf(row, predicate) == LeafOutcome::True);
    }
    let column = row.values.get(predicate.column.as_str());
    let test = |op: Op, operand: Option<&Value>| -> Result<bool> {
        match operand {
            Some(operand) => Ok(compare(column, &op, operand)? == Some(true)),
            None => Ok(false),
        }
    };
    let values = &predicate.values;
    match predicate.operation {
        SSTableFilterOp::Equal | SSTableFilterOp::In => {
            let by_bytes = matches!(column, Some(Value::Decimal { .. }))
                && is_key_lookup_column(&predicate.column, predicates, schema);
            for operand in values {
                let found = if by_bytes {
                    column == Some(operand)
                } else {
                    test(Op::Equal, Some(operand))?
                };
                if found {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        SSTableFilterOp::Range => Ok(test(Op::GreaterThanOrEqual, values.first())?
            && test(Op::LessThanOrEqual, values.get(1))?),
        SSTableFilterOp::Gt => test(Op::GreaterThan, values.first()),
        SSTableFilterOp::Gte => test(Op::GreaterThanOrEqual, values.first()),
        SSTableFilterOp::Lt => test(Op::LessThan, values.first()),
        SSTableFilterOp::Lte => test(Op::LessThanOrEqual, values.first()),
        SSTableFilterOp::Prefix | SSTableFilterOp::BloomFilter => {
            Ok(evaluate_leaf(row, predicate) == LeafOutcome::True)
        }
    }
}

/// True when the row satisfies every pushed predicate.
pub(super) fn cql_matches(
    row: &QueryRow,
    predicates: &[SSTablePredicate],
    schema: Option<&TableSchema>,
) -> Result<bool> {
    for predicate in predicates {
        if !predicate_matches(row, predicate, predicates, schema)? {
            return Ok(false);
        }
    }
    Ok(true)
}

impl SelectExecutor {
    /// Evaluate a WHERE expression against a row.
    pub(super) fn evaluate_where_expression(
        &self,
        expr: &WhereExpression,
        row: &QueryRow,
    ) -> Result<bool> {
        Ok(self.evaluate_three_valued(expr, row)? == Some(true))
    }

    /// `None` is unknown: a comparison with a null or absent column, which
    /// neither matches nor matches when negated.
    fn evaluate_three_valued(
        &self,
        expr: &WhereExpression,
        row: &QueryRow,
    ) -> Result<Option<bool>> {
        match expr {
            WhereExpression::Comparison(comp) => self.evaluate_comparison(comp, row),
            WhereExpression::And(list) => self.combine(list, row, false),
            WhereExpression::Or(list) => self.combine(list, row, true),
            WhereExpression::Not(inner) => Ok(self.evaluate_three_valued(inner, row)?.map(|b| !b)),
            WhereExpression::Parentheses(inner) => self.evaluate_three_valued(inner, row),
        }
    }

    /// `AND` (`decides == false`) and `OR` (`decides == true`).
    fn combine(
        &self,
        list: &[WhereExpression],
        row: &QueryRow,
        decides: bool,
    ) -> Result<Option<bool>> {
        let mut unknown = false;
        for expr in list {
            match self.evaluate_three_valued(expr, row)? {
                Some(b) if b == decides => return Ok(Some(decides)),
                Some(_) => {}
                None => unknown = true,
            }
        }
        Ok((!unknown).then_some(!decides))
    }

    /// An operand's value, `None` for a column the row does not have.
    fn operand(&self, expr: &SelectExpression, row: &QueryRow) -> Result<Option<Value>> {
        match expr {
            SelectExpression::Column(column) => Ok(row.values.get(column.column.as_str()).cloned()),
            _ => self.evaluate_select_expression(expr, row).map(Some),
        }
    }

    fn evaluate_comparison(
        &self,
        comp: &ComparisonExpression,
        row: &QueryRow,
    ) -> Result<Option<bool>> {
        let left = self.operand(&comp.left, row)?;
        match comp.operator {
            Op::IsNull => return Ok(Some(left.is_none_or(|v| v.is_null()))),
            Op::IsNotNull => return Ok(Some(left.is_some_and(|v| !v.is_null()))),
            _ => {}
        }
        let test = |op: &Op, expr: &SelectExpression| -> Result<Option<bool>> {
            match self.operand(expr, row)? {
                Some(value) => compare(left.as_ref(), op, &value),
                None => Ok(None),
            }
        };
        let negate = matches!(comp.operator, Op::NotIn | Op::NotBetween);
        let outcome = match (&comp.operator, &comp.right) {
            (
                op @ (Op::Equal
                | Op::NotEqual
                | Op::LessThan
                | Op::LessThanOrEqual
                | Op::GreaterThan
                | Op::GreaterThanOrEqual),
                ComparisonRightSide::Value(expr),
            ) => test(op, expr)?,
            (Op::In | Op::NotIn, ComparisonRightSide::ValueList(list)) => {
                let mut found = Some(false);
                for expr in list {
                    match test(&Op::Equal, expr)? {
                        Some(true) => {
                            found = Some(true);
                            break;
                        }
                        Some(false) => {}
                        None => found = None,
                    }
                }
                found
            }
            (Op::Between | Op::NotBetween, ComparisonRightSide::Range(start, end)) => {
                let low = test(&Op::GreaterThanOrEqual, start)?;
                let high = test(&Op::LessThanOrEqual, end)?;
                low.zip(high).map(|(a, b)| a && b)
            }
            (Op::Like, ComparisonRightSide::Value(expr)) => {
                let pattern = self.operand(expr, row)?;
                match (
                    left.as_ref().and_then(Value::as_str),
                    pattern.as_ref().and_then(Value::as_str),
                ) {
                    (Some(text), Some(pattern)) => Some(self.match_like_pattern(text, pattern)),
                    _ => None,
                }
            }
            _ => {
                return Err(Error::query_execution(
                    "Unsupported comparison operator".to_string(),
                ))
            }
        };
        Ok(outcome.map(|b| b != negate))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> (i32, Vec<u8>) {
        match literal::parse_decimal(text) {
            Some(Value::Decimal { scale, unscaled }) => (scale, unscaled),
            other => panic!("{text}: {other:?}"),
        }
    }

    /// Each of the six scalar operators reaches its own comparison.
    #[test]
    fn compare_dispatches_all_six_operators() {
        use Op::*;
        let five = Value::Integer(5);
        let three = Value::Integer(3);
        let test = |a: &Value, op: Op, b: &Value| compare(Some(a), &op, b).unwrap() == Some(true);

        assert!(!test(&five, Equal, &three));
        assert!(test(&five, Equal, &five));
        assert!(test(&five, NotEqual, &three));
        assert!(!test(&five, NotEqual, &five));
        assert!(test(&five, GreaterThan, &three));
        assert!(!test(&three, GreaterThan, &five));
        assert!(test(&five, GreaterThanOrEqual, &five));
        assert!(!test(&three, GreaterThanOrEqual, &five));
        assert!(test(&three, LessThan, &five));
        assert!(!test(&five, LessThan, &three));
        assert!(test(&five, LessThanOrEqual, &five));
        assert!(!test(&five, LessThanOrEqual, &three));

        // A non-scalar operator is rejected rather than silently mishandled.
        assert!(compare(Some(&five), &In, &three).is_err());
    }

    #[test]
    fn decimals_compare_as_numbers() {
        let ordered = [
            "-10.5",
            "-10",
            "-1",
            "-0.001",
            "0",
            "1e-23",
            "5.5",
            "9",
            "10",
            "1e2000000000",
        ];
        for (i, a) in ordered.iter().enumerate() {
            for (j, b) in ordered.iter().enumerate() {
                let (x, y) = (decimal(a), decimal(b));
                assert_eq!(decimal_cmp((x.0, &x.1), (y.0, &y.1)), i.cmp(&j), "{a} {b}");
            }
        }
        let (x, y) = (decimal("5.5"), decimal("5.50"));
        assert_eq!(decimal_cmp((x.0, &x.1), (y.0, &y.1)), Ordering::Equal);
        assert_eq!(varint_cmp(&[0x00, 0x05], &[0x05]), Ordering::Equal);
        assert_eq!(varint_cmp(&[0xff], &[0x01]), Ordering::Less);
    }
}
