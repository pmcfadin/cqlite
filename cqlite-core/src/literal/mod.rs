//! The one place a literal (or bound parameter) meets a column type (issue #4786).
//!
//! Every read path converts through [`convert`]: the WHERE rewrite
//! (`where_literals`), the partition-key encoder used by the CLI key arguments,
//! and the row filter's schema-less fallback. A converted value has the SAME
//! `Value` variant the row decoder produces for that column, so key encoding and
//! comparison need no per-type patching.
//!
//! Authority for what is accepted: `cql3/Constants.java`
//! (`Literal.testAssignment`, `parsedValue`) and each type's `fromString` under
//! `db/marshal/` and `serializers/`, at `cassandra-5.0.8`. A literal Cassandra
//! refuses is an error here, never a value that silently matches nothing.

#[cfg(feature = "state_machine")]
pub(crate) mod duration;
pub(crate) mod temporal;

use num_bigint::BigInt;

use crate::schema::CqlType;
use crate::types::EmptyValueType;
use crate::Value;

/// Convert `value` to the representation of a column of type `ty`.
///
/// `value` is a parsed literal (`BigInt`, `Varint` for an integer past `i64`,
/// `Float`, `Decimal` for a float literal `f64` cannot reproduce, `Text`,
/// `Uuid`, `Blob`, `Boolean`, `Duration`) or an already typed parameter.
/// `Err` carries why the column cannot hold it, without echoing the value
/// (issue #1694).
pub(crate) fn convert(value: &Value, ty: &CqlType) -> Result<Value, String> {
    match ty {
        CqlType::Frozen(inner) => convert(value, inner),
        CqlType::TinyInt => int_in_range(value, ty, |n| i8::try_from(n).ok().map(Value::TinyInt)),
        CqlType::SmallInt => {
            int_in_range(value, ty, |n| i16::try_from(n).ok().map(Value::SmallInt))
        }
        CqlType::Int => int_in_range(value, ty, |n| i32::try_from(n).ok().map(Value::Integer)),
        CqlType::BigInt => int_in_range(value, ty, |n| Some(Value::BigInt(n))),
        CqlType::Counter => int_in_range(value, ty, |n| Some(Value::Counter(n))),
        CqlType::Varint => varint(value, ty),
        CqlType::Decimal => decimal(value, ty),
        CqlType::Float => number_text(value, ty)
            .and_then(|s| s.parse::<f32>().map_err(|_| refused(value, ty)))
            .map(|f| Value::Float32(if f.is_nan() { f32::NAN } else { f })),
        CqlType::Double => number_text(value, ty)
            .and_then(|s| s.parse::<f64>().map_err(|_| refused(value, ty)))
            .map(|f| Value::Float(if f.is_nan() { f64::NAN } else { f })),
        CqlType::Boolean => same(value, ty, matches!(value, Value::Boolean(_))),
        CqlType::Text | CqlType::Varchar => same(value, ty, matches!(value, Value::Text(_))),
        CqlType::Ascii => same(value, ty, matches!(value, Value::Text(s) if s.is_ascii())),
        CqlType::Blob => same(value, ty, matches!(value, Value::Blob(_))),
        CqlType::Uuid => same(value, ty, matches!(value, Value::Uuid(_))),
        CqlType::TimeUuid => same(value, ty, matches!(value, Value::Uuid(u) if u[6] >> 4 == 1)),
        CqlType::Timestamp => timestamp(value, ty),
        CqlType::Date => date(value, ty),
        CqlType::Time => time(value, ty),
        CqlType::Inet => inet(value, ty),
        CqlType::Duration => same(value, ty, matches!(value, Value::Duration { .. })),
        // A literal is never assignable to a collection, tuple, UDT or vector;
        // a typed parameter of the same shape is left as it is.
        CqlType::List(_) => same(value, ty, matches!(value, Value::List(_))),
        CqlType::Set(_) => same(value, ty, matches!(value, Value::Set(_))),
        CqlType::Map(..) => same(value, ty, matches!(value, Value::Map(_))),
        CqlType::Tuple(_) => same(value, ty, matches!(value, Value::Tuple(_))),
        CqlType::Udt(..) => same(value, ty, matches!(value, Value::Udt(_))),
        CqlType::Vector(..) => same(value, ty, matches!(value, Value::List(_))),
        // A custom marshal type: CQLite has no representation to convert to.
        _ => Ok(value.clone()),
    }
}

#[cfg(feature = "state_machine")]
/// The column type a decoded value belongs to, for rows read without a schema:
/// the decoder took the type from `Statistics.db`, so the variant is
/// authoritative. `None` for shapes that do not name one type.
pub(crate) fn type_of(value: &Value) -> Option<CqlType> {
    Some(match value {
        Value::Boolean(_) => CqlType::Boolean,
        Value::TinyInt(_) => CqlType::TinyInt,
        Value::SmallInt(_) => CqlType::SmallInt,
        Value::Integer(_) => CqlType::Int,
        Value::BigInt(_) => CqlType::BigInt,
        Value::Counter(_) => CqlType::Counter,
        Value::Float32(_) => CqlType::Float,
        Value::Float(_) => CqlType::Double,
        Value::Varint(_) => CqlType::Varint,
        Value::Decimal { .. } => CqlType::Decimal,
        Value::Text(_) => CqlType::Text,
        Value::Blob(_) => CqlType::Blob,
        Value::Uuid(_) => CqlType::Uuid,
        Value::Timestamp(_) => CqlType::Timestamp,
        Value::Date(_) => CqlType::Date,
        Value::Time(_) => CqlType::Time,
        Value::Inet(_) => CqlType::Inet,
        Value::Duration { .. } => CqlType::Duration,
        _ => return None,
    })
}

/// The CQL name of a literal's kind, as in Cassandra's "Invalid ... constant".
fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
        Value::Boolean(_) => "BOOLEAN",
        Value::BigInt(_) | Value::Varint(_) => "INTEGER",
        Value::Integer(_) | Value::SmallInt(_) | Value::TinyInt(_) => "INTEGER",
        Value::Float(_) | Value::Float32(_) | Value::Decimal { .. } => "FLOAT",
        Value::Text(_) => "STRING",
        Value::Uuid(_) => "UUID",
        Value::Blob(_) => "HEX",
        Value::Duration { .. } => "DURATION",
        _ => "typed",
    }
}

fn refused(value: &Value, ty: &CqlType) -> String {
    let name = format!("{ty:?}").to_ascii_lowercase();
    format!("Invalid {} constant for type {name}", kind(value))
}

fn same(value: &Value, ty: &CqlType, ok: bool) -> Result<Value, String> {
    if ok {
        Ok(value.clone())
    } else {
        Err(refused(value, ty))
    }
}

/// The integer an integer literal or integral parameter carries.
fn integer(value: &Value) -> Option<BigInt> {
    match value {
        Value::TinyInt(n) => Some(BigInt::from(*n)),
        Value::SmallInt(n) => Some(BigInt::from(*n)),
        Value::Integer(n) => Some(BigInt::from(*n)),
        Value::BigInt(n) | Value::Counter(n) => Some(BigInt::from(*n)),
        Value::Varint(bytes) if !bytes.is_empty() => Some(BigInt::from_signed_bytes_be(bytes)),
        _ => None,
    }
}

fn int64(value: &Value) -> Option<i64> {
    integer(value).and_then(|n| i64::try_from(n).ok())
}

fn int_in_range(
    value: &Value,
    ty: &CqlType,
    build: impl Fn(i64) -> Option<Value>,
) -> Result<Value, String> {
    int64(value)
        .and_then(build)
        .ok_or_else(|| refused(value, ty))
}

fn varint(value: &Value, ty: &CqlType) -> Result<Value, String> {
    let n = integer(value).ok_or_else(|| refused(value, ty))?;
    Ok(Value::varint(n.to_signed_bytes_be()))
}

fn decimal(value: &Value, ty: &CqlType) -> Result<Value, String> {
    match value {
        Value::Decimal { .. } => Ok(value.clone()),
        // `{:?}` is the shortest text that reads back as the same number, and it
        // is what the parser compared the literal against (`5.0`, not `5`).
        Value::Float(f) if f.is_finite() => {
            parse_decimal(&format!("{f:?}")).ok_or_else(|| refused(value, ty))
        }
        Value::Float32(f) if f.is_finite() => {
            parse_decimal(&format!("{f:?}")).ok_or_else(|| refused(value, ty))
        }
        _ => {
            let n = integer(value).ok_or_else(|| refused(value, ty))?;
            Ok(Value::Decimal {
                scale: 0,
                unscaled: n.to_signed_bytes_be(),
            })
        }
    }
}

/// `java.math.BigDecimal(String)`: the scale is the number of fraction digits
/// minus the exponent, so `5.5` and `5.50` stay different encodings.
pub(crate) fn parse_decimal(text: &str) -> Option<Value> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let (integral, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{integral}{fraction}");
    let unscaled = BigInt::parse_bytes(digits.as_bytes(), 10)?;
    let scale = i64::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    Some(Value::Decimal {
        scale: i32::try_from(scale).ok()?,
        unscaled: unscaled.to_signed_bytes_be(),
    })
}

/// The decimal text of a numeric literal, for `Float.parseFloat` /
/// `Double.valueOf` semantics without rounding twice.
fn number_text(value: &Value, ty: &CqlType) -> Result<String, String> {
    match value {
        Value::Float(f) => Ok(format!("{f:?}")),
        Value::Float32(f) => Ok(format!("{f:?}")),
        Value::Decimal { scale, unscaled } if !unscaled.is_empty() => {
            let digits = BigInt::from_signed_bytes_be(unscaled);
            Ok(format!("{digits}e{}", -i64::from(*scale)))
        }
        _ => integer(value)
            .map(|n| n.to_string())
            .ok_or_else(|| refused(value, ty)),
    }
}

fn text<'a>(value: &'a Value, ty: &CqlType) -> Result<&'a str, String> {
    value.as_str().ok_or_else(|| refused(value, ty))
}

fn timestamp(value: &Value, ty: &CqlType) -> Result<Value, String> {
    match value {
        Value::Timestamp(_) => Ok(value.clone()),
        Value::Text(_) => {
            let s = text(value, ty)?;
            if s.is_empty() {
                return Ok(Value::Empty(EmptyValueType::Timestamp));
            }
            temporal::timestamp_millis(s).map(Value::Timestamp)
        }
        _ => int64(value)
            .map(Value::Timestamp)
            .ok_or_else(|| refused(value, ty)),
    }
}

fn date(value: &Value, ty: &CqlType) -> Result<Value, String> {
    match value {
        Value::Date(_) => Ok(value.clone()),
        Value::Text(_) => temporal::date_days(text(value, ty)?).map(Value::Date),
        _ => {
            let raw = int64(value).ok_or_else(|| refused(value, ty))?;
            temporal::date_from_raw(raw).map(Value::Date)
        }
    }
}

fn time(value: &Value, ty: &CqlType) -> Result<Value, String> {
    match value {
        Value::Time(_) => Ok(value.clone()),
        Value::Text(_) => temporal::time_nanos(text(value, ty)?).map(Value::Time),
        _ => {
            let nanos = int64(value).ok_or_else(|| refused(value, ty))?;
            temporal::time_from_raw(nanos).map(Value::Time)
        }
    }
}

fn inet(value: &Value, ty: &CqlType) -> Result<Value, String> {
    use std::net::IpAddr;
    match value {
        Value::Inet(_) => Ok(value.clone()),
        Value::Text(_) => {
            let s = text(value, ty)?;
            if s.is_empty() {
                return Ok(Value::Empty(EmptyValueType::Inet));
            }
            // Host names are not resolved: CQLite reads files and does no DNS.
            let address: IpAddr = s.parse().map_err(|_| {
                "Unable to make inet address: expected an IPv4 or IPv6 address".to_string()
            })?;
            // `InetAddress.getByName` returns a 4-byte address for `::ffff:a.b.c.d`.
            Ok(match address {
                IpAddr::V4(a) => Value::inet(a.octets().to_vec()),
                IpAddr::V6(a) => match a.to_ipv4_mapped() {
                    Some(v4) => Value::inet(v4.octets().to_vec()),
                    None => Value::inet(a.octets().to_vec()),
                },
            })
        }
        _ => Err(refused(value, ty)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::text(s.to_string())
    }

    #[test]
    fn decimal_keeps_the_scale_of_the_literal() {
        let scale = |s: &str| match parse_decimal(s) {
            Some(Value::Decimal { scale, .. }) => scale,
            other => panic!("{s}: {other:?}"),
        };
        assert_eq!(scale("5.5"), 1);
        assert_eq!(scale("5.50"), 2);
        assert_eq!(scale("1e1"), -1);
        assert_eq!(scale("1.5E-3"), 4);
    }

    #[test]
    fn counter_takes_integers_only() {
        assert_eq!(
            convert(&Value::BigInt(5), &CqlType::Counter),
            Ok(Value::Counter(5))
        );
        assert!(convert(&text("5"), &CqlType::Counter).is_err());
    }

    #[test]
    fn refusals_do_not_echo_the_value() {
        let error = convert(&text("secret"), &CqlType::Int).unwrap_err();
        assert!(!error.contains("secret"), "{error}");
    }

    #[test]
    fn a_collection_column_refuses_a_scalar_literal() {
        let list = CqlType::List(Box::new(CqlType::Int));
        assert!(convert(&Value::BigInt(1), &list).is_err());
        assert!(convert(&Value::List(vec![]), &list).is_ok());
    }
}
