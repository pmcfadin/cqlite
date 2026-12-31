//! Declared-type value encoding for vector-bearing columns (issue #4764), and the schemas the
//! writer refuses to write (issues #4764, #4765).
//!
//! The rest of the writer encodes a [`Value`] by its variant. A `vector<e, n>` is read as a
//! `Value::List`, so that rule writes it as a list. Any column whose declared type contains a
//! vector is therefore encoded here, driven by the declared type, into the exact bytes of
//! `VectorType` (`db/marshal/VectorType.java`, 5.0.8): the packed elements when the element type
//! has a fixed length, else `[unsigned vint length][bytes]` per element. No element count. A type
//! or value this module cannot match exactly is an error, never another format.

use super::*;
use std::borrow::Cow;
use std::cmp::Ordering;

use crate::storage::sstable::reader::parsing::row_decoder::V5CompressedLegacyParser;
use crate::types::UdtValue;

/// Cheap gate, without allocating: does this declared type mention a vector at all?
fn mentions_vector(data_type: &str) -> bool {
    data_type
        .as_bytes()
        .windows(6)
        .any(|w| w.eq_ignore_ascii_case(b"vector"))
}

/// The declared type, when it contains a vector; `None` leaves the column to the existing paths.
/// `data_type` is either CQL (`vector<float, 3>`) or the `SerializationHeader` marshal string.
fn vector_bearing_type(data_type: &str) -> Result<Option<CqlType>> {
    if !mentions_vector(data_type) {
        return Ok(None);
    }
    let parsed = if data_type.trim_start().starts_with("org.apache.cassandra.") {
        V5CompressedLegacyParser::parse_cassandra_type(data_type)?
    } else {
        CqlType::parse(data_type)?
    };
    Ok(contains_vector(&parsed).then_some(parsed))
}

fn contains_vector(ty: &CqlType) -> bool {
    match ty {
        CqlType::Vector(..) => true,
        CqlType::List(t) | CqlType::Set(t) | CqlType::Frozen(t) => contains_vector(t),
        CqlType::Map(k, v) => contains_vector(k) || contains_vector(v),
        CqlType::Tuple(types) => types.iter().any(contains_vector),
        CqlType::Udt(_, fields) => fields.iter().any(|(_, t)| contains_vector(t)),
        _ => false,
    }
}

fn unfrozen(ty: &CqlType) -> &CqlType {
    match ty {
        CqlType::Frozen(inner) => unfrozen(inner),
        other => other,
    }
}

/// `AbstractType::valueLengthIfFixed`, `None` for a variable-length type.
fn fixed_len(ty: &CqlType) -> Option<usize> {
    match unfrozen(ty) {
        CqlType::Boolean => Some(1),
        CqlType::Int | CqlType::Float => Some(4),
        CqlType::BigInt | CqlType::Double | CqlType::Timestamp => Some(8),
        CqlType::Uuid | CqlType::TimeUuid => Some(16),
        CqlType::Vector(element, n) => fixed_len(element)?.checked_mul(*n),
        _ => None,
    }
}

/// Whether a simple cell of this column carries no length prefix
/// (a top-level vector of a fixed-length element type).
pub(super) fn is_fixed_width_vector(data_type: &str) -> bool {
    matches!(
        vector_bearing_type(data_type),
        Ok(Some(ty)) if matches!(unfrozen(&ty), CqlType::Vector(..)) && fixed_len(&ty).is_some()
    )
}

fn mismatch(ty: &CqlType, value: &Value) -> Error {
    Error::InvalidInput(format!(
        "cannot write value {value:?} as declared type {ty:?}: the writer encodes a vector-bearing \
         type only from a value that matches it exactly (issue #4764)"
    ))
}

/// Append `[i32 length][bytes]`, the framing of frozen collection, tuple and UDT components.
fn push_i32_framed(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    out.extend_from_slice(&len_as_i32(bytes.len())?.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

/// Serialized order of frozen set elements / map keys of declared type `ty`.
fn sort_keys<T>(ty: &CqlType, items: &mut [T], key: impl Fn(&T) -> &Value) -> Result<()> {
    if items.len() < 2 {
        return Ok(());
    }
    match unfrozen(ty) {
        // `VectorType.compareCustom`: element by element, in the element type's order.
        CqlType::Vector(element, _)
            if matches!(
                unfrozen(element),
                CqlType::TinyInt
                    | CqlType::SmallInt
                    | CqlType::Int
                    | CqlType::BigInt
                    | CqlType::Float
                    | CqlType::Double
                    | CqlType::Text
                    | CqlType::Ascii
                    | CqlType::Varchar
                    | CqlType::Blob
            ) =>
        {
            items.sort_by(|a, b| match (key(a), key(b)) {
                (Value::List(x), Value::List(y)) => x
                    .iter()
                    .zip(y)
                    .map(|(x, y)| compare_collection_elements(x, y))
                    .find(|o| *o != Ordering::Equal)
                    .unwrap_or(Ordering::Equal),
                (x, y) => compare_collection_elements(x, y),
            });
            Ok(())
        }
        other if contains_vector(other) => Err(Error::unsupported_format(format!(
            "cannot order the elements of a set or map keyed by {other:?} as Cassandra does \
             (issue #4764)"
        ))),
        _ => {
            items.sort_by(|a, b| compare_collection_elements(key(a), key(b)));
            Ok(())
        }
    }
}

/// The serialized bytes of `value` as declared type `ty`.
fn encode(ty: &CqlType, value: &Value) -> Result<Vec<u8>> {
    let value = match value {
        Value::Frozen(inner) => inner.as_ref(),
        other => other,
    };
    let mut out = Vec::new();
    match (unfrozen(ty), value) {
        (CqlType::Vector(element, n), Value::List(items)) if items.len() == *n => {
            let width = fixed_len(element);
            for item in items {
                let bytes = encode(element, item)?;
                match width {
                    Some(w) if w == bytes.len() => {}
                    Some(_) => return Err(mismatch(element, item)),
                    None => encode_unsigned(bytes.len() as u64, &mut out),
                }
                out.extend_from_slice(&bytes);
            }
        }
        (CqlType::List(element), Value::List(items)) => {
            out.extend_from_slice(&len_as_i32(items.len())?.to_be_bytes());
            for item in items {
                push_i32_framed(&mut out, &encode(element, item)?)?;
            }
        }
        (CqlType::Set(element), Value::Set(items)) => {
            let mut ordered: Vec<&Value> = items.iter().collect();
            sort_keys(element, &mut ordered, |v| v)?;
            out.extend_from_slice(&len_as_i32(ordered.len())?.to_be_bytes());
            for item in ordered {
                push_i32_framed(&mut out, &encode(element, item)?)?;
            }
        }
        (CqlType::Map(key_type, value_type), Value::Map(entries)) => {
            let mut ordered: Vec<&(Value, Value)> = entries.iter().collect();
            sort_keys(key_type, &mut ordered, |e| &e.0)?;
            out.extend_from_slice(&len_as_i32(ordered.len())?.to_be_bytes());
            for (key, val) in ordered {
                push_i32_framed(&mut out, &encode(key_type, key)?)?;
                push_i32_framed(&mut out, &encode(value_type, val)?)?;
            }
        }
        (CqlType::Tuple(types), Value::Tuple(fields)) if fields.len() <= types.len() => {
            for (field_type, field) in types.iter().zip(fields) {
                match field {
                    Value::Null => out.extend_from_slice(&(-1i32).to_be_bytes()),
                    field => push_i32_framed(&mut out, &encode(field_type, field)?)?,
                }
            }
        }
        (CqlType::Udt(_, fields), Value::Udt(udt)) => {
            reject_unknown_fields(fields, udt)?;
            for (name, field_type) in fields {
                match udt_field(udt, name) {
                    None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(field) => push_i32_framed(&mut out, &encode(field_type, field)?)?,
                }
            }
        }
        (scalar, value) => {
            let matches = matches!(
                (scalar, value),
                (CqlType::Boolean, Value::Boolean(_))
                    | (CqlType::TinyInt, Value::TinyInt(_))
                    | (CqlType::SmallInt, Value::SmallInt(_))
                    | (CqlType::Int, Value::Integer(_))
                    | (CqlType::BigInt, Value::BigInt(_))
                    | (CqlType::Float, Value::Float32(_))
                    | (CqlType::Double, Value::Float(_))
                    | (CqlType::Decimal, Value::Decimal { .. })
                    | (
                        CqlType::Text | CqlType::Ascii | CqlType::Varchar,
                        Value::Text(_)
                    )
                    | (CqlType::Blob, Value::Blob(_))
                    | (CqlType::Timestamp, Value::Timestamp(_))
                    | (CqlType::Date, Value::Date(_))
                    | (CqlType::Time, Value::Time(_))
                    | (CqlType::Uuid | CqlType::TimeUuid, Value::Uuid(_))
                    | (CqlType::Inet, Value::Inet(_))
                    | (CqlType::Duration, Value::Duration { .. })
                    | (CqlType::Varint, Value::Varint(_))
            );
            if !matches {
                return Err(mismatch(scalar, value));
            }
            serialize_value_into(value, &mut out)?;
        }
    }
    Ok(out)
}

fn udt_field<'a>(udt: &'a UdtValue, name: &str) -> Option<&'a Value> {
    udt.fields
        .iter()
        .find(|f| f.name == name)
        .and_then(|f| f.value.as_ref())
        .filter(|v| !matches!(v, Value::Null))
}

fn reject_unknown_fields(declared: &[(String, CqlType)], udt: &UdtValue) -> Result<()> {
    match udt
        .fields
        .iter()
        .find(|f| !declared.iter().any(|(name, _)| *name == f.name))
    {
        Some(f) => Err(Error::InvalidInput(format!(
            "UDT field '{}' is not declared by the column type (issue #4764)",
            f.name
        ))),
        None => Ok(()),
    }
}

fn blob(bytes: Vec<u8>) -> Value {
    Value::Blob(bytes.into())
}

/// A single-cell value of a vector-bearing column as its final bytes; `None` when the column
/// has no vector. Nulls and tombstones pass through.
pub(super) fn encode_vector_cell(data_type: &str, value: &Value) -> Result<Option<Value>> {
    let Some(ty) = vector_bearing_type(data_type)? else {
        return Ok(None);
    };
    let unwrapped = match value {
        Value::Frozen(inner) => inner.as_ref(),
        other => other,
    };
    Ok(Some(match unwrapped {
        Value::Null | Value::Tombstone(_) => value.clone(),
        // Already-serialized bytes: the compaction reader hands a frozen collection of UDTs
        // back this way, and it is written through unchanged. A vector itself is accepted
        // pre-encoded only when its fixed width matches.
        Value::Blob(bytes)
            if !matches!(unfrozen(&ty), CqlType::Vector(..))
                || fixed_len(&ty) == Some(bytes.len()) =>
        {
            unwrapped.clone()
        }
        _ => blob(encode(&ty, value)?),
    }))
}

/// A whole multi-cell value of a vector-bearing column, with every element / field pre-encoded.
/// The collection shape is kept, so the per-cell writer frames it as before.
pub(super) fn encode_vector_elements<'a>(
    data_type: &str,
    value: &'a Value,
) -> Result<Cow<'a, Value>> {
    let Some(ty) = vector_bearing_type(data_type)? else {
        return Ok(Cow::Borrowed(value));
    };
    // The set/map cell writers order by the values handed to them, which are bytes once
    // encoded; byte order is not `VectorType` order.
    let unorderable = |key_type: &CqlType, len: usize| contains_vector(key_type) && len > 1;
    let refuse = || {
        Err(Error::unsupported_format(
            "writing several vector-bearing set elements or map keys as one value is not \
             supported (issue #4764)",
        ))
    };
    let encoded = match (unfrozen(&ty), value) {
        (CqlType::List(element), Value::List(items)) => Value::List(
            items
                .iter()
                .map(|v| encode(element, v).map(blob))
                .collect::<Result<_>>()?,
        ),
        (CqlType::Set(element), Value::Set(items)) if contains_vector(element) => {
            if unorderable(element, items.len()) {
                return refuse();
            }
            Value::Set(
                items
                    .iter()
                    .map(|v| encode(element, v).map(blob))
                    .collect::<Result<_>>()?,
            )
        }
        (CqlType::Map(key_type, value_type), Value::Map(entries)) => {
            if unorderable(key_type, entries.len()) {
                return refuse();
            }
            Value::Map(
                entries
                    .iter()
                    .map(|(k, v)| {
                        let k = if contains_vector(key_type) {
                            blob(encode(key_type, k)?)
                        } else {
                            k.clone()
                        };
                        Ok((k, blob(encode(value_type, v)?)))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        (CqlType::Udt(_, fields), Value::Udt(udt)) => {
            reject_unknown_fields(fields, udt)?;
            let mut udt = udt.clone();
            for field in &mut udt.fields {
                let declared = fields.iter().find(|(name, _)| *name == field.name);
                if let (Some((_, field_type)), Some(v)) = (declared, &field.value) {
                    if !matches!(v, Value::Null) {
                        field.value = Some(blob(encode(field_type, v)?));
                    }
                }
            }
            Value::Udt(udt)
        }
        (ty, value) => return Err(mismatch(ty, value)),
    };
    Ok(Cow::Owned(encoded))
}

/// The value bytes of one preserved multi-cell element of a vector-bearing column: a list
/// element, a map value, or the UDT field named by the `cell_path` field index.
pub(super) fn encode_vector_element_value(
    data_type: &str,
    cell_path: &[u8],
    value: &Value,
) -> Result<Option<Value>> {
    let Some(ty) = vector_bearing_type(data_type)? else {
        return Ok(None);
    };
    let element = match unfrozen(&ty) {
        CqlType::List(element) => element.as_ref(),
        CqlType::Map(_, v) => v.as_ref(),
        CqlType::Udt(_, fields) => cell_path
            .try_into()
            .ok()
            .map(|bytes| i16::from_be_bytes(bytes) as usize)
            .and_then(|index| fields.get(index))
            .map(|(_, t)| t)
            .ok_or_else(|| {
                Error::InvalidInput(format!("UDT cell path {cell_path:?} names no field"))
            })?,
        // A set member lives in its cell path, which is preserved verbatim.
        _ => return Ok(None),
    };
    Ok(Some(blob(encode(element, value)?)))
}

/// Refuse a table the writer would silently corrupt, before anything is written.
pub(crate) fn refuse_unwritable_schema(schema: &TableSchema) -> Result<()> {
    // A counter is read as its total, so a rewrite would store that total in place of the
    // `CounterContext` (ids, clocks, shards) Cassandra reconciles by (issue #4765).
    let counters: Vec<&str> = schema
        .columns
        .iter()
        .filter(|c| {
            let t = c.data_type.trim();
            t.eq_ignore_ascii_case("counter") || t.ends_with("CounterColumnType")
        })
        .map(|c| c.name.as_str())
        .collect();
    if !counters.is_empty() {
        return Err(Error::unsupported_format(format!(
            "writing counter table {}.{} is not supported (counter column(s): {}): CQLite keeps \
             only a counter's total, and writing it would destroy the counter context. Nothing \
             was written (issue #4765)",
            schema.keyspace,
            schema.table,
            counters.join(", ")
        )));
    }
    // Vector primary-key components are read as variable-length or refused; never write them.
    let vector_key = schema
        .partition_keys
        .iter()
        .map(|k| (&k.name, &k.data_type))
        .chain(
            schema
                .clustering_keys
                .iter()
                .map(|k| (&k.name, &k.data_type)),
        )
        .find(|(_, data_type)| mentions_vector(data_type));
    if let Some((name, data_type)) = vector_key {
        return Err(Error::unsupported_format(format!(
            "writing table {}.{} is not supported: primary-key column {name} has type \
             {data_type} (issue #4764)",
            schema.keyspace, schema.table
        )));
    }
    Ok(())
}

/// The write path's admission check, run before a mutation reaches the WAL: a mutation the
/// writer would refuse at flush must not be accepted.
pub(crate) fn refuse_unwritable_mutation(schema: &TableSchema, mutation: &Mutation) -> Result<()> {
    use crate::storage::write_engine::mutation::CellOperation;
    refuse_unwritable_schema(schema)?;
    refuse_unwritable_clustering(schema, mutation)?;
    for op in &mutation.operations {
        if let CellOperation::Write { column, value }
        | CellOperation::WriteWithTtl { column, value, .. } = op
        {
            if let Some(c) = schema.columns.iter().find(|c| c.name == *column) {
                encode_vector_cell(&c.data_type, value)?;
            }
        }
    }
    Ok(())
}

/// Encode every clustering key the mutation carries, as flush would (#4779).
fn refuse_unwritable_clustering(schema: &TableSchema, mutation: &Mutation) -> Result<()> {
    use crate::storage::write_engine::mutation::ClusteringBound;
    let bounds = mutation
        .range_tombstones
        .iter()
        .flat_map(|rt| [&rt.start, &rt.end])
        .filter_map(|bound| match bound {
            ClusteringBound::Inclusive(k) | ClusteringBound::Exclusive(k) => Some(k),
            ClusteringBound::Bottom | ClusteringBound::Top => None,
        });
    for key in mutation.clustering_key.iter().chain(bounds) {
        if key.columns.iter().any(|(_, v)| matches!(v, Value::Null)) {
            return Err(Error::InvalidInput(
                "a clustering column cannot be null".to_string(),
            ));
        }
        serialize_clustering_prefix_to_vec(key, schema)?;
    }
    Ok(())
}
