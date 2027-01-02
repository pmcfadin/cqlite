//! The partition-key types of the inputs' `SerializationHeader`s (issue #4753).
//!
//! A key is written back as the bytes it was read, so every input must type them alike, and the
//! output header must say what they are. The one way Cassandra 5.0.8 lets a UDT used in a
//! partition key change is `ALTER TYPE .. RENAME` (`AlterTypeStatement.AddField` refuses such a
//! type, and `AlterField` refuses any), which changes no byte: the field names then come from the
//! schema, as in the headers Cassandra writes from the live schema.

use super::*;
use crate::schema::UdtRegistry;
use std::path::{Path, PathBuf};

const USER_TYPE: &str = "UserType(";

/// One input's `Data.db` and its partition-key component types.
struct KeyTypes {
    data_db: PathBuf,
    types: Vec<String>,
}

fn key_types(inputs: &InputStats) -> Vec<KeyTypes> {
    inputs
        .iter()
        .filter_map(|input| {
            let stats = input.statistics().ok()?;
            let types = match stats.serialization_header_partition_keys.as_slice() {
                [only] => match only
                    .column_type
                    .strip_prefix("composite<")
                    .and_then(|s| s.strip_suffix('>'))
                {
                    Some(inner) => split_components(inner),
                    None => vec![only.column_type.as_str()],
                },
                many => many.iter().map(|c| c.column_type.as_str()).collect(),
            };
            Some(KeyTypes {
                data_db: input.path().to_path_buf(),
                types: types.into_iter().map(str::to_string).collect(),
            })
        })
        .collect()
}

/// `a, b<c, d>` at its top-level commas; marshal parentheses nest too.
fn split_components(list: &str) -> Vec<&str> {
    let (mut depth, mut start, mut parts) = (0i32, 0, Vec::new());
    for (i, c) in list.char_indices() {
        match c {
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(list[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(list[start..].trim());
    parts
}

/// `marshal` with each UDT field name replaced by `rename(keyspace, type, field count, position,
/// name)`; all names are the header's hex.
fn map_field_names(
    marshal: &str,
    rename: &dyn Fn(&str, &str, usize, usize, &str) -> String,
) -> String {
    let parameterised = marshal
        .split_once('(')
        .and_then(|(head, rest)| Some((head, rest.strip_suffix(')')?)));
    let Some((head, inner)) = parameterised.filter(|_| marshal.contains(USER_TYPE)) else {
        return marshal.to_string();
    };
    let arguments = split_components(inner);
    let mapped: Vec<String> =
        match arguments.as_slice() {
            [keyspace, name, fields @ ..] if head.ends_with("UserType") => {
                let renamed = fields.iter().enumerate().map(|(position, field)| {
                    match field.split_once(':') {
                        Some((hex, held)) => format!(
                            "{}:{}",
                            rename(keyspace, name, fields.len(), position, hex),
                            map_field_names(held, rename)
                        ),
                        None => (*field).to_string(),
                    }
                });
                [(*keyspace).to_string(), (*name).to_string()]
                    .into_iter()
                    .chain(renamed)
                    .collect()
            }
            all => all.iter().map(|a| map_field_names(a, rename)).collect(),
        };
    // Cassandra prints a vector's parameters as `<type> , <n>`.
    let separator = if head.ends_with("VectorType") {
        " , "
    } else {
        ","
    };
    format!("{head}({})", mapped.join(separator))
}

/// What decides how the bytes of a component are read: UDT field names do not, and `ascii`,
/// `text` and `blob` read the same bytes.
fn layout(marshal: &str) -> String {
    match marshal {
        "ascii" | "text" | "blob" => "bytes".to_string(),
        _ => map_field_names(marshal, &|_, _, _, _, _| String::new()),
    }
}

/// Refuse inputs whose partition keys are not typed alike, naming two that differ.
fn require_one_layout(inputs: &[KeyTypes]) -> Result<()> {
    let Some((first, rest)) = inputs.split_first() else {
        return Ok(());
    };
    let layouts = |k: &KeyTypes| k.types.iter().map(|t| layout(t)).collect::<Vec<_>>();
    let expected = layouts(first);
    match rest.iter().find(|other| layouts(other) != expected) {
        None => Ok(()),
        Some(other) => Err(differ(first, other, "the key bytes would be read two ways")),
    }
}

fn differ(a: &KeyTypes, b: &KeyTypes, why: &str) -> Error {
    let name = |p: &Path| p.display().to_string();
    Error::schema(format!(
        "refused: the inputs type their partition key differently, {why}: ({}) in {} and ({}) in {}",
        a.types.join(", "),
        name(&a.data_db),
        b.types.join(", "),
        name(&b.data_db)
    ))
}

/// Refuse inputs whose partition-key types differ in a way that changes how key bytes are read.
/// For the CLI, which must say so before it compares any input with a schema.
#[doc(hidden)]
pub fn require_one_partition_key_layout(inputs: &[PathBuf]) -> Result<()> {
    require_one_layout(&key_types(&InputStats::resolve(inputs)))
}

/// The field names the registry gives a header UDT; the header's own where it has no such type,
/// or spells the same name in another case (Cassandra folds unquoted names).
fn declared_name(
    registry: &UdtRegistry,
    keyspace: &str,
    udt_hex: &str,
    count: usize,
    position: usize,
    field_hex: &str,
) -> String {
    let decoded = |h: &str| hex::decode(h).ok().and_then(|b| String::from_utf8(b).ok());
    decoded(udt_hex)
        .and_then(|udt| registry.get_udt(keyspace, &udt))
        .filter(|udt| udt.fields.len() == count)
        .and_then(|udt| udt.fields.get(position))
        .filter(|field| {
            !decoded(field_hex).is_some_and(|held| held.eq_ignore_ascii_case(&field.name))
        })
        .map_or_else(|| field_hex.to_string(), |field| hex::encode(&field.name))
}

/// `marshal` with the field names the registry declares for its UDTs.
pub(super) fn with_declared_names(marshal: &str, registry: &UdtRegistry) -> String {
    map_field_names(marshal, &|ks, udt, count, position, field| {
        declared_name(registry, ks, udt, count, position, field)
    })
}

/// Give each partition-key column holding a UDT the exact `UserType(..)` marshal of the inputs'
/// headers, as the regular UDT columns get (#929): the output header is rendered from the schema,
/// and a UDT name alone does not render to the type the key bytes are. Refuses inputs that type
/// the key differently, that differ in field names with no declared type to settle them, or
/// whose key has another number of columns than the schema's.
pub(crate) fn apply_udt_key_marshals(
    schema: &mut TableSchema,
    inputs: &InputStats,
    registry: Option<&UdtRegistry>,
) -> Result<()> {
    let held = key_types(inputs);
    require_one_layout(&held)?;
    let rendered = |k: &KeyTypes| -> Vec<String> {
        k.types
            .iter()
            .map(|t| registry.map_or_else(|| t.clone(), |r| with_declared_names(t, r)))
            .collect()
    };
    // The least input, so the result does not depend on the order they are given in.
    let Some(first) = held.iter().min_by(|a, b| a.types.cmp(&b.types)) else {
        return Ok(());
    };
    let marshals = rendered(first);
    if let Some(other) = held.iter().find(|other| rendered(other) != marshals) {
        if marshals.iter().any(|m| m.contains(USER_TYPE)) {
            return Err(differ(
                first,
                other,
                "their field names differ and no declared type settles which to write",
            ));
        }
    }
    // No recorded key type leaves nothing to compare.
    if !marshals.is_empty() && marshals.len() != schema.partition_keys.len() {
        return Err(Error::schema(format!(
            "refused: {} has {} partition key column(s), the schema {}",
            first.data_db.display(),
            marshals.len(),
            schema.partition_keys.len()
        )));
    }
    for key in &mut schema.partition_keys {
        let Some(marshal) = marshals.get(key.position).filter(|m| m.contains(USER_TYPE)) else {
            continue;
        };
        key.data_type = marshal.clone();
        if let Some(column) = schema.columns.iter_mut().find(|c| c.name == key.name) {
            column.data_type = marshal.clone();
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "key_types_tests.rs"]
mod tests;
