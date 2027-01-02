//! The type comparison of `compact`'s table selection (see `compact_schema`): both sides become
//! one [`CqlType`] tree, with a UDT's name and fields, and are compared node by node.

use cqlite_core::schema::cql_parser::parse_create_type;
use cqlite_core::schema::CqlType;
use cqlite_core::storage::write_engine::merge::parse_header_marshal_type;

const MARSHAL: &str = "org.apache.cassandra.db.marshal.";

/// One `CREATE TYPE` of the schema file, names as Cassandra stores them.
pub(crate) struct DeclaredUdt {
    keyspace: Option<String>,
    name: String,
    fields: Vec<(String, String)>,
}

/// Unquoted identifiers fold to lowercase.
fn folded(statement: &str, identifier: &str) -> String {
    let bare = identifier.trim_matches('"');
    if statement.contains(&format!("\"{bare}\"")) {
        bare.to_string()
    } else {
        bare.to_lowercase()
    }
}

/// The type a `CREATE TYPE` statement declares; `None` when it does not parse, which leaves the
/// name undeclared.
pub(super) fn declared_udt(statement: &str, file_keyspace: Option<&str>) -> Option<DeclaredUdt> {
    let (_, (name, keyspace, fields)) = parse_create_type(statement).ok()?;
    Some(DeclaredUdt {
        keyspace: keyspace
            .map(|k| folded(statement, &k))
            .or_else(|| file_keyspace.map(str::to_string)),
        name: folded(statement, &name),
        fields: fields
            .into_iter()
            .map(|(field, data_type)| (folded(statement, &field), data_type))
            .collect(),
    })
}

fn unset(keyspace: &str) -> bool {
    matches!(keyspace, "" | "unknown" | "default")
}

/// Replace each UDT name with its definition in `keyspace`; a name with none stays a
/// [`CqlType::Custom`], which no header UDT equals.
pub(super) fn resolve(
    parsed: CqlType,
    keyspace: &str,
    types: &[DeclaredUdt],
    depth: usize,
) -> CqlType {
    let inner = |t: CqlType| resolve(t, keyspace, types, depth + 1);
    let boxed = |t: Box<CqlType>| Box::new(inner(*t));
    match parsed {
        CqlType::Custom(spelled) => {
            let name = spelled.strip_prefix("udt:").unwrap_or(&spelled);
            let (qualifier, name) = match name.rsplit_once('.') {
                Some((q, n)) => (Some(q.trim_matches('"')), n),
                None => (None, name),
            };
            let name = match name.strip_prefix('"') {
                Some(quoted) => quoted.trim_end_matches('"').to_string(),
                None => name.to_lowercase(),
            };
            let here = |k: &str| unset(keyspace) || k.eq_ignore_ascii_case(keyspace);
            let found = types.iter().find(|t| {
                t.name == name
                    && qualifier.is_none_or(here)
                    && t.keyspace.as_deref().is_none_or(here)
            });
            // Cassandra has no recursive types; the bound is against a file that claims one.
            match found {
                Some(udt) if depth < 16 => CqlType::Udt(
                    udt.name.clone(),
                    udt.fields
                        .iter()
                        .map(|(field, data_type)| {
                            let parsed = CqlType::parse(data_type)
                                .unwrap_or_else(|_| CqlType::Custom(data_type.clone()));
                            (field.clone(), inner(parsed))
                        })
                        .collect(),
                ),
                _ => CqlType::Custom(spelled),
            }
        }
        CqlType::Frozen(t) => CqlType::Frozen(boxed(t)),
        CqlType::List(t) => CqlType::List(boxed(t)),
        CqlType::Set(t) => CqlType::Set(boxed(t)),
        CqlType::Map(k, v) => CqlType::Map(boxed(k), boxed(v)),
        CqlType::Tuple(ts) => CqlType::Tuple(ts.into_iter().map(inner).collect()),
        CqlType::Vector(t, n) => CqlType::Vector(boxed(t), n),
        other => other,
    }
}

/// `frozen<>` matters only outermost (nested types are always frozen) and `varchar` is `text`.
pub(super) fn normalize(parsed: CqlType, nested: bool) -> CqlType {
    let inner = |t: Box<CqlType>| Box::new(normalize(*t, true));
    match parsed {
        CqlType::Frozen(t) => match normalize(*t, true) {
            t if nested || matches!(t, CqlType::Tuple(_) | CqlType::Vector(..)) => t,
            t => CqlType::Frozen(Box::new(t)),
        },
        CqlType::Varchar => CqlType::Text,
        CqlType::List(t) => CqlType::List(inner(t)),
        CqlType::Set(t) => CqlType::Set(inner(t)),
        CqlType::Map(k, v) => CqlType::Map(inner(k), inner(v)),
        CqlType::Tuple(ts) => CqlType::Tuple(ts.into_iter().map(|t| normalize(t, true)).collect()),
        CqlType::Vector(t, n) => CqlType::Vector(inner(t), n),
        CqlType::Udt(name, fields) => CqlType::Udt(
            name,
            fields
                .into_iter()
                .map(|(field, t)| (field, normalize(t, true)))
                .collect(),
        ),
        other => other,
    }
}

/// A header's type: a marshal string where it holds a UDT, whose keyspace must be `keyspace`
/// (Cassandra has no cross-keyspace types), else the CQL spelling.
pub(super) fn held_type(held: &str, keyspace: &str) -> Option<CqlType> {
    if !held.starts_with(MARSHAL) {
        return CqlType::parse(held).ok().map(|t| normalize(t, false));
    }
    let foreign = held
        .split(&format!("{MARSHAL}UserType("))
        .skip(1)
        .any(|args| {
            let named = args.split(',').next().unwrap_or_default().trim();
            !unset(keyspace) && !named.eq_ignore_ascii_case(keyspace)
        });
    // It orders unlike the `uuid` it would be declared as (`compact_schema::compatible`).
    if foreign || held.contains(&format!("{MARSHAL}LexicalUUIDType")) {
        return None;
    }
    parse_header_marshal_type(held)
        .ok()
        .map(|t| normalize(t, false))
}

pub(super) fn holds_udt(t: &CqlType) -> bool {
    match t {
        CqlType::Udt(..) => true,
        CqlType::Frozen(t) | CqlType::List(t) | CqlType::Set(t) | CqlType::Vector(t, _) => {
            holds_udt(t)
        }
        CqlType::Map(k, v) => holds_udt(k) || holds_udt(v),
        CqlType::Tuple(ts) => ts.iter().any(holds_udt),
        _ => false,
    }
}

/// `t` without its UDT field names.
pub(super) fn unnamed(t: CqlType) -> CqlType {
    let boxed = |t: Box<CqlType>| Box::new(unnamed(*t));
    match t {
        CqlType::Udt(name, fields) => CqlType::Udt(
            name,
            fields
                .into_iter()
                .map(|(_, t)| (String::new(), unnamed(t)))
                .collect(),
        ),
        CqlType::Frozen(t) => CqlType::Frozen(boxed(t)),
        CqlType::List(t) => CqlType::List(boxed(t)),
        CqlType::Set(t) => CqlType::Set(boxed(t)),
        CqlType::Vector(t, n) => CqlType::Vector(boxed(t), n),
        CqlType::Map(k, v) => CqlType::Map(boxed(k), boxed(v)),
        CqlType::Tuple(ts) => CqlType::Tuple(ts.into_iter().map(unnamed).collect()),
        other => other,
    }
}

/// `held` is `declared`, or, with `widen`, differs only by `ascii` read as `text` inside
/// collections (`UTF8Type.isCompatibleWith`). A UDT's fields are matched by position and type:
/// `ALTER TYPE .. RENAME` changes their names and no byte. A header UDT may have fewer trailing
/// fields than the declared one: `ALTER TYPE .. ADD` after the input was written.
pub(super) fn agrees(held: &CqlType, declared: &CqlType, widen: bool) -> bool {
    use CqlType::{Ascii, Frozen, List, Map, Set, Text, Tuple, Udt, Vector};
    match (held, declared) {
        (Ascii, Text) => widen,
        (List(h), List(d)) | (Set(h), Set(d)) | (Frozen(h), Frozen(d)) => agrees(h, d, widen),
        (Map(hk, hv), Map(dk, dv)) => agrees(hk, dk, widen) && agrees(hv, dv, widen),
        (Udt(hn, hf), Udt(dn, df)) => {
            hn == dn
                && hf.len() <= df.len()
                && hf
                    .iter()
                    .zip(df)
                    .all(|((_, h), (_, d))| agrees(h, d, false))
        }
        (Tuple(h), Tuple(d)) => {
            h.len() == d.len() && h.iter().zip(d).all(|(h, d)| agrees(h, d, false))
        }
        (Vector(h, hn), Vector(d, dn)) => hn == dn && agrees(h, d, false),
        _ => held == declared,
    }
}
