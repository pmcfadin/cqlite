//! The structural tuple check of gate 2 (see `marshal_type`).

use super::marshal_type::{extract_inner_type, split_tuple_arguments, split_type_arguments};

/// Fail-closed structural check of every `TupleType(..)` claim in a header type
/// (issue #4627, roborev round 1). A string that claims to be a tuple but whose
/// parentheses do not balance, or that has text after the matching `)`, is refused
/// with a schema error: the converter is infallible and would otherwise fall into
/// the scalar fallback and pick a framing (#28). Recurses through the wrappers and
/// collections the converter recurses through; `UserType(..)` is preserved verbatim
/// by the converter and is not descended into here.
pub(super) fn validate_marshal_tuples(marshal_type: &str) -> crate::error::Result<()> {
    // Both are converted element by element, so both refuse an empty element slot.
    const ELEMENTWISE: [&str; 4] = [
        "org.apache.cassandra.db.marshal.TupleType(",
        "TupleType(",
        "org.apache.cassandra.db.marshal.CompositeType(",
        "CompositeType(",
    ];
    const WRAP: [&str; 10] = [
        "org.apache.cassandra.db.marshal.ReversedType(",
        "ReversedType(",
        "org.apache.cassandra.db.marshal.FrozenType(",
        "FrozenType(",
        "org.apache.cassandra.db.marshal.ListType(",
        "ListType(",
        "org.apache.cassandra.db.marshal.SetType(",
        "SetType(",
        "org.apache.cassandra.db.marshal.MapType(",
        "MapType(",
    ];
    let mut value = marshal_type.trim().trim_start_matches('[').trim_start();
    while value.starts_with('(') && value.ends_with(')') && value.len() > 2 {
        value = value[1..value.len() - 1].trim();
    }
    let malformed = |why: &str| {
        crate::error::Error::schema(format!(
            "malformed TupleType or CompositeType in SerializationHeader type '{marshal_type}': {why}"
        ))
    };
    for prefix in ELEMENTWISE {
        if let Some(rest) = value.strip_prefix(prefix) {
            let inner =
                extract_inner_type(rest).ok_or_else(|| malformed("unbalanced parentheses"))?;
            if rest.len() != inner.len() + 1 {
                return Err(malformed("trailing text after the closing parenthesis"));
            }
            return split_tuple_arguments(inner)?
                .into_iter()
                .try_for_each(validate_marshal_tuples);
        }
    }
    // Same container set the converter recurses through: Vector (element) ...
    match crate::schema::vector_type::marshal_vector_kind(value).into_args(value) {
        Ok(Some(args)) => return validate_marshal_tuples(args.element),
        Ok(None) => {}
        // A malformed vector is spelled fail-closed by the converter itself; only a
        // tuple claim inside it is refused here (it can no longer be located).
        Err(_) if value.contains("TupleType(") => {
            return Err(malformed(
                "unterminated or malformed VectorType around a tuple",
            ));
        }
        Err(_) => {}
    }
    // ... and the single-parameter / map wrappers. A recognised wrapper whose
    // parameter list does not close, or that has text after the matching `)`,
    // fails closed: it can hide a tuple claim.
    for prefix in WRAP {
        if let Some(rest) = value.strip_prefix(prefix) {
            let inner =
                extract_inner_type(rest).ok_or_else(|| malformed("unbalanced parentheses"))?;
            if rest.len() != inner.len() + 1 {
                return Err(malformed("trailing text after the closing parenthesis"));
            }
            return split_type_arguments(inner)
                .into_iter()
                .try_for_each(validate_marshal_tuples);
        }
    }
    Ok(())
}
