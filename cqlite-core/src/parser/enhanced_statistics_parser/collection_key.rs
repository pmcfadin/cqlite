//! The set element or map key type of a marshal-spelled collection, as CQL.

use super::marshal_type::{
    convert_marshal_type_to_cql_checked, extract_inner_type, split_type_arguments,
};

/// The CQL type of a marshal-spelled set's element or map's key. The one
/// argument is converted on its own: the converter keeps a whole type that holds
/// a `UserType(..)` verbatim, which would hide the key of `map<int, udt>`.
pub(crate) fn marshal_collection_key_to_cql(marshal_type: &str) -> Option<String> {
    let rest = marshal_type.strip_prefix("org.apache.cassandra.db.marshal.")?;
    let rest = rest
        .strip_prefix("SetType(")
        .or_else(|| rest.strip_prefix("MapType("))?;
    let key = *split_type_arguments(extract_inner_type(rest)?).first()?;
    convert_marshal_type_to_cql_checked(key.trim()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The writer orders set elements and map keys by this type, so the marshal classes of
    /// `varint` and of the legacy date must not read as `int` and `date` (#4753).
    #[test]
    fn varint_and_legacy_date_keys_keep_their_types() {
        const M: &str = "org.apache.cassandra.db.marshal.";
        for (class, expected) in [("IntegerType", "varint"), ("DateType", "timestamp")] {
            for collection in [
                format!("{M}SetType({M}{class})"),
                format!("{M}MapType({M}{class},{M}UTF8Type)"),
            ] {
                assert_eq!(
                    marshal_collection_key_to_cql(&collection).as_deref(),
                    Some(expected),
                    "{collection}"
                );
            }
        }
    }
}
