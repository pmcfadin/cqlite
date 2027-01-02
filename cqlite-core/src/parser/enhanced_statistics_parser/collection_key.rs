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
