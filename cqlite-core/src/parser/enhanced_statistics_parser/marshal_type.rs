//! Cassandra marshal-type string handling and `ColumnInfo` construction.
//!
//! These helpers convert Cassandra internal `org.apache.cassandra.db.marshal.*`
//! comparator/type strings (as they appear in the SerializationHeader of
//! Statistics.db) into CQL type names, and build the partition/clustering
//! `ColumnInfo` vectors used by schema discovery.

use crate::schema::cql_type_parser::frozen_scalar::validate_marshal_frozen;

/// Extract inner type from parameterized type string with proper parenthesis matching
///
/// Given a string that starts AFTER the opening parenthesis of a wrapper type,
/// returns the content up to (but not including) the matching closing parenthesis.
///
/// Example: For input "ListType(Int32Type))" (after stripping "FrozenType("),
/// returns Some("ListType(Int32Type)") - the content before the MATCHING close paren.
pub(super) fn extract_inner_type(type_with_close_paren: &str) -> Option<&str> {
    let mut depth = 1; // We're already inside one opening paren (the wrapper type)
    for (idx, ch) in type_with_close_paren.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    // Return None if extracted string is empty (malformed input like ")")
                    if idx == 0 {
                        return None;
                    }
                    return Some(&type_with_close_paren[..idx]);
                }
            }
            _ => {}
        }
    }
    None // Unmatched parentheses
}

/// Split a type argument list on top-level commas, ignoring nested parentheses
pub(super) fn split_type_arguments(input: &str) -> Vec<&str> {
    let mut args = Vec::new();
    let mut depth = 0;
    let mut start = 0;
    for (idx, ch) in input.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                if depth > 0 {
                    depth -= 1;
                } else {
                    tracing::warn!(
                        "Unmatched closing parenthesis at position {} in type arguments: '{}'",
                        idx,
                        input
                    );
                }
            }
            ',' if depth == 0 => {
                let part = input[start..idx].trim();
                if !part.is_empty() {
                    args.push(part);
                }
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }

    let tail = input[start..].trim();
    if !tail.is_empty() {
        args.push(tail);
    }

    args
}

/// Strict variant of [`split_type_arguments`] for `TupleType(..)` (issue #4627,
/// roborev round 2): every slot must be non-empty. The lenient splitter drops empty
/// components, so `TupleType(Int32Type,,UTF8Type)` would silently change arity.
/// Cassandra's WRITER (`TypeParser.stringifyTypeParameters`, pinned 5.0.8) joins
/// exactly the printed element types with one `,` and never emits an empty slot, so
/// refusing a leading, trailing, repeated or whitespace-only slot cannot reject a
/// form Cassandra wrote. (Its reader, `getTypeParameters`/`skipBlankAndComma`, is
/// more tolerant, which is why strictness is chosen here rather than inherited.)
/// `Map`/`UDT` callers keep the lenient splitter: they are untouched by this issue.
fn split_tuple_arguments(input: &str) -> crate::error::Result<Vec<&str>> {
    let mut slots: Vec<&str> = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    let mut bounds: Vec<usize> = Vec::new();
    for (idx, ch) in input.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => bounds.push(idx),
            _ => {}
        }
    }
    bounds.push(input.len());
    for end in bounds {
        let slot = input[start..end].trim();
        if slot.is_empty() {
            return Err(crate::error::Error::schema(format!(
                "malformed TupleType arguments '{input}': empty element slot \
                 (leading, trailing or repeated comma)"
            )));
        }
        slots.push(slot);
        start = end + 1;
    }
    Ok(slots)
}

/// Detect whether a clustering comparator class denotes descending order.
///
/// Issue #759: Cassandra encodes a DESC clustering column by wrapping its
/// comparator class in `org.apache.cassandra.db.marshal.ReversedType(...)`.
/// This is the documented, authoritative signal for descending order
/// (definitive guide Ch.7 / Appendix B) — no heuristics. We mirror the
/// leading-paren stripping that `convert_marshal_type_to_cql` performs (the
/// header sometimes prefixes types with `(`), then check for the `ReversedType(`
/// prefix with or without the marshal package namespace.
pub(super) fn is_reversed_comparator(marshal_type: &str) -> bool {
    let mut value = marshal_type.trim();
    // Strip the optional leading wrapping paren(s) the header adds to the
    // top-level type (matches `convert_marshal_type_to_cql`'s normalization).
    while value.starts_with('(') && value.ends_with(')') && value.len() > 2 {
        value = value[1..value.len() - 1].trim();
    }
    // Some accepted header encodings prefix the comparator list with a `[`
    // (e.g. `[org.apache.cassandra.db.marshal.ReversedType(...)`); strip a
    // leading bracket so the ReversedType detection matches that form too
    // (roborev job 43).
    let value = value.trim_start_matches('[').trim_start();
    value.starts_with("org.apache.cassandra.db.marshal.ReversedType(")
        || value.starts_with("ReversedType(")
}

/// ═══ GATE 2 OF 2: the `Statistics.db` SerializationHeader type parser ═══
///
/// [`convert_marshal_type_to_cql`] with the `frozen<scalar>` refusal applied, and
/// THE ONLY WAY OUT OF THIS MODULE for a header type string. The converter itself
/// is private and infallible so that it can recurse; the gate sits here, on the
/// whole string, exactly once — which also means it descends into a
/// `UserType(…)`-bearing string that the converter returns verbatim.
///
/// A `FrozenType(<scalar>)` header is not something a Cassandra writer can emit:
/// the header records `column.type`, and `CQL3Type.Raw::freeze()` throws for every
/// non-collection/tuple/UDT, so no such column can have been declared. Refusing it
/// fail-closed is the no-heuristics answer (#28) — see [`validate_marshal_frozen`]
/// for the citation, the override set, and the corpus census. Issue #4104.
pub(super) fn convert_marshal_type_to_cql_checked(
    marshal_type: &str,
) -> crate::error::Result<String> {
    validate_marshal_frozen(marshal_type)?;
    validate_marshal_tuples(marshal_type)?;
    Ok(convert_marshal_type_to_cql(marshal_type))
}

/// Fail-closed structural check of every `TupleType(..)` claim in a header type
/// (issue #4627, roborev round 1). A string that claims to be a tuple but whose
/// parentheses do not balance, or that has text after the matching `)`, is refused
/// with a schema error: the converter is infallible and would otherwise fall into
/// the scalar fallback and pick a framing (#28). Recurses through the wrappers and
/// collections the converter recurses through; `UserType(..)` is preserved verbatim
/// by the converter and is not descended into here.
fn validate_marshal_tuples(marshal_type: &str) -> crate::error::Result<()> {
    const TUPLE: [&str; 2] = ["org.apache.cassandra.db.marshal.TupleType(", "TupleType("];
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
            "malformed TupleType in SerializationHeader type '{marshal_type}': {why}"
        ))
    };
    for prefix in TUPLE {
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

// REMOVED with #4104's job-119 fix: `convert_marshal_type_to_cql_logged`, which
// answered `None` for a refusal so the marker-search parsers could fold it into
// their "this offset holds no readable header" outcome. That fold WAS the fail-open
// — a refusal became an ordinary failed candidate and the search carried on to the
// empty-schema success. Those parsers now carry `HeaderSchemaError`, so they call
// `convert_marshal_type_to_cql_checked` directly and a refusal keeps both its
// meaning and its message.

/// Convert Cassandra internal marshal type to CQL type name.
///
/// PRIVATE and infallible by design: it recurses, so gating here would re-scan the
/// string at every level. Every caller outside this module goes through
/// [`convert_marshal_type_to_cql_checked`], which is what makes gate 2 unmissable.
fn convert_marshal_type_to_cql(marshal_type: &str) -> String {
    fn strip_wrapping_parens(mut value: &str) -> &str {
        loop {
            // Also strip a leading structural `[` the header may prefix the
            // comparator list with (e.g. `[org...ReversedType(...)`), so the
            // wrapper-prefix checks below match the bracketed form too and the
            // inner CQL type is derived correctly (roborev job 48). This mirrors
            // the same normalization in `is_reversed_comparator`.
            let trimmed = value.trim().trim_start_matches('[').trim_start();
            if trimmed.starts_with('(') && trimmed.ends_with(')') && trimmed.len() > 2 {
                value = &trimmed[1..trimmed.len() - 1];
            } else {
                return trimmed;
            }
        }
    }

    fn strip_namespace(type_name: &str) -> &str {
        type_name.rsplit('.').next().unwrap_or(type_name)
    }

    fn strip_type_suffix(name: &str) -> &str {
        name.trim_end_matches("Type")
    }

    let mut cleaned = strip_wrapping_parens(marshal_type);

    // `TupleType(T1,T2,...)` -> CQL `tuple<t1, t2, ...>` (issue #4627). Cassandra
    // prints a tuple as `getClass().getName() + stringifyTypeParameters(types,
    // true)` (`TupleType.java:557-560`), never wrapped in `FrozenType` because a
    // tuple is implicitly frozen. Handled BEFORE the `UserType` preservation below
    // so a tuple with a UDT element converts element by element (the UDT element
    // keeps its definition verbatim via the recursion). A malformed tuple never
    // reaches here: `validate_marshal_tuples` (gate 2) refuses it first.
    // A composite partition key keeps every component, as `composite<a, b>` (issue #4753).
    for (prefix, kind) in [
        ("org.apache.cassandra.db.marshal.TupleType(", "tuple"),
        ("TupleType(", "tuple"),
        (
            "org.apache.cassandra.db.marshal.CompositeType(",
            "composite",
        ),
    ] {
        if let Some(params_with_close) = cleaned.strip_prefix(prefix) {
            if let Some(inner) = extract_inner_type(params_with_close) {
                let elements: Vec<String> = split_tuple_arguments(inner)
                    .unwrap_or_default()
                    .into_iter()
                    .map(convert_marshal_type_to_cql)
                    .collect();
                return format!("{kind}<{}>", elements.join(", "));
            }
        }
    }

    // Special case: Preserve UserType definitions unchanged
    // UserType contains critical metadata (keyspace, type name, field definitions) that must
    // reach the parser intact. Converting it to a simplified CQL type would lose this information.
    if cleaned.contains("org.apache.cassandra.db.marshal.UserType(") {
        return marshal_type.to_string();
    }

    // Normalize known wrappers by recursively converting inner types
    // Use extract_inner_type() for proper parenthesis matching (fixes nested types)
    for prefix in [
        "org.apache.cassandra.db.marshal.ReversedType(",
        "ReversedType(",
    ] {
        if let Some(params_with_close) = cleaned.strip_prefix(prefix) {
            if let Some(inner) = extract_inner_type(params_with_close) {
                return convert_marshal_type_to_cql(inner);
            }
        }
    }

    for prefix in ["org.apache.cassandra.db.marshal.FrozenType(", "FrozenType("] {
        if let Some(params_with_close) = cleaned.strip_prefix(prefix) {
            if let Some(inner) = extract_inner_type(params_with_close) {
                return format!("frozen<{}>", convert_marshal_type_to_cql(inner));
            }
        }
    }

    for prefix in ["org.apache.cassandra.db.marshal.ListType(", "ListType("] {
        if let Some(params_with_close) = cleaned.strip_prefix(prefix) {
            if let Some(inner) = extract_inner_type(params_with_close) {
                return format!("list<{}>", convert_marshal_type_to_cql(inner));
            }
        }
    }

    for prefix in ["org.apache.cassandra.db.marshal.SetType(", "SetType("] {
        if let Some(params_with_close) = cleaned.strip_prefix(prefix) {
            if let Some(inner) = extract_inner_type(params_with_close) {
                return format!("set<{}>", convert_marshal_type_to_cql(inner));
            }
        }
    }

    // Cassandra 5.0 `VectorType(element , n)` -> CQL `vector<element, n>`
    // (issue #4114). THIS is the conversion the measured `read-sstable` path uses,
    // and before it the vector fell through to the `other => other.to_lowercase()`
    // fallback at the bottom of this function, which SILENTLY produced the junk
    // type string `floattype , 3`. The value was then decoded as a
    // vint-length-prefixed blob and, on Cassandra-written bytes, could be returned
    // WRONG with exit 0 (see `.drive-issue-4114/silent-misdecode-measurement.md`).
    //
    // The dimension must survive this conversion: a fixed-width vector value
    // carries no length prefix and no element count, so `n` is the ONLY thing that
    // makes it parseable (#28 — nothing may be inferred from the bytes). A
    // MALFORMED vector type is deliberately NOT silently degraded either: it is
    // returned in a spelling no decoder claims (`vector<unparseable:…>` never
    // parses as a vector and matches no other type arm), because this function's
    // signature cannot carry an error and inventing a dimension would put a
    // made-up width on the decode path.
    //
    // The probe is THREE-valued (roborev job 109): a malformed `VectorType(`, whose
    // parameter list cannot even be EXTRACTED, used to be indistinguishable from
    // "not a vector" and so reached the lowercase fallback — the very defect above,
    // by a second route. `into_args` folds both malformed states into `Err`.
    match crate::schema::vector_type::marshal_vector_kind(cleaned).into_args(cleaned) {
        Ok(Some(args)) => {
            return format!(
                "vector<{}, {}>",
                convert_marshal_type_to_cql(args.element),
                args.dimension
            )
        }
        Err(e) => {
            tracing::warn!(
                "malformed vector marshal type '{}' in SerializationHeader: {}",
                cleaned,
                e
            );
            // Fail closed, with the type NAMED, in a spelling that (a) still
            // begins `vector<` so the decoder's VECTOR arm intercepts it — anything
            // else would reach the blob fall-through, which is the defect — and (b)
            // can never parse as a vector.
            //
            // (b) is why the `, unparseable-dimension` tail is appended rather than
            // just wrapping `cleaned`: `vector<unparseable:{cleaned}>` alone CAN
            // parse when `cleaned` happens to end in `, <digits>` (measured: a
            // trailing-text VectorType parsed as `vector<…, 4>`). With the tail,
            // every case fails — either the `<`/`>` matcher rejects the brackets, or
            // `cleaned`'s own unclosed bracket leaves NO top-level comma, or the last
            // top-level comma is this one and `unparseable-dimension` is not a
            // decimal dimension.
            return format!("vector<unparseable:{}, unparseable-dimension>", cleaned);
        }
        // Not a vector at all: fall through to the remaining type arms.
        Ok(None) => {}
    }

    for prefix in ["org.apache.cassandra.db.marshal.MapType(", "MapType("] {
        if let Some(params_with_close) = cleaned.strip_prefix(prefix) {
            if let Some(inner) = extract_inner_type(params_with_close) {
                let args = split_type_arguments(inner);
                if args.len() == 2 {
                    let key = convert_marshal_type_to_cql(args[0]);
                    let value = convert_marshal_type_to_cql(args[1]);
                    return format!("map<{}, {}>", key, value);
                } else if args.len() == 1 {
                    let value = convert_marshal_type_to_cql(args[0]);
                    return format!("map<text, {}>", value);
                }
            }
        }
    }

    cleaned = strip_wrapping_parens(cleaned);
    let base = strip_type_suffix(strip_namespace(cleaned)).trim_end_matches(')');

    // Map common types to CQL equivalents
    match base {
        "UTF8" => "text".to_string(),
        "Int32" => "int".to_string(),
        "Integer" => "varint".to_string(),
        "Long" => "bigint".to_string(),
        "Short" => "smallint".to_string(),
        "Byte" => "tinyint".to_string(),
        "SimpleDate" => "date".to_string(),
        "Timestamp" | "Date" => "timestamp".to_string(),
        "Boolean" => "boolean".to_string(),
        "Decimal" => "decimal".to_string(),
        "Float" => "float".to_string(),
        "Double" => "double".to_string(),
        "Bytes" => "blob".to_string(),
        "Ascii" => "ascii".to_string(),
        "InetAddress" => "inet".to_string(),
        "UUID" | "LexicalUUID" => "uuid".to_string(),
        "TimeUUID" | "LegacyTimeUUID" => "timeuuid".to_string(),
        "Duration" => "duration".to_string(),
        "Time" => "time".to_string(),
        "Counter" | "CounterColumn" => "counter".to_string(),
        other => other.to_lowercase(),
    }
}

/// Construct ColumnInfo entries for partition key definitions found in SerializationHeader
pub(super) fn build_partition_key_columns(
    partition_types: &[String],
) -> crate::error::Result<Vec<super::super::header::ColumnInfo>> {
    if partition_types.is_empty() {
        return Ok(Vec::new());
    }

    let total = partition_types.len();
    partition_types
        .iter()
        .enumerate()
        .map(|(idx, marshal_type)| {
            let cql_type = convert_marshal_type_to_cql_checked(marshal_type)?;
            let name = if total == 1 {
                match cql_type.as_str() {
                    "uuid" | "timeuuid" => "id".to_string(),
                    _ => "partition_key".to_string(),
                }
            } else {
                format!("partition_key_{}", idx)
            };

            Ok(super::super::header::ColumnInfo {
                name,
                column_type: cql_type,
                is_primary_key: true,
                key_position: Some(idx as u16),
                is_static: false,
                is_clustering: false,
                clustering_reversed: false,
            })
        })
        .collect()
}

/// Construct ColumnInfo entries for clustering key definitions found in SerializationHeader
pub(super) fn build_clustering_key_columns(
    clustering_types: &[String],
) -> crate::error::Result<Vec<super::super::header::ColumnInfo>> {
    if clustering_types.is_empty() {
        return Ok(Vec::new());
    }

    let total = clustering_types.len();
    clustering_types
        .iter()
        .enumerate()
        .map(|(idx, marshal_type)| {
            // Issue #759: a DESC clustering column is encoded by wrapping its
            // comparator class in `ReversedType(...)`. Detect that authoritative
            // signal here, BEFORE `convert_marshal_type_to_cql` unwraps it, so
            // schema discovery can report `ClusteringOrder::Desc`. The CQL type
            // continues to come from `convert_marshal_type_to_cql`, which strips
            // `ReversedType` so the inner type's deserialization is undisturbed.
            let clustering_reversed = is_reversed_comparator(marshal_type);
            let cql_type = convert_marshal_type_to_cql_checked(marshal_type)?;
            let name = if total == 1 {
                "clustering_key".to_string()
            } else {
                format!("clustering_key_{}", idx)
            };

            Ok(super::super::header::ColumnInfo {
                name,
                column_type: cql_type,
                is_primary_key: true,
                key_position: Some(idx as u16),
                is_static: false,
                is_clustering: true,
                clustering_reversed,
            })
        })
        .collect()
}

/// Build ColumnInfo vectors from parsed type strings.
pub(super) fn build_column_infos(
    partition_types: &[String],
    clustering_types: &[String],
) -> crate::error::Result<(
    Vec<super::super::header::ColumnInfo>,
    Vec<super::super::header::ColumnInfo>,
)> {
    let partition_key_columns = build_partition_key_columns(partition_types)?;
    let clustering_key_columns = build_clustering_key_columns(clustering_types)?;

    tracing::debug!(
        "Constructed ColumnInfo entries from SerializationHeader: {} partition keys, {} clustering keys",
        partition_key_columns.len(),
        clustering_key_columns.len()
    );

    Ok((partition_key_columns, clustering_key_columns))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Issue #759: ReversedType wrapping is the authoritative DESC signal.
    #[test]
    fn test_is_reversed_comparator() {
        // Fully-qualified and short forms both denote DESC.
        assert!(is_reversed_comparator(
            "org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.TimestampType)"
        ));
        assert!(is_reversed_comparator("ReversedType(Int32Type)"));
        // The header sometimes prefixes the top-level type with '(' — still DESC.
        assert!(is_reversed_comparator(
            "(org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.SimpleDateType))"
        ));
        // ...and sometimes with a structural '[' (roborev job 43) — still DESC.
        assert!(is_reversed_comparator(
            "[org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.TimestampType)"
        ));
        assert!(is_reversed_comparator("[ReversedType(Int32Type)"));
        // Non-reversed comparators are ASC.
        assert!(!is_reversed_comparator(
            "org.apache.cassandra.db.marshal.UTF8Type"
        ));
        assert!(!is_reversed_comparator("Int32Type"));
        // ReversedType only counts as the outer wrapper, not nested as an arg.
        assert!(!is_reversed_comparator(
            "org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.Int32Type))"
        ));
    }

    // Issue #759: ReversedType drives ClusteringColumn order without disturbing
    // the inner type's CQL conversion (used for deserialization).
    #[test]
    fn test_build_clustering_key_columns_reversed_order() {
        let clustering_types = vec![
            "org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.TimestampType)".to_string(),
            "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            "org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.Int32Type)".to_string(),
        ];

        let cols = build_clustering_key_columns(&clustering_types)
            .expect("every type here is one Cassandra writes");
        assert_eq!(cols.len(), 3);

        // DESC columns flag clustering_reversed; inner CQL type is preserved.
        assert!(cols[0].clustering_reversed);
        assert_eq!(cols[0].column_type, "timestamp");
        assert!(!cols[1].clustering_reversed);
        assert_eq!(cols[1].column_type, "text");
        assert!(cols[2].clustering_reversed);
        assert_eq!(cols[2].column_type, "int");

        // Never leak the ReversedType wrapper into the resolved CQL type.
        for col in &cols {
            assert!(!col.column_type.contains("Reversed"));
            assert!(col.is_clustering);
        }
    }

    /// Regression (roborev job 48): a bracket-prefixed reversed comparator must
    /// be DESC *and* resolve to the correct inner CQL type (not `timestamptype`).
    #[test]
    fn test_build_clustering_key_columns_bracket_prefixed_reversed() {
        let clustering_types = vec![
            "[org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.TimestampType)"
                .to_string(),
        ];
        let cols = build_clustering_key_columns(&clustering_types)
            .expect("every type here is one Cassandra writes");
        assert_eq!(cols.len(), 1);
        assert!(
            cols[0].clustering_reversed,
            "bracket-prefixed ReversedType is DESC"
        );
        assert_eq!(
            cols[0].column_type, "timestamp",
            "inner CQL type must resolve through the bracket, got {}",
            cols[0].column_type
        );
    }

    #[test]
    fn test_marshal_type_conversion() {
        // Simple types should be converted to CQL names
        assert_eq!(
            convert_marshal_type_to_cql("org.apache.cassandra.db.marshal.Int32Type"),
            "int"
        );
        assert_eq!(
            convert_marshal_type_to_cql("org.apache.cassandra.db.marshal.UTF8Type"),
            "text"
        );
        assert_eq!(
            convert_marshal_type_to_cql("org.apache.cassandra.db.marshal.UUIDType"),
            "uuid"
        );
        assert_eq!(
            convert_marshal_type_to_cql("org.apache.cassandra.db.marshal.TimestampType"),
            "timestamp"
        );
        assert_eq!(
            convert_marshal_type_to_cql("org.apache.cassandra.db.marshal.DecimalType"),
            "decimal"
        );
        assert_eq!(
            convert_marshal_type_to_cql("org.apache.cassandra.db.marshal.SimpleDataType"),
            "simpledata"
        );

        // UserType should be preserved unchanged (contains critical metadata)
        let udt = "org.apache.cassandra.db.marshal.UserType(test_collections,616464726573735f74797065,737472656574:org.apache.cassandra.db.marshal.UTF8Type,63697479:org.apache.cassandra.db.marshal.UTF8Type)";
        assert_eq!(
            convert_marshal_type_to_cql(udt),
            udt,
            "UserType definitions must be preserved to retain keyspace, type name, and field metadata"
        );

        // Frozen UserType should also be preserved
        let frozen_udt = "org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.UserType(test_collections,616464726573735f74797065,737472656574:org.apache.cassandra.db.marshal.UTF8Type))";
        assert!(
            convert_marshal_type_to_cql(frozen_udt).contains("UserType("),
            "UserType inside FrozenType should be preserved"
        );

        // List of frozen UDT should preserve the UserType
        let list_udt = "org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.UserType(test_collections,616464726573735f74797065,737472656574:org.apache.cassandra.db.marshal.UTF8Type)))";
        assert!(
            convert_marshal_type_to_cql(list_udt).contains("UserType("),
            "UserType inside List should be preserved"
        );
    }

    /// Regression, roborev job 109 (issue #4114): a MALFORMED `VectorType` must FAIL
    /// CLOSED here, never reach the `other => other.to_lowercase()` fallback at the
    /// bottom of `convert_marshal_type_to_cql`.
    ///
    /// The probe used to answer `None` for BOTH "not a vector" and "a vector whose
    /// parameter list cannot be extracted", so an unmatched paren fell through and
    /// `org…VectorType(org…FloatType , 3` converted to the junk scalar spelling
    /// `floattype , 3` — which no arm recognises, so the column was decoded as a
    /// vint-length-prefixed BLOB: exactly the framing #4114 removed, restored by a
    /// second route.
    ///
    /// The type strings are literals, not fixture-derived: a malformed type STRING is
    /// a text-parsing question, not a byte-framing one, and Cassandra's writer cannot
    /// emit one (`TypeParser.stringifyVectorParameters` concatenates an `int`), so no
    /// Cassandra-written bytes can express this case.
    #[test]
    fn a_malformed_vector_marshal_type_never_reaches_the_lowercase_fallback() {
        const PKG: &str = "org.apache.cassandra.db.marshal.";
        // The well-formed spelling Cassandra writes still converts, dimension intact.
        assert_eq!(
            convert_marshal_type_to_cql(&format!("{PKG}VectorType({PKG}FloatType , 3)")),
            "vector<float, 3>"
        );

        for malformed in [
            // Unmatched open paren — the case that reached the lowercase fallback.
            format!("{PKG}VectorType({PKG}FloatType , 3"),
            // A `VectorType` claim with no parameter list at all.
            format!("{PKG}VectorType"),
            // Trailing text after the matched close paren.
            format!("{PKG}VectorType({PKG}FloatType , 3) , 4"),
            // Extractable parameters that do not split into (element, dimension).
            format!("{PKG}VectorType({PKG}FloatType)"),
            // A dimension Cassandra rejects at construction (VectorType.java:89-90).
            format!("{PKG}VectorType({PKG}FloatType , 0)"),
        ] {
            let converted = convert_marshal_type_to_cql(&malformed);
            assert!(
                converted.starts_with("vector<unparseable:"),
                "'{malformed}' converted to '{converted}': a malformed vector must \
                 fail closed, not degrade to a spelling the blob arm accepts"
            );
            // And the fail-closed spelling must really be unparseable — no decoder
            // may claim it, or "fail closed" would be a label rather than a property.
            assert!(
                crate::schema::CqlType::parse(&converted).is_err(),
                "the fail-closed spelling '{converted}' must not parse as any type"
            );
        }
    }
}

#[cfg(test)]
mod tuple_header_tests_4627 {
    use super::convert_marshal_type_to_cql_checked as conv;

    const M: &str = "org.apache.cassandra.db.marshal.";

    /// Strings are verbatim from a Cassandra 5.0.8 `Statistics.db` (fixture
    /// `test-data/fixtures/issue_4627`). Before #4627 a tuple converted to the junk
    /// type `uuidtype` (the text after the last '.').
    #[test]
    fn tuple_header_type_converts_to_a_cql_tuple() {
        let flat = format!("{M}TupleType({M}Int32Type,{M}UTF8Type,{M}UUIDType)");
        assert_eq!(conv(&flat).unwrap(), "tuple<int, text, uuid>");
        let nested = format!("{M}TupleType({M}Int32Type,{M}TupleType({M}UTF8Type,{M}UUIDType))");
        assert_eq!(conv(&nested).unwrap(), "tuple<int, tuple<text, uuid>>");
        let in_list = format!("{M}ListType({M}TupleType({M}Int32Type,{M}UTF8Type))");
        assert_eq!(conv(&in_list).unwrap(), "list<tuple<int, text>>");
    }

    #[test]
    fn tuple_with_a_udt_element_converts_elementwise() {
        let udt = format!("{M}FrozenType({M}UserType(ks,7474,61:{M}Int32Type))");
        let t = format!("{M}TupleType({M}Int32Type,{udt})");
        assert_eq!(conv(&t).unwrap(), format!("tuple<int, {udt}>"));
    }

    #[test]
    fn malformed_tuple_is_refused_not_framed() {
        let unmatched = format!("{M}TupleType({M}Int32Type,{M}UTF8Type");
        assert!(
            conv(&unmatched).is_err(),
            "unmatched paren must fail closed"
        );
        let trailing = format!("{M}TupleType({M}Int32Type,{M}UTF8Type)garbage");
        assert!(conv(&trailing).is_err(), "trailing text must fail closed");
        let nested = format!("{M}ListType({M}TupleType({M}Int32Type)x)");
        assert!(
            conv(&nested).is_err(),
            "nested trailing text must fail closed"
        );
    }

    #[test]
    fn tuple_with_an_empty_slot_is_refused() {
        for bad in [
            format!("{M}TupleType({M}Int32Type,,{M}UTF8Type)"),
            format!("{M}TupleType(,{M}Int32Type)"),
            format!("{M}TupleType({M}Int32Type,)"),
            format!("{M}TupleType({M}Int32Type, ,{M}UTF8Type)"),
        ] {
            assert!(conv(&bad).is_err(), "must fail closed: {bad}");
        }
    }

    #[test]
    fn malformed_tuple_inside_a_vector_is_refused() {
        let bad = format!("{M}VectorType({M}TupleType({M}Int32Type,,{M}UTF8Type) , 3)");
        assert!(conv(&bad).is_err(), "{bad}");
        let good = format!("{M}VectorType({M}TupleType({M}Int32Type,{M}UTF8Type) , 3)");
        assert!(conv(&good).is_ok());
    }

    #[test]
    fn unterminated_wrapper_around_a_tuple_is_refused() {
        for bad in [
            format!("{M}ListType({M}TupleType({M}Int32Type"),
            format!("{M}MapType({M}UTF8Type,{M}TupleType({M}Int32Type"),
            format!("{M}FrozenType({M}TupleType({M}Int32Type"),
            format!("{M}VectorType({M}TupleType({M}Int32Type,{M}UTF8Type) , 3"),
            format!("{M}ListType({M}TupleType({M}Int32Type))x"),
        ] {
            assert!(conv(&bad).is_err(), "must fail closed: {bad}");
        }
    }
}
