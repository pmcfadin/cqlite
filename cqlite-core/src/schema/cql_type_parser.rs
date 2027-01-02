//! CQL type-string parsing for [`CqlType`].
//!
//! Houses [`CqlType::parse`] and its `split_top_level_types` helper, along with
//! the small inherent accessors (`fixed_size`, `is_collection`). Extracted from
//! `schema/mod.rs` (issue #1134, source-split doctrine) with no behavior change.

use super::vector_type::cql_vector_kind;
use super::CqlType;
use crate::error::{Error, Result};
use frozen_scalar::{frozen_inner_supports_freezing, refuse_frozen_scalar_cql};
use std::borrow::Cow;

/// Stack space for [`lowercase_type_name`]: every primitive type name, and most
/// declared types, fit.
pub(crate) type TypeNameBuf = [u8; 64];

/// Exactly `name.to_lowercase()`, without allocating for ordinary type names.
///
/// A schema keeps a type as it was written (`text` or `TEXT`), and these names are
/// matched per column and per value. An already-lowercase name is borrowed, an ASCII
/// name that fits is lowered into `buf`, and anything else takes `str::to_lowercase`,
/// which is Unicode-aware.
pub(crate) fn lowercase_type_name<'a>(name: &'a str, buf: &'a mut TypeNameBuf) -> Cow<'a, str> {
    if name
        .bytes()
        .all(|b| b.is_ascii() && !b.is_ascii_uppercase())
    {
        return Cow::Borrowed(name);
    }
    if name.is_ascii() {
        if let Some(lowered) = buf.get_mut(..name.len()) {
            lowered.copy_from_slice(name.as_bytes());
            lowered.make_ascii_lowercase();
            if let Ok(lowered) = std::str::from_utf8(lowered) {
                return Cow::Borrowed(lowered);
            }
        }
    }
    Cow::Owned(name.to_lowercase())
}

/// Defines `primitive_from_name` and `PRIMITIVE_NAMES` from one list of spellings,
/// so [`MAX_PRIMITIVE_NAME_LEN`] always covers every name the match accepts.
macro_rules! primitive_names {
    ($($($name:literal)|+ => $variant:ident,)+) => {
        /// Every primitive spelling the parser accepts, aliases included.
        const PRIMITIVE_NAMES: &[&str] = &[$($($name),+),+];

        /// The primitive type `name` spells, in any letter case, or `None`. `name` is
        /// already trimmed.
        fn primitive_from_name(name: &str) -> Option<CqlType> {
            // Every level of a composite asks this, so refuse what cannot match before
            // lowercasing it. No non-ASCII name can match: the only non-ASCII character
            // that lowercases to ASCII is U+212A KELVIN SIGN (`k`), and no name has a `k`.
            if name.len() > MAX_PRIMITIVE_NAME_LEN || !name.is_ascii() {
                return None;
            }
            let mut buf: TypeNameBuf = [0; 64];
            match &*lowercase_type_name(name, &mut buf) {
                $($($name)|+ => Some(CqlType::$variant),)+
                _ => None,
            }
        }
    };
}

primitive_names! {
    "boolean" | "bool" => Boolean,
    "tinyint" => TinyInt,
    "smallint" => SmallInt,
    "int" | "integer" => Int,
    "bigint" | "long" => BigInt,
    "counter" => Counter,
    "float" => Float,
    "double" => Double,
    "decimal" => Decimal,
    "text" | "varchar" => Text,
    "ascii" => Ascii,
    "blob" => Blob,
    "timestamp" => Timestamp,
    "date" => Date,
    "time" => Time,
    "uuid" => Uuid,
    "timeuuid" => TimeUuid,
    "inet" => Inet,
    "duration" => Duration,
    "varint" => Varint,
}

/// Byte length of the longest name in [`PRIMITIVE_NAMES`].
const MAX_PRIMITIVE_NAME_LEN: usize = {
    let mut max = 0;
    let mut i = 0;
    while i < PRIMITIVE_NAMES.len() {
        if PRIMITIVE_NAMES[i].len() > max {
            max = PRIMITIVE_NAMES[i].len();
        }
        i += 1;
    }
    max
};

/// Maximum allowed CQL type nesting depth. Mirrors
/// [`crate::parser::complex_types::ComplexTypeParser`] (`max_depth = 32`).
///
/// Without this bound, a hostile or malformed schema with pathological nesting
/// (e.g. `frozen<` × 50_000) recurses until the thread stack overflows and,
/// under `panic = "abort"`, aborts the whole process instead of returning an
/// error (issue #1690). The guard is `depth > MAX_NESTING_DEPTH`, where `depth`
/// is 0 for the outermost type and increments once per nesting level. A leaf
/// reached at exactly depth 32 (i.e. 32 levels of collection/frozen nesting) is
/// therefore the last allowed depth; a 33rd level returns `Err`.
const MAX_NESTING_DEPTH: usize = 32;

/// The `frozen<T>` FREEZABILITY rule — one rule, both spellings (issue #4104).
///
/// A CHILD of this module rather than a sibling under `schema`, and the reason is
/// the campsite ratchet, not taxonomy: `schema/mod.rs` is 1627 lines — 827 OVER
/// the 800-line source threshold — so it may not grow by even the one `mod` line,
/// and splitting it is out of scope for #4104 (epic #1116). The siting is not
/// arbitrary either: [`CqlType::parse`] is the rule's first consumer and the CQL
/// half of the gate, so the rule sits with the parser that enforces it. Its second
/// consumer, the `Statistics.db` SerializationHeader type parser, reaches it as
/// `crate::schema::cql_type_parser::frozen_scalar::validate_marshal_frozen` —
/// which is why `schema/mod.rs` declares this module `pub(crate)` (a MODIFIED
/// line, not an added one). Precedent for restructuring rather than opting out of
/// the ratchet: `row_decoder::frozen_map`'s header.
/// # NO `#[path]` — IT PUT THE CHILD TESTS FILE BEYOND THE #1714 GUARD
/// This was `#[path = "frozen_scalar.rs"]` over a file at `schema/`. That
/// compiled, but rustc and the gate's `issue_1714_mod_reachability` walker
/// derive a `#[path]`-loaded module's CHILD directory differently: rustc uses
/// the path'd file's own dir (`schema/`), the walker uses `<dir>/<stem>/`
/// (`schema/frozen_scalar/`, guard line 456-461 — "any other file owns the
/// `<stem>/` subdirectory"). So the child tests file was reachable to rustc and
/// an ORPHAN to the walker, which FAILed `core-tests` claiming it "compiles
/// nowhere, is linted nowhere, is tested nowhere" while all 14 of its tests were
/// passing in that same run.
///
/// No placement satisfies both while ANY `#[path]` is in the chain, so the whole
/// chain is now CONVENTIONAL: this module lives in `cql_type_parser/` (the dir
/// this non-`mod.rs` file owns) and its tests in `cql_type_parser/frozen_scalar/`.
/// Zero `#[path]` attributes, so the two resolvers cannot diverge here again.
/// The walker's disagreement with rustc is a real defect but is NOT this issue's
/// to fix — and a shared guard cannot certify its own change from a lane.
pub(crate) mod frozen_scalar;

impl CqlType {
    fn split_top_level_types(type_str: &str) -> Result<Vec<&str>> {
        let mut parts = Vec::new();
        let mut depth = 0usize;
        let mut start = 0usize;

        for (index, ch) in type_str.char_indices() {
            match ch {
                '<' => depth += 1,
                '>' => {
                    if depth == 0 {
                        return Err(Error::schema(format!(
                            "Invalid nested type syntax: {}",
                            type_str
                        )));
                    }
                    depth -= 1;
                }
                ',' if depth == 0 => {
                    parts.push(type_str[start..index].trim());
                    start = index + ch.len_utf8();
                }
                _ => {}
            }
        }

        if depth != 0 {
            return Err(Error::schema(format!(
                "Unbalanced nested type syntax: {}",
                type_str
            )));
        }

        parts.push(type_str[start..].trim());
        Ok(parts.into_iter().filter(|part| !part.is_empty()).collect())
    }

    /// Parse CQL type string into structured type
    pub fn parse(type_str: &str) -> Result<Self> {
        #[cfg(test)]
        crate::schema::work_counters::record_parse_call();
        Self::parse_with_depth(type_str, 0)
    }

    /// Recursive body of [`CqlType::parse`], threading the current nesting
    /// `depth` so recursion is bounded at [`MAX_NESTING_DEPTH`] (issue #1690).
    /// `depth` is 0 at the top level and increments by one for each nested type.
    fn parse_with_depth(type_str: &str, depth: usize) -> Result<Self> {
        if depth > MAX_NESTING_DEPTH {
            return Err(Error::schema(format!(
                "type nesting too deep (max {})",
                MAX_NESTING_DEPTH
            )));
        }

        let type_str = type_str.trim();

        // A primitive name has no parameters, so none of the arms below can match
        // it: answer the common case first.
        if let Some(primitive) = primitive_from_name(type_str) {
            return Ok(primitive);
        }

        // CQL type keywords are case-insensitive (`SET<TEXT>` == `set<text>`),
        // so match collection/frozen/tuple prefixes case-insensitively. Matching
        // only lowercase here previously left uppercase collections to fall
        // through to a bare `Custom("SET<TEXT>")`, which both broke type-aware
        // handling and confused UDT-reference validation (roborev job 51).
        fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
            s.get(..prefix.len())
                .filter(|head| head.eq_ignore_ascii_case(prefix))
                .map(|_| &s[prefix.len()..])
        }

        // ═══ GATE 1 OF 2: `frozen<>` IS NOT DECLARABLE OVER A SCALAR ═══
        //
        // `CQL3Type.Raw::freeze()` is the base implementation and does nothing but
        // throw ("frozen<> is only allowed on collections, tuples, and user-defined
        // types"), and the grammar routes every `frozen<…>` through it — so a
        // `frozen<scalar>` column, map key, element or UDT field cannot exist and
        // there are no Cassandra-written bytes for one. The rule, its citation and
        // the corpus census live in ONE place (`schema::frozen_scalar`), shared with
        // the SerializationHeader gate; issue #4104.
        //
        // Sited HERE, at the metadata entry point, and never in a decoder: the
        // refusal is upstream of decode by design.
        if let Some(inner) = strip_prefix_ci(type_str, "frozen<") {
            if let Some(inner) = inner.strip_suffix('>') {
                let parsed = Self::parse_with_depth(inner, depth + 1)?;
                if !frozen_inner_supports_freezing(&parsed) {
                    return Err(refuse_frozen_scalar_cql(type_str, inner.trim()));
                }
                return Ok(CqlType::Frozen(Box::new(parsed)));
            }
        }

        // Handle collection types
        if let Some(inner) = strip_prefix_ci(type_str, "list<") {
            if let Some(inner) = inner.strip_suffix('>') {
                return Ok(CqlType::List(Box::new(Self::parse_with_depth(
                    inner,
                    depth + 1,
                )?)));
            }
        }

        if let Some(inner) = strip_prefix_ci(type_str, "set<") {
            if let Some(inner) = inner.strip_suffix('>') {
                return Ok(CqlType::Set(Box::new(Self::parse_with_depth(
                    inner,
                    depth + 1,
                )?)));
            }
        }

        if let Some(inner) = strip_prefix_ci(type_str, "map<") {
            if let Some(inner) = inner.strip_suffix('>') {
                let parts = Self::split_top_level_types(inner)?;
                if parts.len() != 2 {
                    return Err(Error::schema(format!("Invalid map type: {}", type_str)));
                }
                return Ok(CqlType::Map(
                    Box::new(Self::parse_with_depth(parts[0].trim(), depth + 1)?),
                    Box::new(Self::parse_with_depth(parts[1].trim(), depth + 1)?),
                ));
            }
        }

        // Handle tuple types
        if let Some(inner) = strip_prefix_ci(type_str, "tuple<") {
            if let Some(inner) = inner.strip_suffix('>') {
                let parts = Self::split_top_level_types(inner)?;
                let mut types = Vec::new();
                for part in parts {
                    types.push(Self::parse_with_depth(part.trim(), depth + 1)?);
                }
                return Ok(CqlType::Tuple(types));
            }
        }

        // Handle `vector<element, n>` (Cassandra 5.0; `CQL3Type.java:589,:938`).
        //
        // Sited BEFORE the UDT/primitive fall-through: `vector` is not a reserved
        // word, so without this arm `vector<float, 3>` fell to `Custom(...)` and
        // the declared dimension — the only thing that makes a fixed-width vector
        // value parseable — was lost. The two parameters are parsed by the ONE
        // shared rule (`schema::vector_type`), so a malformed dimension is refused
        // BY NAME here rather than degraded to a `Custom` string.
        // A malformed vector — `vector<` whose parameters do not terminate, or do not
        // split into (element, dimension) — is an ERROR here, never a fall-through to
        // the UDT/`Custom` arms below, which would restore the blob framing #4114
        // removed (roborev job 109). `NotAVector` still falls through, because an
        // unparameterised `vector` can legitimately be a UDT name.
        if let Some(args) = cql_vector_kind(type_str).into_args(type_str)? {
            return Ok(CqlType::Vector(
                Box::new(Self::parse_with_depth(args.element, depth + 1)?),
                args.dimension,
            ));
        }

        // Handle UDT types - format: udt_name or keyspace.udt_name. A primitive name
        // in any letter case was already returned above.
        if type_str
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '.')
            && !type_str.chars().all(|c| c.is_ascii_lowercase())
        {
            // This might be a UDT name - store as custom type for now
            // Full validation requires UDT registry context
            return Ok(CqlType::Custom(format!("udt:{}", type_str)));
        }

        Ok(CqlType::Custom(type_str.to_string()))
    }

    /// Get the expected byte size for fixed-size types
    pub fn fixed_size(&self) -> Option<usize> {
        match self {
            CqlType::Boolean => Some(1),
            CqlType::TinyInt => Some(1),
            CqlType::SmallInt => Some(2),
            CqlType::Int => Some(4),
            CqlType::BigInt => Some(8),
            CqlType::Counter => Some(8),
            CqlType::Float => Some(4),
            CqlType::Double => Some(8),
            CqlType::Timestamp => Some(8),
            CqlType::Date => Some(4),
            CqlType::Time => Some(8),
            CqlType::Uuid | CqlType::TimeUuid => Some(16),
            CqlType::Inet => Some(16), // IPv6, IPv4 is variable
            // Variable size types
            CqlType::Text
            | CqlType::Ascii
            | CqlType::Varchar
            | CqlType::Blob
            | CqlType::Decimal
            | CqlType::Duration
            | CqlType::Varint => None,
            // Collections and complex types are variable
            CqlType::List(_)
            | CqlType::Set(_)
            | CqlType::Map(_, _)
            | CqlType::Tuple(_)
            | CqlType::Udt(_, _) => None,
            CqlType::Frozen(inner) => inner.fixed_size(),
            // `VectorType.java:94-96`: a vector is fixed-width IFF its element is,
            // and then its width is `element_width * dimension`. A variable-width
            // element (e.g. `vector<text, 3>`) inherits
            // `AbstractType.VARIABLE_LENGTH` and is `None` here. `checked_mul` so a
            // declared dimension can never wrap into a plausible-looking width.
            // NOTE the element width comes from `cassandra_fixed_element_width`, NOT
            // from `element.fixed_size()` (roborev job 111): `fixed_size()` answers a
            // different question and reports TinyInt/SmallInt/Date/Time/Inet as fixed
            // when Cassandra frames them variable, so deriving a vector's framing from
            // it made e.g. `vector<tinyint, 3>` claim a fixed width Cassandra would
            // not use. See that function's header for why the pre-existing
            // `fixed_size()` disagreement is left alone rather than re-plumbed here.
            CqlType::Vector(element, dimension) => {
                super::vector_type::cassandra_fixed_element_width(element)
                    .and_then(|width| super::vector_type::vector_byte_width(width, *dimension))
            }
            CqlType::Custom(_) => None,
        }
    }

    /// Check if this type is a collection
    pub fn is_collection(&self) -> bool {
        matches!(
            self,
            CqlType::List(_) | CqlType::Set(_) | CqlType::Map(_, _)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cql_type_parsing() {
        assert_eq!(CqlType::parse("text").unwrap(), CqlType::Text);
        assert_eq!(CqlType::parse("bigint").unwrap(), CqlType::BigInt);

        match CqlType::parse("list<int>").unwrap() {
            CqlType::List(inner) => assert_eq!(*inner, CqlType::Int),
            _ => panic!("Expected List type"),
        }

        match CqlType::parse("map<text, bigint>").unwrap() {
            CqlType::Map(key, value) => {
                assert_eq!(*key, CqlType::Text);
                assert_eq!(*value, CqlType::BigInt);
            }
            _ => panic!("Expected Map type"),
        }

        match CqlType::parse("tuple<text, list<int>, map<text, text>>").unwrap() {
            CqlType::Tuple(fields) => {
                assert_eq!(fields.len(), 3);
                assert_eq!(fields[0], CqlType::Text);
                assert_eq!(fields[1], CqlType::List(Box::new(CqlType::Int)));
                assert_eq!(
                    fields[2],
                    CqlType::Map(Box::new(CqlType::Text), Box::new(CqlType::Text))
                );
            }
            _ => panic!("Expected Tuple type"),
        }
    }

    /// Regression for #1160: CQL type names are case-insensitive in Cassandra,
    /// so mixed/upper-case primitives must resolve to their primitive variant
    /// rather than leaking through the UDT-detection branch as
    /// `Custom("udt:...")`. `varint` was previously missing from the
    /// `is_primitive` guard, so only its upper/mixed-case spellings regressed.
    #[test]
    fn test_uppercase_primitives_are_not_udts() {
        // The exact regression case from #1160.
        assert_eq!(CqlType::parse("VARINT").unwrap(), CqlType::Varint);
        assert_eq!(CqlType::parse("Varint").unwrap(), CqlType::Varint);
        assert_eq!(CqlType::parse("varint").unwrap(), CqlType::Varint);

        // Spot-check other spellings to lock the case-insensitive contract and
        // guard against future `is_primitive`/`match`-arm drift.
        assert_eq!(CqlType::parse("INT").unwrap(), CqlType::Int);
        assert_eq!(CqlType::parse("BigInt").unwrap(), CqlType::BigInt);
        assert_eq!(CqlType::parse("TEXT").unwrap(), CqlType::Text);
        assert_eq!(CqlType::parse("UUID").unwrap(), CqlType::Uuid);
        assert_eq!(CqlType::parse("Duration").unwrap(), CqlType::Duration);

        // A genuine UDT reference must still be treated as one.
        assert_eq!(
            CqlType::parse("MyType").unwrap(),
            CqlType::Custom("udt:MyType".to_string())
        );
    }

    /// Issue #1690 (P0 safety): a hostile/malformed schema with pathological
    /// nesting must NOT stack-overflow (which under `panic = "abort"` aborts the
    /// whole process). It must return `Err` instead. The recursion is bounded at
    /// [`MAX_NESTING_DEPTH`], so this errors long before the stack is exhausted.
    ///
    /// The leaf is `list<int>` so the `Err` can only be the DEPTH guard: a
    /// `frozen<int>` leaf would also error, but from the #4104 frozen-scalar
    /// refusal, which would make this test pass without testing the guard.
    #[test]
    fn test_adversarial_deep_nesting_returns_err_not_abort() {
        let s = "frozen<".repeat(50_000) + "list<int>" + &">".repeat(50_000);
        assert!(
            CqlType::parse(&s).is_err(),
            "pathological nesting must return Err, not abort"
        );
    }

    /// The depth bound is exact: a leaf reached at depth == [`MAX_NESTING_DEPTH`]
    /// (i.e. `MAX_NESTING_DEPTH` levels of `frozen<...>` around a leaf) is the
    /// last allowed depth and must still parse to the identical `CqlType` it did
    /// before the guard existed; one level deeper must error.
    ///
    /// # The leaf is `list<int>`, and it has to be (#4104)
    /// `frozen<int>` is not declarable CQL (`CQL3Type.Raw::freeze()` throws —
    /// `cassandra-5.0.8:src/java/org/apache/cassandra/cql3/CQL3Type.java:647-651`)
    /// and is refused by this parser, so a frozen-scalar leaf would make BOTH
    /// halves of this test pass for the wrong reason. `list<int>` is a legal frozen
    /// inner, and the collection itself costs one level — so `MAX_NESTING_DEPTH - 1`
    /// frozen layers put the `int` leaf at exactly `MAX_NESTING_DEPTH`, the last
    /// allowed depth.
    #[test]
    fn test_nesting_depth_boundary_is_exact() {
        // The leaf `int` lands at depth MAX_NESTING_DEPTH: last allowed. Must parse
        // and produce the unchanged nested structure (Frozen x31 around List(Int)).
        let depth = MAX_NESTING_DEPTH; // 32 — the last allowed nesting level.
        let frozens = depth - 1; // the `list<...>` level costs the 32nd.
        let ok_str = "frozen<".repeat(frozens) + "list<int>" + &">".repeat(frozens);
        let mut parsed =
            CqlType::parse(&ok_str).expect("nesting at the depth bound must still parse");

        let mut frozen_levels = 0usize;
        while let CqlType::Frozen(inner) = parsed {
            parsed = *inner;
            frozen_levels += 1;
        }
        assert_eq!(
            frozen_levels, frozens,
            "all frozen levels must be preserved"
        );
        assert_eq!(
            parsed,
            CqlType::List(Box::new(CqlType::Int)),
            "the leaf type must be unchanged"
        );

        // One level deeper: the leaf lands at MAX_NESTING_DEPTH + 1. Must error with
        // a clear message, and the message is what distinguishes the DEPTH guard
        // from any other refusal.
        let bad_str = "frozen<".repeat(frozens + 1) + "list<int>" + &">".repeat(frozens + 1);
        let err = CqlType::parse(&bad_str).expect_err("one level past the bound must error");
        let msg = err.to_string();
        assert!(
            msg.contains("nesting") || msg.contains("deep"),
            "error message must mention nesting/depth, got: {msg}"
        );
    }

    /// The name resolution before it stopped allocating, kept as the reference: a
    /// `to_lowercase()` copy matched against the names, then the UDT/custom arms.
    fn reference_resolve_name(name: &str) -> CqlType {
        match name.to_lowercase().as_str() {
            "boolean" | "bool" => CqlType::Boolean,
            "tinyint" => CqlType::TinyInt,
            "smallint" => CqlType::SmallInt,
            "int" | "integer" => CqlType::Int,
            "bigint" | "long" => CqlType::BigInt,
            "counter" => CqlType::Counter,
            "float" => CqlType::Float,
            "double" => CqlType::Double,
            "decimal" => CqlType::Decimal,
            "text" | "varchar" => CqlType::Text,
            "ascii" => CqlType::Ascii,
            "blob" => CqlType::Blob,
            "timestamp" => CqlType::Timestamp,
            "date" => CqlType::Date,
            "time" => CqlType::Time,
            "uuid" => CqlType::Uuid,
            "timeuuid" => CqlType::TimeUuid,
            "inet" => CqlType::Inet,
            "duration" => CqlType::Duration,
            "varint" => CqlType::Varint,
            _ if name
                .chars()
                .all(|c| c.is_alphanumeric() || c == '_' || c == '.')
                && !name.chars().all(|c| c.is_ascii_lowercase()) =>
            {
                CqlType::Custom(format!("udt:{name}"))
            }
            _ => CqlType::Custom(name.to_string()),
        }
    }

    #[test]
    fn name_resolution_matches_the_to_lowercase_reference() {
        let mut names: Vec<String> = [
            "",
            "address",
            "Address",
            "ks.Address",
            "my-custom",
            "json",
            "intx",
            "xint",
            "in t",
            "timestamps",
            "TimestampX",
            "org.apache.cassandra.db.marshal.Int32Type",
            "list<int",
        ]
        .map(String::from)
        .to_vec();
        for name in PRIMITIVE_NAMES {
            names.push(name.to_string());
            names.push(name.to_uppercase());
            names.push(name[..1].to_uppercase() + &name[1..]);
            // Characters where Unicode and ASCII folding differ, in every position:
            // KELVIN SIGN, I WITH DOT ABOVE, LONG S, ANGSTROM SIGN, capital sigma.
            for special in ['\u{212A}', '\u{130}', '\u{17F}', '\u{212B}', '\u{3A3}'] {
                for at in 0..=name.len() {
                    names.push(format!("{}{special}{}", &name[..at], &name[at..]));
                    if at < name.len() {
                        names.push(format!("{}{special}{}", &name[..at], &name[at + 1..]));
                    }
                }
            }
        }
        for name in &names {
            let want = reference_resolve_name(name);
            for spelling in [name.clone(), format!(" {name}\t\n")] {
                assert_eq!(CqlType::parse(&spelling).unwrap(), want, "{spelling:?}");
            }
        }
    }

    #[test]
    fn lowercase_type_name_equals_to_lowercase() {
        let at = |len: usize| "A".repeat(len);
        for name in [
            "",
            "int",
            "INT",
            "frozen<list<int>>",
            "Map<Text, Int>",
            "\u{212A}",
            "\u{e9}",
            "\u{c9}",
            "\u{130}nt",
            "O\u{3A3}",
            &at(63),
            &at(64),
            &at(65),
        ] {
            let mut buf: TypeNameBuf = [0; 64];
            let lowered = lowercase_type_name(name, &mut buf);
            assert_eq!(lowered, name.to_lowercase(), "{name:?}");
            // Only a non-ASCII or over-long name is copied to the heap.
            let in_place = name.is_ascii() && (name.len() <= 64 || name == name.to_lowercase());
            assert_eq!(matches!(lowered, Cow::Borrowed(_)), in_place, "{name:?}");
        }
    }

    /// Case, whitespace and error text through the nested arms.
    #[test]
    fn nested_types_keep_case_whitespace_and_error_behaviour() {
        assert_eq!(
            CqlType::parse(" FROZEN<MAP< Text , frozen<Address> >> ").unwrap(),
            CqlType::Frozen(Box::new(CqlType::Map(
                Box::new(CqlType::Text),
                Box::new(CqlType::Frozen(Box::new(CqlType::Custom(
                    "udt:Address".to_string()
                )))),
            )))
        );
        let message = |s: &str| CqlType::parse(s).unwrap_err().to_string();
        assert!(message("MAP<Int>").ends_with("Invalid map type: MAP<Int>"));
        assert!(message("Frozen< INT >").contains("Frozen< INT >"));
        // The depth guard still answers before the name is looked at.
        let deep =
            "list<".repeat(MAX_NESTING_DEPTH + 1) + "int" + &">".repeat(MAX_NESTING_DEPTH + 1);
        assert!(message(&deep).contains("type nesting too deep (max 32)"));
    }

    /// The facts the early refusal in `primitive_from_name` rests on: no accepted name
    /// is over the limit, and none could be spelled with a non-ASCII character.
    #[test]
    fn early_refusal_cannot_exclude_a_primitive() {
        for name in PRIMITIVE_NAMES {
            assert!(name.len() <= MAX_PRIMITIVE_NAME_LEN, "{name}");
            assert!(
                primitive_from_name(&name.to_uppercase()).is_some(),
                "{name}"
            );
            assert!(!name.contains('k'), "{name}");
        }
        assert_eq!(MAX_PRIMITIVE_NAME_LEN, "timestamp".len());
        assert_eq!(
            PRIMITIVE_NAMES.len(),
            24,
            "a primitive name was added or lost"
        );
        let into_ascii: Vec<char> = (char::MIN..=char::MAX)
            .filter(|c| !c.is_ascii() && c.to_lowercase().all(|l| l.is_ascii()))
            .collect();
        assert_eq!(into_ascii, ['\u{212A}']);
    }

    /// Composites never cost more allocations than when only the leaf name was
    /// lowercased (twice). The budgets were measured on that version.
    #[cfg(all(feature = "state_machine", not(feature = "dhat-heap")))]
    #[test]
    fn composites_allocate_no_more_than_before() {
        for (declared, budget) in [
            (
                "list<frozen<list<frozen<list<frozen<list<frozen<PostalAddressRecord>>>>>>>>",
                11,
            ),
            ("set<\u{e9}>", 3),
            ("list<frozen<set<\u{c9}tat>>>", 6),
            ("PostalAddressRecord", 3),
        ] {
            let (allocs, parsed) = crate::test_alloc_probe::measure(|| CqlType::parse(declared));
            assert!(parsed.is_ok(), "{declared}");
            assert!(
                allocs <= budget,
                "{declared}: {allocs} allocations, budget {budget}"
            );
        }
    }

    /// Resolving a primitive name, in any letter case, allocates nothing.
    #[cfg(all(feature = "state_machine", not(feature = "dhat-heap")))]
    #[test]
    fn primitive_names_parse_without_allocating() {
        for name in PRIMITIVE_NAMES {
            for spelling in [name.to_string(), name.to_uppercase()] {
                let (allocs, parsed) =
                    crate::test_alloc_probe::measure(|| CqlType::parse(&spelling));
                assert!(!matches!(parsed.unwrap(), CqlType::Custom(_)));
                assert_eq!(allocs, 0, "{spelling:?}");
            }
        }
    }
}
