//! The text `compact` reads a CQL schema file as (see `compact_schema`).

/// `cql` as Cassandra reads it: each `--` and `/* */` comment replaced by a space, and everything
/// outside quotes lowercased, since keywords, type names and unquoted identifiers ignore case.
pub(super) fn canonical_cql(cql: &str) -> String {
    let mut out = String::with_capacity(cql.len());
    let mut rest = cql;
    let mut quote = None;
    while let Some(c) = rest.chars().next() {
        let comment = match (quote, rest.get(..2)) {
            (None, Some("--")) => Some(rest.find('\n').unwrap_or(rest.len())),
            (None, Some("/*")) => Some(rest.find("*/").map_or(rest.len(), |end| end + 2)),
            _ => None,
        };
        if let Some(length) = comment {
            out.push(' ');
            rest = &rest[length..];
            continue;
        }
        let quoted = quote.is_some();
        match quote {
            Some(open) if open == c => quote = None,
            None if c == '\'' || c == '"' => quote = Some(c),
            _ => {}
        }
        out.push(if quoted { c } else { c.to_ascii_lowercase() });
        rest = &rest[c.len_utf8()..];
    }
    out
}
