//! CQL comment removal for `compact`'s reading of a schema file (see `compact_schema`).

/// `statement`, trimmed, with each `--` and `/* */` comment replaced by a space; quoted text is
/// kept.
pub(super) fn without_comments(statement: &str) -> String {
    let mut out = String::with_capacity(statement.len());
    let mut rest = statement;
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
        match quote {
            Some(open) if open == c => quote = None,
            None if c == '\'' || c == '"' => quote = Some(c),
            _ => {}
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out.trim().to_string()
}
