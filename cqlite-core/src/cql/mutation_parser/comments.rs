//! Comments and end of input for write statements.

use std::borrow::Cow;

use nom::IResult;

use super::{ParserError, SourcePosition};
use crate::error::Result;

/// `statement` with every comment replaced by a space, as Cassandra 5.0.8's lexer hides them
/// (`src/antlr/Lexer.g` `COMMENT`, `MULTILINE_COMMENT`). Quoted strings, quoted identifiers and
/// `$$` literals are left alone. An unterminated `/*` stays and fails to parse. A line comment
/// may also end at the end of the input, where callers have already trimmed the newline.
fn without_comments(statement: &str) -> Cow<'_, str> {
    if !["--", "//", "/*"].iter().any(|m| statement.contains(m)) {
        return Cow::Borrowed(statement);
    }
    let mut out = String::with_capacity(statement.len());
    let mut rest = statement;
    while let Some(c) = rest.chars().next() {
        let (token, comment) = if rest.starts_with("--") || rest.starts_with("//") {
            (rest.find(['\n', '\r']).unwrap_or(rest.len()), true)
        } else if let Some(body) = rest.strip_prefix("/*") {
            body.find("*/")
                .map_or((rest.len(), false), |i| (i + 4, true))
        } else if let Some(body) = rest.strip_prefix("$$") {
            (body.find("$$").map_or(rest.len(), |i| i + 4), false)
        } else if c == '\'' || c == '"' {
            // A doubled quote reads as two adjacent literals, which copies the same bytes.
            (rest[1..].find(c).map_or(rest.len(), |i| i + 2), false)
        } else {
            (c.len_utf8(), false)
        };
        let (head, tail) = rest.split_at(token);
        out.push_str(if comment { " " } else { head });
        rest = tail;
    }
    Cow::Owned(out)
}

/// `statement` from its first token on: leading whitespace and comments skipped, nothing copied.
pub(crate) fn after_leading_comments(statement: &str) -> &str {
    let mut rest = statement.trim_start();
    loop {
        let skipped = if rest.starts_with("--") || rest.starts_with("//") {
            rest.find(['\n', '\r']).unwrap_or(rest.len())
        } else if let Some(end) = rest.strip_prefix("/*").and_then(|body| body.find("*/")) {
            end + 4
        } else {
            return rest;
        };
        rest = rest.split_at(skipped).1.trim_start();
    }
}

/// Parse one whole write statement: comments hidden, any trailing `;`s (`src/antlr/Cql.g` `query`),
/// nothing else left.
/// Ignoring trailing text on a write can silently change what it deletes.
pub(super) fn finish_parse<T>(
    kind: &str,
    input: &str,
    parser: impl for<'a> Fn(&'a str) -> IResult<&'a str, T>,
) -> Result<T> {
    let syntax = |detail: String| {
        ParserError::syntax(
            format!("Failed to parse {kind} statement: {detail}"),
            SourcePosition::start(),
        )
    };
    let input = without_comments(input);
    let (rest, value) = parser(&input).map_err(|e| syntax(format!("{e:?}")))?;
    let rest = rest.trim_start_matches(|c: char| c == ';' || c.is_whitespace());
    if !rest.is_empty() {
        let shown: String = rest.chars().take(50).collect();
        return Err(syntax(format!("unexpected text '{shown}'")).into());
    }
    Ok(value)
}
