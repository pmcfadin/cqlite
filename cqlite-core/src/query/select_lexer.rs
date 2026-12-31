//! CQL tokenizer for the SELECT parser. Split out of `select_parser` (epic #1116).
//!
//! Literal syntax follows `src/antlr/Lexer.g` at `cassandra-5.0.8`.

use super::select_ast::AggregateType;
use crate::{Error, Result, Value};

/// Token types for CQL parsing
#[derive(Debug, Clone, PartialEq)]
pub enum Token {
    // Keywords
    Select,
    Distinct,
    From,
    Where,
    GroupBy,
    Having,
    OrderBy,
    Limit,
    PerPartitionLimit,
    Offset,
    And,
    Or,
    Not,
    Like,
    In,
    Between,
    As,
    Asc,
    Desc,
    Allow,
    Filtering,
    Count,
    Sum,
    Avg,
    Min,
    Max,
    // JOIN operations are NOT supported in Cassandra CQL
    Is,
    Null,
    Contains,
    Key,
    // Metadata-retrieval functions (CQL reserved words)
    Writetime,
    Ttl,

    // Operators
    Equal,            // =
    NotEqual,         // != or <>
    LessThan,         // <
    LessThanEqual,    // <=
    GreaterThan,      // >
    GreaterThanEqual, // >=
    Plus,             // +
    Minus,            // -
    Multiply,         // *
    Divide,           // /
    Modulo,           // %

    // Literals
    Integer(i64),
    Float(f64),
    String(String),
    Boolean(bool),
    /// Unquoted UUID literal (8-4-4-4-12 hex), e.g.
    /// `550e8400-e29b-41d4-a716-446655440000`. Carries the 16 decoded bytes so
    /// the parser can emit `Value::Uuid` directly (Issue #956). This is what
    /// unblocks `WHERE <uuid_pk> = <literal>` matching and the #949
    /// partition-targeted fast path for UUID-keyed tables.
    Uuid([u8; 16]),
    /// Unquoted blob literal in `0x...` hex form (an even number of hex digits,
    /// possibly empty: `0x`). Carries the decoded bytes so the parser can emit
    /// `Value::Blob` directly (Issue #956).
    Blob(Vec<u8>),

    // Identifiers
    Identifier(String),

    // Punctuation
    LeftParen,    // (
    RightParen,   // )
    LeftBracket,  // [
    RightBracket, // ]
    LeftBrace,    // {
    RightBrace,   // }
    Comma,        // ,
    Semicolon,    // ;
    Dot,          // .
    Question,     // ? (for parameters)

    // Special
    Eof,
    Newline,
    Whitespace,
}

/// Map an already-read identifier to its keyword token, or `None` for a plain identifier.
///
/// Uses ASCII-case-insensitive comparison so we never have to allocate an
/// uppercase copy of the source text.
fn keyword_for(ident: &str) -> Option<Token> {
    // Sorted roughly by expected frequency / first-letter group for readability.
    const KEYWORDS: &[(&str, Token)] = &[
        ("SELECT", Token::Select),
        ("DISTINCT", Token::Distinct),
        ("FROM", Token::From),
        ("WHERE", Token::Where),
        ("HAVING", Token::Having),
        ("LIMIT", Token::Limit),
        ("OFFSET", Token::Offset),
        ("AND", Token::And),
        ("OR", Token::Or),
        ("NOT", Token::Not),
        ("LIKE", Token::Like),
        ("IN", Token::In),
        ("BETWEEN", Token::Between),
        ("AS", Token::As),
        ("ASC", Token::Asc),
        ("DESC", Token::Desc),
        ("ALLOW", Token::Allow),
        ("FILTERING", Token::Filtering),
        ("COUNT", Token::Count),
        ("SUM", Token::Sum),
        ("AVG", Token::Avg),
        ("MIN", Token::Min),
        ("MAX", Token::Max),
        ("IS", Token::Is),
        ("NULL", Token::Null),
        ("CONTAINS", Token::Contains),
        ("KEY", Token::Key),
        ("WRITETIME", Token::Writetime),
        ("TTL", Token::Ttl),
        ("TRUE", Token::Boolean(true)),
        ("FALSE", Token::Boolean(false)),
    ];

    KEYWORDS
        .iter()
        .find(|(kw, _)| ident.eq_ignore_ascii_case(kw))
        .map(|(_, tok)| tok.clone())
}

/// Map an aggregate keyword token to its AST type, if any.
pub(super) fn aggregate_for(token: &Token) -> Option<AggregateType> {
    match token {
        Token::Count => Some(AggregateType::Count),
        Token::Sum => Some(AggregateType::Sum),
        Token::Avg => Some(AggregateType::Avg),
        Token::Min => Some(AggregateType::Min),
        Token::Max => Some(AggregateType::Max),
        _ => None,
    }
}

/// Simple tokenizer for CQL
#[derive(Debug)]
pub struct Tokenizer {
    input: Vec<char>,
    position: usize,
    current_char: Option<char>,
    /// Source text of the last numeric literal. [`Token::Integer`] and
    /// [`Token::Float`] carry only the parsed number; the parser needs the text
    /// for a `decimal`'s scale, an integer past `i64` and a duration.
    number_text: String,
}

impl Tokenizer {
    pub fn new(input: &str) -> Self {
        let chars: Vec<char> = input.chars().collect();
        let current_char = chars.first().copied();

        Self {
            input: chars,
            position: 0,
            current_char,
            number_text: String::new(),
        }
    }

    fn advance(&mut self) {
        self.position += 1;
        self.current_char = self.input.get(self.position).copied();
    }

    fn peek(&self) -> Option<char> {
        self.input.get(self.position + 1).copied()
    }

    fn skip_whitespace(&mut self) {
        while let Some(ch) = self.current_char {
            if ch.is_whitespace() {
                self.advance();
            } else {
                break;
            }
        }
    }

    /// A quoted literal. CQL has one escape: the quote doubled (`'it''s'`); a
    /// backslash is an ordinary character.
    fn read_string(&mut self, quote_char: char) -> Result<String> {
        let mut value = String::new();
        self.advance(); // Skip opening quote

        while let Some(ch) = self.current_char {
            self.advance();
            if ch != quote_char {
                value.push(ch);
            } else if self.current_char == Some(quote_char) {
                value.push(quote_char);
                self.advance();
            } else {
                return Ok(value);
            }
        }

        Err(Error::cql_parse("Unterminated string literal"))
    }

    /// A `$$...$$` string literal.
    fn read_dollar_string(&mut self) -> Result<String> {
        self.advance();
        self.advance();
        let mut value = String::new();
        while let Some(ch) = self.current_char {
            if ch == '$' && self.peek() == Some('$') {
                self.advance();
                self.advance();
                return Ok(value);
            }
            value.push(ch);
            self.advance();
        }
        Err(Error::cql_parse("Unterminated string literal"))
    }

    /// Skip `--`, `//` and `/* */` comments. False when none starts here.
    fn skip_comment(&mut self) -> Result<bool> {
        match (self.current_char, self.peek()) {
            (Some('-'), Some('-')) | (Some('/'), Some('/')) => {
                while self.current_char.is_some_and(|c| c != '\n' && c != '\r') {
                    self.advance();
                }
            }
            (Some('/'), Some('*')) => {
                self.advance();
                self.advance();
                while !(self.current_char == Some('*') && self.peek() == Some('/')) {
                    if self.current_char.is_none() {
                        return Err(Error::cql_parse("Unterminated comment"));
                    }
                    self.advance();
                }
                self.advance();
                self.advance();
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// Source text of the numeric literal just returned.
    pub(super) fn number_text(&self) -> &str {
        &self.number_text
    }

    fn push_digits(&mut self, value: &mut String) {
        while let Some(ch) = self.current_char.filter(char::is_ascii_digit) {
            value.push(ch);
            self.advance();
        }
    }

    /// The duration literal that starts at `start`, if the whole word is one.
    fn read_duration(&mut self, start: usize) -> Option<String> {
        let text: String = self
            .input
            .get(start..)?
            .iter()
            .take_while(|c| c.is_alphanumeric())
            .collect();
        super::literal_temporal::duration(&text)?;
        while self.position < start + text.chars().count() {
            self.advance();
        }
        Some(text)
    }

    /// An integer, a float (`1.`, `1.5`, `1e-3`) or a duration (`1h30m`). An
    /// integer past `i64` and a duration come back as [`Token::Float`]; the
    /// parser tells them apart by [`Self::number_text`].
    fn read_number(&mut self) -> Result<Token> {
        let start = self.position;
        if let Some(text) = self.read_duration(start) {
            self.number_text = text;
            return Ok(Token::Float(f64::NAN));
        }
        let mut value = String::new();
        let mut is_float = false;
        self.push_digits(&mut value);
        if self.current_char == Some('.') {
            is_float = true;
            value.push('.');
            self.advance();
            self.push_digits(&mut value);
        }
        let exponent_digit = match self.peek() {
            Some('+' | '-') => self.input.get(self.position + 2).copied(),
            other => other,
        };
        if matches!(self.current_char, Some('e' | 'E'))
            && exponent_digit.is_some_and(|c| c.is_ascii_digit())
        {
            is_float = true;
            value.push('e');
            self.advance();
            if let Some(sign @ ('+' | '-')) = self.current_char {
                value.push(sign);
                self.advance();
            }
            self.push_digits(&mut value);
        }

        self.number_text = value;
        if !is_float {
            if let Ok(n) = self.number_text.parse::<i64>() {
                return Ok(Token::Integer(n));
            }
        }
        self.number_text
            .parse::<f64>()
            .map(Token::Float)
            .map_err(|_| Error::cql_parse(format!("Invalid number: {}", self.number_text)))
    }

    /// Attempt to read an unquoted UUID literal at the current position.
    ///
    /// A CQL UUID literal has the fixed 36-character shape
    /// `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` (8-4-4-4-12 ASCII hex digits, dashes
    /// in fixed positions, case-insensitive). Because a UUID can begin with a
    /// digit (`5...`) or a letter (`a...`), this is tried *before* the number and
    /// identifier paths in `next_token`.
    ///
    /// Returns `Some(token)` and consumes exactly 36 characters only when the
    /// full pattern matches; otherwise returns `None` and consumes nothing, so
    /// the caller falls back to number/identifier lexing. This non-greedy,
    /// all-or-nothing match is what keeps `5` (integer), `a716` (identifier), and
    /// `a - b` (subtraction) lexing unchanged.
    fn try_read_uuid(&mut self) -> Option<Token> {
        // Fixed UUID layout: groups of hex-digit counts separated by dashes.
        const GROUPS: [usize; 5] = [8, 4, 4, 4, 12];
        const UUID_LEN: usize = 36; // 32 hex digits + 4 dashes

        // Peek the full 36-char window without consuming.
        let window: Vec<char> = self
            .input
            .get(self.position..self.position + UUID_LEN)?
            .to_vec();

        // The character immediately after the window must not extend the token
        // (e.g. a 37th hex digit or a trailing identifier char), otherwise this
        // is not a standalone UUID literal.
        if let Some(next) = self.input.get(self.position + UUID_LEN) {
            if next.is_ascii_hexdigit() || next.is_alphanumeric() || *next == '_' || *next == '-' {
                return None;
            }
        }

        // Validate the 8-4-4-4-12 / dash structure and decode to bytes.
        let mut bytes = [0u8; 16];
        let mut byte_idx = 0;
        let mut hi: Option<u8> = None;
        let mut idx = 0;
        for (g, &group_len) in GROUPS.iter().enumerate() {
            if g > 0 {
                if window.get(idx) != Some(&'-') {
                    return None;
                }
                idx += 1;
            }
            for _ in 0..group_len {
                let nibble = window.get(idx)?.to_digit(16)? as u8;
                idx += 1;
                match hi.take() {
                    None => hi = Some(nibble),
                    Some(h) => {
                        bytes[byte_idx] = (h << 4) | nibble;
                        byte_idx += 1;
                    }
                }
            }
        }

        // All 36 chars consumed, all 16 bytes filled, no dangling nibble.
        if idx != UUID_LEN || byte_idx != 16 || hi.is_some() {
            return None;
        }

        for _ in 0..UUID_LEN {
            self.advance();
        }
        Some(Token::Uuid(bytes))
    }

    /// Read a `0x...` blob hex literal, assuming the current char is `0` and the
    /// next is `x`/`X`. CQL requires an even number of hex digits; `0x` (empty
    /// blob) is valid. Errors on an odd digit count or a non-hex character.
    fn read_blob_hex(&mut self) -> Result<Token> {
        self.advance(); // consume '0'
        self.advance(); // consume 'x' / 'X'

        let mut digits = String::new();
        while let Some(ch) = self.current_char {
            if ch.is_ascii_hexdigit() {
                digits.push(ch);
                self.advance();
            } else {
                break;
            }
        }

        if !digits.len().is_multiple_of(2) {
            return Err(Error::cql_parse(format!(
                "Blob literal must have an even number of hex digits, got {} in 0x{}",
                digits.len(),
                digits
            )));
        }

        let mut bytes = Vec::with_capacity(digits.len() / 2);
        let chars: Vec<char> = digits.chars().collect();
        for pair in chars.chunks(2) {
            let hi = pair[0]
                .to_digit(16)
                .ok_or_else(|| Error::cql_parse("Invalid hex digit in blob literal"))?
                as u8;
            let lo = pair[1]
                .to_digit(16)
                .ok_or_else(|| Error::cql_parse("Invalid hex digit in blob literal"))?
                as u8;
            bytes.push((hi << 4) | lo);
        }

        Ok(Token::Blob(bytes))
    }

    fn read_identifier(&mut self) -> String {
        let mut value = String::new();

        while let Some(ch) = self.current_char {
            if ch.is_alphanumeric() || ch == '_' {
                value.push(ch);
                self.advance();
            } else {
                break;
            }
        }

        value
    }

    /// Consume the literal keyword `BY` (case-insensitive) following GROUP/ORDER.
    fn expect_by_keyword(&mut self, after: &str) -> Result<()> {
        self.expect_keyword_word("BY", after)
    }

    /// Consume the literal `word` (case-insensitive) as the next identifier,
    /// erroring if it is absent. Used to resolve multi-word keywords (e.g. the
    /// `PARTITION`/`LIMIT` words of `PER PARTITION LIMIT`).
    fn expect_keyword_word(&mut self, word: &str, after: &str) -> Result<()> {
        self.skip_whitespace();
        let next = self.read_identifier();
        if next.eq_ignore_ascii_case(word) {
            Ok(())
        } else {
            Err(Error::cql_parse(format!(
                "Expected {} after {}",
                word, after
            )))
        }
    }

    pub fn next_token(&mut self) -> Result<Token> {
        loop {
            let ch = match self.current_char {
                None => return Ok(Token::Eof),
                Some(c) => c,
            };

            if self.skip_comment()? {
                continue;
            }

            // Single-character punctuation / operators that don't need lookahead.
            let single = match ch {
                '(' => Some(Token::LeftParen),
                ')' => Some(Token::RightParen),
                '[' => Some(Token::LeftBracket),
                ']' => Some(Token::RightBracket),
                '{' => Some(Token::LeftBrace),
                '}' => Some(Token::RightBrace),
                ',' => Some(Token::Comma),
                ';' => Some(Token::Semicolon),
                '.' => Some(Token::Dot),
                '?' => Some(Token::Question),
                '+' => Some(Token::Plus),
                '-' => Some(Token::Minus),
                '*' => Some(Token::Multiply),
                '/' => Some(Token::Divide),
                '%' => Some(Token::Modulo),
                '=' => Some(Token::Equal),
                _ => None,
            };
            if let Some(tok) = single {
                self.advance();
                return Ok(tok);
            }

            match ch {
                c if c.is_whitespace() => self.skip_whitespace(),
                '!' => {
                    if self.peek() == Some('=') {
                        self.advance();
                        self.advance();
                        return Ok(Token::NotEqual);
                    }
                    return Err(Error::cql_parse("Unexpected character: !"));
                }
                '<' => {
                    return Ok(match self.peek() {
                        Some('=') => {
                            self.advance();
                            self.advance();
                            Token::LessThanEqual
                        }
                        Some('>') => {
                            self.advance();
                            self.advance();
                            Token::NotEqual
                        }
                        _ => {
                            self.advance();
                            Token::LessThan
                        }
                    });
                }
                '>' => {
                    return Ok(if self.peek() == Some('=') {
                        self.advance();
                        self.advance();
                        Token::GreaterThanEqual
                    } else {
                        self.advance();
                        Token::GreaterThan
                    });
                }
                '\'' | '"' => return self.read_string(ch).map(Token::String),
                '$' if self.peek() == Some('$') => {
                    return self.read_dollar_string().map(Token::String)
                }
                // Unquoted UUID literals (8-4-4-4-12 hex) may begin with either a
                // digit or a letter, so probe for the full 36-char pattern before
                // falling through to number / blob / identifier lexing. The probe
                // is all-or-nothing and consumes nothing on a miss, so it never
                // alters how `5`, `0xff`, or bare identifiers tokenize.
                c if c.is_ascii_hexdigit() => {
                    if let Some(tok) = self.try_read_uuid() {
                        return Ok(tok);
                    }
                    // `0x...` blob literal (only when not already matched as a UUID).
                    if c == '0' && matches!(self.peek(), Some('x') | Some('X')) {
                        return self.read_blob_hex();
                    }
                    if c.is_ascii_digit() {
                        return self.read_number();
                    }
                    // Hex letter (a-f / A-F) that was not part of a UUID: it is the
                    // start of an ordinary identifier.
                    let identifier = self.read_identifier();
                    return self.classify_identifier(identifier);
                }
                c if c.is_ascii_digit() => return self.read_number(),
                c if c.is_alphabetic() || c == '_' => {
                    let identifier = self.read_identifier();
                    return self.classify_identifier(identifier);
                }
                other => return Err(Error::cql_parse(format!("Unexpected character: {}", other))),
            }
        }
    }

    /// Resolve an already-read identifier into its token: a multi-word keyword
    /// (`GROUP BY`, `ORDER BY`, `PER PARTITION LIMIT`), a single-word keyword,
    /// or a plain [`Token::Identifier`]. Shared by the alphabetic and hex-letter
    /// lexer branches so both treat keywords identically.
    fn classify_identifier(&mut self, identifier: String) -> Result<Token> {
        // GROUP BY / ORDER BY are two-word keywords; resolve here so the parser
        // only ever sees a single GroupBy / OrderBy token.
        if identifier.eq_ignore_ascii_case("GROUP") {
            self.expect_by_keyword("GROUP")?;
            return Ok(Token::GroupBy);
        }
        if identifier.eq_ignore_ascii_case("ORDER") {
            self.expect_by_keyword("ORDER")?;
            return Ok(Token::OrderBy);
        }
        // PER PARTITION LIMIT is a three-word keyword; resolve it here so the
        // parser only ever sees a single token.
        if identifier.eq_ignore_ascii_case("PER") {
            self.expect_keyword_word("PARTITION", "PER")?;
            self.expect_keyword_word("LIMIT", "PER PARTITION")?;
            return Ok(Token::PerPartitionLimit);
        }
        Ok(keyword_for(&identifier).unwrap_or(Token::Identifier(identifier)))
    }
}

/// The value of a numeric literal from its signed source text.
///
/// With `exact_floats`, a float that `f64` cannot reproduce (`5.50`, `1e1`,
/// more than 17 digits) is kept as a `Value::Decimal`, so that a `decimal`
/// column gets the scale the text has.
pub(super) fn number_value(text: &str, exact_floats: bool) -> Result<Value> {
    let invalid = || Error::cql_parse(format!("Invalid number: {text}"));
    if let Some(duration) = super::literal_temporal::duration(text) {
        return Ok(duration);
    }
    if !text.contains(['.', 'e']) {
        if let Ok(n) = text.parse::<i64>() {
            return Ok(Value::BigInt(n));
        }
        let n = text.parse::<num_bigint::BigInt>().map_err(|_| invalid())?;
        return Ok(Value::varint(n.to_signed_bytes_be()));
    }
    let f: f64 = text.parse().map_err(|_| invalid())?;
    let negative_zero = f == 0.0 && f.is_sign_negative();
    if exact_floats && !negative_zero && format!("{f:?}") != text {
        return super::literal::parse_decimal(text).ok_or_else(invalid);
    }
    Ok(Value::Float(f))
}

/// The keyword literals `NaN`, `Infinity` and ISO 8601 durations (`P1D`),
/// which CQL reserves and this tokenizer reads as identifiers.
pub(super) fn word_value(word: &str) -> Option<Value> {
    if word.eq_ignore_ascii_case("nan") {
        Some(Value::Float(f64::NAN))
    } else if word.eq_ignore_ascii_case("infinity") {
        Some(Value::Float(f64::INFINITY))
    } else if word.starts_with(['P', 'p']) {
        super::literal_temporal::duration(&word.to_ascii_uppercase())
    } else {
        None
    }
}
