//! Advanced CQL SELECT Parser
//!
//! This module implements the FIRST EVER CQL SELECT parser for direct SSTable access.
//! It provides comprehensive parsing for complex SELECT statements including:
//! - Advanced WHERE clauses with all operators
//! - Aggregation functions and GROUP BY
//! - ORDER BY and LIMIT clauses
//! - Collection operations
//! - Subqueries and JOINs (future)

// CQL (Cassandra Query Language) Reference:
// https://cassandra.apache.org/doc/latest/cassandra/developing/cql/cql_singlefile.html
//
// This implements CQL v3.4.3+ for Apache Cassandra 5.0+
// CQL is NOT SQL - it's a query language specifically designed for Cassandra's distributed architecture.

use super::select_ast::*;
use super::select_lexer::{aggregate_for, number_value, word_value};
pub use super::select_lexer::{Token, Tokenizer};
use crate::{Error, Result, TableId, Value};

// WRITETIME and TTL are reserved words in CQL that introduce a special
// single-argument metadata-retrieval form. They are handled as dedicated tokens
// so the parser can produce a first-class `SelectExpression::WriteTimeTtl`
// rather than falling through to the generic `FunctionCall` path.

/// Advanced CQL SELECT parser
#[derive(Debug)]
pub struct SelectParser {
    /// Current token being parsed (always `Some` after construction; `Token::Eof` marks end)
    current_token: Option<Token>,
    /// Tokenizer for the input
    tokenizer: Tokenizer,
    /// Next 0-based positional index to assign to a `?` bind marker (Issue #961).
    /// Markers are numbered left-to-right in source order, matching CQL's
    /// positional-parameter binding.
    next_bind_index: usize,
    /// True while the right-hand side of a predicate is being parsed, where a
    /// word such as `NaN` is a literal and a float's scale matters.
    literal_position: bool,
}

impl SelectParser {
    /// Create a new SELECT parser
    pub fn new(cql: &str) -> Result<Self> {
        let mut tokenizer = Tokenizer::new(cql);
        let current_token = Some(tokenizer.next_token()?);
        Ok(Self {
            current_token,
            tokenizer,
            next_bind_index: 0,
            literal_position: false,
        })
    }

    /// Advance to the next token
    fn advance(&mut self) -> Result<()> {
        self.current_token = Some(self.tokenizer.next_token()?);
        Ok(())
    }

    /// Borrow the current token. Returns `&Token::Eof` if for some reason the
    /// stream is exhausted (in practice `current_token` is always `Some`).
    fn peek(&self) -> &Token {
        self.current_token.as_ref().unwrap_or(&Token::Eof)
    }

    /// True if the current token equals `tok` (by discriminant, not payload).
    fn at(&self, tok: &Token) -> bool {
        self.current_token
            .as_ref()
            .is_some_and(|cur| std::mem::discriminant(cur) == std::mem::discriminant(tok))
    }

    /// Consume the current token if it matches `tok` (by discriminant); return whether it did.
    fn eat(&mut self, tok: &Token) -> Result<bool> {
        if self.at(tok) {
            self.advance()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Check if current token matches expected token
    fn expect(&mut self, expected: Token) -> Result<()> {
        if let Some(ref current) = self.current_token {
            if std::mem::discriminant(current) == std::mem::discriminant(&expected) {
                self.advance()?;
                Ok(())
            } else {
                Err(Error::cql_parse(format!(
                    "Expected {:?}, found {:?}",
                    expected, current
                )))
            }
        } else {
            Err(Error::cql_parse("Unexpected end of input"))
        }
    }

    /// Consume an integer literal token (used by LIMIT and OFFSET parsers).
    fn expect_integer(&mut self, context: &str) -> Result<i64> {
        if let Some(Token::Integer(n)) = self.current_token {
            self.advance()?;
            Ok(n)
        } else {
            Err(Error::cql_parse(format!(
                "Expected integer after {}",
                context
            )))
        }
    }

    /// Parse `name` or `name . column` into a [`ColumnRef`], assuming the
    /// current token is the leading identifier.
    fn parse_column_ref(&mut self, table_or_column: String) -> Result<ColumnRef> {
        // Caller has already consumed the leading identifier.
        if !self.eat(&Token::Dot)? {
            return Ok(ColumnRef::new(table_or_column));
        }
        if let Some(Token::Identifier(column)) = self.current_token.clone() {
            self.advance()?;
            Ok(ColumnRef::qualified(table_or_column, column))
        } else {
            Err(Error::cql_parse(
                "Expected column name after table qualifier",
            ))
        }
    }

    /// Parse a complete SELECT statement
    pub fn parse_select_statement(&mut self) -> Result<SelectStatement> {
        self.expect(Token::Select)?;
        let select_clause = self.parse_select_clause()?;

        let from_clause = if self.eat(&Token::From)? {
            Some(self.parse_from_clause()?)
        } else {
            None
        };

        let where_clause = if self.eat(&Token::Where)? {
            Some(self.parse_where_expression()?)
        } else {
            None
        };

        let group_by = if self.eat(&Token::GroupBy)? {
            Some(self.parse_group_by_clause()?)
        } else {
            None
        };

        let having_clause = if self.eat(&Token::Having)? {
            Some(self.parse_where_expression()?)
        } else {
            None
        };

        let order_by = if self.eat(&Token::OrderBy)? {
            Some(self.parse_order_by_clause()?)
        } else {
            None
        };

        // PER PARTITION LIMIT precedes the query-wide LIMIT in CQL grammar.
        let per_partition_limit = if self.eat(&Token::PerPartitionLimit)? {
            Some(self.parse_positive_limit("PER PARTITION LIMIT")?)
        } else {
            None
        };

        let limit = if self.eat(&Token::Limit)? {
            Some(self.parse_limit_clause()?)
        } else {
            None
        };

        let offset = if self.eat(&Token::Offset)? {
            Some(self.expect_integer("OFFSET")? as u64)
        } else {
            None
        };

        let allow_filtering = if self.eat(&Token::Allow)? {
            self.expect(Token::Filtering)?;
            true
        } else {
            false
        };

        // PER PARTITION LIMIT must precede LIMIT (and any trailing OFFSET/ALLOW
        // FILTERING). Checking here — after every trailing clause is consumed —
        // rejects all mis-orderings instead of silently ignoring the clause,
        // including `LIMIT n OFFSET m PER PARTITION LIMIT k` (roborev job 38).
        if self.at(&Token::PerPartitionLimit) {
            return Err(Error::cql_parse(
                "PER PARTITION LIMIT must appear before LIMIT",
            ));
        }

        // Text after the statement used to be ignored, so `pk = 1x` read as
        // `pk = 1` (issue #4786).
        while self.eat(&Token::Semicolon)? {}
        if !self.at(&Token::Eof) {
            return Err(Error::cql_parse(format!(
                "Unexpected input after the statement: {:?}",
                self.peek()
            )));
        }

        Ok(SelectStatement {
            select_clause,
            from_clause,
            where_clause,
            group_by,
            having_clause,
            order_by,
            limit,
            per_partition_limit,
            offset,
            allow_filtering,
        })
    }

    /// Parse SELECT clause
    fn parse_select_clause(&mut self) -> Result<SelectClause> {
        let distinct = self.eat(&Token::Distinct)?;

        if self.eat(&Token::Multiply)? {
            return Ok(SelectClause::All);
        }

        let mut expressions = Vec::new();
        loop {
            expressions.push(self.parse_select_expression()?);
            if !self.eat(&Token::Comma)? {
                break;
            }
        }

        if distinct {
            Ok(SelectClause::Distinct(expressions))
        } else {
            Ok(SelectClause::Columns(expressions))
        }
    }

    /// Parse a single SELECT expression
    fn parse_select_expression(&mut self) -> Result<SelectExpression> {
        let expr = self.parse_primary_expression()?;

        // Check for AS alias
        if self.eat(&Token::As)? {
            if let Some(Token::Identifier(alias)) = self.current_token.clone() {
                self.advance()?;
                return Ok(SelectExpression::Aliased(Box::new(expr), alias));
            }
            return Err(Error::cql_parse("Expected alias name after AS"));
        }

        Ok(expr)
    }

    /// Parse primary expression (column, function, literal, etc.)
    fn parse_primary_expression(&mut self) -> Result<SelectExpression> {
        if let Some(agg) = aggregate_for(self.peek()) {
            self.advance()?;
            return self.parse_aggregate_function(agg);
        }

        // WRITETIME(col) and TTL(col) — first-class metadata-retrieval functions.
        // They tokenize as dedicated keywords so they are caught here before the
        // generic identifier path.
        if matches!(self.peek(), Token::Writetime | Token::Ttl) {
            let function = match self.current_token.clone() {
                Some(Token::Writetime) => WriteTimeTtlFunction::WriteTime,
                Some(Token::Ttl) => WriteTimeTtlFunction::Ttl,
                _ => unreachable!("peek guard ensures only Writetime or Ttl here"),
            };
            self.advance()?;
            return self.parse_writetime_ttl_call(function);
        }

        // Unary minus on a numeric literal (e.g. `token(pk) >= -1000`). Partition
        // tokens span the full i64 range, so negative bounds are essential for
        // token-range restrictions (Issue #955). Only a bare negative number is
        // supported here; arbitrary unary-minus expressions are out of scope.
        if matches!(self.peek(), Token::Minus) {
            self.advance()?;
            return self.parse_negative_literal();
        }

        // Take ownership/copy of literal payloads up front so we can call &mut self.
        match self.current_token.clone() {
            Some(Token::Identifier(name)) => {
                self.advance()?;

                if self.literal_position && !self.at(&Token::LeftParen) {
                    if let Some(value) = word_value(&name) {
                        return Ok(SelectExpression::Literal(value));
                    }
                }

                // Function call: identifier ( args )
                if self.eat(&Token::LeftParen)? {
                    let mut args = Vec::new();
                    if !self.at(&Token::RightParen) {
                        loop {
                            args.push(self.parse_select_expression()?);
                            if !self.eat(&Token::Comma)? {
                                break;
                            }
                        }
                    }
                    self.expect(Token::RightParen)?;
                    return Ok(SelectExpression::Function(FunctionCall { name, args }));
                }

                // Either bare column or qualified table.column.
                let col = self.parse_column_ref(name)?;
                Ok(SelectExpression::Column(col))
            }
            Some(Token::Integer(n)) => {
                self.advance()?;
                Ok(SelectExpression::Literal(Value::BigInt(n)))
            }
            Some(Token::Float(_)) => {
                let value = number_value(self.tokenizer.number_text(), self.literal_position)?;
                self.advance()?;
                Ok(SelectExpression::Literal(value))
            }
            Some(Token::String(s)) => {
                self.advance()?;
                Ok(SelectExpression::Literal(Value::Text(s.into())))
            }
            Some(Token::Uuid(bytes)) => {
                self.advance()?;
                Ok(SelectExpression::Literal(Value::Uuid(bytes)))
            }
            Some(Token::Blob(bytes)) => {
                self.advance()?;
                Ok(SelectExpression::Literal(Value::Blob(bytes.into())))
            }
            Some(Token::Boolean(b)) => {
                self.advance()?;
                Ok(SelectExpression::Literal(Value::Boolean(b)))
            }
            Some(Token::Null) => {
                self.advance()?;
                Ok(SelectExpression::Literal(Value::Null))
            }
            // Positional `?` bind marker (Issue #961). Allowed anywhere a value
            // expression is — the RHS of a comparison, an IN value list, a
            // BETWEEN range bound, or a SELECT-list literal. The 0-based index is
            // assigned left-to-right in source order and resolved at bind time.
            Some(Token::Question) => {
                let index = self.next_bind_index;
                self.next_bind_index += 1;
                self.advance()?;
                Ok(SelectExpression::BindMarker(index))
            }
            Some(Token::LeftParen) => {
                self.advance()?;
                let expr = self.parse_select_expression()?;
                self.expect(Token::RightParen)?;
                Ok(expr)
            }
            other => Err(Error::cql_parse(format!(
                "Unexpected token in expression: {:?}",
                other
            ))),
        }
    }

    /// Parse `WRITETIME(col)` or `TTL(col)`.
    ///
    /// The function keyword has already been consumed by the caller.
    /// Grammar: `'(' identifier ')'` optionally followed by `AS alias`.
    fn parse_writetime_ttl_call(
        &mut self,
        function: WriteTimeTtlFunction,
    ) -> Result<SelectExpression> {
        self.expect(Token::LeftParen)?;

        // Argument must be a single bare identifier (the column name).
        let column = match self.current_token.clone() {
            Some(Token::Identifier(name)) => {
                self.advance()?;
                name
            }
            other => {
                return Err(Error::cql_parse(format!(
                    "{} requires a single column name argument, found: {:?}",
                    match function {
                        WriteTimeTtlFunction::WriteTime => "WRITETIME",
                        WriteTimeTtlFunction::Ttl => "TTL",
                    },
                    other
                )));
            }
        };

        self.expect(Token::RightParen)?;

        // Optional alias: `WRITETIME(col) AS wt`
        // Aliases in SELECT are supported by the grammar (the surrounding
        // `parse_select_expression` already handles `AS`), but we handle it here
        // too so we can attach it directly to the `WriteTimeTtlCall` for clarity.
        // The outer `parse_select_expression` wraps us in `Aliased` when it sees
        // `AS`; that path is the canonical one and this variant stores it inline.
        let alias = if self.eat(&Token::As)? {
            match self.current_token.clone() {
                Some(Token::Identifier(alias_name)) => {
                    self.advance()?;
                    Some(alias_name)
                }
                other => {
                    return Err(Error::cql_parse(format!(
                        "Expected alias identifier after AS, found: {:?}",
                        other
                    )));
                }
            }
        } else {
            None
        };

        Ok(SelectExpression::WriteTimeTtl(WriteTimeTtlCall {
            function,
            column,
            alias,
        }))
    }

    /// Parse aggregate function
    fn parse_aggregate_function(&mut self, agg_type: AggregateType) -> Result<SelectExpression> {
        self.expect(Token::LeftParen)?;

        let distinct = self.eat(&Token::Distinct)?;
        let mut args = Vec::new();

        if !self.at(&Token::RightParen) {
            // COUNT(*) is the only place `*` is valid as an aggregate arg; treat it as a wildcard column.
            if self.eat(&Token::Multiply)? {
                args.push(SelectExpression::Column(ColumnRef::new("*".to_string())));
            } else {
                loop {
                    args.push(self.parse_select_expression()?);
                    if !self.eat(&Token::Comma)? {
                        break;
                    }
                }
            }
        }

        self.expect(Token::RightParen)?;

        Ok(SelectExpression::Aggregate(AggregateFunction {
            function: agg_type,
            args,
            distinct,
        }))
    }

    /// Parse FROM clause
    fn parse_from_clause(&mut self) -> Result<FromClause> {
        // Cassandra CQL only supports single table queries - NO JOINS
        let Some(Token::Identifier(first_identifier)) = self.current_token.clone() else {
            return Err(Error::cql_parse("Expected table name in FROM clause"));
        };
        self.advance()?;

        // Qualified name: keyspace.table
        let table_name = if self.eat(&Token::Dot)? {
            if let Some(Token::Identifier(actual_table)) = self.current_token.clone() {
                self.advance()?;
                format!("{}.{}", first_identifier, actual_table)
            } else {
                return Err(Error::cql_parse("Expected table name after keyspace"));
            }
        } else {
            first_identifier
        };

        let table = TableId::new(table_name);

        // Optional alias - but only if the next identifier isn't a clause keyword
        // that the lookahead-free tokenizer would otherwise hand us as a plain identifier.
        // (In practice clause keywords already tokenize as their own variants, but we
        // keep this defensive check to preserve historical behavior.)
        const CLAUSE_KEYWORDS: &[&str] = &["WHERE", "GROUP", "ORDER", "HAVING", "LIMIT"];
        if let Some(Token::Identifier(alias)) = self.current_token.clone() {
            let is_clause_kw = CLAUSE_KEYWORDS
                .iter()
                .any(|kw| alias.eq_ignore_ascii_case(kw));
            if !is_clause_kw {
                self.advance()?;
                return Ok(FromClause::TableAlias(table, alias));
            }
        }

        Ok(FromClause::Table(table))
    }

    /// Parse WHERE expression
    fn parse_where_expression(&mut self) -> Result<WhereExpression> {
        self.parse_or_expression()
    }

    /// Parse OR expression
    fn parse_or_expression(&mut self) -> Result<WhereExpression> {
        let first = self.parse_and_expression()?;
        let mut or_exprs = vec![first];
        while self.eat(&Token::Or)? {
            or_exprs.push(self.parse_and_expression()?);
        }
        Ok(unwrap_singleton(or_exprs, WhereExpression::Or))
    }

    /// Parse AND expression
    fn parse_and_expression(&mut self) -> Result<WhereExpression> {
        let first = self.parse_not_expression()?;
        let mut and_exprs = vec![first];
        while self.eat(&Token::And)? {
            and_exprs.push(self.parse_not_expression()?);
        }
        Ok(unwrap_singleton(and_exprs, WhereExpression::And))
    }

    /// Parse NOT expression
    fn parse_not_expression(&mut self) -> Result<WhereExpression> {
        if self.eat(&Token::Not)? {
            let expr = self.parse_comparison_expression()?;
            Ok(WhereExpression::Not(Box::new(expr)))
        } else {
            self.parse_comparison_expression()
        }
    }

    /// Parse comparison expression
    fn parse_comparison_expression(&mut self) -> Result<WhereExpression> {
        if self.eat(&Token::LeftParen)? {
            let expr = self.parse_where_expression()?;
            self.expect(Token::RightParen)?;
            return Ok(WhereExpression::Parentheses(Box::new(expr)));
        }

        let left = self.parse_select_expression()?;

        // Map a "simple" binary comparison token to its operator. For operators
        // with bespoke right-hand-side parsing (IN, BETWEEN, IS, CONTAINS) we
        // handle them in the match below and return early.
        let simple_op = match self.peek() {
            Token::Equal => Some(ComparisonOperator::Equal),
            Token::NotEqual => Some(ComparisonOperator::NotEqual),
            Token::LessThan => Some(ComparisonOperator::LessThan),
            Token::LessThanEqual => Some(ComparisonOperator::LessThanOrEqual),
            Token::GreaterThan => Some(ComparisonOperator::GreaterThan),
            Token::GreaterThanEqual => Some(ComparisonOperator::GreaterThanOrEqual),
            Token::Like => Some(ComparisonOperator::Like),
            _ => None,
        };

        if let Some(op) = simple_op {
            self.advance()?;
            let right = ComparisonRightSide::Value(self.parse_operand()?);
            return Ok(WhereExpression::Comparison(ComparisonExpression {
                left,
                operator: op,
                right,
            }));
        }

        let operator = match self.peek() {
            Token::In => {
                self.advance()?;
                let right = self.parse_in_expression()?;
                return Ok(WhereExpression::Comparison(ComparisonExpression {
                    left,
                    operator: ComparisonOperator::In,
                    right,
                }));
            }
            Token::Between => {
                self.advance()?;
                let start = self.parse_operand()?;
                self.expect(Token::And)?;
                let end = self.parse_operand()?;
                return Ok(WhereExpression::Comparison(ComparisonExpression {
                    left,
                    operator: ComparisonOperator::Between,
                    right: ComparisonRightSide::Range(start, end),
                }));
            }
            Token::Is => {
                self.advance()?;
                let op = if self.eat(&Token::Not)? {
                    ComparisonOperator::IsNotNull
                } else {
                    ComparisonOperator::IsNull
                };
                self.expect(Token::Null)?;
                op
            }
            Token::Contains => {
                self.advance()?;
                if self.eat(&Token::Key)? {
                    ComparisonOperator::ContainsKey
                } else {
                    ComparisonOperator::Contains
                }
            }
            other => {
                return Err(Error::cql_parse(format!(
                    "Expected comparison operator, found {:?}",
                    other
                )));
            }
        };

        // Only IS NULL / IS NOT NULL / CONTAINS / CONTAINS KEY reach here.
        let right = match operator {
            ComparisonOperator::IsNull | ComparisonOperator::IsNotNull => {
                ComparisonRightSide::Value(SelectExpression::Literal(Value::Null))
            }
            _ => ComparisonRightSide::Value(self.parse_operand()?),
        };

        Ok(WhereExpression::Comparison(ComparisonExpression {
            left,
            operator,
            right,
        }))
    }

    /// Parse a value on the right-hand side of a predicate.
    fn parse_operand(&mut self) -> Result<SelectExpression> {
        let outer = std::mem::replace(&mut self.literal_position, true);
        let operand = self.parse_select_expression();
        self.literal_position = outer;
        operand
    }

    /// The literal after a unary minus (`-5`, `-1.5`, `-Infinity`).
    fn parse_negative_literal(&mut self) -> Result<SelectExpression> {
        let value = match self.current_token.clone() {
            Some(Token::Integer(n)) => Value::BigInt(-n),
            Some(Token::Float(_)) => number_value(
                &format!("-{}", self.tokenizer.number_text()),
                self.literal_position,
            )?,
            Some(Token::Identifier(word)) if word.eq_ignore_ascii_case("infinity") => {
                Value::Float(f64::NEG_INFINITY)
            }
            Some(Token::Identifier(word)) if word.eq_ignore_ascii_case("nan") => {
                Value::Float(f64::NAN)
            }
            other => {
                return Err(Error::cql_parse(format!(
                    "Expected a numeric literal after unary minus, found: {other:?}"
                )))
            }
        };
        self.advance()?;
        Ok(SelectExpression::Literal(value))
    }

    /// Parse IN expression value list
    fn parse_in_expression(&mut self) -> Result<ComparisonRightSide> {
        self.expect(Token::LeftParen)?;
        let mut values = Vec::new();

        if !self.at(&Token::RightParen) {
            loop {
                values.push(self.parse_operand()?);
                if !self.eat(&Token::Comma)? {
                    break;
                }
            }
        }

        self.expect(Token::RightParen)?;
        Ok(ComparisonRightSide::ValueList(values))
    }

    /// Parse GROUP BY clause
    fn parse_group_by_clause(&mut self) -> Result<GroupByClause> {
        let mut columns = Vec::new();

        loop {
            let Some(Token::Identifier(name)) = self.current_token.clone() else {
                return Err(Error::cql_parse("Expected column name in GROUP BY"));
            };
            self.advance()?;
            columns.push(self.parse_column_ref(name)?);

            if !self.eat(&Token::Comma)? {
                break;
            }
        }

        Ok(GroupByClause { columns })
    }

    /// Parse ORDER BY clause
    fn parse_order_by_clause(&mut self) -> Result<OrderByClause> {
        let mut items = Vec::new();

        loop {
            let expression = self.parse_select_expression()?;

            let direction = if self.eat(&Token::Desc)? {
                SortDirection::Descending
            } else if self.eat(&Token::Asc)? {
                SortDirection::Ascending
            } else {
                SortDirection::Ascending
            };

            items.push(OrderByItem {
                expression,
                direction,
            });

            if !self.eat(&Token::Comma)? {
                break;
            }
        }

        Ok(OrderByClause { items })
    }

    /// Parse the query-wide LIMIT clause.
    ///
    /// `LIMIT 0` is intentionally accepted and yields an empty result set
    /// (enforced downstream); this preserves long-standing CQLite behavior
    /// (`test_limit_zero_returns_empty`). Only `PER PARTITION LIMIT` is required
    /// to be strictly positive (Issue #757).
    fn parse_limit_clause(&mut self) -> Result<LimitClause> {
        let count = self.expect_integer("LIMIT")? as u64;
        Ok(LimitClause { count })
    }

    /// Parse a strictly-positive integer limit, rejecting zero/negative values.
    /// Used for `PER PARTITION LIMIT`, which Cassandra requires to be >= 1.
    fn parse_positive_limit(&mut self, clause: &str) -> Result<u64> {
        let value = self.expect_integer(clause)?;
        if value < 1 {
            return Err(Error::cql_parse(format!(
                "{} must be a positive integer, got {}",
                clause, value
            )));
        }
        Ok(value as u64)
    }
}

/// If `exprs` has a single element, return it; otherwise wrap with `wrap`
/// (typically `WhereExpression::And` / `WhereExpression::Or`). The vector is
/// guaranteed non-empty by callers that always push at least one element.
fn unwrap_singleton<F>(mut exprs: Vec<WhereExpression>, wrap: F) -> WhereExpression
where
    F: FnOnce(Vec<WhereExpression>) -> WhereExpression,
{
    if exprs.len() == 1 {
        exprs.pop().expect("checked len == 1")
    } else {
        wrap(exprs)
    }
}

/// Main parsing function for SELECT statements
pub fn parse_select(cql: &str) -> Result<SelectStatement> {
    let mut parser = SelectParser::new(cql)?;
    parser.parse_select_statement()
}

#[cfg(all(test, feature = "state_machine"))]
mod tests {
    use super::super::select_ast::{SelectExpression, WriteTimeTtlFunction};
    use super::*;

    // --- WRITETIME / TTL parser tests (Issue #690) ---

    #[test]
    fn test_writetime_basic() {
        let stmt = parse_select("SELECT WRITETIME(name) FROM ks.tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            assert_eq!(exprs.len(), 1);
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(call) => {
                    assert_eq!(call.function, WriteTimeTtlFunction::WriteTime);
                    assert_eq!(call.column, "name");
                    assert!(call.alias.is_none());
                }
                other => panic!("Expected WriteTimeTtl, got: {:?}", other),
            }
        } else {
            panic!("Expected Columns select clause");
        }
    }

    #[test]
    fn test_ttl_basic() {
        let stmt = parse_select("SELECT TTL(name) FROM ks.tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            assert_eq!(exprs.len(), 1);
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(call) => {
                    assert_eq!(call.function, WriteTimeTtlFunction::Ttl);
                    assert_eq!(call.column, "name");
                    assert!(call.alias.is_none());
                }
                other => panic!("Expected WriteTimeTtl, got: {:?}", other),
            }
        } else {
            panic!("Expected Columns select clause");
        }
    }

    #[test]
    fn test_writetime_lowercase() {
        // CQL is case-insensitive; the keyword should parse regardless of case.
        let stmt = parse_select("SELECT writetime(name) FROM tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(call) => {
                    assert_eq!(call.function, WriteTimeTtlFunction::WriteTime);
                }
                other => panic!("Expected WriteTimeTtl, got: {:?}", other),
            }
        } else {
            panic!("Expected Columns");
        }
    }

    #[test]
    fn test_ttl_lowercase() {
        let stmt = parse_select("SELECT ttl(name) FROM tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(call) => {
                    assert_eq!(call.function, WriteTimeTtlFunction::Ttl);
                }
                other => panic!("Expected WriteTimeTtl, got: {:?}", other),
            }
        } else {
            panic!("Expected Columns");
        }
    }

    #[test]
    fn test_writetime_mixed_case() {
        let stmt = parse_select("SELECT WriteTime(name) FROM tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(call) => {
                    assert_eq!(call.function, WriteTimeTtlFunction::WriteTime);
                }
                other => panic!("Expected WriteTimeTtl, got: {:?}", other),
            }
        } else {
            panic!("Expected Columns");
        }
    }

    #[test]
    fn test_writetime_and_ttl_together() {
        let stmt = parse_select("SELECT WRITETIME(name), TTL(name) FROM ks.tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            assert_eq!(exprs.len(), 2);
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(c) => {
                    assert_eq!(c.function, WriteTimeTtlFunction::WriteTime);
                }
                other => panic!("Expected WriteTimeTtl for first expr, got: {:?}", other),
            }
            match &exprs[1] {
                SelectExpression::WriteTimeTtl(c) => {
                    assert_eq!(c.function, WriteTimeTtlFunction::Ttl);
                }
                other => panic!("Expected WriteTimeTtl for second expr, got: {:?}", other),
            }
        } else {
            panic!("Expected Columns");
        }
    }

    #[test]
    fn test_writetime_with_alias() {
        // Aliases on WRITETIME/TTL are supported; the parser captures them inline.
        let stmt = parse_select("SELECT WRITETIME(name) AS wt FROM tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            assert_eq!(exprs.len(), 1);
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(call) => {
                    assert_eq!(call.function, WriteTimeTtlFunction::WriteTime);
                    assert_eq!(call.alias.as_deref(), Some("wt"));
                }
                other => panic!("Expected WriteTimeTtl with alias, got: {:?}", other),
            }
        } else {
            panic!("Expected Columns");
        }
    }

    #[test]
    fn test_ttl_with_alias() {
        let stmt = parse_select("SELECT ttl(name) AS remaining FROM tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(call) => {
                    assert_eq!(call.function, WriteTimeTtlFunction::Ttl);
                    assert_eq!(call.alias.as_deref(), Some("remaining"));
                }
                other => panic!("Expected WriteTimeTtl, got: {:?}", other),
            }
        } else {
            panic!("Expected Columns");
        }
    }

    #[test]
    fn test_writetime_alongside_plain_columns() {
        let stmt = parse_select("SELECT id, WRITETIME(name), name FROM tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            assert_eq!(exprs.len(), 3);
            assert!(matches!(&exprs[0], SelectExpression::Column(_)));
            assert!(matches!(&exprs[1], SelectExpression::WriteTimeTtl(_)));
            assert!(matches!(&exprs[2], SelectExpression::Column(_)));
        } else {
            panic!("Expected Columns");
        }
    }

    #[test]
    fn test_column_name_is_preserved() {
        let stmt = parse_select("SELECT WRITETIME(myColumn) FROM tbl").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            match &exprs[0] {
                SelectExpression::WriteTimeTtl(call) => {
                    // The column name is preserved as parsed (not lowercased).
                    assert_eq!(call.column, "myColumn");
                }
                other => panic!("Unexpected: {:?}", other),
            }
        } else {
            panic!("Expected Columns");
        }
    }

    // --- existing tests (preserved) ---

    #[test]
    fn test_simple_select() {
        let stmt = parse_select("SELECT * FROM users").unwrap();
        assert_eq!(stmt.select_clause, SelectClause::All);
        if let Some(FromClause::Table(table)) = stmt.from_clause {
            assert_eq!(table.name(), "users");
        } else {
            panic!("Expected Table in FROM clause");
        }
    }

    #[test]
    fn test_select_with_columns() {
        let stmt = parse_select("SELECT id, name, email FROM users").unwrap();
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            assert_eq!(exprs.len(), 3);
        } else {
            panic!("Expected Columns in SELECT clause");
        }
    }

    #[test]
    fn test_select_constant() {
        let stmt = parse_select("SELECT 1").unwrap();
        assert!(stmt.from_clause.is_none());
        if let SelectClause::Columns(exprs) = stmt.select_clause {
            assert_eq!(exprs.len(), 1);
            if let SelectExpression::Literal(Value::BigInt(1)) = &exprs[0] {
                // Success
            } else {
                panic!("Expected literal BigInt 1, got: {:?}", exprs[0]);
            }
        } else {
            panic!("Expected Columns in SELECT clause");
        }
    }

    #[test]
    fn test_select_with_where() {
        let stmt = parse_select("SELECT * FROM users WHERE id = 123").unwrap();
        assert!(stmt.where_clause.is_some());
    }

    #[test]
    fn test_select_with_aggregates() {
        let stmt = parse_select("SELECT COUNT(*), AVG(age) FROM users GROUP BY city").unwrap();
        assert!(stmt.requires_aggregation());
        assert!(stmt.group_by.is_some());
    }

    #[test]
    fn test_complex_where_clause() {
        let stmt =
            parse_select("SELECT * FROM users WHERE age > 21 AND (city = 'NYC' OR city = 'LA')")
                .unwrap();
        assert!(stmt.where_clause.is_some());
    }

    #[test]
    fn test_order_by_and_limit() {
        let stmt = parse_select("SELECT * FROM users ORDER BY created_at DESC, name ASC LIMIT 10")
            .unwrap();
        assert!(stmt.order_by.is_some());
        assert!(stmt.limit.is_some());

        if let Some(limit) = stmt.limit {
            assert_eq!(limit.count, 10);
        }
    }

    // --- PER PARTITION LIMIT parser tests (Issue #757) ---

    #[test]
    fn test_per_partition_limit_basic() {
        let stmt = parse_select("SELECT * FROM ks.t PER PARTITION LIMIT 2").unwrap();
        assert_eq!(stmt.per_partition_limit, Some(2));
        assert!(stmt.limit.is_none());
    }

    #[test]
    fn test_per_partition_limit_with_global_limit() {
        let stmt = parse_select("SELECT * FROM ks.t PER PARTITION LIMIT 2 LIMIT 5").unwrap();
        assert_eq!(stmt.per_partition_limit, Some(2));
        assert_eq!(stmt.limit.map(|l| l.count), Some(5));
    }

    #[test]
    fn test_per_partition_limit_after_order_by() {
        let stmt = parse_select("SELECT * FROM ks.t ORDER BY c DESC PER PARTITION LIMIT 3 LIMIT 9")
            .unwrap();
        assert!(stmt.order_by.is_some());
        assert_eq!(stmt.per_partition_limit, Some(3));
        assert_eq!(stmt.limit.map(|l| l.count), Some(9));
    }

    #[test]
    fn test_per_partition_limit_rejects_zero() {
        assert!(parse_select("SELECT * FROM ks.t PER PARTITION LIMIT 0").is_err());
    }

    #[test]
    fn test_global_limit_zero_is_accepted() {
        // Regression: `LIMIT 0` must parse (yields empty result downstream);
        // only PER PARTITION LIMIT requires a strictly-positive value.
        let stmt = parse_select("SELECT * FROM ks.t LIMIT 0").unwrap();
        assert_eq!(stmt.limit.map(|l| l.count), Some(0));
    }

    #[test]
    fn test_per_partition_limit_rejects_negative() {
        assert!(parse_select("SELECT * FROM ks.t PER PARTITION LIMIT -1").is_err());
    }

    #[test]
    fn test_per_partition_limit_rejects_after_global_limit() {
        assert!(parse_select("SELECT * FROM ks.t LIMIT 5 PER PARTITION LIMIT 2").is_err());
    }

    #[test]
    fn test_per_partition_limit_rejects_after_limit_offset() {
        // Regression (roborev job 38): the ordering guard must catch a trailing
        // PER PARTITION LIMIT even when LIMIT is followed by OFFSET, not just
        // when it immediately follows LIMIT.
        assert!(parse_select("SELECT * FROM ks.t LIMIT 5 OFFSET 1 PER PARTITION LIMIT 2").is_err());
    }

    // --- Unquoted UUID / blob literal parser tests (Issue #956) ---

    /// Pull the single literal out of a `WHERE <col> = <literal>` statement.
    fn where_equal_literal(cql: &str) -> Value {
        let stmt = parse_select(cql).expect("statement must parse");
        let where_expr = stmt.where_clause.expect("WHERE clause expected");
        match where_expr {
            WhereExpression::Comparison(ComparisonExpression {
                operator: ComparisonOperator::Equal,
                right: ComparisonRightSide::Value(SelectExpression::Literal(v)),
                ..
            }) => v,
            other => panic!("Expected an `= literal` comparison, got: {:?}", other),
        }
    }

    #[test]
    fn test_unquoted_uuid_literal() {
        let v = where_equal_literal(
            "SELECT * FROM ks.tbl WHERE id = 550e8400-e29b-41d4-a716-446655440000",
        );
        assert_eq!(
            v,
            Value::Uuid([
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ])
        );
    }

    #[test]
    fn test_unquoted_uuid_literal_uppercase() {
        // UUID hex is case-insensitive; uppercase must decode to the same bytes.
        let lower = where_equal_literal(
            "SELECT * FROM ks.tbl WHERE id = 550e8400-e29b-41d4-a716-446655440000",
        );
        let upper = where_equal_literal(
            "SELECT * FROM ks.tbl WHERE id = 550E8400-E29B-41D4-A716-446655440000",
        );
        assert_eq!(lower, upper);
    }

    #[test]
    fn test_uuid_starting_with_letter() {
        // A UUID whose first group starts with a hex *letter* must still be
        // recognized (it would otherwise be mis-lexed as an identifier).
        let v = where_equal_literal(
            "SELECT * FROM ks.tbl WHERE id = abcdef01-2345-6789-abcd-ef0123456789",
        );
        assert!(matches!(v, Value::Uuid(_)), "got {:?}", v);
    }

    #[test]
    fn test_uuid_does_not_break_integer_literal() {
        // Regression guard: a bare integer must still tokenize as an integer,
        // not get swallowed by the UUID probe.
        let v = where_equal_literal("SELECT * FROM ks.tbl WHERE age = 5");
        assert_eq!(v, Value::BigInt(5));
    }

    #[test]
    fn test_uuid_does_not_break_identifier_or_minus() {
        // `a716` is a plain identifier (column name), and `-` is subtraction;
        // neither should be misread as part of a UUID.
        let mut tokenizer = Tokenizer::new("a716 - 1");
        let mut next = || tokenizer.next_token().expect("must tokenize");
        assert_eq!(next(), Token::Identifier("a716".to_string()));
        assert_eq!(next(), Token::Minus);
        assert_eq!(next(), Token::Integer(1));
        // Arithmetic is not implemented. Until issue #4786 the rest of the
        // statement, `FROM` included, was silently dropped.
        assert!(parse_select("SELECT a716 - 1 FROM ks.tbl").is_err());
    }

    #[test]
    fn test_almost_uuid_too_long_is_not_uuid() {
        // 33 hex digits in the last group (one extra) must NOT match a UUID.
        // It also isn't a valid bare token, so parsing should fail rather than
        // silently produce a wrong UUID.
        let result =
            parse_select("SELECT * FROM ks.tbl WHERE id = 550e8400-e29b-41d4-a716-4466554400000");
        // Either a parse error or a non-UUID token — the key assertion is that
        // it is never decoded as a (truncated) UUID literal.
        if let Ok(stmt) = result {
            if let Some(WhereExpression::Comparison(c)) = stmt.where_clause {
                if let ComparisonRightSide::Value(SelectExpression::Literal(v)) = c.right {
                    assert!(
                        !matches!(v, Value::Uuid(_)),
                        "33-hex-digit tail must not parse as a UUID, got {:?}",
                        v
                    );
                }
            }
        }
    }

    #[test]
    fn test_blob_hex_literal() {
        let v = where_equal_literal("SELECT * FROM ks.tbl WHERE data = 0xdeadbeef");
        assert_eq!(v, Value::blob(vec![0xde, 0xad, 0xbe, 0xef]));
    }

    #[test]
    fn test_blob_hex_literal_uppercase_prefix_and_digits() {
        let v = where_equal_literal("SELECT * FROM ks.tbl WHERE data = 0XDEADBEEF");
        assert_eq!(v, Value::blob(vec![0xde, 0xad, 0xbe, 0xef]));
    }

    #[test]
    fn test_empty_blob_literal() {
        let v = where_equal_literal("SELECT * FROM ks.tbl WHERE data = 0x");
        assert_eq!(v, Value::blob(vec![]));
    }

    #[test]
    fn test_blob_odd_digit_count_errors() {
        // CQL blob literals require an even number of hex digits.
        assert!(parse_select("SELECT * FROM ks.tbl WHERE data = 0xabc").is_err());
    }

    #[test]
    fn test_zero_integer_still_parses() {
        // `0` must remain an integer literal (the blob probe only fires on `0x`).
        let v = where_equal_literal("SELECT * FROM ks.tbl WHERE age = 0");
        assert_eq!(v, Value::BigInt(0));
    }

    // --- Positional bind marker (`?`) parser tests (Issue #961) ---

    #[test]
    fn test_single_bind_marker_in_where() {
        let stmt = parse_select("SELECT * FROM ks.tbl WHERE id = ?").expect("must parse");
        assert_eq!(stmt.bind_marker_count(), 1);
        let where_expr = stmt.where_clause.expect("WHERE expected");
        match where_expr {
            WhereExpression::Comparison(ComparisonExpression {
                operator: ComparisonOperator::Equal,
                right: ComparisonRightSide::Value(SelectExpression::BindMarker(idx)),
                ..
            }) => assert_eq!(idx, 0),
            other => panic!("expected `= ?` comparison with BindMarker(0), got {other:?}"),
        }
    }

    #[test]
    fn test_multiple_bind_markers_numbered_left_to_right() {
        let stmt = parse_select("SELECT * FROM ks.tbl WHERE a = ? AND b = ?").expect("must parse");
        assert_eq!(stmt.bind_marker_count(), 2);
        // Collect marker indices from both comparisons in order.
        let WhereExpression::And(exprs) = stmt.where_clause.expect("WHERE expected") else {
            panic!("expected AND of two comparisons");
        };
        let indices: Vec<usize> = exprs
            .iter()
            .map(|e| match e {
                WhereExpression::Comparison(ComparisonExpression {
                    right: ComparisonRightSide::Value(SelectExpression::BindMarker(idx)),
                    ..
                }) => *idx,
                other => panic!("expected BindMarker comparison, got {other:?}"),
            })
            .collect();
        assert_eq!(indices, vec![0, 1]);
    }

    #[test]
    fn test_bind_marker_binds_to_literal() {
        let mut stmt = parse_select("SELECT * FROM ks.tbl WHERE id = ?").expect("must parse");
        stmt.bind_parameters(&[Value::Integer(42)])
            .expect("binding must succeed");
        let where_expr = stmt.where_clause.expect("WHERE expected");
        match where_expr {
            WhereExpression::Comparison(ComparisonExpression {
                right: ComparisonRightSide::Value(SelectExpression::Literal(v)),
                ..
            }) => assert_eq!(v, Value::Integer(42)),
            other => panic!("expected bound literal, got {other:?}"),
        }
    }

    #[test]
    fn test_bind_marker_in_list_count() {
        let stmt = parse_select("SELECT * FROM ks.tbl WHERE id IN (?, ?, ?)").expect("must parse");
        assert_eq!(stmt.bind_marker_count(), 3);
    }

    #[test]
    fn test_bind_marker_count_mismatch_errors() {
        let mut stmt = parse_select("SELECT * FROM ks.tbl WHERE id = ?").expect("must parse");
        assert!(stmt.bind_parameters(&[]).is_err(), "too few must error");
        let mut stmt2 = parse_select("SELECT * FROM ks.tbl WHERE id = ?").expect("must parse");
        assert!(
            stmt2
                .bind_parameters(&[Value::Integer(1), Value::Integer(2)])
                .is_err(),
            "too many must error"
        );
    }

    #[test]
    fn test_no_bind_markers_count_zero() {
        let stmt = parse_select("SELECT * FROM ks.tbl WHERE id = 5").expect("must parse");
        assert_eq!(stmt.bind_marker_count(), 0);
    }

    #[test]
    fn test_in_clause() {
        let stmt =
            parse_select("SELECT * FROM users WHERE status IN ('active', 'pending', 'suspended')")
                .unwrap();
        assert!(stmt.where_clause.is_some());
    }

    #[test]
    fn test_between_clause() {
        let stmt = parse_select(
            "SELECT * FROM events WHERE created_at BETWEEN '2024-01-01' AND '2024-12-31'",
        )
        .unwrap();
        assert!(stmt.where_clause.is_some());
    }
}
