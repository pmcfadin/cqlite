//! `INSERT` statement parsing.

use super::*;

/// Parse INSERT statement
///
/// `INSERT JSON ... DEFAULT UNSET` is refused: [`CqlInsert`] has nowhere to record it.
pub fn parse_insert_statement(input: &str) -> Result<CqlInsert> {
    let (insert, default_unset) = parse_insert_with_default(input)?;
    refuse_default_unset(default_unset)?;
    Ok(insert)
}

/// [`parse_insert_statement`] plus whether an `INSERT JSON` ended in `DEFAULT UNSET`.
pub(crate) fn parse_insert_with_default(input: &str) -> Result<(CqlInsert, bool)> {
    check_input_length(input)?;
    finish_parse("INSERT", input, insert_statement_impl)
}

pub(super) fn refuse_default_unset(present: bool) -> Result<()> {
    if present {
        return Err(ParserError::syntax(
            "INSERT JSON DEFAULT UNSET cannot be represented in the parsed statement; \
             execute the CQL text instead"
                .to_string(),
            SourcePosition::start(),
        )
        .into());
    }
    Ok(())
}

/// Parse `[DEFAULT (NULL | UNSET)]` after a JSON literal (Cassandra 5.0.8 `Parser.g`
/// `jsonInsertStatement`); `true` means `UNSET`.
fn json_default(input: &str) -> IResult<&str, bool> {
    let (input, value) = opt(preceded(
        tuple((ws, keyword("default"), ws1)),
        alt((
            map(keyword("null"), |_| false),
            map(keyword("unset"), |_| true),
        )),
    ))(input)?;
    Ok((input, value.unwrap_or(false)))
}

/// Parse the trailing clause shared by both VALUES and JSON INSERT forms:
/// optional IF NOT EXISTS followed by optional USING clause.
fn insert_trailer(input: &str) -> IResult<&str, (bool, Option<CqlUsing>)> {
    let (input, _) = ws(input)?;
    let (input, if_not_exists) = opt(tuple((
        keyword("if"),
        ws1,
        keyword("not"),
        ws1,
        keyword("exists"),
    )))(input)?;
    let (input, using) = opt(using_clause)(input)?;
    let (input, _) = ws(input)?;
    Ok((input, (if_not_exists.is_some(), using)))
}

pub(super) fn insert_statement_impl(input: &str) -> IResult<&str, (CqlInsert, bool)> {
    let (input, _) = ws(input)?;
    let (input, _) = keyword("insert")(input)?;
    let (input, _) = ws1(input)?;
    let (input, _) = keyword("into")(input)?;
    let (input, _) = ws1(input)?;

    // Table name
    let (input, table) = qualified_table_name(input)?;
    let (input, _) = ws(input)?;

    // Check for JSON syntax: INSERT INTO table JSON '...'
    if let Ok((json_input, _)) = keyword("json")(input) {
        let (json_input, _) = ws1(json_input)?;
        let (json_input, json_str) = string_literal(json_input)?;
        let (json_input, default_unset) = json_default(json_input)?;
        let (json_input, (if_not_exists, using)) = insert_trailer(json_input)?;

        let insert = CqlInsert {
            table,
            columns: vec![],
            values: CqlInsertValues::Json(json_str),
            if_not_exists,
            using,
        };
        return Ok((json_input, (insert, default_unset)));
    }

    // Column list
    let (input, _) = char('(')(input)?;
    let (input, _) = ws(input)?;
    let (input, columns) = separated_list1(tuple((ws, char(','), ws)), identifier)(input)?;
    let (input, _) = ws(input)?;
    let (input, _) = char(')')(input)?;
    let (input, _) = ws(input)?;

    // VALUES clause
    let (input, _) = keyword("values")(input)?;
    let (input, _) = ws(input)?;
    let (input, _) = char('(')(input)?;
    let (input, _) = ws(input)?;
    let (input, values) = separated_list1(tuple((ws, char(','), ws)), expression)(input)?;
    let (input, _) = ws(input)?;
    let (input, _) = char(')')(input)?;
    let (input, (if_not_exists, using)) = insert_trailer(input)?;

    let insert = CqlInsert {
        table,
        columns,
        values: CqlInsertValues::Values(values),
        if_not_exists,
        using,
    };
    Ok((input, (insert, false)))
}
