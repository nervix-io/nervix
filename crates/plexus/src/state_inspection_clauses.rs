//! The clauses every state inspection statement ends with.
//!
//! Layer: language.
//! - **Owns.** The state table's name, which a statement that changes the table shares, the
//!   state-table clauses (`<table>`, optional `WHERE`, optional `LIMIT`/`AFTER`, optional `FORMAT`)
//!   for the six state-table kinds, and the `FOR`/`LIMIT`/`FORMAT` clauses for `SHOW WASM PROCESSOR
//!   ... STATE`.
//! - **Depends on.** Shared Plexus tokens, `WHERE` expression parsing, the branch-selection grammar
//!   and inspection vocabulary.
//! - **Must not know.** Which entity a statement inspects, runtime state or inspection pages.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the boundary declared above")
)]

use chumsky::prelude::*;
use nervix_models::{
    Expression, FieldName, InspectionFormat, StateBranchSelection, StateInspectionPageRequest,
    WasmStateInspectionFormat,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        ParseError, inspection_format, kw, nonzero_u64_value, parse_name_excluding_reserved,
        string_lit, tok, where_expression,
    },
};

/// Clause keywords that follow a state table name and therefore never stand in the table position.
const STATE_TABLE_RESERVED: &[Identifier] = &[
    Identifier::For,
    Identifier::Where,
    Identifier::Limit,
    Identifier::After,
    Identifier::Format,
    Identifier::Cancel,
    Identifier::Set,
];

/// The required table name in `SHOW`, `DELETE` or `UPDATE <kind> <name> [MATERIALIZED] STATE
/// <table>`.
pub(crate) fn state_table_ref<'src>()
-> impl Parser<'src, &'src [Token], FieldName, extra::Err<ParseError<'src>>> + Clone {
    parse_name_excluding_reserved("ref:state_table", STATE_TABLE_RESERVED, FieldName::parse)
}

/// What a state-table read asks for after `STATE`: the required table name, optional `WHERE`,
/// optional page bounds and optional presentation format.
pub(crate) struct StateTableClauses {
    pub(crate) table: FieldName,
    pub(crate) where_clause: Option<Expression>,
    pub(crate) page: Option<StateInspectionPageRequest>,
    pub(crate) format: InspectionFormat,
}

/// What a WASM state inspection statement asks for after it names the inspected processor.
pub(crate) struct StateInspectionClauses<F> {
    pub(crate) selection: Option<StateBranchSelection>,
    pub(crate) page: Option<StateInspectionPageRequest>,
    pub(crate) format: F,
}

pub(crate) fn state_table_clauses<'src>()
-> impl Parser<'src, &'src [Token], StateTableClauses, extra::Err<ParseError<'src>>> + Clone {
    let page = page_clause();
    state_table_ref()
        .then(where_expression().or_not())
        .then(page.or_not())
        .then(
            kw(Identifier::Format)
                .ignore_then(inspection_format())
                .or_not(),
        )
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(
            |(((table, where_clause), page), format)| StateTableClauses {
                table,
                where_clause,
                page,
                format: format.unwrap_or_default(),
            },
        )
}

pub(crate) fn wasm_state_inspection_clauses<'src>() -> impl Parser<
    'src,
    &'src [Token],
    StateInspectionClauses<WasmStateInspectionFormat>,
    extra::Err<ParseError<'src>>,
> + Clone {
    clauses(choice((
        kw(Identifier::Text).to(WasmStateInspectionFormat::Text),
        kw(Identifier::Jsonl).to(WasmStateInspectionFormat::Jsonl),
    )))
}

fn page_clause<'src>()
-> impl Parser<'src, &'src [Token], StateInspectionPageRequest, extra::Err<ParseError<'src>>> + Clone
{
    kw(Identifier::Limit)
        .ignore_then(nonzero_u64_value("row_limit", "LIMIT must be positive"))
        .then(kw(Identifier::After).ignore_then(string_lit()).or_not())
        .map(|(limit, after)| StateInspectionPageRequest { limit, after })
}

fn clauses<'src, F: Default>(
    format: impl Parser<'src, &'src [Token], F, extra::Err<ParseError<'src>>> + Clone,
) -> impl Parser<'src, &'src [Token], StateInspectionClauses<F>, extra::Err<ParseError<'src>>> + Clone
{
    let page = page_clause();
    crate::state_branch_selection::branch_selection()
        .or_not()
        .then(page.or_not())
        .then(kw(Identifier::Format).ignore_then(format).or_not())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|((selection, page), format)| StateInspectionClauses {
            selection,
            page,
            format: format.unwrap_or_default(),
        })
}
