//! `DELETE <kind> <name> [MATERIALIZED] STATE <table>` statements.
//!
//! Layer: language.
//! - **Owns.** The statement that deletes rows of a state table: its head, its condition and its
//!   limit.
//! - **Depends on.** Shared Plexus tokens, the graph node heads and the table name the state reads
//!   share, the shared condition and the shared cancel limit.
//! - **Must not know.** Which tables accept a change, which rows a condition selects or how a
//!   running graph removes them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the boundary declared above")
)]

use chumsky::prelude::*;
use nervix_models::{DeleteState, FieldName, StateTableTarget};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{ParseError, kw, tok, where_expression},
    show_processor_state::processor_state_head,
    show_stream_state::materialized_state_head,
    state_inspection_clauses::state_table_ref,
    wait_limit::cancel_after_clause,
};

/// `DELETE <kind> <name> [MATERIALIZED] STATE`, up to the table's name.
fn delete_state_head<'src>()
-> impl Parser<'src, &'src [Token], StateTableTarget, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Delete).ignore_then(choice((
        materialized_state_head().map(StateTableTarget::MaterializedRelay),
        processor_state_head().map(StateTableTarget::Processor),
    )))
}

pub(crate) fn delete_state_parser<'src>()
-> impl Parser<'src, &'src [Token], DeleteState, extra::Err<ParseError<'src>>> + Clone {
    delete_state_head()
        .then(state_table_ref())
        .then(where_expression().or_not())
        .then(cancel_after_clause().or_not())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(
            |(((target, table), where_clause), cancel_after)| DeleteState {
                target,
                table,
                where_clause,
                cancel_after,
            },
        )
}

/// Whether `tokens` begin a delete that already names its table, so every clause it has not written
/// yet may still follow.
pub(crate) fn names_its_table(tokens: &[Token]) -> bool {
    matches!(state_table_head(tokens), Some((_, Some(_))))
}

/// Reads the head and the optional table name from a statement prefix for completion.
pub(crate) fn state_table_head(tokens: &[Token]) -> Option<(StateTableTarget, Option<FieldName>)> {
    delete_state_head()
        .then(state_table_ref().or_not())
        .then_ignore(any().repeated())
        .then_ignore(end())
        .parse(tokens)
        .into_output()
}

#[cfg(test)]
#[path = "delete_state_tests.rs"]
mod tests;
