//! `DELETE` and `UPDATE <kind> <name> [MATERIALIZED] STATE <table>` statements.
//!
//! Layer: language.
//! - **Owns.** The statements that change rows of a state table: the head each operation begins, the
//!   `SET` list of an update, and the condition and limit every one of them takes.
//! - **Depends on.** Shared Plexus tokens, the graph node heads and the table name the state reads
//!   share, the shared assignment and condition grammar and the shared cancel limit.
//! - **Must not know.** Which tables accept a change, which fields a row has, which rows a condition
//!   selects or how a running graph changes them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    ChangeState, FieldName, StateAssignments, StateChangeOperation, StateRowChange,
    StateTableTarget,
};

use crate::{
    lexer::{Identifier, Token, Word},
    parser_support::{ParseError, embedded, kw, tok, where_expression},
    semantic_program::{RouteClause, open_assignment, read_assignment_prefix},
    show_processor_state::changeable_processor_state_head,
    show_stream_state::materialized_state_head,
    state_inspection_clauses::state_table_ref,
    wait_limit::cancel_after_clause,
};

/// `<kind> <name> [MATERIALIZED] STATE`: the graph node whose state a statement changes, up to the
/// table's name.
fn changed_node<'src>()
-> impl Parser<'src, &'src [Token], StateTableTarget, extra::Err<ParseError<'src>>> + Clone {
    choice((
        materialized_state_head().map(StateTableTarget::MaterializedRelay),
        changeable_processor_state_head().map(StateTableTarget::Processor),
    ))
}

/// `SET <field> = <expression>, …`: what an update writes into each row it selects.
fn set_clause<'src>()
-> impl Parser<'src, &'src [Token], StateAssignments, extra::Err<ParseError<'src>>> + Clone {
    // Each assignment is read on its own, so the list's `,` is this statement's and completion
    // offers it where another assignment may follow.
    let assignment = embedded(RouteClause::Set.body_label(), read_assignment_prefix);
    kw(Identifier::Set)
        .ignore_then(assignment.clone())
        .then(
            tok(Token::Comma)
                .ignore_then(assignment)
                .repeated()
                .collect::<Vec<_>>(),
        )
        .map(|(first, rest)| StateAssignments::new(first, rest))
}

pub(crate) fn change_state_parser<'src>()
-> impl Parser<'src, &'src [Token], ChangeState, extra::Err<ParseError<'src>>> + Clone {
    let delete = kw(Identifier::Delete)
        .ignore_then(changed_node())
        .then(state_table_ref())
        .map(|named| (named, StateRowChange::Delete));
    let update = kw(Identifier::Update)
        .ignore_then(changed_node())
        .then(state_table_ref())
        .then(set_clause().map(|assignments| StateRowChange::Update(Box::new(assignments))));
    choice((delete, update))
        .then(where_expression().or_not())
        .then(cancel_after_clause().or_not())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(
            |((((target, table), change), where_clause), cancel_after)| ChangeState {
                target,
                table,
                change,
                where_clause,
                cancel_after,
            },
        )
}

/// What the tokens of a change that is still being written say of it.
pub(crate) struct WrittenChange {
    pub(crate) operation: StateChangeOperation,
    pub(crate) target: StateTableTarget,
    /// The table, once its name is written.
    pub(crate) table: Option<FieldName>,
    /// Whether the tokens end inside the `SET` list of an update.
    pub(crate) assigning: bool,
}

/// Reads a change from a statement prefix for completion, or nothing before its `STATE`.
pub(crate) fn written_change(tokens: &[Token]) -> Option<WrittenChange> {
    let operation = choice((
        kw(Identifier::Delete).to(StateChangeOperation::Delete),
        kw(Identifier::Update).to(StateChangeOperation::Update),
    ));
    let (((operation, target), table), clauses_start) = operation
        .then(changed_node())
        .then(state_table_ref().or_not())
        .map_with(|head, extra| (head, extra.span().end))
        .then_ignore(any().repeated())
        .then_ignore(end())
        .parse(tokens)
        .into_output()?;
    let clauses = tokens
        .get(clauses_start..)
        .assured("the head ends inside the tokens it was read from");
    let assigning = match (operation, clauses.split_first()) {
        (
            StateChangeOperation::Update,
            Some((
                Token::Word(Word::KnownWord {
                    iden: Identifier::Set,
                    ..
                }),
                assignments,
            )),
        ) => open_assignment(assignments).is_some(),
        _ => false,
    };
    Some(WrittenChange {
        operation,
        target,
        table,
        assigning,
    })
}

/// Whether `tokens` begin a change that already names its table, so every clause it has not written
/// yet may still follow.
pub(crate) fn names_its_table(tokens: &[Token]) -> bool {
    match written_change(tokens) {
        Some(change) => change.table.is_some(),
        None => false,
    }
}

#[cfg(test)]
#[path = "change_state_tests.rs"]
mod tests;
