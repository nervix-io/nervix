//! `CANCEL '<id>'`, `ENFORCE '<id>'` and `SHOW OPERATIONS` syntax.
//!
//! Layer: language.
//! - **Owns.** The statements that end a waiting operation's wait by hand and that list the waiting
//!   operations, and whether a source is one of the former alone.
//! - **Depends on.** Shared grammar primitives and the semantic operation Models.
//! - **Must not know.** Which operations wait, or how one is called off or forced through.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "parses operation commands and inspection")
)]

use chumsky::prelude::*;
use nervix_models::{
    CommandExecutionReference, OperationResolution, ResolveOperation, ShowOperations,
};
use strum::IntoEnumIterator as _;

use crate::{
    lexer::{Identifier, Token},
    parser_support::{LexedInput, ParseError, kw, kw_phrase, lex_input, tok},
};

/// A waiting operation named by its identity, written as a quoted literal.
///
/// The identity is the execution reference the operation was requested under, printed when its
/// statement begins to wait and listed by `SHOW OPERATIONS`. The label goes on the literal itself,
/// not on the checked parser, so the check keeps its explanation.
fn operation_id<'src>()
-> impl Parser<'src, &'src [Token], CommandExecutionReference, extra::Err<ParseError<'src>>> + Clone
{
    select! {
        Token::StringLiteral(value) => value,
    }
    .labelled("operation_id")
    .try_map(|value, span| {
        CommandExecutionReference::parse(value)
            .map_err(|error| Rich::custom(span, format!("operation_id: {error}")))
    })
    .boxed()
}

pub(super) fn resolve_operation_parser<'src>()
-> impl Parser<'src, &'src [Token], ResolveOperation, extra::Err<ParseError<'src>>> + Clone {
    let resolution = choice((
        kw(Identifier::Cancel).to(OperationResolution::Cancel),
        kw(Identifier::Enforce).to(OperationResolution::Enforce),
    ));
    resolution
        .then(operation_id())
        .map(|(resolution, operation)| ResolveOperation {
            resolution,
            operation,
        })
        .then_ignore(tok(Token::Semicolon).or_not())
}

pub(super) fn show_operations_parser<'src>()
-> impl Parser<'src, &'src [Token], ShowOperations, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase([Identifier::Show, Identifier::Operations])
        .then_ignore(tok(Token::Semicolon).or_not())
        .to(ShowOperations)
}

/// The operation command `source` is, when it is exactly one and nothing else.
///
/// A source that does not begin with a command's keyword is refused by its first word, before any
/// of it is lexed, so deciding this costs a long batch of statements nothing.
pub fn single_operation_command(source: &str) -> Option<ResolveOperation> {
    let first = source.split_ascii_whitespace().next()?;
    if !OperationResolution::iter()
        .any(|resolution| first.eq_ignore_ascii_case(resolution.keyword()))
    {
        return None;
    }
    let Ok(LexedInput { tokens, .. }) = lex_input(source) else {
        return None;
    };
    let parsed = resolve_operation_parser()
        .then_ignore(end())
        .parse(tokens.as_slice());
    parsed.into_output()
}

#[cfg(test)]
mod tests {
    use nervix_models::Statement;

    use super::*;
    use crate::statement::{parse_statement, suggest_statement};

    const ID: &str = "0198c0de-0000-7000-8000-000000000001";

    fn suggest(input: &str) -> Vec<String> {
        suggest_statement(input, input.len())
    }

    #[test]
    fn parses_both_commands_and_keeps_their_canonical_text() {
        for (keyword, resolution) in [
            ("CANCEL", OperationResolution::Cancel),
            ("ENFORCE", OperationResolution::Enforce),
        ] {
            let parsed = parse_statement(&format!("{keyword} '{ID}';"))
                .expect("an operation command parses");
            let Statement::ResolveOperation(resolve) = &parsed else {
                panic!("{keyword} must parse to an operation command, not {parsed:?}");
            };
            assert_eq!(resolve.resolution, resolution);
            assert_eq!(resolve.operation.as_str(), ID);
            let canonical = parsed
                .to_canonical_plexus()
                .expect("an operation command has canonical text");
            assert_eq!(canonical, format!("{keyword} '{ID}';"));
            assert_eq!(
                parse_statement(&canonical).expect("canonical text parses"),
                parsed
            );
        }
        let lowercase = parse_statement(&format!("cancel '{ID}'"));
        assert!(lowercase.is_ok(), "keywords are case-insensitive");
    }

    #[test]
    fn refuses_a_missing_unquoted_or_invalid_id_and_a_clause() {
        for source in [
            "CANCEL;".to_string(),
            "ENFORCE;".to_string(),
            "CANCEL operation;".to_string(),
            "CANCEL '';".to_string(),
            "ENFORCE 'not a reference';".to_string(),
            format!("CANCEL '{ID}' AFTER 30s;"),
            format!("ENFORCE AFTER 30s '{ID}';"),
            format!("CANCEL STOP '{ID}';"),
        ] {
            assert!(
                parse_statement(&source).is_err(),
                "'{source}' must be refused"
            );
        }
    }

    #[test]
    fn parses_show_operations_and_refuses_a_tail() {
        assert_eq!(
            parse_statement("SHOW OPERATIONS;").expect("SHOW OPERATIONS parses"),
            Statement::ShowOperations(ShowOperations)
        );
        assert!(parse_statement("SHOW OPERATIONS FORMAT JSON;").is_err());
        assert!(parse_statement("SHOW OPERATION;").is_err());
    }

    #[test]
    fn completion_follows_the_composed_grammar() {
        let start = suggest("");
        assert!(start.contains(&"CANCEL".to_string()));
        assert!(start.contains(&"ENFORCE".to_string()));
        for source in ["CANCEL ", "ENFORCE "] {
            assert_eq!(suggest(source), vec!["operation_id".to_string()]);
        }
        let shown = suggest("SHOW ");
        assert!(shown.contains(&"OPERATIONS".to_string()));
        assert!(!shown.contains(&"CANCEL".to_string()));
        assert_eq!(suggest("SHOW OPER"), vec!["OPERATIONS".to_string()]);
        assert_eq!(suggest("STOP CANCEL "), vec!["AFTER".to_string()]);
    }

    #[test]
    fn a_single_operation_command_is_told_apart_from_every_other_source() {
        let command = single_operation_command(&format!(" CANCEL '{ID}' ; "))
            .expect("the source is one operation command");
        assert_eq!(command.resolution, OperationResolution::Cancel);
        assert!(single_operation_command(&format!("ENFORCE '{ID}'")).is_some());
        for source in [
            String::new(),
            "STOP;".to_string(),
            "STOP CANCEL AFTER 1s;".to_string(),
            "CANCEL".to_string(),
            format!("CANCEL '{ID}'; STOP;"),
            format!("STOP; CANCEL '{ID}';"),
            "CANCEL '".to_string(),
        ] {
            assert_eq!(
                single_operation_command(&source),
                None,
                "'{source}' is not one operation command"
            );
        }
    }
}
