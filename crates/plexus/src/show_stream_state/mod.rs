use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{FieldName, RelayName, ShowRelayMaterializedState, StateTableTarget};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, into_parse_error, kw, lex_input, relay_ref,
        suggest_from,
    },
    state_inspection_clauses::{state_table_clauses, state_table_ref},
};

/// `RELAY <name> MATERIALIZED STATE`: the relay whose state table a statement reads or changes.
pub(crate) fn materialized_state_head<'src>()
-> impl Parser<'src, &'src [Token], RelayName, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Relay)
        .ignore_then(relay_ref())
        .then_ignore(kw(Identifier::Materialized))
        .then_ignore(kw(Identifier::State))
}

pub fn show_stream_materialized_state_parser<'src>()
-> impl Parser<'src, &'src [Token], ShowRelayMaterializedState, extra::Err<ParseError<'src>>> + Clone
{
    kw(Identifier::Show)
        .ignore_then(materialized_state_head())
        .then(state_table_clauses())
        .map(|(relay, clauses)| ShowRelayMaterializedState {
            relay,
            table: clauses.table,
            where_clause: clauses.where_clause,
            page: clauses.page,
            format: clauses.format,
        })
}

/// Reads the relay head and optional table name from a statement prefix for completion.
pub(crate) fn state_table_head(tokens: &[Token]) -> Option<(StateTableTarget, Option<FieldName>)> {
    kw(Identifier::Show)
        .ignore_then(materialized_state_head())
        .then(state_table_ref().or_not())
        .then_ignore(any().repeated())
        .then_ignore(end())
        .parse(tokens)
        .into_output()
        .map(|(relay, table)| (StateTableTarget::MaterializedRelay(relay), table))
}

pub fn parse_show_stream_materialized_state_tokens(
    tokens: &[Token],
) -> Result<ShowRelayMaterializedState, Vec<ParseError<'_>>> {
    let out = show_stream_materialized_state_parser()
        .then_ignore(end())
        .parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_show_stream_materialized_state(
    input: &str,
) -> error_stack::Result<ShowRelayMaterializedState, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_show_stream_materialized_state_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_show_stream_materialized_state(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, show_stream_materialized_state_parser())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lexer::lex;

    fn to_tokens(input: &str) -> Vec<Token> {
        lex(input)
            .expect("lexer should succeed")
            .into_iter()
            .map(|t| t.token)
            .collect()
    }

    #[test]
    fn parses_show_stream_materialized_state() {
        let tokens = to_tokens("SHOW RELAY notifications MATERIALIZED STATE record;");
        let parsed =
            parse_show_stream_materialized_state_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.relay.as_str(), "notifications");
        assert_eq!(parsed.table.as_str(), "record");
        assert!(parsed.where_clause.is_none());
    }

    #[test]
    fn suggests_relay_reference_after_show_stream() {
        let input = "SHOW RELAY ";
        let suggestions = suggest_show_stream_materialized_state(input, input.len());
        assert!(suggestions.contains(&"ref:relay".to_string()));
    }

    #[test]
    fn suggests_materialized_after_relay_reference() {
        let input = "SHOW RELAY notifications ";
        let suggestions = suggest_show_stream_materialized_state(input, input.len());
        assert!(suggestions.contains(&"MATERIALIZED".to_string()));
    }
}

#[cfg(test)]
mod inspection_clauses_tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{InspectionFormat, Statement};

    use crate::statement::{parse_statement, suggest_statement};

    #[test]
    fn tables_conditions_limits_continuations_and_formats_are_semantic_models() {
        for condition in [
            "partition = 3",
            "branch.tenant = 'alpha'",
            "state.seq > 10 AND branch.shard = -7",
            "partition = 0 AND branch.tenant = 'alpha' AND state.active",
        ] {
            let text = format!(
                "SHOW RELAY events MATERIALIZED STATE record WHERE {condition} LIMIT 2 AFTER \
                 $cursor$opaque'position$cursor$ FORMAT JSON;"
            );
            let statement =
                parse_statement(&text).assured("the clauses are in their declared order");
            let Statement::ShowRelayMaterializedState(show) = &statement else {
                panic!("inspection");
            };
            assert_eq!(show.table.as_str(), "record");
            assert_eq!(show.format, InspectionFormat::Json);
            assert!(show.where_clause.is_some());
            let page = show.page.as_ref().assured("a page was requested");
            assert_eq!(page.limit.get(), 2);
            assert_eq!(page.after.as_deref(), Some("opaque'position"));
            let canonical = statement
                .to_canonical_plexus()
                .assured("literal clauses render");
            assert_eq!(
                parse_statement(&canonical).assured("canonical grammar"),
                statement
            );
        }
        let Statement::ShowRelayMaterializedState(show) = parse_statement(
            "show relay events materialized state record where partition = 1 limit 1 format text;",
        )
        .assured("keywords are case insensitive") else {
            panic!("inspection");
        };
        assert_eq!(show.table.as_str(), "record");
        assert!(show.where_clause.is_some());
        assert_eq!(show.format, InspectionFormat::Text);
    }

    #[test]
    fn invalid_table_where_and_page_forms_are_refused() {
        for suffix in [
            "",
            "LIMIT 1",
            "FORMAT JSON",
            "WHERE partition = 0",
            "record LIMIT 0",
            "record LIMIT -1",
            "record LIMIT 1.5",
            "record LIMIT 18446744073709551616",
            "record AFTER 'position'",
            "record LIMIT 1 AFTER 3",
            "record FORMAT JSON LIMIT 1",
            "record FORMAT XML",
            "record WHERE",
            "record WHERE LIMIT 1",
            "record LIMIT 1 WHERE partition = 0",
        ] {
            let statement = if suffix.is_empty() {
                "SHOW RELAY events MATERIALIZED STATE;".to_string()
            } else {
                format!("SHOW RELAY events MATERIALIZED STATE {suffix};")
            };
            assert!(parse_statement(&statement).is_err(), "{statement}");
        }
    }

    #[test]
    fn completion_composes_the_current_state_table_clauses_without_statement_leakage() {
        for (prefix, expected) in [
            ("SHOW RELAY events MATERIALIZED STATE ", "ref:state_table"),
            ("SHOW RELAY events MATERIALIZED STATE record ", "WHERE"),
            ("SHOW RELAY events MATERIALIZED STATE record ", "LIMIT"),
            ("SHOW RELAY events MATERIALIZED STATE record ", "FORMAT"),
            (
                "SHOW RELAY events MATERIALIZED STATE record WHERE ",
                "where_expression",
            ),
            (
                "SHOW RELAY events MATERIALIZED STATE record FORMAT ",
                "JSON",
            ),
            (
                "SHOW RELAY events MATERIALIZED STATE record LIMIT 1 ",
                "AFTER",
            ),
        ] {
            let suggestions = suggest_statement(prefix, prefix.len());
            assert!(
                suggestions.iter().any(|item| item == expected),
                "{prefix}: {suggestions:?}"
            );
            assert!(
                !suggestions
                    .iter()
                    .any(|item| item == "CREATE" || item == "RESET" || item == "FOR"),
                "{prefix}: {suggestions:?}"
            );
        }
    }
}
