//! Plexus reingestor statements.
//!
//! Layer: language.
//! - **Owns.** The reingestor grammar, lowering into Models and grammar-derived completion.
//! - **Depends on.** Shared parser clauses, tokens and the vocabulary.
//! - **Must not know.** Registry validation, execution planning or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{AlterReingestor, CreateReingestor, CreateStatement};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, ack_mode, alter_op_separator,
        alter_reingestor_operation, completion_context, completion_tokens, error_arms,
        filter_where_clause, flushed_ingestor_outputs, from_relay_clauses, if_not_exists_clause,
        into_parse_error, kw, lex_input, materialized_state_dependencies, memory_request,
        reingestor_name, reingestor_ref, suggest_from, suggestions_from_errors, tok,
    },
};

pub fn create_reingestor_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateReingestor>, extra::Err<ParseError<'src>>>
+ Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Reingestor))
            .then(reingestor_name())
            .then_ignore(kw(Identifier::From))
            .then(from_relay_clauses())
            .then(ack_mode().or_not())
            .then(filter_where_clause().or_not())
            .then(materialized_state_dependencies())
            .then(memory_request())
            .then(error_arms().then(flushed_ingestor_outputs()))
            .map(
                |(
                    (
                        (
                            ((((if_not_exists, name), from_input), mode), filter_where),
                            materialized_state,
                        ),
                        memory_request,
                    ),
                    (error_arms, outputs),
                )| {
                    CreateStatement::new(
                        CreateReingestor {
                            labels: Default::default(),
                            memory_request,
                            name,
                            from: from_input,
                            output_routes: outputs,
                            mode: mode.unwrap_or_default(),
                            filter_where,
                            materialized_state,
                            error_arms,
                        },
                        if_not_exists,
                    )
                },
            )
    })
}

pub fn alter_reingestor_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterReingestor, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Reingestor))
        .ignore_then(reingestor_ref())
        .then(
            alter_reingestor_operation()
                .separated_by(alter_op_separator())
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(reingestor, operations)| AlterReingestor {
            reingestor,
            operations,
        })
        .boxed()
}

pub fn parse_create_reingestor_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateReingestor>, Vec<ParseError<'_>>> {
    let out = create_reingestor_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_alter_reingestor_tokens(
    tokens: &[Token],
) -> Result<AlterReingestor, Vec<ParseError<'_>>> {
    let out = alter_reingestor_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_reingestor(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateReingestor>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_reingestor_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn parse_alter_reingestor(
    input: &str,
) -> error_stack::Result<AlterReingestor, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_reingestor_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_reingestor(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_reingestor_parser())
}

pub fn suggest_alter_reingestor(input: &str, cursor: usize) -> Vec<String> {
    let (source, prefix) = completion_context(input, cursor);
    let Some(tokens) = completion_tokens(&source) else {
        return Vec::new();
    };
    let out = alter_reingestor_parser()
        .then_ignore(end())
        .parse(tokens.as_slice());
    if !out.has_errors() {
        return Vec::new();
    }
    suggestions_from_errors(out.into_errors(), &prefix)
}

#[cfg(test)]
mod tests {
    use nervix_models::{AckMode, FlushPolicy};

    use super::*;
    use crate::lexer::lex;

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE REINGESTOR tested FROM incoming",
            "TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE REINGESTOR tested FROM incoming DETACHED ",
            &[
                "FILTER WHERE",
                "USING MATERIALIZED STATE",
                "MEMORY REQUEST",
                "ON",
                "TO",
            ],
        );
    }

    fn to_tokens(input: &str) -> Vec<Token> {
        lex(input)
            .expect("lexer should succeed")
            .into_iter()
            .map(|t| t.token)
            .collect()
    }

    #[test]
    fn parses_create_reingestor() {
        let tokens = to_tokens(
            "CREATE REINGESTOR repartition FROM notifications TO tenant_notifications \
             PARAMETRIZED BY tenant_user SET tenant = message.tenant FLUSH EACH 100ms MAX BATCH \
             SIZE 1MiB;",
        );
        let parsed = parse_create_reingestor_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.name.as_str(), "repartition");
        assert_eq!(parsed.from.from[0].as_str(), "notifications");
        assert_eq!(
            parsed
                .output_routes
                .routes
                .first()
                .expect("output route should parse")
                .relay
                .as_str(),
            "tenant_notifications"
        );
        assert_eq!(
            parsed.output_routes.routes[0]
                .parametrization
                .as_ref()
                .and_then(nervix_models::RouteParametrization::parametrizer)
                .map(|branch| branch.as_str()),
            Some("tenant_user")
        );
        assert_eq!(parsed.mode, AckMode::Attached);
    }

    #[test]
    fn parses_parametrized_by() {
        let tokens = to_tokens(
            "CREATE REINGESTOR repartition FROM notifications TO tenant_notifications \
             PARAMETRIZED BY tenant_branch SET tenant = message.tenant FLUSH EACH 100ms MAX BATCH \
             SIZE 1MiB;",
        );
        let parsed = parse_create_reingestor_tokens(&tokens).expect("parse should succeed");
        assert_eq!(
            parsed.output_routes.routes[0]
                .parametrization
                .as_ref()
                .and_then(nervix_models::RouteParametrization::parametrizer)
                .map(|branch| branch.as_str()),
            Some("tenant_branch")
        );
    }

    #[test]
    fn parses_create_reingestor_unparametrized() {
        let tokens = to_tokens(
            "CREATE REINGESTOR repartition FROM notifications TO tenant_notifications \
             UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        );
        let parsed = parse_create_reingestor_tokens(&tokens).expect("parse should succeed");
        assert_eq!(
            parsed.output_routes.routes[0].parametrization,
            Some(nervix_models::RouteParametrization::Unparametrized)
        );
    }

    #[test]
    fn parses_parametrized_by_with_set() {
        let input = "CREATE REINGESTOR repartition FROM notifications TO tenant_notifications \
                     PARAMETRIZED BY tenant_branch SET tenant = message.tenant FLUSH EACH 100ms \
                     MAX BATCH SIZE 1MiB;";

        let parsed =
            parse_create_reingestor_tokens(&to_tokens(input)).expect("parse should succeed");

        assert_eq!(
            parsed.output_routes.routes[0]
                .parametrization
                .as_ref()
                .and_then(nervix_models::RouteParametrization::parametrizer)
                .map(|branch| branch.as_str()),
            Some("tenant_branch")
        );
        assert_eq!(
            parsed.output_routes.routes[0]
                .parametrization
                .as_ref()
                .expect("branch must parse")
                .assignments()
                .len(),
            1
        );
    }

    #[test]
    fn rejects_bare_by() {
        let input = "CREATE REINGESTOR repartition FROM notifications TO tenant_notifications \
                     FLUSH EACH 100ms MAX BATCH SIZE 1MiB BY tenant_branch;";

        parse_create_reingestor_tokens(&to_tokens(input))
            .expect_err("bare BY is not a parametrization mode");
    }

    #[test]
    fn rejects_unparametrized_with_ttl() {
        let input = "CREATE REINGESTOR repartition FROM notifications TO tenant_notifications \
                     FLUSH EACH 100ms MAX BATCH SIZE 1MiB UNPARAMETRIZED TTL 5m;";

        parse_create_reingestor_tokens(&to_tokens(input))
            .expect_err("TTL must not follow UNPARAMETRIZED");
    }

    #[test]
    fn parses_create_reingestor_detached() {
        let tokens = to_tokens(
            "CREATE REINGESTOR repartition FROM notifications DETACHED TO tenant_notifications \
             PARAMETRIZED BY tenant_branch SET tenant = message.tenant FLUSH EACH 100ms MAX BATCH \
             SIZE 1MiB;",
        );
        let parsed = parse_create_reingestor_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.mode, AckMode::Detached);
    }

    #[test]
    fn parses_reingestor_flush_each() {
        let tokens = to_tokens(
            "CREATE REINGESTOR repartition FROM notifications TO tenant_notifications \
             PARAMETRIZED BY tenant_branch SET tenant = message.tenant FLUSH EACH 100ms MAX BATCH \
             SIZE 1MiB;",
        );
        let parsed = parse_create_reingestor_tokens(&tokens).expect("parse should succeed");
        assert_eq!(
            parsed.output_routes.routes[0]
                .flush_policy
                .as_ref()
                .expect("output flush policy should parse"),
            &FlushPolicy::Each {
                interval: "100ms".to_string(),
                max_batch_size: "1MiB".to_string()
            }
        );
    }

    #[test]
    fn suggests_parametrized_by_as_compound_keyword() {
        let input = "CREATE REINGESTOR r FROM a TO b PaR";
        let suggestions = suggest_create_reingestor(input, input.len());
        assert!(suggestions.contains(&"PARAMETRIZED BY".to_string()));
    }

    #[test]
    fn suggests_unparametrized_as_branch_selection_choice() {
        let input = "CREATE REINGESTOR r FROM a TO b ";
        let suggestions = suggest_create_reingestor(input, input.len());
        assert!(suggestions.contains(&"UNPARAMETRIZED".to_string()));
    }

    #[test]
    fn named_routes_complete_with_branch_key_assignments() {
        for command in [
            "CREATE REINGESTOR tested FROM incoming TO outgoing PARAMETRIZED BY by_tenant ",
            "ALTER REINGESTOR tested ADD ROUTE TO outgoing PARAMETRIZED BY by_tenant ",
            "ALTER REINGESTOR tested REPLACE ROUTE TO outgoing PARAMETRIZED BY by_tenant ",
        ] {
            crate::conformance_support::assert_offers_exactly(command, &["SET"]);
        }
    }

    #[test]
    fn suggests_stream_after_to() {
        let input = "CREATE REINGESTOR r FROM input TO ";
        let suggestions = suggest_create_reingestor(input, input.len());
        assert!(suggestions.contains(&"ref:relay".to_string()));
    }

    #[test]
    fn suggests_flush_on_output() {
        let input = "CREATE REINGESTOR r FROM input TO output UNPARAMETRIZED FL";
        let suggestions = suggest_create_reingestor(input, input.len());
        assert!(suggestions.contains(&"FLUSH EACH".to_string()));
    }

    #[test]
    fn parses_alter_reingestor_multi_operation_with_expression_commas() {
        let parsed = parse_alter_reingestor_tokens(&to_tokens(
            "ALTER REINGESTOR repartition SET FILTER WHERE concat(input.tenant, input.region) = \
             'acme-us', SET DETACHED, REPLACE ROUTE TO tenant_notifications INHERIT ALL \
             UNPARAMETRIZED FLUSH IMMEDIATE;",
        ))
        .expect("ALTER REINGESTOR should parse");

        assert_eq!(parsed.reingestor.as_str(), "repartition");
        assert_eq!(parsed.operations.len(), 3);
    }

    #[test]
    fn rejects_node_wide_parametrization_on_alter_reingestor() {
        let tokens = to_tokens("ALTER REINGESTOR repartition SET PARAMETRIZED BY tenant;");
        let errors = parse_alter_reingestor_tokens(&tokens)
            .expect_err("reingestor parametrization is configured per route");
        assert!(!errors.is_empty());
    }

    #[test]
    fn alter_reingestor_completion_exposes_shared_operations_without_schema_leakage() {
        let input = "ALTER REINGESTOR repartition ";
        let suggestions = suggest_alter_reingestor(input, input.len());
        assert!(suggestions.contains(&"SET".to_string()));
        assert!(suggestions.contains(&"ADD".to_string()));
        assert!(suggestions.contains(&"DROP".to_string()));
        assert!(suggestions.contains(&"ALTER".to_string()));
        assert!(suggestions.contains(&"REPLACE".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }
}
