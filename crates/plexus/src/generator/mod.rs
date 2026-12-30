//! Generator statement grammar.
//!
//! Layer: language.
//! - **Owns.** Parsing generator creation and alteration into generator models.
//! - **Depends on.** Shared Plexus grammar primitives and vocabulary models.
//! - **Must not know.** Generator scheduling, materialized-state execution or persistence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{AlterGenerator, AlterGeneratorOperation, CreateGenerator, CreateStatement};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, RelayRole, alter_generator_route_body,
        alter_op_separator, altered_route, completion_context, completion_tokens,
        domain_clock_period_lit, error_arms_alteration, flushed_explicit_processor_outputs,
        generator_name, generator_ref, if_not_exists_clause, into_parse_error, kw, kw_phrase3,
        lex_input, memory_request, memory_request_alteration, node_parametrization, relay_in_role,
        relay_ref, suggest_from, suggestions_from_errors, tok,
    },
};

pub fn create_generator_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateGenerator>, extra::Err<ParseError<'src>>>
+ Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Generator))
            .then(generator_name())
            .then_ignore(kw_phrase3(
                Identifier::Using,
                Identifier::Materialized,
                Identifier::State,
            ))
            .then(relay_in_role(RelayRole::State))
            .then_ignore(kw(Identifier::Each))
            .then(domain_clock_period_lit())
            .then(node_parametrization())
            .then(memory_request())
            .then(flushed_explicit_processor_outputs())
            .map(
                |(
                    (
                        ((((if_not_exists, name), materialized_relay), each), parametrized_by),
                        memory_request,
                    ),
                    output_routes,
                )| {
                    CreateStatement::new(
                        CreateGenerator {
                            labels: Default::default(),
                            memory_request,
                            name,
                            materialized_relay,
                            parametrized_by,
                            each,
                            output_routes,
                        },
                        if_not_exists,
                    )
                },
            )
    })
}

pub fn alter_generator_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterGenerator, extra::Err<ParseError<'src>>> + Clone {
    let set_materialized_state = kw(Identifier::Set)
        .ignore_then(kw(Identifier::Materialized))
        .ignore_then(kw(Identifier::State))
        .ignore_then(relay_ref())
        .map(|relay| AlterGeneratorOperation::SetMaterializedState { relay });
    let set_each = kw(Identifier::Set)
        .ignore_then(kw(Identifier::Each))
        .ignore_then(domain_clock_period_lit())
        .map(|each| AlterGeneratorOperation::SetEach { each });
    let set_parametrization = kw(Identifier::Set)
        .ignore_then(node_parametrization())
        .map(|parametrization| AlterGeneratorOperation::SetParametrization { parametrization });
    let add_route = kw(Identifier::Add)
        .ignore_then(kw(Identifier::Route))
        .ignore_then(alter_generator_route_body())
        .map(|route| AlterGeneratorOperation::AddRoute { route });
    let drop_route = kw(Identifier::Drop)
        .ignore_then(kw(Identifier::Route))
        .ignore_then(kw(Identifier::To))
        .ignore_then(relay_ref())
        .map(|relay| AlterGeneratorOperation::DropRoute { relay });
    let replace_route = kw(Identifier::Replace)
        .ignore_then(kw(Identifier::Route))
        .ignore_then(alter_generator_route_body())
        .map(|route| AlterGeneratorOperation::ReplaceRoute { route });
    let alter_route_error_arms =
        altered_route()
            .then(error_arms_alteration())
            .map(
                |(relay, alteration)| AlterGeneratorOperation::AlterRouteErrorArms {
                    relay,
                    alteration,
                },
            );
    let alter_memory_request = memory_request_alteration()
        .map(|alteration| AlterGeneratorOperation::AlterMemoryRequest { alteration });
    let operation = choice((
        set_materialized_state,
        set_each,
        set_parametrization,
        add_route,
        drop_route,
        replace_route,
        alter_route_error_arms,
        alter_memory_request,
    ))
    .boxed();

    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Generator))
        .ignore_then(generator_ref())
        .then(
            operation
                .separated_by(alter_op_separator())
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(generator, operations)| AlterGenerator {
            generator,
            operations,
        })
        .boxed()
}

pub fn parse_create_generator_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateGenerator>, Vec<ParseError<'_>>> {
    let out = create_generator_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_alter_generator_tokens(
    tokens: &[Token],
) -> Result<AlterGenerator, Vec<ParseError<'_>>> {
    let out = alter_generator_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_generator(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateGenerator>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_generator_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn parse_alter_generator(
    input: &str,
) -> error_stack::Result<AlterGenerator, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_generator_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_generator(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_generator_parser())
}

pub fn suggest_alter_generator(input: &str, cursor: usize) -> Vec<String> {
    let (source, prefix) = completion_context(input, cursor);
    let Some(tokens) = completion_tokens(&source) else {
        return Vec::new();
    };
    let out = alter_generator_parser()
        .then_ignore(end())
        .parse(tokens.as_slice());
    if !out.has_errors() {
        return Vec::new();
    }
    suggestions_from_errors(out.into_errors(), &prefix)
}

#[cfg(test)]
mod tests {
    use nervix_models::FlushPolicy;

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
    fn parses_create_generator() {
        let input = r#"
            CREATE GENERATOR synth
                USING MATERIALIZED STATE notifications
                EACH 100ms
                PARAMETRIZED BY tenant
                TO alerts
                SET user_id = relay_state.notifications.user_id,
                    topic = relay_state.notifications.topic
                FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        "#;

        let tokens = to_tokens(input);
        let parsed = parse_create_generator_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "synth");
        assert_eq!(parsed.materialized_relay.as_str(), "notifications");
        assert_eq!(parsed.each.to_string(), "100ms");
        let route = &parsed.output_routes.routes[0];
        assert_eq!(route.relay.as_str(), "alerts");
        assert_eq!(route.construction.assignments.len(), 2);
        assert_eq!(
            route.flush_policy.as_ref(),
            Some(&FlushPolicy::Each {
                interval: "100ms".to_string(),
                max_batch_size: "1MiB".to_string()
            })
        );
    }

    #[test]
    fn parses_create_generator_with_flush_each() {
        let input = r#"
            CREATE GENERATOR synth
                USING MATERIALIZED STATE notifications
                EACH 100ms
                PARAMETRIZED BY tenant
                TO alerts
                SET user_id = relay_state.notifications.user_id
                FLUSH EACH 1s MAX BATCH SIZE 1MiB;
        "#;

        let tokens = to_tokens(input);
        let parsed = parse_create_generator_tokens(&tokens).expect("parse should succeed");

        assert_eq!(
            parsed.output_routes.routes[0].flush_policy.as_ref(),
            Some(&FlushPolicy::Each {
                interval: "1s".to_string(),
                max_batch_size: "1MiB".to_string()
            })
        );
    }

    #[test]
    fn parses_create_generator_with_flush_immediate() {
        let input = r#"
            CREATE GENERATOR synth
                USING MATERIALIZED STATE notifications
                EACH 100ms
                PARAMETRIZED BY tenant
                TO alerts
                SET user_id = relay_state.notifications.user_id
                FLUSH IMMEDIATE;
        "#;

        let tokens = to_tokens(input);
        let parsed = parse_create_generator_tokens(&tokens).expect("parse should succeed");

        assert_eq!(
            parsed.output_routes.routes[0].flush_policy.as_ref(),
            Some(&FlushPolicy::Immediate)
        );
    }

    #[test]
    fn parses_create_generator_unparametrized() {
        let input = r#"
            CREATE GENERATOR synth
                USING MATERIALIZED STATE notifications
                EACH 100ms
                UNPARAMETRIZED
                TO alerts
                SET user_id = relay_state.notifications.user_id
                FLUSH IMMEDIATE;
        "#;

        let tokens = to_tokens(input);
        let parsed = parse_create_generator_tokens(&tokens).expect("parse should succeed");

        assert_eq!(
            parsed.parametrized_by,
            nervix_models::NodeParametrization::unparametrized()
        );
    }

    #[test]
    fn rejects_generator_route_without_set() {
        let tokens = to_tokens(
            "CREATE GENERATOR synth USING MATERIALIZED STATE notifications EACH 100ms \
             PARAMETRIZED BY tenant TO alerts FLUSH IMMEDIATE;",
        );
        assert!(parse_create_generator_tokens(&tokens).is_err());
    }

    #[test]
    fn parses_generator_where_clause_after_set() {
        let tokens = to_tokens(
            "CREATE GENERATOR synth USING MATERIALIZED STATE notifications EACH 100ms \
             PARAMETRIZED BY tenant TO alerts SET keep = relay_state.notifications.keep WHERE \
             output.keep FLUSH IMMEDIATE;",
        );
        let parsed = parse_create_generator_tokens(&tokens).expect("parse should succeed");
        assert!(
            parsed.output_routes.routes[0]
                .construction
                .where_clause
                .is_some()
        );
    }

    #[test]
    fn suggests_materialized_state_after_generator_name_without_cross_branch_leakage() {
        let input = "CREATE GENERATOR synth ";
        let suggestions = suggest_create_generator(input, input.len());
        assert!(suggestions.contains(&"USING MATERIALIZED STATE".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_the_materialized_relay_in_its_state_role() {
        let input = "CREATE GENERATOR synth USING MATERIALIZED STATE ";
        let suggestions = suggest_create_generator(input, input.len());
        assert!(suggestions.contains(&"ref:state_relay".to_string()));
        assert!(!suggestions.contains(&"ref:relay".to_string()));
        assert!(!suggestions.contains(&"EACH".to_string()));
    }

    #[test]
    fn suggests_parametrization_after_each_duration() {
        let input = "CREATE GENERATOR synth USING MATERIALIZED STATE notifications EACH 100ms ";
        let suggestions = suggest_create_generator(input, input.len());
        assert!(suggestions.contains(&"PARAMETRIZED BY".to_string()));
        assert!(suggestions.contains(&"UNPARAMETRIZED".to_string()));
    }

    #[test]
    fn suggests_each_after_materialized_relay_without_cross_branch_leakage() {
        let input = "CREATE GENERATOR synth USING MATERIALIZED STATE notifications ";
        let suggestions = suggest_create_generator(input, input.len());
        assert!(suggestions.contains(&"EACH".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn parses_alter_generator_operations_in_written_order() {
        let parsed = parse_alter_generator_tokens(&to_tokens(
            "ALTER GENERATOR synth SET MATERIALIZED STATE state_v2, SET EACH 250ms, SET \
             UNPARAMETRIZED, REPLACE ROUTE TO alerts SET user_id = relay_state.state_v2.user_id \
             FLUSH IMMEDIATE;",
        ))
        .expect("ALTER GENERATOR should parse");

        assert_eq!(parsed.generator.as_str(), "synth");
        assert_eq!(parsed.operations.len(), 4);
        let AlterGeneratorOperation::ReplaceRoute { route } = &parsed.operations[3] else {
            panic!("last operation should replace the route");
        };
        assert_eq!(route.relay.as_str(), "alerts");
        assert_eq!(route.construction.assignments.len(), 1);
    }

    #[test]
    fn rejects_alter_generator_inherit_route() {
        let tokens =
            to_tokens("ALTER GENERATOR synth REPLACE ROUTE TO alerts INHERIT ALL FLUSH IMMEDIATE;");
        let errors =
            parse_alter_generator_tokens(&tokens).expect_err("generator routes remain set-only");
        assert!(!errors.is_empty());
    }

    #[test]
    fn alter_generator_completion_exposes_operations_without_schema_leakage() {
        let input = "ALTER GENERATOR synth ";
        let suggestions = suggest_alter_generator(input, input.len());
        assert!(suggestions.contains(&"SET".to_string()));
        assert!(suggestions.contains(&"ADD".to_string()));
        assert!(suggestions.contains(&"DROP".to_string()));
        assert!(suggestions.contains(&"REPLACE".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }
}
