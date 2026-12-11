//! Plexus reorderer statements.
//!
//! Layer: language.
//! - **Owns.** The reorderer grammar, lowering into Models and grammar-derived completion.
//! - **Depends on.** Shared parser clauses, tokens and the vocabulary.
//! - **Must not know.** Registry validation, execution planning or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{AlterReorderer, AlterReordererOperation, CreateReorderer, CreateStatement};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, ack_mode, alter_expression_list,
        alter_op_separator, alter_processor_operation, completion_context, completion_tokens,
        duration_lit, error_arms, expression_list, filter_where_clause, flushed_processor_outputs,
        from_relay_clauses, if_not_exists_clause, into_parse_error, kw, kw_phrase2, lex_input,
        materialized_state_dependencies, node_parametrization, reorderer_name, reorderer_ref,
        suggest_from, suggestions_from_errors, tok,
    },
};

fn by_exprs<'src>()
-> impl Parser<'src, &'src [Token], Vec<nervix_models::Expression>, extra::Err<ParseError<'src>>> + Clone
{
    // The label covers the expressions only, not the `BY` that introduces them, so it means the
    // same thing here as in `ALTER REORDERER ... SET BY <expressions>`. Labelling the keyword too
    // would give one completion label two different contracts.
    kw(Identifier::By).ignore_then(expression_list("reorder_by"))
}

pub fn create_reorderer_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateReorderer>, extra::Err<ParseError<'src>>>
+ Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Reorderer))
            .then(reorderer_name())
            .then_ignore(kw(Identifier::From))
            .then(from_relay_clauses())
            .then(ack_mode().or_not())
            .then(filter_where_clause().or_not())
            .then(by_exprs())
            .then_ignore(kw(Identifier::Max))
            .then_ignore(kw(Identifier::Time))
            .then(duration_lit())
            .then(node_parametrization())
            .then(materialized_state_dependencies())
            .then(error_arms().then(flushed_processor_outputs()))
            .map(
                |(
                    (
                        (
                            (
                                (
                                    ((((if_not_exists, name), from_input), mode), filter_where),
                                    order_by,
                                ),
                                max_time,
                            ),
                            parametrized_by,
                        ),
                        materialized_state,
                    ),
                    (error_arms, outputs),
                )| {
                    CreateStatement::new(
                        CreateReorderer {
                            labels: Default::default(),
                            name,
                            from: from_input,
                            output_routes: outputs,
                            parametrized_by,
                            order_by,
                            max_time,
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

pub fn alter_reorderer_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterReorderer, extra::Err<ParseError<'src>>> + Clone {
    let set_order_by = kw(Identifier::Set)
        .ignore_then(kw(Identifier::By))
        .ignore_then(alter_expression_list("reorder_by"))
        .map(|expressions| AlterReordererOperation::SetOrderBy { expressions });
    let set_max_time = kw(Identifier::Set)
        .ignore_then(kw_phrase2(Identifier::Max, Identifier::Time))
        .ignore_then(duration_lit())
        .map(|max_time| AlterReordererOperation::SetMaxTime { max_time });
    let operation = choice((
        set_order_by,
        set_max_time,
        alter_processor_operation()
            .map(|operation| AlterReordererOperation::Processor(Box::new(operation))),
    ))
    .boxed();

    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Reorderer))
        .ignore_then(reorderer_ref())
        .then(
            operation
                .separated_by(alter_op_separator())
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(reorderer, operations)| AlterReorderer {
            reorderer,
            operations,
        })
        .boxed()
}

pub fn parse_create_reorderer_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateReorderer>, Vec<ParseError<'_>>> {
    let out = create_reorderer_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_alter_reorderer_tokens(
    tokens: &[Token],
) -> Result<AlterReorderer, Vec<ParseError<'_>>> {
    let out = alter_reorderer_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_reorderer(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateReorderer>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_reorderer_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn parse_alter_reorderer(
    input: &str,
) -> error_stack::Result<AlterReorderer, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_reorderer_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_reorderer(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_reorderer_parser())
}

pub fn suggest_alter_reorderer(input: &str, cursor: usize) -> Vec<String> {
    let (source, prefix) = completion_context(input, cursor);
    let Some(tokens) = completion_tokens(&source) else {
        return Vec::new();
    };
    let out = alter_reorderer_parser()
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

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE REORDERER tested FROM incoming",
            "BY input.value MAX TIME 1m UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE REORDERER tested FROM incoming DETACHED ",
            &["FILTER WHERE", "BY"],
        );
    }

    fn to_tokens(input: &str) -> Vec<Token> {
        lex(input)
            .expect("lexer should succeed")
            .into_iter()
            .map(|token| token.token)
            .collect()
    }

    #[test]
    fn parses_create_reorderer() {
        let tokens = to_tokens(
            "CREATE REORDERER order_notifications FROM s1 BY input.tenant, \
             concat(lower(input.id), '-', trim(input.kind)) MAX TIME 10s PARAMETRIZED BY tenant \
             TO s2 SET id = trim(input.id) WHERE output.id != '' FLUSH EACH 100ms MAX BATCH SIZE \
             1MiB;",
        );
        let parsed = parse_create_reorderer_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.name.as_str(), "order_notifications");
        assert_eq!(parsed.from.from[0].as_str(), "s1");
        assert_eq!(parsed.output_routes.routes[0].relay.as_str(), "s2");
        assert_eq!(parsed.order_by.len(), 2);
        assert_eq!(parsed.max_time, "10s");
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
        let construction = parsed
            .output_routes
            .routes
            .first()
            .map(|output| &output.construction)
            .expect("route construction should parse");
        assert!(construction.where_clause.is_some());
        assert!(!construction.assignments.is_empty());
    }

    #[test]
    fn parses_alter_reorderer_operations_and_expression_commas() {
        let parsed = parse_alter_reorderer(
            "ALTER REORDERER order_notifications SET BY concat(input.source, ','), input.id, SET \
             MAX TIME 20s, SET FILTER WHERE concat(input.source, ',') != '', ADD FROM s2 WHERE \
             input.active, ADD ROUTE TO s3 INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("ALTER REORDERER should parse");

        assert_eq!(parsed.operations.len(), 5);
        let AlterReordererOperation::SetOrderBy { expressions } = &parsed.operations[0] else {
            panic!("first operation should set the ordering key");
        };
        assert_eq!(expressions.len(), 2);
    }

    #[test]
    fn a_max_call_stays_in_the_ordering_before_max_time() {
        let parsed = parse_create_reorderer(
            "CREATE REORDERER peaks_in_order FROM readings BY max(input.readings), input.id MAX \
             TIME 10s UNPARAMETRIZED TO ordered_readings INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("a call to max must stay in the ordering");

        assert_eq!(
            parsed.order_by,
            vec![
                crate::parse_expression("max(input.readings)").expect("valid expression"),
                crate::parse_expression("input.id").expect("valid expression"),
            ]
        );
        assert_eq!(parsed.max_time, "10s");
    }

    #[test]
    fn an_ordering_opening_with_a_parenthesis_still_begins_after_the_filters() {
        let parsed = parse_create_reorderer(
            "CREATE REORDERER peaks_in_order FROM readings WHERE input.id > 0 FILTER WHERE \
             input.active BY (input.first + input.second) * 2, input.id MAX TIME 10s \
             UNPARAMETRIZED TO ordered_readings INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("BY takes an expression, so the parenthesis after it opens that expression");

        assert_eq!(
            parsed.filter_where,
            Some(crate::parse_expression("input.active").expect("valid expression"))
        );
        assert_eq!(
            parsed.order_by,
            vec![
                crate::parse_expression("(input.first + input.second) * 2")
                    .expect("valid expression"),
                crate::parse_expression("input.id").expect("valid expression"),
            ]
        );
    }

    #[test]
    fn a_bare_max_after_a_comma_is_an_ordering_and_the_next_max_begins_max_time() {
        let parsed = parse_create_reorderer(
            "CREATE REORDERER peaks_in_order FROM readings BY input.id, max MAX TIME 10s \
             UNPARAMETRIZED TO ordered_readings INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("an ordering is due after the comma, so the bare max is a field");

        assert_eq!(
            parsed.order_by,
            crate::parse_expression_list("input.id, max").expect("valid expressions")
        );
        assert_eq!(parsed.max_time, "10s");
    }

    #[test]
    fn a_bare_operation_keyword_after_a_comma_in_an_alter_ordering_begins_the_next_operation() {
        assert!(
            parse_alter_reorderer("ALTER REORDERER peaks_in_order SET BY input.id, drop;").is_err(),
            "a bare drop after a comma heads an operation, and DROP alone is none"
        );
        let parsed =
            parse_alter_reorderer("ALTER REORDERER peaks_in_order SET BY input.id, `drop`;")
                .expect("a quoted drop is a field");
        assert_eq!(
            parsed.operations,
            vec![AlterReordererOperation::SetOrderBy {
                expressions: crate::parse_expression_list("input.id, `drop`")
                    .expect("valid expressions"),
            }]
        );
    }

    #[test]
    fn completion_after_a_keyword_named_ordering_offers_max() {
        let input = "CREATE REORDERER peaks_in_order FROM readings BY input.id, max ";
        let suggestions = suggest_create_reorderer(input, input.len());
        assert!(suggestions.contains(&"MAX".to_string()), "{suggestions:?}");
    }

    #[test]
    fn rejects_alter_reorderer_without_operations_or_complete_ordering() {
        assert!(parse_alter_reorderer("ALTER REORDERER order_notifications;").is_err());
        assert!(
            parse_alter_reorderer("ALTER REORDERER order_notifications SET BY, SET MAX TIME 1s;")
                .is_err()
        );
    }

    #[test]
    fn alter_reorderer_completion_exposes_specific_and_shared_operations() {
        let input = "ALTER REORDERER order_notifications SET ";
        let suggestions = suggest_alter_reorderer(input, input.len());
        assert!(suggestions.contains(&"BY".to_string()));
        assert!(suggestions.contains(&"MAX TIME".to_string()));
        assert!(suggestions.contains(&"FILTER".to_string()));
        assert!(suggestions.contains(&"ATTACHED".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn parses_reorderer_error_arms_of_its_own_before_its_first_route() {
        let tokens = to_tokens(
            "CREATE REORDERER order_notifications FROM s1 BY input.id MAX TIME 10s PARAMETRIZED \
             BY tenant ON EVALUATION ERROR DROP TO s2 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE \
             1MiB;",
        );
        let parsed = parse_create_reorderer_tokens(&tokens).expect("node error arms parse");
        assert_eq!(parsed.body.error_arms.len(), 1);
        assert!(parsed.body.output_routes.routes[0].error_arms.is_empty());
    }

    #[test]
    fn suggests_flush_on_output_without_cross_branch_leakage() {
        let input = "CREATE REORDERER order_notifications FROM s1 BY input.id MAX TIME 10s \
                     UNPARAMETRIZED TO s2 FL";
        let suggestions = suggest_create_reorderer(input, input.len());
        assert!(suggestions.contains(&"FLUSH EACH".to_string()));
        assert!(suggestions.contains(&"FLUSH IMMEDIATE".to_string()));
        assert!(!suggestions.contains(&"PARAMETRIZED BY".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }
}
