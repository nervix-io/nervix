//! Plexus deduplicator statements.
//!
//! Layer: language.
//! - **Owns.** The deduplicator grammar, lowering into Models and grammar-derived completion.
//! - **Depends on.** Shared parser clauses, tokens and the vocabulary.
//! - **Must not know.** Registry validation, execution planning or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    AlterDeduplicator, AlterDeduplicatorOperation, CreateDeduplicator, CreateStatement,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, ack_mode, alter_expression_list,
        alter_op_separator, alter_processor_operation, completion_context, completion_tokens,
        deduplicator_name, deduplicator_ref, duration_lit, expression_list, filter_where_clause,
        flushed_processor_outputs, from_relay_clauses, if_not_exists_clause, into_parse_error, kw,
        kw_phrase2, lex_input, materialized_state_dependencies, node_parametrization, suggest_from,
        suggestions_from_errors, tok,
    },
};

fn deduplicate_on_exprs<'src>()
-> impl Parser<'src, &'src [Token], Vec<nervix_models::Expression>, extra::Err<ParseError<'src>>> + Clone
{
    kw_phrase2(Identifier::Deduplicate, Identifier::On)
        .ignore_then(expression_list("deduplicate_on"))
}

pub fn create_deduplicator_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateDeduplicator>, extra::Err<ParseError<'src>>>
+ Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Deduplicator))
            .then(deduplicator_name())
            .then_ignore(kw(Identifier::From))
            .then(from_relay_clauses())
            .then(ack_mode().or_not())
            .then(filter_where_clause().or_not())
            .boxed()
            .then(deduplicate_on_exprs())
            .then_ignore(kw(Identifier::Max))
            .then_ignore(kw(Identifier::Time))
            .then(duration_lit())
            .boxed()
            .then(node_parametrization())
            .then(materialized_state_dependencies())
            .then(flushed_processor_outputs())
            .map(
                |(
                    (
                        (
                            (
                                (
                                    ((((if_not_exists, name), from_input), mode), filter_where),
                                    deduplicate_on,
                                ),
                                max_time,
                            ),
                            parametrized_by,
                        ),
                        materialized_state,
                    ),
                    outputs,
                )| {
                    CreateStatement::new(
                        CreateDeduplicator {
                            labels: Default::default(),
                            name,
                            from: from_input,
                            output_routes: outputs,
                            parametrized_by,
                            deduplicate_on,
                            max_time,
                            mode: mode.unwrap_or_default(),
                            filter_where,
                            materialized_state,
                        },
                        if_not_exists,
                    )
                },
            )
            .boxed()
    })
}

pub fn alter_deduplicator_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterDeduplicator, extra::Err<ParseError<'src>>> + Clone {
    let set_deduplicate_on = kw(Identifier::Set)
        .ignore_then(kw_phrase2(Identifier::Deduplicate, Identifier::On))
        .ignore_then(alter_expression_list("deduplicate_on"))
        .map(|expressions| AlterDeduplicatorOperation::SetDeduplicateOn { expressions });
    let set_max_time = kw(Identifier::Set)
        .ignore_then(kw_phrase2(Identifier::Max, Identifier::Time))
        .ignore_then(duration_lit())
        .map(|max_time| AlterDeduplicatorOperation::SetMaxTime { max_time });
    let operation = choice((
        set_deduplicate_on,
        set_max_time,
        alter_processor_operation()
            .map(|operation| AlterDeduplicatorOperation::Processor(Box::new(operation))),
    ))
    .boxed();

    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Deduplicator))
        .ignore_then(deduplicator_ref())
        .then(
            operation
                .separated_by(alter_op_separator())
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(deduplicator, operations)| AlterDeduplicator {
            deduplicator,
            operations,
        })
        .boxed()
}

pub fn parse_create_deduplicator_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateDeduplicator>, Vec<ParseError<'_>>> {
    let out = create_deduplicator_parser()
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

pub fn parse_alter_deduplicator_tokens(
    tokens: &[Token],
) -> Result<AlterDeduplicator, Vec<ParseError<'_>>> {
    let out = alter_deduplicator_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_deduplicator(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateDeduplicator>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_deduplicator_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn parse_alter_deduplicator(
    input: &str,
) -> error_stack::Result<AlterDeduplicator, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_deduplicator_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_deduplicator(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_deduplicator_parser())
}

pub fn suggest_alter_deduplicator(input: &str, cursor: usize) -> Vec<String> {
    let (source, prefix) = completion_context(input, cursor);
    let Some(tokens) = completion_tokens(&source) else {
        return Vec::new();
    };
    let out = alter_deduplicator_parser()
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
            "CREATE DEDUPLICATOR tested FROM incoming",
            "DEDUPLICATE ON input.value MAX TIME 1m UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH \
             IMMEDIATE ON MESSAGE ERROR LOG",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE DEDUPLICATOR tested FROM incoming DETACHED ",
            &["FILTER WHERE", "DEDUPLICATE ON"],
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
    fn parses_create_deduplicator() {
        let input = r#"
            CREATE DEDUPLICATOR dedup_txns
                FROM ss1
                DEDUPLICATE ON input.transaction_id
                MAX TIME 10m
                PARAMETRIZED BY tenant
                TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB
                ON MESSAGE ERROR LOG;
        "#;

        let tokens = to_tokens(input);
        let parsed = parse_create_deduplicator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.name.as_str(), "dedup_txns");
        assert_eq!(parsed.from.from[0].as_str(), "ss1");
        assert_eq!(
            parsed
                .output_routes
                .routes
                .first()
                .expect("output route should parse")
                .relay
                .as_str(),
            "ss2"
        );
        assert_eq!(
            parsed.deduplicate_on,
            vec![crate::parse_expression("input.transaction_id").expect("valid expression")]
        );
        assert_eq!(parsed.max_time, "10m");
        assert_eq!(parsed.mode, AckMode::Attached);
    }

    #[test]
    fn parses_alter_deduplicator_operations_and_expression_commas() {
        let parsed = parse_alter_deduplicator(
            "ALTER DEDUPLICATOR dedup_txns SET DEDUPLICATE ON concat(input.source, ','), \
             input.transaction_id, SET MAX TIME 20m, SET FILTER WHERE concat(input.source, ',') \
             != '', ADD FROM ss2 WHERE input.active, ADD ROUTE TO ss3 INHERIT ALL FLUSH IMMEDIATE \
             ON MESSAGE ERROR LOG;",
        )
        .expect("ALTER DEDUPLICATOR should parse");

        assert_eq!(parsed.operations.len(), 5);
        let AlterDeduplicatorOperation::SetDeduplicateOn { expressions } = &parsed.operations[0]
        else {
            panic!("first operation should set the deduplication key");
        };
        assert_eq!(expressions.len(), 2);
    }

    #[test]
    fn a_max_call_stays_in_the_key_before_max_time() {
        let parsed = parse_create_deduplicator(
            "CREATE DEDUPLICATOR distinct_peaks FROM readings FILTER WHERE max(input.readings) > \
             output.total DEDUPLICATE ON max(input.readings), input.id MAX TIME 10m \
             UNPARAMETRIZED TO distinct_readings INHERIT ALL FLUSH IMMEDIATE ON MESSAGE ERROR LOG;",
        )
        .expect("a call to max must stay in the filter and the key");

        assert_eq!(
            parsed.filter_where,
            Some(
                crate::parse_expression("max(input.readings) > output.total")
                    .expect("valid expression")
            )
        );
        assert_eq!(
            parsed.deduplicate_on,
            vec![
                crate::parse_expression("max(input.readings)").expect("valid expression"),
                crate::parse_expression("input.id").expect("valid expression"),
            ]
        );
        assert_eq!(parsed.max_time, "10m");
    }

    #[test]
    fn a_bare_max_after_a_comma_is_a_key_and_the_next_max_begins_max_time() {
        let parsed = parse_create_deduplicator(
            "CREATE DEDUPLICATOR distinct_peaks FROM readings DEDUPLICATE ON input.id, max MAX \
             TIME 10m UNPARAMETRIZED TO distinct_readings INHERIT ALL FLUSH IMMEDIATE ON MESSAGE \
             ERROR LOG;",
        )
        .expect("a key is due after the comma, so the bare max is a field");

        assert_eq!(
            parsed.deduplicate_on,
            crate::parse_expression_list("input.id, max").expect("valid expressions")
        );
        assert_eq!(parsed.max_time, "10m");
    }

    #[test]
    fn completion_after_a_keyword_named_key_offers_max() {
        let input =
            "CREATE DEDUPLICATOR distinct_peaks FROM readings DEDUPLICATE ON input.id, max ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"MAX".to_string()), "{suggestions:?}");
        let input = "CREATE DEDUPLICATOR distinct_peaks FROM readings DEDUPLICATE ON ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert_eq!(suggestions, vec!["deduplicate_on".to_string()]);
    }

    #[test]
    fn rejects_alter_deduplicator_without_operations_or_complete_key() {
        assert!(parse_alter_deduplicator("ALTER DEDUPLICATOR dedup_txns;").is_err());
        assert!(
            parse_alter_deduplicator(
                "ALTER DEDUPLICATOR dedup_txns SET DEDUPLICATE ON, SET MAX TIME 1s;"
            )
            .is_err()
        );
    }

    #[test]
    fn alter_deduplicator_completion_exposes_specific_and_shared_operations() {
        let input = "ALTER DEDUPLICATOR dedup_txns SET ";
        let suggestions = suggest_alter_deduplicator(input, input.len());
        assert!(suggestions.contains(&"DEDUPLICATE ON".to_string()));
        assert!(suggestions.contains(&"MAX TIME".to_string()));
        assert!(suggestions.contains(&"FILTER".to_string()));
        assert!(suggestions.contains(&"ATTACHED".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn parses_source_where_after_from_relay() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 WHERE input.value = 1 DEDUPLICATE ON \
             input.transaction_id MAX TIME 10m PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH \
             EACH 100ms MAX BATCH SIZE 1MiB ON MESSAGE ERROR LOG;",
        );
        let parsed = parse_create_deduplicator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.from.from[0].as_str(), "ss1");
        assert_eq!(parsed.from.r#where.len(), 1);
        assert_eq!(parsed.from.r#where[0].relay.as_str(), "ss1");
        assert_eq!(
            parsed.from.r#where[0].where_clause,
            crate::parse_expression("input.value = 1").expect("valid expression")
        );
    }

    #[test]
    fn parses_multiple_from_relays_with_source_where() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 WHERE input.value = 1, ss2 WHERE input.value \
             != 2 DEDUPLICATE ON input.transaction_id MAX TIME 10m PARAMETRIZED BY tenant TO ss3 \
             INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB ON MESSAGE ERROR LOG;",
        );
        let parsed = parse_create_deduplicator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(
            parsed
                .from
                .from
                .iter()
                .map(|relay| relay.as_str())
                .collect::<Vec<_>>(),
            vec!["ss1", "ss2"]
        );
        assert_eq!(parsed.from.r#where.len(), 2);
        assert_eq!(parsed.from.r#where[0].relay.as_str(), "ss1");
        assert_eq!(
            parsed.from.r#where[0].where_clause,
            crate::parse_expression("input.value = 1").expect("valid expression")
        );
        assert_eq!(parsed.from.r#where[1].relay.as_str(), "ss2");
        assert_eq!(
            parsed.from.r#where[1].where_clause,
            crate::parse_expression("input.value != 2").expect("valid expression")
        );
    }

    #[test]
    fn parses_deduplicator_expression_list() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON \
             concat(lower(input.transaction_id), '-', trim(input.source)), abs(input.amount) MAX \
             TIME 10m PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE \
             1MiB ON MESSAGE ERROR LOG;",
        );
        let parsed = parse_create_deduplicator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.deduplicate_on.len(), 2);
    }

    #[test]
    fn parses_create_detached_deduplicator() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DETACHED DEDUPLICATE ON input.transaction_id \
             MAX TIME 10m PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH \
             SIZE 1MiB ON MESSAGE ERROR LOG;",
        );
        let parsed = parse_create_deduplicator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.mode, AckMode::Detached);
    }

    #[test]
    fn parses_deduplicator_flush_each() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON input.transaction_id MAX TIME \
             10m PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB \
             ON MESSAGE ERROR LOG;",
        );
        let parsed = parse_create_deduplicator_tokens(&tokens).expect("parse should succeed");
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
    fn rejects_missing_time_keyword() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON input.transaction_id MAX 100 \
             PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH IMMEDIATE ON MESSAGE ERROR LOG;",
        );
        let errors = parse_create_deduplicator_tokens(&tokens).expect_err("parse must fail");
        let debug = format!("{errors:?}");
        assert!(debug.contains("TIME"));
    }

    #[test]
    fn rejects_empty_source_where() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 WHERE DEDUPLICATE ON input.transaction_id \
             MAX TIME 10m PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH \
             SIZE 1MiB ON MESSAGE ERROR LOG;",
        );
        let errors = parse_create_deduplicator_tokens(&tokens).expect_err("parse must fail");
        assert!(!errors.is_empty());
    }

    #[test]
    fn suggests_where_after_from_relay() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"WHERE".to_string()));
        assert!(suggestions.contains(&"DEDUPLICATE ON".to_string()));
    }

    #[test]
    fn suggests_relay_after_from_comma_without_schema_keyword_leakage() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1, ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"ref:input_relay".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_to_after_source_where_without_cross_branch_leakage() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 WHERE input.active ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"DEDUPLICATE ON".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_deduplicate_on_as_compound_keyword() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"DEDUPLICATE ON".to_string()));
    }

    #[test]
    fn suggests_field_name_after_deduplicate_on() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"deduplicate_on".to_string()));
        assert!(!suggestions.contains(&"ref:input_relay".to_string()));
    }

    #[test]
    fn suggests_time_after_max_without_schema_leakage() {
        let input =
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON input.transaction_id MAX ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"TIME".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_flush_on_output_without_cross_branch_leakage() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON input.id MAX TIME 10m \
                     UNPARAMETRIZED TO ss2 FL";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"FLUSH EACH".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }
}
