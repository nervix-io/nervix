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
    ProcessorKey, SemanticReference,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        KeyCompletion, LexedInput, ParseError, ParseFromSourceError, ack_mode, alter_op_separator,
        alter_processor_operation, completion_context, completion_tokens, deduplicator_name,
        deduplicator_ref, duration_lit, error_arms, filter_where_clause, flushed_processor_outputs,
        from_relay_clauses, if_not_exists_clause, into_parse_error, kw, kw_phrase2, kw_phrase3,
        lex_input, materialized_state_dependencies, node_parametrization, processor_key, relay_ref,
        schema_ref, suggest_from, suggestions_from_errors, tok,
    },
    semantic_program::{RouteClause, read_processor_key_prefix},
};

fn deduplicate_on<'src>(
    inside_alter: bool,
) -> impl Parser<'src, &'src [Token], ProcessorKey, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Identifier::Deduplicate, Identifier::On, Identifier::Schema)
        .ignore_then(processor_key(inside_alter))
}

/// The key schema and input of the construction at the cursor. The shared construction parser
/// decides where the key ends so clauses after MAX TIME or the next ALTER operation use their own
/// completion scope.
pub(crate) fn key_completion(tokens: &[Token]) -> Option<KeyCompletion> {
    let keyword = |token: &Token, expected| matches!(token, Token::Word(crate::lexer::Word::KnownWord { iden, .. }) if *iden == expected);
    let first = tokens.first()?;
    let inside_alter = keyword(first, Identifier::Alter);
    let (input, head_len) = if inside_alter {
        let head = kw(Identifier::Alter)
            .ignore_then(kw(Identifier::Deduplicator))
            .ignore_then(deduplicator_ref())
            .map_with(|name, extra| (name, extra.span().end))
            .lazy()
            .parse(tokens)
            .into_output()?;
        (SemanticReference::DeduplicatorInputField(head.0), head.1)
    } else {
        let head = kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .ignore_then(kw(Identifier::Deduplicator))
            .ignore_then(deduplicator_name())
            .ignore_then(kw(Identifier::From))
            .ignore_then(relay_ref())
            .map_with(|relay, extra| (relay, extra.span().end))
            .lazy()
            .parse(tokens)
            .into_output()?;
        (SemanticReference::RelayField(head.0), head.1)
    };
    let body = tokens.get(head_len..)?;
    let start = body.windows(3).rposition(|window| {
        keyword(&window[0], Identifier::Deduplicate)
            && keyword(&window[1], Identifier::On)
            && keyword(&window[2], Identifier::Schema)
    })?;
    let (schema, clauses) = body.get(start.checked_add(3)?..)?.split_first()?;
    let schema = schema_ref()
        .then_ignore(end())
        .parse(std::slice::from_ref(schema))
        .into_output()?;
    if let Some((first, tail)) = clauses.split_first() {
        let first = if keyword(first, Identifier::Inherit) {
            RouteClause::Inherit
        } else if keyword(first, Identifier::Set) {
            RouteClause::Set
        } else {
            return None;
        };
        let separator = if inside_alter {
            crate::parser_support::alter_list_separator().boxed()
        } else {
            tok(Token::Comma).boxed()
        };
        if let Ok(prefix) = read_processor_key_prefix(tail, first, separator)
            && prefix.length < tail.len()
        {
            return None;
        }
    }
    Some(KeyCompletion {
        schema,
        input,
        scope: Identifier::Input,
    })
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
            .then(deduplicate_on(false))
            .then_ignore(kw(Identifier::Max))
            .then_ignore(kw(Identifier::Time))
            .then(duration_lit())
            .boxed()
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
                                    deduplicate_on,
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
                            error_arms,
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
        .ignore_then(deduplicate_on(true))
        .map(|key| AlterDeduplicatorOperation::SetDeduplicateOn { key });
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
            "DEDUPLICATE ON SCHEMA remembered INHERIT value MAX TIME 1m UNPARAMETRIZED TO \
             outgoing INHERIT ALL FLUSH IMMEDIATE",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE DEDUPLICATOR tested FROM incoming DETACHED ",
            &["FILTER WHERE", "DEDUPLICATE ON SCHEMA"],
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
                DEDUPLICATE ON SCHEMA remembered INHERIT transaction_id
                MAX TIME 10m
                PARAMETRIZED BY tenant
                TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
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
            parsed.deduplicate_on.inherit,
            Some(nervix_models::Inheritance::Fields(vec![
                nervix_models::InheritedField {
                    field: nervix_models::FieldName::parse("transaction_id").expect("field name"),
                    leak_sensitive: false,
                }
            ]))
        );
        assert_eq!(parsed.deduplicate_on.schema.as_str(), "remembered");
        assert_eq!(parsed.max_time, "10m");
        assert_eq!(parsed.mode, AckMode::Attached);
    }

    #[test]
    fn parses_alter_deduplicator_operations_and_assignment_commas() {
        let parsed = parse_alter_deduplicator(
            "ALTER DEDUPLICATOR dedup_txns SET DEDUPLICATE ON SCHEMA remembered SET source = \
             concat(input.source, ','), id = input.transaction_id, SET MAX TIME 20m, SET FILTER \
             WHERE concat(input.source, ',') != '', ADD FROM ss2 WHERE input.active, ADD ROUTE TO \
             ss3 INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("ALTER DEDUPLICATOR should parse");

        assert_eq!(parsed.operations.len(), 5);
        let AlterDeduplicatorOperation::SetDeduplicateOn { key } = &parsed.operations[0] else {
            panic!("first operation should set the deduplication key");
        };
        assert_eq!(key.assignments.len(), 2);
    }

    #[test]
    fn a_max_call_stays_in_the_key_before_max_time() {
        let parsed = parse_create_deduplicator(
            "CREATE DEDUPLICATOR distinct_peaks FROM readings FILTER WHERE max(input.readings) > \
             output.total DEDUPLICATE ON SCHEMA remembered SET peak = max(input.readings), id = \
             input.id MAX TIME 10m UNPARAMETRIZED TO distinct_readings INHERIT ALL FLUSH \
             IMMEDIATE;",
        )
        .expect("a call to max must stay in the filter and the key");

        assert_eq!(
            parsed.filter_where,
            Some(
                crate::parse_expression("max(input.readings) > output.total")
                    .expect("valid expression")
            )
        );
        assert_eq!(parsed.deduplicate_on.assignments.len(), 2);
        assert_eq!(
            parsed.deduplicate_on.assignments[0].value,
            crate::parse_expression("max(input.readings)").expect("valid expression")
        );
        assert_eq!(parsed.max_time, "10m");
    }

    #[test]
    fn a_field_named_max_can_be_inherited_before_max_time() {
        let parsed = parse_create_deduplicator(
            "CREATE DEDUPLICATOR distinct_peaks FROM readings DEDUPLICATE ON SCHEMA remembered \
             INHERIT id, max MAX TIME 10m UNPARAMETRIZED TO distinct_readings INHERIT ALL FLUSH \
             IMMEDIATE;",
        )
        .expect("a key is due after the comma, so the bare max is a field");

        assert_eq!(
            parsed.deduplicate_on.inherit,
            Some(nervix_models::Inheritance::Fields(
                ["id", "max"]
                    .into_iter()
                    .map(|field| nervix_models::InheritedField {
                        field: nervix_models::FieldName::parse(field).expect("field name"),
                        leak_sensitive: false
                    })
                    .collect(),
            ))
        );
        assert_eq!(parsed.max_time, "10m");
    }

    #[test]
    fn completion_after_a_keyword_named_key_offers_max() {
        let input = "CREATE DEDUPLICATOR distinct_peaks FROM readings DEDUPLICATE ON SCHEMA \
                     remembered INHERIT id, max ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"MAX".to_string()), "{suggestions:?}");
        let input = "CREATE DEDUPLICATOR distinct_peaks FROM readings DEDUPLICATE ON SCHEMA ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert_eq!(suggestions, vec!["ref:schema".to_string()]);
    }

    #[test]
    fn rejects_empty_key_construction() {
        let source = "CREATE DEDUPLICATOR checked FROM incoming DEDUPLICATE ON SCHEMA remembered \
                      MAX TIME 1m UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE;";
        assert!(parse_create_deduplicator(source).is_err(), "{source}");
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
        assert!(suggestions.contains(&"DEDUPLICATE ON SCHEMA".to_string()));
        assert!(suggestions.contains(&"MAX TIME".to_string()));
        assert!(suggestions.contains(&"FILTER".to_string()));
        assert!(suggestions.contains(&"ATTACHED".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn parses_source_where_after_from_relay() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 WHERE input.value = 1 DEDUPLICATE ON SCHEMA \
             remembered INHERIT transaction_id MAX TIME 10m PARAMETRIZED BY tenant TO ss2 INHERIT \
             ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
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
             != 2 DEDUPLICATE ON SCHEMA remembered INHERIT transaction_id MAX TIME 10m \
             PARAMETRIZED BY tenant TO ss3 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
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
    fn parses_ordered_deduplicator_assignments() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON SCHEMA remembered INHERIT ALL \
             EXCEPT amount SET transaction_id = concat(lower(input.transaction_id), '-', \
             trim(input.source)), amount = abs(input.amount) MAX TIME 10m PARAMETRIZED BY tenant \
             TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        );
        let parsed = parse_create_deduplicator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.deduplicate_on.assignments.len(), 2);
    }

    #[test]
    fn parses_create_detached_deduplicator() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DETACHED DEDUPLICATE ON SCHEMA remembered \
             INHERIT transaction_id MAX TIME 10m PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH \
             EACH 100ms MAX BATCH SIZE 1MiB;",
        );
        let parsed = parse_create_deduplicator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.mode, AckMode::Detached);
    }

    #[test]
    fn parses_deduplicator_flush_each() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON SCHEMA remembered INHERIT \
             transaction_id MAX TIME 10m PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH EACH \
             100ms MAX BATCH SIZE 1MiB;",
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
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON SCHEMA remembered INHERIT \
             transaction_id MAX 100 PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH IMMEDIATE;",
        );
        let errors = parse_create_deduplicator_tokens(&tokens).expect_err("parse must fail");
        let debug = format!("{errors:?}");
        assert!(debug.contains("TIME"));
    }

    #[test]
    fn rejects_empty_source_where() {
        let tokens = to_tokens(
            "CREATE DEDUPLICATOR dedup_txns FROM ss1 WHERE DEDUPLICATE ON SCHEMA remembered \
             INHERIT transaction_id MAX TIME 10m PARAMETRIZED BY tenant TO ss2 INHERIT ALL FLUSH \
             EACH 100ms MAX BATCH SIZE 1MiB;",
        );
        let errors = parse_create_deduplicator_tokens(&tokens).expect_err("parse must fail");
        assert!(!errors.is_empty());
    }

    #[test]
    fn suggests_where_after_from_relay() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"WHERE".to_string()));
        assert!(suggestions.contains(&"DEDUPLICATE ON SCHEMA".to_string()));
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
        assert!(suggestions.contains(&"DEDUPLICATE ON SCHEMA".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_deduplicate_on_as_compound_keyword() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"DEDUPLICATE ON SCHEMA".to_string()));
    }

    #[test]
    fn suggests_schema_after_deduplicate_on_schema() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON SCHEMA ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"ref:schema".to_string()));
        assert!(!suggestions.contains(&"ref:input_relay".to_string()));
    }

    #[test]
    fn suggests_time_after_max_without_schema_leakage() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON SCHEMA remembered \
                     INHERIT transaction_id MAX ";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"TIME".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_flush_on_output_without_cross_branch_leakage() {
        let input = "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON SCHEMA remembered \
                     INHERIT id MAX TIME 10m UNPARAMETRIZED TO ss2 FL";
        let suggestions = suggest_create_deduplicator(input, input.len());
        assert!(suggestions.contains(&"FLUSH EACH".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }
}
