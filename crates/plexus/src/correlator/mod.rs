//! Plexus correlator statements.
//!
//! Layer: language.
//! - **Owns.** The correlator grammar, lowering into Models and grammar-derived completion.
//! - **Depends on.** Shared parser clauses, tokens and the vocabulary.
//! - **Must not know.** Registry validation, execution planning or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    CorrelationKey, CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy,
    CreateCorrelator, CreateStatement, ProcessorInputs,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, RelayRole, ack_mode, collect_for,
        correlator_name, duration_lit, error_arms, flushed_explicit_processor_outputs,
        from_relay_clause, if_not_exists_clause, into_parse_error, key_construction, kw,
        kw_phrase2, kw_phrase3, lex_input, materialized_state_dependencies, memory_request,
        node_parametrization, relay_in_role, schema_ref, suggest_from, tok,
    },
};

pub(crate) mod key_completion;

/// `CORRELATE BY SCHEMA <schema> LEFT <construction> RIGHT <construction>`: the key both sides
/// construct, each from its own record.
fn correlate_by_clause<'src>()
-> impl Parser<'src, &'src [Token], CorrelationKey, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Identifier::Correlate, Identifier::By, Identifier::Schema)
        .ignore_then(schema_ref())
        .then(kw(Identifier::Left).ignore_then(key_construction(false)))
        .then(kw(Identifier::Right).ignore_then(key_construction(false)))
        .map(|((schema, left), right)| CorrelationKey {
            schema,
            left,
            right,
        })
        .boxed()
}

fn match_policy<'src>()
-> impl Parser<'src, &'src [Token], CorrelatorMatchPolicy, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Match).ignore_then(choice((
        kw(Identifier::Earliest).to(CorrelatorMatchPolicy::Earliest),
        kw(Identifier::Latest).to(CorrelatorMatchPolicy::Latest),
    )))
}

fn side_from_clauses<'src>(
    side: Identifier,
) -> impl Parser<'src, &'src [Token], ProcessorInputs, extra::Err<ParseError<'src>>> + Clone {
    kw(side)
        .ignore_then(kw(Identifier::From))
        .ignore_then(
            from_relay_clause()
                .separated_by(tok(Token::Comma))
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then(collect_for().or_not())
        .map(|(inputs, collect_policy)| {
            let mut from = Vec::with_capacity(inputs.len());
            let mut r#where = Vec::new();
            for (relay, mut relay_where) in inputs {
                from.push(relay);
                r#where.append(&mut relay_where);
            }
            let mut inputs = ProcessorInputs::new(from, r#where);
            inputs.collect_policy = collect_policy;
            inputs
        })
}

/// What a correlator does with records of one side when they time out; `role` names that side's
/// timeout relay.
fn timeout_action<'src>(
    role: RelayRole,
) -> impl Parser<'src, &'src [Token], CorrelationTimeoutAction, extra::Err<ParseError<'src>>> + Clone
{
    choice((
        kw(Identifier::Drop).to(CorrelationTimeoutAction::Drop),
        kw_phrase2(Identifier::Send, Identifier::To)
            .ignore_then(relay_in_role(role))
            .map(|relay| CorrelationTimeoutAction::SendTo { relay }),
    ))
}

fn timeout_policy<'src>()
-> impl Parser<'src, &'src [Token], CorrelationTimeoutPolicy, extra::Err<ParseError<'src>>> + Clone
{
    kw_phrase3(Identifier::On, Identifier::Correlation, Identifier::Timeout)
        .ignore_then(timeout_action(RelayRole::LeftTimeout))
        .then_ignore(tok(Token::Comma))
        .then(timeout_action(RelayRole::RightTimeout))
        .map(|(left, right)| CorrelationTimeoutPolicy { left, right })
}

pub fn create_correlator_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateCorrelator>, extra::Err<ParseError<'src>>>
+ Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Correlator))
            .then(correlator_name())
            .then(side_from_clauses(Identifier::Left))
            .then(side_from_clauses(Identifier::Right))
            .then(ack_mode().or_not())
            .boxed()
            .then(correlate_by_clause())
            .then(match_policy())
            .then_ignore(kw(Identifier::Max))
            .then_ignore(kw(Identifier::Time))
            .then(duration_lit())
            .then(timeout_policy())
            .boxed()
            .then(node_parametrization())
            .then(materialized_state_dependencies())
            .then(memory_request())
            .then(error_arms().then(flushed_explicit_processor_outputs()))
            .try_map(|value, _span| {
                let (
                    (
                        (
                            (
                                ((((base, correlate_by), match_policy), max_time), timeout_policy),
                                parametrized_by,
                            ),
                            materialized_state,
                        ),
                        memory_request,
                    ),
                    (error_arms, output_routes),
                ) = value;
                let ((((if_not_exists, name), left), right), mode) = base;
                Ok(CreateStatement::new(
                    CreateCorrelator {
                        labels: Default::default(),
                        memory_request,
                        name,
                        left,
                        right,
                        output_routes,
                        parametrized_by,
                        correlate_by,
                        match_policy,
                        max_time,
                        timeout_policy,
                        mode: mode.unwrap_or_default(),
                        filter_where: None,
                        materialized_state,
                        error_arms,
                    },
                    if_not_exists,
                ))
            })
            .boxed()
    })
}

pub fn parse_create_correlator_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateCorrelator>, Vec<ParseError<'_>>> {
    let out = create_correlator_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_correlator(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateCorrelator>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_correlator_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_correlator(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_correlator_parser())
}

/// `ALTER CORRELATOR <name> <operation>, …`, which changes the processor's own error arms, the arms
/// of its routes and its memory request, and nothing else.
pub fn alter_correlator_parser<'src>()
-> impl Parser<'src, &'src [Token], nervix_models::AlterCorrelator, extra::Err<ParseError<'src>>> + Clone
{
    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Correlator))
        .ignore_then(crate::parser_support::correlator_ref())
        .then(crate::parser_support::alter_host_processor_operations())
        .then_ignore(crate::parser_support::tok(Token::Semicolon).or_not())
        .map(|(correlator, operations)| nervix_models::AlterCorrelator {
            correlator,
            operations,
        })
        .boxed()
}

pub fn parse_alter_correlator(
    input: &str,
) -> error_stack::Result<nervix_models::AlterCorrelator, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    let out = alter_correlator_parser().then_ignore(end()).parse(&tokens);
    if out.has_errors() {
        return Err(into_parse_error(
            source,
            &spanned_tokens,
            input.len(),
            out.into_errors(),
        ));
    }
    Ok(out
        .into_output()
        .verified("has_errors returned false above, so this parse produced output"))
}

pub fn suggest_alter_correlator(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_correlator_parser())
}

#[cfg(test)]
mod tests {
    use nervix_models::{AckMode, FlushPolicy, Inheritance, InheritedField, KeyConstruction};

    use super::*;
    use crate::lexer::lex;

    /// The `CORRELATE BY` clause most tests use: both sides inherit `value`.
    const KEY: &str = "CORRELATE BY SCHEMA value_key LEFT INHERIT value RIGHT INHERIT value";

    #[test]
    fn input_acknowledgement_clause_with_filtered_inputs() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE CORRELATOR tested LEFT FROM incoming WHERE left.value > 0 COLLECT FOR 5ms \
             RIGHT FROM other WHERE right.value < 100",
            &format!(
                "{KEY} MATCH EARLIEST MAX TIME 1m ON CORRELATION TIMEOUT DROP, DROP \
                 UNPARAMETRIZED TO outgoing SET value = left.value FLUSH IMMEDIATE"
            ),
        );
    }

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE CORRELATOR tested LEFT FROM incoming COLLECT FOR 5ms RIGHT FROM other",
            &format!(
                "{KEY} MATCH EARLIEST MAX TIME 1m ON CORRELATION TIMEOUT DROP, DROP \
                 UNPARAMETRIZED TO outgoing SET value = left.value FLUSH IMMEDIATE"
            ),
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE CORRELATOR tested LEFT FROM incoming COLLECT FOR 5ms RIGHT FROM other \
             DETACHED ",
            &["CORRELATE BY SCHEMA"],
        );
    }

    fn to_tokens(input: &str) -> Vec<Token> {
        lex(input)
            .expect("lexer should succeed")
            .into_iter()
            .map(|token| token.token)
            .collect()
    }

    fn inherited(fields: &[&str]) -> Option<Inheritance> {
        Some(Inheritance::Fields(
            fields
                .iter()
                .map(|field| InheritedField {
                    field: nervix_models::FieldName::parse(field).expect("field name"),
                    leak_sensitive: false,
                })
                .collect(),
        ))
    }

    fn assignments(text: &str) -> Vec<nervix_models::Assignment> {
        crate::parse_route_construction(text)
            .expect("valid assignments")
            .assignments
    }

    #[test]
    fn parses_correlator_with_earliest_match() {
        let tokens = to_tokens(
            "CREATE CORRELATOR correlate LEFT FROM relay1 WHERE left.name != '', relay1_extra \
             RIGHT FROM relay2 WHERE right.first_name != '', relay2_extra CORRELATE BY SCHEMA \
             name_key LEFT INHERIT tenant SET name = lower(left.name) RIGHT INHERIT tenant SET \
             name = lower(right.first_name) MATCH EARLIEST MAX TIME 1s ON CORRELATION TIMEOUT \
             DROP, SEND TO relay4 PARAMETRIZED BY tenant_branch TO relay3 SET name = \
             lower(left.name), surname = upper(right.surname) FLUSH EACH 100ms MAX BATCH SIZE \
             1MiB TO relay5 SET display_name = right.first_name WHERE output.display_name != '' \
             FLUSH IMMEDIATE;",
        );
        let parsed = parse_create_correlator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.name.as_str(), "correlate");
        assert_eq!(
            parsed
                .left
                .relays()
                .iter()
                .map(|relay| relay.as_str())
                .collect::<Vec<_>>(),
            vec!["relay1", "relay1_extra"]
        );
        assert_eq!(
            parsed
                .right
                .relays()
                .iter()
                .map(|relay| relay.as_str())
                .collect::<Vec<_>>(),
            vec!["relay2", "relay2_extra"]
        );
        assert_eq!(parsed.left.where_clauses().len(), 1);
        assert_eq!(parsed.right.where_clauses().len(), 1);
        assert_eq!(
            parsed
                .output_routes
                .routes
                .first()
                .expect("output route should parse")
                .relay
                .as_str(),
            "relay3"
        );
        assert_eq!(
            parsed.correlate_by,
            CorrelationKey {
                schema: nervix_models::SchemaName::parse("name_key").expect("schema name"),
                left: KeyConstruction {
                    inherit: inherited(&["tenant"]),
                    assignments: assignments("SET name = lower(left.name)"),
                },
                right: KeyConstruction {
                    inherit: inherited(&["tenant"]),
                    assignments: assignments("SET name = lower(right.first_name)"),
                },
            }
        );
        assert_eq!(parsed.match_policy, CorrelatorMatchPolicy::Earliest);
        assert_eq!(parsed.output_routes.routes.len(), 2);
        assert!(
            parsed.output_routes.routes[1]
                .construction
                .where_clause
                .is_some()
        );
        assert_eq!(parsed.max_time, "1s");
    }

    #[test]
    fn each_side_writes_inherit_set_or_both() {
        for (left, right, expected_left, expected_right) in [
            (
                "INHERIT tenant, order_id",
                "SET tenant = right.tenant",
                KeyConstruction {
                    inherit: inherited(&["tenant", "order_id"]),
                    assignments: Vec::new(),
                },
                KeyConstruction {
                    inherit: None,
                    assignments: assignments("SET tenant = right.tenant"),
                },
            ),
            (
                "SET order_id = left.id, tenant = left.tenant",
                "INHERIT ALL EXCEPT amount SET order_id = right.order_ref",
                KeyConstruction {
                    inherit: None,
                    assignments: assignments("SET order_id = left.id, tenant = left.tenant"),
                },
                KeyConstruction {
                    inherit: Some(Inheritance::AllExcept(vec![
                        nervix_models::FieldName::parse("amount").expect("field name"),
                    ])),
                    assignments: assignments("SET order_id = right.order_ref"),
                },
            ),
        ] {
            let parsed = parse_create_correlator(&format!(
                "CREATE CORRELATOR settle LEFT FROM orders RIGHT FROM payments CORRELATE BY \
                 SCHEMA order_key LEFT {left} RIGHT {right} MATCH LATEST MAX TIME 5s ON \
                 CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO paid SET id = left.id FLUSH \
                 IMMEDIATE;"
            ))
            .unwrap_or_else(|error| panic!("LEFT {left} RIGHT {right}: {error:?}"));
            assert_eq!(parsed.correlate_by.left, expected_left);
            assert_eq!(parsed.correlate_by.right, expected_right);
            assert_eq!(parsed.match_policy, CorrelatorMatchPolicy::Latest);
        }
    }

    #[test]
    fn a_field_or_a_call_named_right_stays_in_the_left_side_and_the_next_right_begins_its_side() {
        let parsed = parse_create_correlator(
            "CREATE CORRELATOR suffixes LEFT FROM sensors RIGHT FROM labels CORRELATE BY SCHEMA \
             suffix_key LEFT INHERIT right SET suffix = right(left.name, 2) RIGHT SET suffix = \
             right.suffix, right = right.right MATCH EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT \
             DROP, DROP UNPARAMETRIZED TO matched SET id = left.id FLUSH IMMEDIATE;",
        )
        .expect("a field and a call named like the side keyword stay in the left side");
        assert_eq!(parsed.correlate_by.left.inherit, inherited(&["right"]));
        assert_eq!(
            parsed.correlate_by.left.assignments,
            assignments("SET suffix = right(left.name, 2)")
        );
        assert_eq!(
            parsed.correlate_by.right.assignments,
            assignments("SET suffix = right.suffix, right = right.right")
        );
    }

    #[test]
    fn right_calls_and_scopes_stay_in_the_input_filters() {
        let parsed = parse_create_correlator(&format!(
            "CREATE CORRELATOR suffix_matches LEFT FROM sensors WHERE right(left.name, 2) = \
             right.suffix RIGHT FROM labels WHERE max(right.readings) > output.id {KEY} MATCH \
             EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO matched SET \
             id = left.id FLUSH IMMEDIATE;"
        ))
        .expect("calls and scopes named like side keywords must stay in the input filters");

        assert_eq!(
            parsed.left.where_clauses()[0].where_clause,
            crate::parse_expression("right(left.name, 2) = right.suffix")
                .expect("valid expression")
        );
        assert_eq!(
            parsed.right.where_clauses()[0].where_clause,
            crate::parse_expression("max(right.readings) > output.id").expect("valid expression")
        );
    }

    #[test]
    fn a_bare_right_where_an_operand_belongs_is_a_field_and_the_next_right_begins_the_inputs() {
        let parsed = parse_create_correlator(&format!(
            "CREATE CORRELATOR suffix_matches LEFT FROM sensors WHERE left.name = right RIGHT \
             FROM labels {KEY} MATCH EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT DROP, DROP \
             UNPARAMETRIZED TO matched SET id = left.id FLUSH IMMEDIATE;"
        ))
        .expect("a bare right completes the left filter, which the RIGHT after it follows");

        assert_eq!(
            parsed.left.where_clauses()[0].where_clause,
            crate::parse_expression("left.name = right").expect("valid expression")
        );
        assert_eq!(parsed.right.relays()[0].as_str(), "labels");
    }

    #[test]
    fn a_field_named_like_the_match_clause_stays_in_the_right_side() {
        let parsed = parse_create_correlator(
            "CREATE CORRELATOR suffix_matches LEFT FROM sensors RIGHT FROM labels CORRELATE BY \
             SCHEMA match_key LEFT SET match = left.match RIGHT SET match = right.match MATCH \
             EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO matched SET \
             id = left.id FLUSH IMMEDIATE;",
        )
        .expect("fields named match stay in the key, and MATCH follows it");

        assert_eq!(
            parsed.correlate_by.right.assignments,
            assignments("SET match = right.match")
        );
        assert_eq!(parsed.match_policy, CorrelatorMatchPolicy::Earliest);
    }

    #[test]
    fn parses_independent_input_collection_for_each_side() {
        let parsed = parse_create_correlator(&format!(
            "CREATE CORRELATOR correlate LEFT FROM relay1, relay1_extra COLLECT FOR 1s RIGHT FROM \
             relay2 COLLECT FOR 2s MAX BATCH SIZE 10MiB {KEY} MATCH LATEST MAX TIME 5s ON \
             CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 SET name = left.name FLUSH \
             IMMEDIATE;"
        ))
        .expect("correlator side collection policies must parse");
        assert_eq!(
            parsed
                .left
                .collect_policy
                .as_ref()
                .expect("left collection policy must parse")
                .collect_for,
            "1s"
        );
        let right = parsed
            .right
            .collect_policy
            .as_ref()
            .expect("right collection policy must parse");
        assert_eq!(right.collect_for, "2s");
        assert_eq!(right.max_batch_size.as_deref(), Some("10MiB"));
    }

    #[test]
    fn parses_detached_mode_and_latest_match() {
        let tokens = to_tokens(&format!(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 DETACHED {KEY} MATCH \
             LATEST MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 SET \
             name = lower(left.name), surname = upper(right.surname) FLUSH IMMEDIATE;"
        ));
        let parsed = parse_create_correlator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.mode, AckMode::Detached);
        assert_eq!(parsed.match_policy, CorrelatorMatchPolicy::Latest);
        assert_eq!(
            parsed.output_routes.routes[0]
                .flush_policy
                .as_ref()
                .expect("output flush policy should parse"),
            &FlushPolicy::Immediate
        );
    }

    #[test]
    fn refuses_a_key_without_both_sides_or_a_side_without_a_construction() {
        for key in [
            "CORRELATE BY SCHEMA value_key LEFT INHERIT value",
            "CORRELATE BY SCHEMA value_key RIGHT INHERIT value",
            "CORRELATE BY SCHEMA value_key LEFT RIGHT INHERIT value",
            "CORRELATE BY SCHEMA value_key LEFT INHERIT value RIGHT",
            "CORRELATE BY value_key LEFT INHERIT value RIGHT INHERIT value",
            "CORRELATE BY SCHEMA value_key RIGHT INHERIT value LEFT INHERIT value",
            "CORRELATE BY SCHEMA value_key LEFT WHERE left.value > 0 RIGHT INHERIT value",
        ] {
            let source = format!(
                "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 {key} MATCH \
                 LATEST MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 \
                 SET name = left.name FLUSH IMMEDIATE;"
            );
            assert!(
                parse_create_correlator(&source).is_err(),
                "`{key}` must not parse"
            );
        }
    }

    #[test]
    fn rejects_legacy_comma_separated_inputs() {
        let tokens = to_tokens(&format!(
            "CREATE CORRELATOR correlate FROM relay1, relay2 {KEY} MATCH LATEST MAX TIME 1s ON \
             CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 SET name = left.name FLUSH \
             IMMEDIATE;"
        ));
        assert!(parse_create_correlator_tokens(&tokens).is_err());
    }

    #[test]
    fn rejects_missing_right_inputs() {
        let tokens = to_tokens(&format!(
            "CREATE CORRELATOR correlate LEFT FROM relay1 {KEY} MATCH LATEST MAX TIME 1s ON \
             CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 SET name = left.name FLUSH \
             IMMEDIATE;"
        ));
        assert!(parse_create_correlator_tokens(&tokens).is_err());
    }

    #[test]
    fn rejects_output_route_without_set_assignments() {
        let tokens = to_tokens(&format!(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 {KEY} MATCH LATEST \
             MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 FLUSH \
             IMMEDIATE;"
        ));
        assert!(parse_create_correlator_tokens(&tokens).is_err());
    }

    #[test]
    fn rejects_legacy_output_block() {
        let tokens = to_tokens(&format!(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 {KEY} MATCH LATEST \
             MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED OUTPUT name = left.name \
             TO relay3 SET name = left.name FLUSH IMMEDIATE;"
        ));
        assert!(parse_create_correlator_tokens(&tokens).is_err());
    }

    #[test]
    fn completion_after_keyword_named_fields_offers_the_next_side_and_match() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 WHERE left.to > right ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(
            suggestions.contains(&"RIGHT".to_string()),
            "{suggestions:?}"
        );
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE BY \
                     SCHEMA match_key LEFT SET match = left.match RIGHT SET match = right.match ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(
            suggestions.contains(&"MATCH".to_string()),
            "{suggestions:?}"
        );
    }

    #[test]
    fn suggests_left_after_correlator_name() {
        let input = "CREATE CORRELATOR correlate ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"LEFT".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_the_key_phrase_without_schema_keyword_leakage() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(
            suggestions.contains(&"CORRELATE BY SCHEMA".to_string()),
            "{suggestions:?}"
        );
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_each_side_of_the_key_in_order() {
        let head = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE BY \
                    SCHEMA order_key ";
        let suggestions = suggest_create_correlator(head, head.len());
        assert_eq!(suggestions, vec!["LEFT".to_string()], "{suggestions:?}");

        let input = format!("{head}LEFT ");
        let suggestions = suggest_create_correlator(&input, input.len());
        assert!(
            suggestions.contains(&"INHERIT".to_string()),
            "{suggestions:?}"
        );
        assert!(suggestions.contains(&"SET".to_string()), "{suggestions:?}");
        assert!(
            !suggestions.contains(&"RIGHT".to_string()),
            "{suggestions:?}"
        );
        assert!(
            !suggestions.contains(&"WHERE".to_string()),
            "{suggestions:?}"
        );

        // The shared construction reader owns what continues a list, as it does for a
        // deduplicator key; the side keyword is the statement's next clause.
        let input = format!("{head}LEFT INHERIT tenant ");
        let suggestions = suggest_create_correlator(&input, input.len());
        assert!(
            suggestions.contains(&"RIGHT".to_string()),
            "{suggestions:?}"
        );
        assert!(
            !suggestions.contains(&"MATCH".to_string()),
            "{suggestions:?}"
        );

        let input = format!("{head}LEFT INHERIT tenant RIGHT ");
        let suggestions = suggest_create_correlator(&input, input.len());
        assert!(
            suggestions.contains(&"INHERIT".to_string()),
            "{suggestions:?}"
        );
        assert!(suggestions.contains(&"SET".to_string()), "{suggestions:?}");
        assert!(
            !suggestions.contains(&"MATCH".to_string()),
            "{suggestions:?}"
        );

        let input = format!("{head}LEFT INHERIT tenant RIGHT SET tenant = right.tenant ");
        let suggestions = suggest_create_correlator(&input, input.len());
        assert!(
            suggestions.contains(&"MATCH".to_string()),
            "{suggestions:?}"
        );
        assert!(
            !suggestions.contains(&"LEFT".to_string()),
            "{suggestions:?}"
        );
    }

    #[test]
    fn suggests_right_after_left_input() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"RIGHT".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_by_schema_after_correlate() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(
            suggestions
                .iter()
                .any(|suggestion| suggestion.starts_with("BY")),
            "{suggestions:?}"
        );
        assert!(!suggestions.contains(&"WHERE".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_match_policy_without_schema_keyword_leakage() {
        let input =
            format!("CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 {KEY} MATCH ");
        let suggestions = suggest_create_correlator(&input, input.len());
        assert!(suggestions.contains(&"EARLIEST".to_string()));
        assert!(suggestions.contains(&"LATEST".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_set_at_the_start_of_each_output_route() {
        let input = format!(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 {KEY} MATCH LATEST \
             MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 "
        );
        let suggestions = suggest_create_correlator(&input, input.len());
        assert!(suggestions.contains(&"SET".to_string()));
        assert!(!suggestions.contains(&"WHERE".to_string()));
        assert!(!suggestions.contains(&"UNSET".to_string()));
        assert!(!suggestions.contains(&"ON".to_string()));
    }

    #[test]
    fn suggests_correlation_timeout_phrase() {
        let input = format!(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 {KEY} MATCH LATEST \
             MAX TIME 1s "
        );
        let suggestions = suggest_create_correlator(&input, input.len());
        assert!(suggestions.contains(&"ON CORRELATION TIMEOUT".to_string()));
        assert!(!suggestions.contains(&"ANY".to_string()));
        assert!(!suggestions.contains(&"ERROR".to_string()));
    }

    #[test]
    fn suggests_branch_after_timeout_without_output_leakage() {
        let input = format!(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 {KEY} MATCH LATEST \
             MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP "
        );
        let suggestions = suggest_create_correlator(&input, input.len());
        assert!(suggestions.contains(&"PARAMETRIZED BY".to_string()));
        assert!(suggestions.contains(&"UNPARAMETRIZED".to_string()));
        assert!(!suggestions.contains(&"OUTPUT".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_input_collection_after_correlator_side() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 COL";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"COLLECT FOR".to_string()));
        assert!(!suggestions.contains(&"FLUSH EACH".to_string()));
    }
}
