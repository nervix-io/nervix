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
    CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy, CreateCorrelator,
    CreateStatement, ProcessorInputs,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, RelayRole, ack_mode, collect_for,
        correlator_name, duration_lit, embedded_expression, error_arms,
        flushed_explicit_processor_outputs, from_relay_clause, if_not_exists_clause,
        into_parse_error, kw, kw_phrase2, kw_phrase3, lex_input, materialized_state_dependencies,
        node_parametrization, relay_in_role, suggest_from, tok,
    },
};

fn correlate_where_clause<'src>()
-> impl Parser<'src, &'src [Token], nervix_models::Expression, extra::Err<ParseError<'src>>> + Clone
{
    kw_phrase2(Identifier::Correlate, Identifier::Where)
        .ignore_then(embedded_expression("correlate_expression"))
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
            .then(correlate_where_clause())
            .then(match_policy())
            .then_ignore(kw(Identifier::Max))
            .then_ignore(kw(Identifier::Time))
            .then(duration_lit())
            .then(timeout_policy())
            .boxed()
            .then(node_parametrization())
            .then(materialized_state_dependencies())
            .then(error_arms().then(flushed_explicit_processor_outputs()))
            .try_map(|value, _span| {
                let (
                    (
                        (
                            ((((base, correlate_where), match_policy), max_time), timeout_policy),
                            parametrized_by,
                        ),
                        materialized_state,
                    ),
                    (error_arms, output_routes),
                ) = value;
                let ((((if_not_exists, name), left), right), mode) = base;
                Ok(CreateStatement::new(
                    CreateCorrelator {
                        labels: Default::default(),
                        name,
                        left,
                        right,
                        output_routes,
                        parametrized_by,
                        correlate_where,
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

/// `ALTER CORRELATOR <name> <operation>, …`, which changes the processor's own error arms and the arms
/// of its routes, and nothing else.
pub fn alter_correlator_parser<'src>()
-> impl Parser<'src, &'src [Token], nervix_models::AlterCorrelator, extra::Err<ParseError<'src>>> + Clone
{
    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Correlator))
        .ignore_then(crate::parser_support::correlator_ref())
        .then(crate::parser_support::alter_error_arms_operations())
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
    use nervix_models::{AckMode, FlushPolicy};

    use super::*;
    use crate::lexer::lex;

    #[test]
    fn input_acknowledgement_clause_with_filtered_inputs() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE CORRELATOR tested LEFT FROM incoming WHERE left.value > 0 COLLECT FOR 5ms \
             RIGHT FROM other WHERE right.value < 100",
            "CORRELATE WHERE left.value = right.value MATCH EARLIEST MAX TIME 1m ON CORRELATION \
             TIMEOUT DROP, DROP UNPARAMETRIZED TO outgoing SET value = left.value FLUSH IMMEDIATE",
        );
    }

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE CORRELATOR tested LEFT FROM incoming COLLECT FOR 5ms RIGHT FROM other",
            "CORRELATE WHERE left.value = right.value MATCH EARLIEST MAX TIME 1m ON CORRELATION \
             TIMEOUT DROP, DROP UNPARAMETRIZED TO outgoing SET value = left.value FLUSH IMMEDIATE",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE CORRELATOR tested LEFT FROM incoming COLLECT FOR 5ms RIGHT FROM other \
             DETACHED ",
            &["CORRELATE WHERE"],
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
    fn parses_correlator_with_earliest_match() {
        let tokens = to_tokens(
            "CREATE CORRELATOR correlate LEFT FROM relay1 WHERE left.name != '', relay1_extra \
             RIGHT FROM relay2 WHERE right.first_name != '', relay2_extra CORRELATE WHERE \
             lower(left.name) = lower(right.first_name) MATCH EARLIEST MAX TIME 1s ON CORRELATION \
             TIMEOUT DROP, SEND TO relay4 PARAMETRIZED BY tenant_branch TO relay3 SET name = \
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
            parsed.correlate_where,
            crate::parse_expression("lower(left.name) = lower(right.first_name)")
                .expect("valid expression")
        );
        assert_eq!(parsed.match_policy, CorrelatorMatchPolicy::Earliest);
        assert!(
            !parsed.output_routes.routes[0]
                .construction
                .assignments
                .is_empty()
        );
        assert_eq!(parsed.output_routes.routes.len(), 2);
        assert!(
            !parsed.output_routes.routes[1]
                .construction
                .assignments
                .is_empty()
        );
        assert!(
            parsed.output_routes.routes[1]
                .construction
                .where_clause
                .is_some()
        );
        assert_eq!(parsed.max_time, "1s");
    }

    #[test]
    fn parses_independent_input_collection_for_each_side() {
        let parsed = parse_create_correlator(
            "CREATE CORRELATOR correlate LEFT FROM relay1, relay1_extra COLLECT FOR 1s RIGHT FROM \
             relay2 COLLECT FOR 2s MAX BATCH SIZE 10MiB CORRELATE WHERE left.name = \
             right.first_name MATCH LATEST MAX TIME 5s ON CORRELATION TIMEOUT DROP, DROP \
             UNPARAMETRIZED TO relay3 SET name = left.name FLUSH IMMEDIATE;",
        )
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
    fn suggests_input_collection_after_correlator_side() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 COL";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"COLLECT FOR".to_string()));
        assert!(!suggestions.contains(&"FLUSH EACH".to_string()));
    }

    #[test]
    fn right_calls_and_scopes_stay_in_the_input_filters() {
        let parsed = parse_create_correlator(
            "CREATE CORRELATOR suffix_matches LEFT FROM sensors WHERE right(left.name, 2) = \
             right.suffix RIGHT FROM labels WHERE max(right.readings) > output.id CORRELATE WHERE \
             left.id = right.id MATCH EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT DROP, DROP \
             UNPARAMETRIZED TO matched SET id = left.id FLUSH IMMEDIATE;",
        )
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
        let parsed = parse_create_correlator(
            "CREATE CORRELATOR suffix_matches LEFT FROM sensors WHERE left.name = right RIGHT \
             FROM labels CORRELATE WHERE left.id = right.id MATCH EARLIEST MAX TIME 5s ON \
             CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO matched SET id = left.id FLUSH \
             IMMEDIATE;",
        )
        .expect("a bare right completes the left filter, which the RIGHT after it follows");

        assert_eq!(
            parsed.left.where_clauses()[0].where_clause,
            crate::parse_expression("left.name = right").expect("valid expression")
        );
        assert_eq!(parsed.right.relays()[0].as_str(), "labels");
    }

    #[test]
    fn a_field_named_like_the_match_clause_stays_in_the_correlation() {
        let parsed = parse_create_correlator(
            "CREATE CORRELATOR suffix_matches LEFT FROM sensors RIGHT FROM labels CORRELATE WHERE \
             left.match = right.match AND match > 0 MATCH EARLIEST MAX TIME 5s ON CORRELATION \
             TIMEOUT DROP, DROP UNPARAMETRIZED TO matched SET id = left.id FLUSH IMMEDIATE;",
        )
        .expect("fields named match stay in the correlation, and MATCH follows it");

        assert_eq!(
            parsed.correlate_where,
            crate::parse_expression("left.match = right.match AND match > 0")
                .expect("valid expression")
        );
        assert_eq!(parsed.match_policy, CorrelatorMatchPolicy::Earliest);
    }

    #[test]
    fn parses_compound_predicate_and_latest_match() {
        let tokens = to_tokens(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 DETACHED CORRELATE \
             WHERE lower(left.name) = lower(right.first_name) AND left.tenant = right.tenant \
             MATCH LATEST MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 \
             SET name = lower(left.name), surname = upper(right.surname) FLUSH IMMEDIATE;",
        );
        let parsed = parse_create_correlator_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.mode, AckMode::Detached);
        assert_eq!(
            parsed.correlate_where,
            crate::parse_expression(
                "lower(left.name) = lower(right.first_name) AND left.tenant = right.tenant",
            )
            .expect("valid expression")
        );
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
    fn rejects_legacy_comma_separated_inputs() {
        let tokens = to_tokens(
            "CREATE CORRELATOR correlate FROM relay1, relay2 CORRELATE WHERE relay1.name = \
             relay2.first_name MATCH LATEST MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP \
             UNPARAMETRIZED TO relay3 SET name = left.name FLUSH IMMEDIATE;",
        );
        assert!(parse_create_correlator_tokens(&tokens).is_err());
    }

    #[test]
    fn rejects_missing_right_inputs() {
        let tokens = to_tokens(
            "CREATE CORRELATOR correlate LEFT FROM relay1 CORRELATE WHERE left.name = \
             right.first_name MATCH LATEST MAX TIME 1s ON CORRELATION TIMEOUT DROP, DROP \
             UNPARAMETRIZED TO relay3 SET name = left.name FLUSH IMMEDIATE;",
        );
        assert!(parse_create_correlator_tokens(&tokens).is_err());
    }

    #[test]
    fn rejects_output_route_without_set_assignments() {
        let tokens = to_tokens(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE WHERE \
             left.name = right.first_name MATCH LATEST MAX TIME 1s ON CORRELATION TIMEOUT DROP, \
             DROP UNPARAMETRIZED TO relay3 FLUSH IMMEDIATE;",
        );
        assert!(parse_create_correlator_tokens(&tokens).is_err());
    }

    #[test]
    fn rejects_legacy_output_block() {
        let tokens = to_tokens(
            "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE WHERE \
             left.name = right.first_name MATCH LATEST MAX TIME 1s ON CORRELATION TIMEOUT DROP, \
             DROP UNPARAMETRIZED OUTPUT name = left.name TO relay3 SET name = left.name FLUSH \
             IMMEDIATE;",
        );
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
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE \
                     WHERE left.match = right.match AND match > 0 ";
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
    fn suggests_correlate_where_without_schema_keyword_leakage() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"CORRELATE WHERE".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_right_after_left_input() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"RIGHT".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_where_after_correlate() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"WHERE".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_match_policy_without_schema_keyword_leakage() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE \
                     WHERE left.name = right.first_name MATCH ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"EARLIEST".to_string()));
        assert!(suggestions.contains(&"LATEST".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }

    #[test]
    fn suggests_set_at_the_start_of_each_output_route() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE \
                     WHERE left.name = right.first_name MATCH LATEST MAX TIME 1s ON CORRELATION \
                     TIMEOUT DROP, DROP UNPARAMETRIZED TO relay3 ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"SET".to_string()));
        assert!(!suggestions.contains(&"WHERE".to_string()));
        assert!(!suggestions.contains(&"UNSET".to_string()));
        assert!(!suggestions.contains(&"ON".to_string()));
    }

    #[test]
    fn suggests_correlation_timeout_phrase() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE \
                     WHERE left.name = right.first_name MATCH LATEST MAX TIME 1s ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"ON CORRELATION TIMEOUT".to_string()));
        assert!(!suggestions.contains(&"ANY".to_string()));
        assert!(!suggestions.contains(&"ERROR".to_string()));
    }

    #[test]
    fn suggests_branch_after_timeout_without_output_leakage() {
        let input = "CREATE CORRELATOR correlate LEFT FROM relay1 RIGHT FROM relay2 CORRELATE \
                     WHERE left.name = right.first_name MATCH LATEST MAX TIME 1s ON CORRELATION \
                     TIMEOUT DROP, DROP ";
        let suggestions = suggest_create_correlator(input, input.len());
        assert!(suggestions.contains(&"PARAMETRIZED BY".to_string()));
        assert!(suggestions.contains(&"UNPARAMETRIZED".to_string()));
        assert!(!suggestions.contains(&"OUTPUT".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }
}
