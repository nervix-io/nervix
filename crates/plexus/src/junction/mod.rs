//! Plexus junction statements.
//!
//! Layer: language.
//! - **Owns.** The junction grammar, lowering into Models and grammar-derived completion.
//! - **Depends on.** Shared parser clauses, tokens and the vocabulary.
//! - **Must not know.** Registry validation, execution planning or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{AlterJunction, CreateJunction, CreateStatement};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, ack_mode, alter_op_separator,
        alter_processor_operation, error_arms, filter_where_clause, flushed_processor_outputs,
        from_relay_clauses, if_not_exists_clause, into_parse_error, junction_name, junction_ref,
        kw, lex_input, materialized_state_dependencies, memory_request, node_parametrization,
        suggest_from, tok,
    },
};

pub fn create_junction_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateJunction>, extra::Err<ParseError<'src>>>
+ Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Junction))
            .then(junction_name())
            .then_ignore(kw(Identifier::From))
            .then(from_relay_clauses())
            .then(ack_mode().or_not())
            .then(filter_where_clause().or_not())
            .boxed()
            .then(node_parametrization())
            .then(materialized_state_dependencies())
            .then(memory_request())
            .then(error_arms().then(flushed_processor_outputs()))
            .map(
                |(
                    (
                        (
                            (
                                ((((if_not_exists, name), from_inputs), mode), filter_where),
                                parametrized_by,
                            ),
                            materialized_state,
                        ),
                        memory_request,
                    ),
                    (error_arms, outputs),
                )| {
                    CreateStatement::new(
                        CreateJunction {
                            labels: Default::default(),
                            memory_request,
                            name,
                            from: from_inputs,
                            output_routes: outputs,
                            parametrized_by,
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

pub fn alter_junction_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterJunction, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Junction))
        .ignore_then(junction_ref())
        .then(
            alter_processor_operation()
                .separated_by(alter_op_separator())
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(junction, operations)| AlterJunction {
            junction,
            operations,
        })
        .boxed()
}

pub fn parse_create_junction_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateJunction>, Vec<ParseError<'_>>> {
    let out = create_junction_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_junction(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateJunction>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_junction_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn parse_alter_junction_tokens(tokens: &[Token]) -> Result<AlterJunction, Vec<ParseError<'_>>> {
    let out = alter_junction_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_alter_junction(
    input: &str,
) -> error_stack::Result<AlterJunction, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_junction_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_junction(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_junction_parser())
}

pub fn suggest_alter_junction(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_junction_parser())
}

#[cfg(test)]
mod tests {
    use nervix_models::{AckMode, AlterProcessorOperation, FlushPolicy};

    use super::*;
    use crate::lexer::lex;

    #[test]
    fn input_acknowledgement_clause_with_filtered_inputs() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE IF NOT EXISTS JUNCTION tested FROM incoming WHERE input.value > 0, other \
             WHERE input.value < 100",
            "UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE",
        );
    }

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE JUNCTION tested FROM incoming",
            "UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE JUNCTION tested FROM incoming DETACHED ",
            &["FILTER WHERE", "PARAMETRIZED BY", "UNPARAMETRIZED"],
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
    fn parses_route_local_inherit_and_structured_set_expressions() {
        let input = r#"
            CREATE JUNCTION project_events
            FROM incoming_events
            UNPARAMETRIZED
            TO projected_events
            INHERIT ALL EXCEPT raw
            SET normalized = lower(input.raw),
                label = concat(output.normalized, ':ready')
            WHERE output.normalized != ''
            FLUSH IMMEDIATE;
        "#;

        let parsed = parse_create_junction_tokens(&to_tokens(input))
            .expect("canonical route construction must parse");
        let route = &parsed.output_routes.routes[0];

        assert!(matches!(
            route.construction.inherit,
            Some(nervix_models::Inheritance::AllExcept(ref fields))
                if fields.iter().map(|field| field.as_str()).eq(["raw"])
        ));
        assert_eq!(route.construction.assignments.len(), 2);
        assert!(route.construction.where_clause.is_some());
    }

    #[test]
    fn parses_alter_junction_expression_commas_and_dlq_tail_before_next_operation() {
        let parsed = parse_alter_junction(
            "ALTER JUNCTION project_events SET FILTER WHERE concat(input.kind, ',') != '', ADD \
             ROUTE TO projected SET normalized = concat(input.raw, ',ready') FLUSH IMMEDIATE ON \
             ANY ERROR SEND TO errors SET class = concat(error.class, ',bad'), SET DETACHED;",
        )
        .expect("ALTER JUNCTION should preserve expression commas and find operation separators");

        assert_eq!(parsed.operations.len(), 3);
        assert!(matches!(
            parsed.operations[0],
            AlterProcessorOperation::SetFilterWhere { .. }
        ));
        assert!(matches!(
            parsed.operations[1],
            AlterProcessorOperation::AddRoute { .. }
        ));
        assert_eq!(
            parsed.operations[2],
            AlterProcessorOperation::SetMode {
                mode: AckMode::Detached
            }
        );
    }

    #[test]
    fn parses_alter_junction_structural_operations() {
        let parsed = parse_alter_junction(
            "ALTER JUNCTION project_events ADD FROM incoming WHERE input.kind = 'event', ALTER \
             FROM incoming DROP WHERE, SET COLLECT FOR 10ms MAX BATCH SIZE 1MiB, ADD MATERIALIZED \
             STATE profiles REQUIRED WAIT, ALTER MATERIALIZED STATE profiles SET REQUIRED SKIP, \
             DROP MATERIALIZED STATE profiles, DROP FROM incoming;",
        )
        .expect("structural operations should parse");

        assert_eq!(parsed.operations.len(), 7);
    }

    #[test]
    fn rejects_alter_junction_without_operations_or_complete_route_contracts() {
        assert!(parse_alter_junction("ALTER JUNCTION project_events;").is_err());
        assert!(
            parse_alter_junction(
                "ALTER JUNCTION project_events ADD ROUTE TO projected INHERIT ALL;"
            )
            .is_err()
        );
    }

    #[test]
    fn alter_junction_completion_comes_from_operation_grammar() {
        let suggestions = suggest_alter_junction("ALTER JUNCTION project_events ", usize::MAX);
        for expected in ["ADD", "DROP", "ALTER", "SET", "REPLACE"] {
            assert!(
                suggestions.contains(&expected.to_string()),
                "missing {expected}: {suggestions:?}"
            );
        }
        assert!(!suggestions.contains(&"SCHEMA".to_string()));
        assert!(!suggestions.contains(&"WIRE".to_string()));
    }

    #[test]
    fn a_replace_call_after_a_comma_stays_in_the_operation_expression() {
        let parsed = parse_alter_junction(
            "ALTER JUNCTION project_events SET FILTER WHERE concat(input.kind, replace(input.raw, \
             'a', 'b')) != '', REPLACE ROUTE TO projected INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("a call to replace after a comma must stay in the filter");

        assert_eq!(parsed.operations.len(), 2);
        assert_eq!(
            parsed.operations[0],
            AlterProcessorOperation::SetFilterWhere {
                where_clause: crate::parse_expression(
                    "concat(input.kind, replace(input.raw, 'a', 'b')) != ''"
                )
                .expect("valid expression"),
            }
        );
        assert!(matches!(
            parsed.operations[1],
            AlterProcessorOperation::ReplaceRoute { .. }
        ));
    }

    #[test]
    fn names_spelled_like_keywords_read_in_every_junction_region() {
        let parsed = parse_create_junction(
            "CREATE JUNCTION route_trips FROM trips WHERE to > on AND input.end > 0, stops WHERE \
             by(input.to) > 0 FILTER WHERE output.to != max UNPARAMETRIZED USING MATERIALIZED \
             STATE limits DEFAULT { to = 1, `end` = 2 } TO routed INHERIT to, on SET flush = \
             input.flush, `from` = input.from WHERE flush > 0 FLUSH IMMEDIATE;",
        )
        .expect("names spelled like keywords stay in their expressions");

        let expression = |text: &str| crate::parse_expression(text).expect("valid expression");
        assert_eq!(
            parsed.from.where_clauses()[0].where_clause,
            expression("to > on AND input.end > 0")
        );
        assert_eq!(
            parsed.from.where_clauses()[1].where_clause,
            expression("by(input.to) > 0")
        );
        assert_eq!(parsed.filter_where, Some(expression("output.to != max")));
        assert_eq!(
            parsed.materialized_state[0].policy,
            nervix_models::MaterializedStatePolicy::Default(
                crate::parse_route_construction("SET to = 1, `end` = 2")
                    .expect("valid assignments")
                    .assignments
            )
        );
        assert_eq!(
            parsed.output_routes.routes[0].construction,
            crate::parse_route_construction(
                "INHERIT to, on SET flush = input.flush, `from` = input.from WHERE flush > 0"
            )
            .expect("valid route construction")
        );
    }

    #[test]
    fn a_reserved_word_standing_bare_in_a_junction_is_rejected() {
        for source in [
            "CREATE JUNCTION j FROM trips WHERE end > 0 UNPARAMETRIZED TO routed INHERIT ALL \
             FLUSH IMMEDIATE;",
            "CREATE JUNCTION j FROM trips UNPARAMETRIZED TO routed SET in = input.in FLUSH \
             IMMEDIATE;",
            "CREATE JUNCTION j FROM trips UNPARAMETRIZED TO routed INHERIT all, to FLUSH \
             IMMEDIATE;",
        ] {
            assert!(
                parse_create_junction(source).is_err(),
                "{source} must be rejected"
            );
        }
    }

    #[test]
    fn is_distinct_and_from_name_bare_fields_in_a_junction_and_alter() {
        let create = "CREATE JUNCTION j FROM trips UNPARAMETRIZED TO routed INHERIT is, distinct, \
                      from SET is = input.code = NULL, distinct = input.code != input.expected, \
                      from = input.code WHERE is OR distinct FLUSH IMMEDIATE;";
        let parsed = parse_create_junction(create).expect("bare is/distinct/from must parse");
        let rendered = nervix_models::Model::<u64>::Junction(parsed.body.clone())
            .to_canonical_plexus()
            .expect("canonical junction must render");
        assert!(
            rendered.contains("INHERIT is, distinct, from"),
            "{rendered}"
        );
        assert!(rendered.contains("is = input.code = NULL"), "{rendered}");
        assert!(
            rendered.contains("distinct = input.code != input.expected"),
            "{rendered}"
        );
        assert!(rendered.contains("from = input.code"), "{rendered}");
        assert!(!rendered.contains("`is`"), "{rendered}");
        assert!(!rendered.contains("`distinct`"), "{rendered}");
        assert!(!rendered.contains("`from`"), "{rendered}");
        assert_eq!(
            parse_create_junction(&rendered).expect("canonical junction must reparse"),
            parsed
        );

        let alter = "ALTER JUNCTION j REPLACE ROUTE TO routed SET is = input.code = NULL, \
                     distinct = input.code != input.expected, from = input.code FLUSH IMMEDIATE;";
        assert!(
            crate::client_statement::parse_client_statement(alter).is_ok(),
            "ALTER with bare is/distinct/from must parse"
        );
    }

    #[test]
    fn completion_after_a_keyword_named_field_offers_the_clauses_that_follow() {
        let input = "CREATE JUNCTION route_trips FROM trips WHERE input.total > to ";
        let suggestions = suggest_create_junction(input, input.len());
        for expected in ["FILTER", "UNPARAMETRIZED", "PARAMETRIZED BY", ","] {
            assert!(
                suggestions.contains(&expected.to_string()),
                "{expected} missing from {suggestions:?}"
            );
        }

        let input = "CREATE JUNCTION route_trips FROM trips UNPARAMETRIZED TO routed SET to = on ";
        let suggestions = suggest_create_junction(input, input.len());
        for expected in ["FLUSH EACH", "FLUSH IMMEDIATE"] {
            assert!(
                suggestions.contains(&expected.to_string()),
                "{expected} missing from {suggestions:?}"
            );
        }

        let input = "CREATE JUNCTION route_trips FROM trips WHERE ";
        let suggestions = suggest_create_junction(input, input.len());
        assert_eq!(suggestions, vec!["where_expression".to_string()]);
    }

    #[test]
    fn an_alter_route_keeps_keyword_named_targets_before_the_next_operation() {
        let parsed = parse_alter_junction(
            "ALTER JUNCTION route_trips ADD ROUTE TO archive SET to = input.to, on = 1 FLUSH \
             IMMEDIATE, SET DETACHED;",
        )
        .expect("the route ends before the next operation");
        assert_eq!(parsed.operations.len(), 2);
        let AlterProcessorOperation::AddRoute { route } = &parsed.operations[0] else {
            panic!("the first operation adds a route");
        };
        assert_eq!(
            route.construction,
            crate::parse_route_construction("SET to = input.to, on = 1")
                .expect("valid route construction")
        );
    }

    #[test]
    fn a_comma_inside_a_call_never_begins_the_next_operation() {
        let parsed = parse_alter_junction(
            "ALTER JUNCTION project_events SET FILTER WHERE concat(input.kind, replace), SET \
             DETACHED;",
        )
        .expect("the arguments of a call hold the bare replace");
        assert_eq!(
            parsed.operations[0],
            AlterProcessorOperation::SetFilterWhere {
                where_clause: crate::parse_expression("concat(input.kind, replace)")
                    .expect("valid expression"),
            }
        );
        assert_eq!(parsed.operations.len(), 2);
    }

    #[test]
    fn a_reserved_word_names_a_field_only_between_backticks() {
        assert!(
            parse_alter_junction(
                "ALTER JUNCTION project_events SET FILTER WHERE concat(input.add, set);"
            )
            .is_err(),
            "SET is reserved in an expression, so it names nothing bare"
        );
        let parsed = parse_alter_junction(
            "ALTER JUNCTION project_events SET FILTER WHERE concat(input.add, `set`);",
        )
        .expect("a quoted set is a field");
        assert_eq!(
            parsed.operations[0],
            AlterProcessorOperation::SetFilterWhere {
                where_clause: crate::parse_expression("concat(input.add, `set`)")
                    .expect("valid expression"),
            }
        );
    }

    #[test]
    fn parses_qualified_udf_calls_in_route_expressions() {
        let input = r#"
            CREATE JUNCTION apply_udf
            FROM incoming
            UNPARAMETRIZED
            TO outgoing
            SET result = udf::add_one(abs(input.value))
            WHERE udf::add_one(input.value) > 0
            FLUSH IMMEDIATE;
        "#;

        let parsed = parse_create_junction(input).expect("qualified UDF calls must parse");
        let route = &parsed.output_routes.routes[0];
        assert!(matches!(
            route.construction.assignments[0].value,
            nervix_models::Expression::UdfCall { .. }
        ));
        assert!(matches!(
            route.construction.where_clause,
            Some(nervix_models::Expression::Binary { .. })
        ));
    }

    #[test]
    fn rejects_whitespace_inside_the_udf_qualifier() {
        let input = r#"
            CREATE JUNCTION apply_udf
            FROM incoming
            UNPARAMETRIZED
            TO outgoing
            SET result = udf : : add_one(input.value)
            FLUSH IMMEDIATE;
        "#;

        assert!(parse_create_junction(input).is_err());
    }

    #[test]
    fn parses_create_junction() {
        let input = r#"
            CREATE JUNCTION join_streams
                FROM ss1, ss2, ss3
                PARAMETRIZED BY tenant
                TO ss10 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        "#;

        let tokens = to_tokens(input);
        let parsed = parse_create_junction_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.name.as_str(), "join_streams");
        assert_eq!(
            parsed
                .from
                .from
                .iter()
                .map(|relay| relay.as_str())
                .collect::<Vec<_>>(),
            vec!["ss1", "ss2", "ss3"]
        );
        assert_eq!(
            parsed
                .output_routes
                .routes
                .first()
                .expect("output route should parse")
                .relay
                .as_str(),
            "ss10"
        );
        assert_eq!(parsed.mode, AckMode::Attached);
    }

    #[test]
    fn parses_optional_input_collection_after_source_list() {
        let parsed = parse_create_junction(
            "CREATE JUNCTION join_streams FROM ss1, ss2 COLLECT FOR 1s MAX BATCH SIZE 10mb \
             UNPARAMETRIZED TO ss10 INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("input collection must parse");
        let policy = parsed
            .from
            .collect_policy
            .as_ref()
            .expect("input collection policy must be structured");
        assert_eq!(policy.collect_for, "1s");
        assert_eq!(policy.max_batch_size.as_deref(), Some("10mb"));
    }

    #[test]
    fn parses_input_collection_without_size_boundary() {
        let parsed = parse_create_junction(
            "CREATE JUNCTION join_streams FROM ss1 COLLECT FOR 1s UNPARAMETRIZED TO ss10 INHERIT \
             ALL FLUSH IMMEDIATE;",
        )
        .expect("timer-only input collection must parse");
        assert_eq!(
            parsed
                .from
                .collect_policy
                .as_ref()
                .expect("input collection policy must parse")
                .max_batch_size,
            None
        );
    }

    #[test]
    fn rejects_input_collection_without_duration() {
        assert!(
            parse_create_junction(
                "CREATE JUNCTION join_streams FROM ss1 COLLECT FOR UNPARAMETRIZED TO ss10 INHERIT \
                 ALL FLUSH IMMEDIATE;",
            )
            .is_err(),
            "input collection requires a duration"
        );
    }

    #[test]
    fn parses_source_filters_whose_sets_and_calls_hold_commas() {
        let parsed = parse_create_junction(
            "CREATE JUNCTION route_parcels FROM parcels WHERE input.status NOT IN ('void', \
             'test'), archive WHERE greatest(input.weight, 1.0) BETWEEN 1.0 AND 5.0 \
             UNPARAMETRIZED TO routed INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("commas inside a set and a call belong to the source filter");
        assert_eq!(
            parsed
                .from
                .from
                .iter()
                .map(|relay| relay.as_str())
                .collect::<Vec<_>>(),
            ["parcels", "archive"]
        );
        let filters = &parsed.from.r#where;
        assert_eq!(filters.len(), 2);
        assert!(matches!(
            &filters[0].where_clause,
            nervix_models::Expression::Membership { set, .. } if set.len() == 2
        ));
        assert!(matches!(
            &filters[1].where_clause,
            nervix_models::Expression::Range { .. }
        ));
    }

    #[test]
    fn completion_inside_a_source_filter_set_stays_in_the_filter() {
        // A comma inside the set does not end the filter, so nothing that follows a source
        // filter, such as the next relay of the list, is offered inside it.
        let input = "CREATE JUNCTION route_parcels FROM parcels WHERE input.status IN ('void', ";
        let suggestions = suggest_create_junction(input, input.len());
        assert!(!suggestions.contains(&"ref:input_relay".to_string()));
        assert!(!suggestions.contains(&"UNPARAMETRIZED".to_string()));
        assert!(!suggestions.contains(&"COLLECT FOR".to_string()));

        let input = "CREATE JUNCTION route_parcels FROM parcels WHERE input.status NOT IN \
                     ('void', 'test') AND input.weight NOT BETWEEN 1.0 AND 2.0 ";
        let suggestions = suggest_create_junction(input, input.len());
        assert!(
            suggestions.contains(&"UNPARAMETRIZED".to_string()),
            "unexpected suggestions: {suggestions:?}"
        );
        assert!(suggestions.contains(&",".to_string()));
        assert!(!suggestions.contains(&"ref:input_relay".to_string()));
        assert!(!suggestions.contains(&")".to_string()));
    }

    #[test]
    fn suggests_collect_for_after_source_list() {
        let input = "CREATE JUNCTION join_streams FROM ss1 COL";
        let suggestions = suggest_create_junction(input, input.len());
        assert!(suggestions.contains(&"COLLECT FOR".to_string()));
        assert!(!suggestions.contains(&"FLUSH EACH".to_string()));
    }

    #[test]
    fn suggests_max_batch_size_inside_input_collection() {
        let input = "CREATE JUNCTION join_streams FROM ss1 COLLECT FOR 1s MA";
        let suggestions = suggest_create_junction(input, input.len());
        assert!(
            suggestions.contains(&"MAX BATCH SIZE".to_string()),
            "unexpected suggestions: {suggestions:?}"
        );
        assert!(!suggestions.contains(&"MAX TIME".to_string()));
    }

    #[test]
    fn parses_error_arms_on_each_output_route() {
        let input = r#"
            CREATE JUNCTION route_messages
                FROM incoming
                UNPARAMETRIZED
                TO accepted INHERIT ALL FLUSH IMMEDIATE ON ANY ERROR DROP
                TO rejected FLUSH EACH 100ms MAX BATCH SIZE 1MiB
                    ON ANY ERROR SEND TO errors
                    SET reason = error.message;
        "#;

        let parsed = parse_create_junction(input).expect("route error arms should parse");
        let sent_to = |route: usize| {
            let mut relays = Vec::new();
            for relay in parsed.output_routes.routes[route].error_arms.send_relays() {
                relays.push(relay.as_str());
            }
            relays
        };
        assert_eq!(parsed.output_routes.routes[0].error_arms.len(), 1);
        assert!(sent_to(0).is_empty());
        assert_eq!(parsed.output_routes.routes[1].error_arms.len(), 1);
        assert_eq!(sent_to(1), ["errors"]);
    }

    #[test]
    fn completion_does_not_leak_branch_clause_before_output_error_arms() {
        let input = "CREATE JUNCTION route_messages FROM incoming UNPARAMETRIZED TO accepted \
                     FLUSH IMMEDIATE ON ";
        let suggestions = suggest_create_junction(input, input.len());

        assert!(suggestions.iter().any(|suggestion| suggestion == "ANY"));
        assert!(!suggestions.iter().any(|suggestion| suggestion == "TO"));
        assert!(
            !suggestions
                .iter()
                .any(|suggestion| suggestion == "UNPARAMETRIZED")
        );
        assert!(
            !suggestions
                .iter()
                .any(|suggestion| suggestion == "PARAMETRIZED BY")
        );
    }

    #[test]
    fn parses_create_detached_junction() {
        let tokens = to_tokens(
            "CREATE JUNCTION join_streams FROM ss1, ss2 DETACHED PARAMETRIZED BY tenant TO ss10 \
             INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        );
        let parsed = parse_create_junction_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.mode, AckMode::Detached);
    }

    #[test]
    fn parses_junction_flush_each() {
        let tokens = to_tokens(
            "CREATE JUNCTION join_streams FROM ss1, ss2 PARAMETRIZED BY tenant TO ss10 INHERIT \
             ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        );
        let parsed = parse_create_junction_tokens(&tokens).expect("parse should succeed");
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
    fn parses_junction_flush_immediate() {
        let tokens = to_tokens(
            "CREATE JUNCTION join_streams FROM ss1, ss2 PARAMETRIZED BY tenant TO ss10 INHERIT \
             ALL FLUSH IMMEDIATE;",
        );
        let parsed = parse_create_junction_tokens(&tokens).expect("parse should succeed");
        assert_eq!(
            parsed.output_routes.routes[0]
                .flush_policy
                .as_ref()
                .expect("output flush policy should parse"),
            &FlushPolicy::Immediate
        );
    }

    #[test]
    fn parses_distinct_flush_policy_for_each_output() {
        let tokens = to_tokens(
            "CREATE JUNCTION join_streams FROM ss1, ss2 UNPARAMETRIZED TO fast INHERIT ALL FLUSH \
             IMMEDIATE TO slow INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;",
        );
        let parsed = parse_create_junction_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.output_routes.routes.len(), 2);
        assert_eq!(
            parsed.output_routes.routes[0]
                .flush_policy
                .as_ref()
                .expect("first output flush policy should parse"),
            &FlushPolicy::Immediate
        );
        assert_eq!(
            parsed.output_routes.routes[1]
                .flush_policy
                .as_ref()
                .expect("second output flush policy should parse"),
            &FlushPolicy::Each {
                interval: "1s".to_string(),
                max_batch_size: "1MiB".to_string()
            }
        );
    }

    #[test]
    fn rejects_output_without_flush_policy() {
        let tokens = to_tokens(
            "CREATE JUNCTION join_streams FROM ss1, ss2 UNPARAMETRIZED TO fast INHERIT ALL FLUSH \
             IMMEDIATE TO slow INHERIT ALL;",
        );
        parse_create_junction_tokens(&tokens)
            .expect_err("every output must declare its own flush policy");
    }

    #[test]
    fn suggests_flush_for_each_output_without_branch_leakage() {
        let input = "CREATE JUNCTION join_streams FROM ss1, ss2 UNPARAMETRIZED TO fast INHERIT \
                     ALL FLUSH IMMEDIATE TO slow FL";
        let suggestions = suggest_create_junction(input, input.len());
        assert!(suggestions.contains(&"FLUSH EACH".to_string()));
        assert!(suggestions.contains(&"FLUSH IMMEDIATE".to_string()));
        assert!(!suggestions.contains(&"PARAMETRIZED BY".to_string()));
        assert!(!suggestions.contains(&"UNPARAMETRIZED".to_string()));
    }

    #[test]
    fn parses_single_source_junction() {
        let tokens = to_tokens(
            "CREATE JUNCTION join_streams FROM ss1 UNPARAMETRIZED TO ss10 INHERIT ALL FLUSH \
             IMMEDIATE;",
        );
        let parsed = parse_create_junction_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.from.from.len(), 1);
        assert_eq!(parsed.from.from[0].as_str(), "ss1");
    }

    #[test]
    fn suggests_relay_reference_after_from_comma() {
        let input = "CREATE JUNCTION join_streams FROM ss1, ";
        let suggestions = suggest_create_junction(input, input.len());
        assert!(suggestions.contains(&"ref:input_relay".to_string()));
        assert!(!suggestions.contains(&"TO".to_string()));
    }

    #[test]
    fn suggests_branch_after_source_list_without_schema_keyword_leakage() {
        let input = "CREATE JUNCTION join_streams FROM ss1, ss2 ";
        let suggestions = suggest_create_junction(input, input.len());
        assert!(suggestions.contains(&"PARAMETRIZED BY".to_string()));
        assert!(suggestions.contains(&"UNPARAMETRIZED".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_flush_after_target_without_schema_leakage() {
        let input = "CREATE JUNCTION join_streams FROM ss1, ss2 UNPARAMETRIZED TO ss10 FL";
        let suggestions = suggest_create_junction(input, input.len());
        assert!(suggestions.contains(&"FLUSH EACH".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }
}
