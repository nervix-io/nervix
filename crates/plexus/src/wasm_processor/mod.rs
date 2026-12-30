//! Plexus wasm processor statements.
//!
//! Layer: language.
//! - **Owns.** The wasm processor grammar, lowering into Models and grammar-derived completion.
//! - **Depends on.** Shared parser clauses, tokens and the vocabulary.
//! - **Must not know.** Registry validation, execution planning or runtime tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use std::num::NonZeroU64;

use chumsky::prelude::*;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    CreateStatement, CreateWasmProcessor, ProcessorOutput, ProcessorOutputs,
    RequestedResourceVersion, RouteConstruction, WasmProcessorLimits, WasmRejectedStatePolicy,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, RelayRole, ack_mode, byte_size_lit,
        error_arms, filter_where_clause, from_relay_clauses, if_not_exists_clause,
        into_parse_error, kw, kw_phrase2, kw_phrase3, lex_input, materialized_state_dependencies,
        memory_request, node_parametrization, nonzero_u64_value, relay_in_role, resource_ref,
        resource_version_clause, set_or_where_route_construction, string_lit, suggest_from,
        u64_value, wasm_processor_name,
    },
};

fn wasm_processor_limits<'src>()
-> impl Parser<'src, &'src [Token], WasmProcessorLimits, extra::Err<ParseError<'src>>> + Clone {
    let max_fuel = kw_phrase2(Identifier::Max, Identifier::Fuel).ignore_then(nonzero_u64_value(
        "max_fuel",
        "MAX FUEL must be greater than zero",
    ));
    let max_memory_bytes = kw_phrase2(Identifier::Max, Identifier::Memory)
        .ignore_then(byte_size_lit())
        .try_map(|value, span| {
            let bytes = value
                .parse::<ubyte::ByteUnit>()
                .verified("byte_size_lit only yields text the ByteUnit parser accepts")
                .as_u64();
            NonZeroU64::new(bytes)
                .ok_or_else(|| Rich::custom(span, "MAX MEMORY must be greater than zero"))
        });

    // A guest without a table declares zero, so zero is a count here, not an absent limit.
    let max_table_elements = kw_phrase3(Identifier::Max, Identifier::Table, Identifier::Elements)
        .ignore_then(u64_value("max_table_elements"));

    max_fuel
        .then(max_memory_bytes)
        .then(max_table_elements)
        .map(
            |((max_fuel, max_memory_bytes), max_table_elements)| WasmProcessorLimits {
                max_fuel,
                max_memory_bytes,
                max_table_elements,
            },
        )
        .boxed()
}

/// `ON REJECTED STATE ...`, the node-wide answer to a guest that refuses the snapshot it is handed.
///
/// The clause is optional because preserving refused state is the behaviour a processor gets
/// without asking: discarding computation state is the choice that has to be written down.
fn rejected_state_policy<'src>()
-> impl Parser<'src, &'src [Token], WasmRejectedStatePolicy, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Identifier::On, Identifier::Rejected, Identifier::State)
        .ignore_then(choice((
            kw(Identifier::Preserve).to(WasmRejectedStatePolicy::Preserve),
            kw(Identifier::Reset).to(WasmRejectedStatePolicy::Reset),
        )))
        .boxed()
}

fn wasm_route_construction<'src>()
-> impl Parser<'src, &'src [Token], RouteConstruction, extra::Err<ParseError<'src>>> + Clone {
    set_or_where_route_construction().try_map(|construction, span| {
        if construction.inherit.is_some() {
            return Err(Rich::custom(
                span,
                "WASM processor TO clauses do not support INHERIT",
            ));
        }
        if !construction.invocations.is_empty() {
            return Err(Rich::custom(
                span,
                "WASM processor TO clauses do not support INVOKE",
            ));
        }
        Ok(construction)
    })
}

fn wasm_processor_output_route<'src>()
-> impl Parser<'src, &'src [Token], ProcessorOutput, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::To)
        .ignore_then(relay_in_role(RelayRole::Output))
        .then(wasm_route_construction().or_not())
        .then(error_arms())
        .map(|((relay, construction), error_arms)| ProcessorOutput {
            relay,
            construction: construction.unwrap_or_default(),
            flush_policy: None,
            error_arms,
            parametrization: None,
        })
}

fn wasm_processor_outputs<'src>()
-> impl Parser<'src, &'src [Token], ProcessorOutputs, extra::Err<ParseError<'src>>> + Clone {
    wasm_processor_output_route()
        .repeated()
        .at_least(1)
        .collect::<Vec<_>>()
        .map(ProcessorOutputs::new)
}

pub fn create_wasm_processor_parser<'src>() -> impl Parser<
    'src,
    &'src [Token],
    CreateStatement<CreateWasmProcessor<RequestedResourceVersion>>,
    extra::Err<ParseError<'src>>,
> + Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw_phrase2(Identifier::Wasm, Identifier::Processor))
            .then(wasm_processor_name())
            .then_ignore(kw(Identifier::From))
            .then(from_relay_clauses())
            .then(ack_mode().or_not())
            .then(filter_where_clause().or_not())
            .boxed()
            .then_ignore(kw(Identifier::Using))
            .then_ignore(kw(Identifier::Resource))
            .then(resource_ref())
            .then(resource_version_clause())
            .then_ignore(kw(Identifier::File))
            .then(string_lit())
            .then(wasm_processor_limits())
            .boxed()
            .then(node_parametrization())
            .then(materialized_state_dependencies())
            .then(memory_request())
            .then(error_arms().then(wasm_processor_outputs()))
            .boxed()
            .then(rejected_state_policy().or_not())
            .map(|(base, rejected_state_policy)| {
                let (declared, (error_arms, outputs)) = base;
                let (
                    (
                        (
                            (
                                (
                                    (
                                        (
                                            (
                                                (((if_not_exists, name), from_input), mode),
                                                filter_where,
                                            ),
                                            resource,
                                        ),
                                        resource_version,
                                    ),
                                    file,
                                ),
                                limits,
                            ),
                            parametrized_by,
                        ),
                        materialized_state,
                    ),
                    memory_request,
                ) = declared;
                let rejected_state_policy = rejected_state_policy.unwrap_or_default();
                CreateStatement::new(
                    CreateWasmProcessor {
                        labels: Default::default(),
                        memory_request,
                        name,
                        from: from_input,
                        output_routes: outputs,
                        parametrized_by,
                        resource,
                        resource_version,
                        file,
                        limits,
                        rejected_state_policy,
                        mode: mode.unwrap_or_default(),
                        filter_where,
                        materialized_state,
                        error_arms,
                    },
                    if_not_exists,
                )
            })
            .boxed()
    })
}

pub fn parse_create_wasm_processor_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateWasmProcessor<RequestedResourceVersion>>, Vec<ParseError<'_>>> {
    let out = create_wasm_processor_parser()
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

pub fn parse_create_wasm_processor(
    input: &str,
) -> error_stack::Result<
    CreateStatement<CreateWasmProcessor<RequestedResourceVersion>>,
    ParseFromSourceError,
> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_wasm_processor_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_wasm_processor(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_wasm_processor_parser())
}

/// `ALTER WASM PROCESSOR <name> <operation>, …`, which changes the processor's own error arms, the
/// arms of its routes and its memory request, and nothing else.
pub fn alter_wasm_processor_parser<'src>()
-> impl Parser<'src, &'src [Token], nervix_models::AlterWasmProcessor, extra::Err<ParseError<'src>>>
+ Clone {
    kw(Identifier::Alter)
        .ignore_then(kw_phrase2(Identifier::Wasm, Identifier::Processor))
        .ignore_then(crate::parser_support::wasm_processor_ref())
        .then(crate::parser_support::alter_host_processor_operations())
        .then_ignore(crate::parser_support::tok(Token::Semicolon).or_not())
        .map(
            |(wasm_processor, operations)| nervix_models::AlterWasmProcessor {
                wasm_processor,
                operations,
            },
        )
        .boxed()
}

pub fn parse_alter_wasm_processor(
    input: &str,
) -> error_stack::Result<nervix_models::AlterWasmProcessor, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    let out = alter_wasm_processor_parser()
        .then_ignore(end())
        .parse(&tokens);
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

pub fn suggest_alter_wasm_processor(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_wasm_processor_parser())
}

#[cfg(test)]
mod tests {
    use nervix_models::AckMode;
    use nonzero_ext::nonzero;

    use super::*;
    use crate::lexer::lex;

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE WASM PROCESSOR tested FROM incoming",
            "USING RESOURCE guest VERSION 1 FILE 'guest.wasm' MAX FUEL 100000 MAX MEMORY 1MiB MAX \
             TABLE ELEMENTS 4096 UNPARAMETRIZED TO outgoing SET value = value",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE WASM PROCESSOR tested FROM incoming DETACHED ",
            &["FILTER WHERE", "USING RESOURCE"],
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
    fn parses_create_wasm_processor() {
        let input = r#"
            CREATE WASM PROCESSOR filter_even
            FROM raw_orders
            DETACHED
            USING RESOURCE wasm_filters VERSION 2 FILE 'processors/filter_even.wasm'
            MAX FUEL 1000000
            MAX MEMORY 64MiB
            MAX TABLE ELEMENTS 4096
            PARAMETRIZED BY tenant_branch
            ON LIMIT ERROR DROP
            TO filtered_orders SET value = value;
        "#;

        let parsed = parse_create_wasm_processor_tokens(&to_tokens(input)).expect("parse works");
        assert_eq!(parsed.name.as_str(), "filter_even");
        assert_eq!(parsed.resource.as_str(), "wasm_filters");
        assert_eq!(parsed.resource_version, RequestedResourceVersion::Number(2));
        assert_eq!(parsed.file, "processors/filter_even.wasm");
        assert_eq!(parsed.limits.max_fuel, nonzero!(1_000_000u64));
        assert_eq!(parsed.limits.max_memory_bytes, nonzero!(67_108_864u64));
        assert_eq!(parsed.limits.max_table_elements, 4_096);
        assert_eq!(parsed.from.from[0].as_str(), "raw_orders");
        assert_eq!(
            parsed
                .output_routes
                .routes
                .first()
                .expect("output route should parse")
                .relay
                .as_str(),
            "filtered_orders"
        );
        assert_eq!(parsed.mode, AckMode::Detached);
        assert!(parsed.output_routes.routes[0].error_arms.is_empty());
        assert_eq!(parsed.error_arms.len(), 1);
        assert_eq!(
            parsed
                .parametrized_by
                .parametrizer()
                .map(|branch| branch.as_str()),
            Some("tenant_branch")
        );
    }

    #[test]
    fn parses_wasm_processor_bound_to_the_latest_resource_version() {
        let input = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION LATEST FILE 'p.wasm' \
                     MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO b;";

        let parsed = parse_create_wasm_processor(input).expect("parse should work");

        assert_eq!(parsed.resource_version, RequestedResourceVersion::Latest);
    }

    #[test]
    fn requires_a_resource_version() {
        let input = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r FILE 'p.wasm' MAX FUEL 1000 \
                     MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO b;";

        assert!(parse_create_wasm_processor(input).is_err());
    }

    #[test]
    fn suggests_latest_and_a_completed_version_after_version() {
        let resource_prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r ";
        let resource_suggestions =
            suggest_create_wasm_processor(resource_prefix, resource_prefix.len());
        assert!(resource_suggestions.contains(&"VERSION".to_string()));
        assert!(!resource_suggestions.contains(&"FILE".to_string()));

        let version_prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION ";
        let version_suggestions =
            suggest_create_wasm_processor(version_prefix, version_prefix.len());
        assert!(version_suggestions.contains(&"LATEST".to_string()));
        assert!(version_suggestions.contains(&"completed_resource_version".to_string()));
        assert!(!version_suggestions.contains(&"FILE".to_string()));
    }

    #[test]
    fn requires_max_fuel_max_memory_and_max_table_elements_in_order() {
        let statement = |limits: &str| {
            format!(
                "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' {limits} \
                 UNPARAMETRIZED TO b;"
            )
        };
        for refused in [
            "MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096",
            "MAX FUEL 1000 MAX TABLE ELEMENTS 4096",
            "MAX FUEL 1000 MAX MEMORY 64MiB",
            "MAX FUEL 1000 MAX TABLE ELEMENTS 4096 MAX MEMORY 64MiB",
            "MAX FUEL 0 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096",
            "MAX FUEL 1000 MAX MEMORY 0B MAX TABLE ELEMENTS 4096",
            "MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS -1",
            "MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4KiB",
            "MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 18446744073709551616",
        ] {
            assert!(
                parse_create_wasm_processor_tokens(&to_tokens(&statement(refused))).is_err(),
                "{refused}"
            );
        }

        for (limits, elements) in [
            ("MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 0", 0),
            (
                "MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 18446744073709551615",
                u64::MAX,
            ),
            ("max fuel 1000 max memory 64MiB max table elements 7", 7),
        ] {
            let parsed = parse_create_wasm_processor_tokens(&to_tokens(&statement(limits)))
                .expect("every limit is written in order");
            assert_eq!(parsed.limits.max_table_elements, elements, "{limits}");
        }
    }

    #[test]
    fn completes_wasm_limits_in_order_without_branch_leakage() {
        let fuel_prefix =
            "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' ";
        let fuel_suggestions = suggest_create_wasm_processor(fuel_prefix, fuel_prefix.len());
        assert!(fuel_suggestions.contains(&"MAX FUEL".to_string()));
        assert!(!fuel_suggestions.contains(&"MAX MEMORY".to_string()));
        assert!(!fuel_suggestions.contains(&"UNPARAMETRIZED".to_string()));

        let memory_prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE \
                             'p.wasm' MAX FUEL 1000 ";
        let memory_suggestions = suggest_create_wasm_processor(memory_prefix, memory_prefix.len());
        assert!(memory_suggestions.contains(&"MAX MEMORY".to_string()));
        assert!(!memory_suggestions.contains(&"MAX TABLE ELEMENTS".to_string()));
        assert!(!memory_suggestions.contains(&"UNPARAMETRIZED".to_string()));

        let table_prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE \
                            'p.wasm' MAX FUEL 1000 MAX MEMORY 64MiB ";
        let table_suggestions = suggest_create_wasm_processor(table_prefix, table_prefix.len());
        assert!(table_suggestions.contains(&"MAX TABLE ELEMENTS".to_string()));
        assert!(!table_suggestions.contains(&"UNPARAMETRIZED".to_string()));
        assert!(!table_suggestions.contains(&"PARAMETRIZED BY".to_string()));

        let count_prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE \
                            'p.wasm' MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS ";
        let count_suggestions = suggest_create_wasm_processor(count_prefix, count_prefix.len());
        assert!(count_suggestions.contains(&"max_table_elements".to_string()));
        assert!(!count_suggestions.contains(&"UNPARAMETRIZED".to_string()));

        let branch_prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE \
                             'p.wasm' MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 0 ";
        let branch_suggestions = suggest_create_wasm_processor(branch_prefix, branch_prefix.len());
        assert!(branch_suggestions.contains(&"UNPARAMETRIZED".to_string()));
        assert!(!branch_suggestions.contains(&"MAX TABLE ELEMENTS".to_string()));
    }

    #[test]
    fn keeps_node_error_arms_apart_from_route_error_arms() {
        let input = r#"
            CREATE WASM PROCESSOR route_wasm
                FROM incoming
                USING RESOURCE wasm_resource VERSION 1 FILE 'processor.wasm'
                MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
                UNPARAMETRIZED
                ON INTERNAL ERROR LOG
                ON ANY ERROR DROP
                TO accepted ON ANY ERROR DROP
                TO rejected ON REJECTED ERROR LOG RETHROW
                ON REJECTED STATE RESET;
        "#;

        let parsed = parse_create_wasm_processor(input).expect("route error arms should parse");
        let classes = |route: usize| {
            let mut classes = Vec::new();
            for arm in &parsed.output_routes.routes[route].error_arms {
                classes.push(arm.class.keyword());
            }
            classes
        };
        assert_eq!(classes(0), ["ANY"]);
        assert_eq!(classes(1), ["REJECTED"]);
        let mut node_classes = Vec::new();
        for arm in &parsed.error_arms {
            node_classes.push(arm.class.keyword());
        }
        assert_eq!(node_classes, ["INTERNAL", "ANY"]);
        assert_eq!(parsed.rejected_state_policy, WasmRejectedStatePolicy::Reset);
    }

    #[test]
    fn parses_the_rejected_state_policy_and_defaults_it_to_preserving_state() {
        let without_clause = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE \
                              'p.wasm' MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 \
                              UNPARAMETRIZED TO b;";
        let parsed = parse_create_wasm_processor(without_clause).expect("parse should work");
        assert_eq!(
            parsed.rejected_state_policy,
            WasmRejectedStatePolicy::Preserve
        );

        for (clause, expected) in [
            (
                "ON REJECTED STATE PRESERVE",
                WasmRejectedStatePolicy::Preserve,
            ),
            ("ON REJECTED STATE RESET", WasmRejectedStatePolicy::Reset),
        ] {
            let input = format!(
                "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' MAX FUEL \
                 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO b {clause};"
            );
            let parsed = parse_create_wasm_processor(&input).expect("parse should work");
            assert_eq!(parsed.rejected_state_policy, expected);
        }
    }

    #[test]
    fn rejects_a_rejected_state_policy_that_is_not_one_of_the_two_answers() {
        for input in [
            "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' MAX FUEL \
             1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO b ON REJECTED STATE \
             IGNORE;",
            "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' MAX FUEL \
             1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO b ON REJECTED STATE;",
        ] {
            assert!(
                parse_create_wasm_processor_tokens(&to_tokens(input)).is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn completes_the_rejected_state_policy_and_the_node_error_arms() {
        let prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' MAX \
                      FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO b ";
        let suggestions = crate::statement::suggest_statement(prefix, prefix.len());
        assert!(
            suggestions.contains(&"ON REJECTED STATE".to_string()),
            "{suggestions:?}"
        );
        assert!(suggestions.contains(&"ON".to_string()), "{suggestions:?}");

        let policy_prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE \
                             'p.wasm' MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 \
                             UNPARAMETRIZED TO b ON REJECTED STATE ";
        let policy_suggestions =
            crate::statement::suggest_statement(policy_prefix, policy_prefix.len());
        assert!(policy_suggestions.contains(&"PRESERVE".to_string()));
        assert!(policy_suggestions.contains(&"RESET".to_string()));
        assert!(!policy_suggestions.contains(&"LOG".to_string()));

        let after_policy = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE \
                            'p.wasm' MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 \
                            UNPARAMETRIZED TO b ON REJECTED STATE RESET ";
        let after_suggestions =
            crate::statement::suggest_statement(after_policy, after_policy.len());
        assert!(!after_suggestions.contains(&"ON REJECTED STATE".to_string()));

        let node_prefix = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE \
                           'p.wasm' MAX FUEL 1000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 \
                           UNPARAMETRIZED ";
        let node_suggestions = crate::statement::suggest_statement(node_prefix, node_prefix.len());
        assert!(
            node_suggestions.contains(&"ON".to_string()),
            "{node_suggestions:?}"
        );
        assert!(
            node_suggestions.contains(&"TO".to_string()),
            "{node_suggestions:?}"
        );
    }

    #[test]
    fn rejects_values_block() {
        let input = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' MAX \
                     FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 PARAMETRIZED BY \
                     tenant_branch VALUES { tenant = input.tenant } TO b;";
        assert!(parse_create_wasm_processor_tokens(&to_tokens(input)).is_err());
    }

    #[test]
    fn rejects_flush_policy() {
        let input = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' MAX \
                     FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO b \
                     FLUSH IMMEDIATE;";
        assert!(parse_create_wasm_processor_tokens(&to_tokens(input)).is_err());
    }

    #[test]
    fn parses_conditional_and_unconditional_output_routes() {
        let input = r#"
            CREATE WASM PROCESSOR filter_even
            FROM raw_orders FILTER WHERE input.value >= 0
            USING RESOURCE wasm_filters VERSION 1 FILE 'processors/filter_even.wasm'
            MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
            UNPARAMETRIZED
            TO even_orders SET value = value WHERE output.value = output.value
            TO other_orders SET bucket = "fallback";
        "#;

        let parsed = parse_create_wasm_processor_tokens(&to_tokens(input)).expect("parse works");
        assert_eq!(parsed.output_routes.routes[0].relay.as_str(), "even_orders");
        assert_eq!(
            parsed
                .output_routes
                .routes
                .get(1)
                .expect("second output route should parse")
                .relay
                .as_str(),
            "other_orders"
        );
    }

    #[test]
    fn parses_unconditional_output_route() {
        let input = "CREATE WASM PROCESSOR p FROM a USING RESOURCE r VERSION 1 FILE 'p.wasm' MAX \
                     FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED TO b;";
        let tokens = to_tokens(input);
        let parsed =
            parse_create_wasm_processor_tokens(&tokens).expect("unconditional TO should parse");
        assert_eq!(parsed.output_routes.routes.len(), 1);
        assert_eq!(parsed.output_routes.routes[0].relay.as_str(), "b");
        assert_eq!(
            parsed.output_routes.routes[0].construction,
            RouteConstruction::default()
        );
    }

    #[test]
    fn parses_output_route_with_set_but_no_where() {
        let input = "CREATE WASM PROCESSOR p FROM source USING RESOURCE r VERSION 1 FILE 'p.wasm' \
                     MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED \
                     TO out1 SET name = lower(name), surname = surname;";
        let tokens = to_tokens(input);
        let parsed = parse_create_wasm_processor_tokens(&tokens)
            .expect("TO with SET and no WHERE should parse");
        assert_eq!(
            parsed.output_routes.routes[0]
                .construction
                .assignments
                .len(),
            2
        );
    }

    #[test]
    fn rejects_output_route_with_unset() {
        let input = "CREATE WASM PROCESSOR p FROM input USING RESOURCE r VERSION 1 FILE 'p.wasm' \
                     MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 UNPARAMETRIZED \
                     TO out1 UNSET legacy;";
        assert!(parse_create_wasm_processor_tokens(&to_tokens(input)).is_err());
    }
}
