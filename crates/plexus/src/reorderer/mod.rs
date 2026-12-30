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
use nervix_models::{
    AlterReorderer, AlterReordererOperation, CreateReorderer, CreateStatement, KeyedProcessor,
    ProcessorKey, SemanticReference,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, ProcessorKeyCompletion, ack_mode,
        alter_op_separator, alter_processor_operation, completion_context, completion_tokens,
        duration_lit, error_arms, filter_where_clause, flushed_processor_outputs,
        from_relay_clauses, if_not_exists_clause, into_parse_error, kw, kw_phrase2, lex_input,
        materialized_state_dependencies, memory_request, node_parametrization, processor_key,
        processor_key_completion, relay_ref, reorderer_name, reorderer_ref, suggest_from,
        suggestions_from_errors, tok,
    },
};

/// The key a reorderer releases its held rows in the order of: `BY SCHEMA <schema>` and the
/// construction that builds it from each row.
fn order_by<'src>(
    inside_alter: bool,
) -> impl Parser<'src, &'src [Token], ProcessorKey, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::By, Identifier::Schema).ignore_then(processor_key(inside_alter))
}

/// The key schema and input of the construction at the cursor, when the cursor is inside the key of
/// a `CREATE REORDERER` or `ALTER REORDERER`.
pub(crate) fn key_completion(tokens: &[Token]) -> Option<ProcessorKeyCompletion> {
    let first = tokens.first()?;
    let (input, head_len, inside_alter) = if first.is_keyword(Identifier::Alter) {
        let (name, head_len) = kw(Identifier::Alter)
            .ignore_then(kw(Identifier::Reorderer))
            .ignore_then(reorderer_ref())
            .map_with(|name, extra| (name, extra.span().end))
            .lazy()
            .parse(tokens)
            .into_output()?;
        (
            SemanticReference::KeyInputField(KeyedProcessor::Reorderer(name)),
            head_len,
            true,
        )
    } else {
        let (relay, head_len) = kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .ignore_then(kw(Identifier::Reorderer))
            .ignore_then(reorderer_name())
            .ignore_then(kw(Identifier::From))
            .ignore_then(relay_ref())
            .map_with(|relay, extra| (relay, extra.span().end))
            .lazy()
            .parse(tokens)
            .into_output()?;
        (SemanticReference::RelayField(relay), head_len, false)
    };
    processor_key_completion(
        tokens.get(head_len..)?,
        &[Identifier::By, Identifier::Schema],
        inside_alter,
        input,
    )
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
            .boxed()
            .then(order_by(false))
            .then_ignore(kw(Identifier::Max))
            .then_ignore(kw(Identifier::Time))
            .then(duration_lit())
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
                        memory_request,
                    ),
                    (error_arms, outputs),
                )| {
                    CreateStatement::new(
                        CreateReorderer {
                            labels: Default::default(),
                            memory_request,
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
        .ignore_then(order_by(true))
        .map(|key| AlterReordererOperation::SetOrderBy { key });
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
    use nervix_models::{FieldName, FlushPolicy, Inheritance, InheritedField};

    use super::*;
    use crate::lexer::lex;

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE REORDERER tested FROM incoming",
            "BY SCHEMA ordering INHERIT value MAX TIME 1m UNPARAMETRIZED TO outgoing INHERIT ALL \
             FLUSH IMMEDIATE",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE REORDERER tested FROM incoming DETACHED ",
            &["FILTER WHERE", "BY SCHEMA"],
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
                    field: FieldName::parse(field).expect("field name"),
                    leak_sensitive: false,
                })
                .collect(),
        ))
    }

    #[test]
    fn parses_create_reorderer() {
        let tokens = to_tokens(
            "CREATE REORDERER order_notifications FROM s1 BY SCHEMA notification_order INHERIT \
             tenant SET id = concat(lower(input.id), '-', trim(input.kind)) MAX TIME 10s \
             PARAMETRIZED BY tenant TO s2 SET id = trim(input.id) WHERE output.id != '' FLUSH \
             EACH 100ms MAX BATCH SIZE 1MiB;",
        );
        let parsed = parse_create_reorderer_tokens(&tokens).expect("parse should succeed");
        assert_eq!(parsed.name.as_str(), "order_notifications");
        assert_eq!(parsed.from.from[0].as_str(), "s1");
        assert_eq!(parsed.output_routes.routes[0].relay.as_str(), "s2");
        assert_eq!(parsed.order_by.schema.as_str(), "notification_order");
        assert_eq!(parsed.order_by.inherit, inherited(&["tenant"]));
        assert_eq!(parsed.order_by.assignments.len(), 1);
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
    fn keeps_the_written_order_of_key_assignments() {
        let parsed = parse_create_reorderer(
            "CREATE REORDERER held FROM incoming BY SCHEMA event_order SET sequence = \
             input.sequence, priority = input.priority MAX TIME 10s UNPARAMETRIZED TO ordered \
             INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("a key may assign its schema's fields in any order");
        let targets = parsed
            .order_by
            .assignments
            .iter()
            .map(|assignment| assignment.target.to_string())
            .collect::<Vec<_>>();
        assert_eq!(targets, ["sequence", "priority"]);
        assert_eq!(parsed.order_by.inherit, None);
    }

    #[test]
    fn parses_alter_reorderer_operations_and_assignment_commas() {
        let parsed = parse_alter_reorderer(
            "ALTER REORDERER order_notifications SET BY SCHEMA notification_order SET source = \
             concat(input.source, ','), id = input.id, SET MAX TIME 20s, SET FILTER WHERE \
             concat(input.source, ',') != '', ADD FROM s2 WHERE input.active, ADD ROUTE TO s3 \
             INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("ALTER REORDERER should parse");

        assert_eq!(parsed.operations.len(), 5);
        let AlterReordererOperation::SetOrderBy { key } = &parsed.operations[0] else {
            panic!("first operation should set the ordering key");
        };
        assert_eq!(key.schema.as_str(), "notification_order");
        assert_eq!(key.assignments.len(), 2);
    }

    #[test]
    fn a_max_call_stays_in_the_key_before_max_time() {
        let parsed = parse_create_reorderer(
            "CREATE REORDERER peaks_in_order FROM readings BY SCHEMA peak_order SET peak = \
             max(input.readings), id = input.id MAX TIME 10s UNPARAMETRIZED TO ordered_readings \
             INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("a call to max must stay in the key");

        assert_eq!(parsed.order_by.assignments.len(), 2);
        assert_eq!(
            parsed.order_by.assignments[0].value,
            crate::parse_expression("max(input.readings)").expect("valid expression")
        );
        assert_eq!(parsed.max_time, "10s");
    }

    #[test]
    fn a_key_opening_with_a_parenthesis_still_begins_after_the_filters() {
        let parsed = parse_create_reorderer(
            "CREATE REORDERER peaks_in_order FROM readings WHERE input.id > 0 FILTER WHERE \
             input.active BY SCHEMA peak_order SET total = (input.first + input.second) * 2, id = \
             input.id MAX TIME 10s UNPARAMETRIZED TO ordered_readings INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("the filter ends where BY SCHEMA begins the key");

        assert_eq!(
            parsed.filter_where,
            Some(crate::parse_expression("input.active").expect("valid expression"))
        );
        assert_eq!(
            parsed.order_by.assignments[0].value,
            crate::parse_expression("(input.first + input.second) * 2").expect("valid expression")
        );
    }

    #[test]
    fn a_field_named_max_can_be_inherited_before_max_time() {
        let parsed = parse_create_reorderer(
            "CREATE REORDERER peaks_in_order FROM readings BY SCHEMA peak_order INHERIT id, max \
             MAX TIME 10s UNPARAMETRIZED TO ordered_readings INHERIT ALL FLUSH IMMEDIATE;",
        )
        .expect("a key field is due after the comma, so the bare max is a field");

        assert_eq!(parsed.order_by.inherit, inherited(&["id", "max"]));
        assert_eq!(parsed.max_time, "10s");
    }

    #[test]
    fn a_bare_operation_keyword_after_a_comma_in_an_alter_key_begins_the_next_operation() {
        assert!(
            parse_alter_reorderer(
                "ALTER REORDERER peaks_in_order SET BY SCHEMA peak_order INHERIT id, drop;"
            )
            .is_err(),
            "a bare drop after a comma heads an operation, and DROP alone is none"
        );
        let parsed = parse_alter_reorderer(
            "ALTER REORDERER peaks_in_order SET BY SCHEMA peak_order INHERIT id, `drop`;",
        )
        .expect("a quoted drop is a field");
        let [AlterReordererOperation::SetOrderBy { key }] = parsed.operations.as_slice() else {
            panic!("one operation sets the key: {:?}", parsed.operations);
        };
        assert_eq!(key.inherit, inherited(&["id", "drop"]));
    }

    #[test]
    fn completion_after_a_keyword_named_key_field_offers_max() {
        let input =
            "CREATE REORDERER peaks_in_order FROM readings BY SCHEMA peak_order INHERIT id, max ";
        let suggestions = suggest_create_reorderer(input, input.len());
        assert!(suggestions.contains(&"MAX".to_string()), "{suggestions:?}");
        let input = "CREATE REORDERER peaks_in_order FROM readings BY SCHEMA ";
        let suggestions = suggest_create_reorderer(input, input.len());
        assert_eq!(suggestions, vec!["ref:schema".to_string()]);
    }

    #[test]
    fn rejects_an_empty_or_unnamed_key() {
        for source in [
            "CREATE REORDERER checked FROM incoming BY SCHEMA ordering MAX TIME 1m UNPARAMETRIZED \
             TO outgoing INHERIT ALL FLUSH IMMEDIATE;",
            "CREATE REORDERER checked FROM incoming BY SCHEMA INHERIT value MAX TIME 1m \
             UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE;",
        ] {
            assert!(parse_create_reorderer(source).is_err(), "{source}");
        }
    }

    #[test]
    fn rejects_alter_reorderer_without_operations_or_complete_key() {
        assert!(parse_alter_reorderer("ALTER REORDERER order_notifications;").is_err());
        assert!(
            parse_alter_reorderer(
                "ALTER REORDERER order_notifications SET BY SCHEMA, SET MAX TIME 1s;"
            )
            .is_err()
        );
        assert!(
            parse_alter_reorderer(
                "ALTER REORDERER order_notifications SET BY SCHEMA ordering, SET MAX TIME 1s;"
            )
            .is_err()
        );
    }

    #[test]
    fn alter_reorderer_completion_exposes_specific_and_shared_operations() {
        let input = "ALTER REORDERER order_notifications SET ";
        let suggestions = suggest_alter_reorderer(input, input.len());
        assert!(
            suggestions.contains(&"BY SCHEMA".to_string()),
            "{suggestions:?}"
        );
        assert!(suggestions.contains(&"MAX TIME".to_string()));
        assert!(suggestions.contains(&"FILTER".to_string()));
        assert!(suggestions.contains(&"ATTACHED".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        let input = "ALTER REORDERER order_notifications SET BY SCHEMA ";
        let suggestions = suggest_alter_reorderer(input, input.len());
        assert_eq!(suggestions, vec!["ref:schema".to_string()]);
    }

    #[test]
    fn parses_reorderer_error_arms_of_its_own_before_its_first_route() {
        let tokens = to_tokens(
            "CREATE REORDERER order_notifications FROM s1 BY SCHEMA ordering INHERIT id MAX TIME \
             10s PARAMETRIZED BY tenant ON EVALUATION ERROR DROP TO s2 INHERIT ALL FLUSH EACH \
             100ms MAX BATCH SIZE 1MiB;",
        );
        let parsed = parse_create_reorderer_tokens(&tokens).expect("node error arms parse");
        assert_eq!(parsed.body.error_arms.len(), 1);
        assert!(parsed.body.output_routes.routes[0].error_arms.is_empty());
    }

    #[test]
    fn suggests_flush_on_output_without_cross_branch_leakage() {
        let input = "CREATE REORDERER order_notifications FROM s1 BY SCHEMA ordering INHERIT id \
                     MAX TIME 10s UNPARAMETRIZED TO s2 FL";
        let suggestions = suggest_create_reorderer(input, input.len());
        assert!(suggestions.contains(&"FLUSH EACH".to_string()));
        assert!(suggestions.contains(&"FLUSH IMMEDIATE".to_string()));
        assert!(!suggestions.contains(&"PARAMETRIZED BY".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
    }
}
