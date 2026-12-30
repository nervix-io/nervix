//! Plexus window processor statements.
//!
//! Layer: language.
//! - **Owns.** The window processor grammar, lowering into Models and grammar-derived completion.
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
    AckMode, CreateStatement, CreateWindowProcessor, Expression, MaterializedStateDependency,
    NodeParametrization, ProcessorInputs, WindowBound, WindowProcessorName, WindowRouteValue,
    WindowStateLimit, parse_duration_text,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, ack_mode, boxed_choice, byte_size_lit,
        duration_lit, error_arms, explicit_processor_outputs, filter_where_clause,
        from_relay_clauses, if_not_exists_clause, into_parse_error, kw, kw_phrase2, kw_phrase3,
        lex_input, materialized_state_dependencies, memory_request, node_parametrization,
        output_route_head, suggest_from, window_processor_name,
    },
    semantic_program::{open_assignment, open_builtin_calls},
};

/// The count in a `<n> MESSAGES` window bound. Narrower than the shared integer parser: a window
/// bound is always a numeric literal, never a bare word.
fn message_count<'src>()
-> impl Parser<'src, &'src [Token], u64, extra::Err<ParseError<'src>>> + Clone {
    select! { Token::NumberLiteral(value) => value }
        .try_map(|raw, span| {
            crate::parser_support::integer_literal::<u64>(&raw)
                .map_err(|_| Rich::custom(span, format!("invalid integer '{raw}'")))
        })
        .labelled("message_count")
}

fn message_bound<'src>()
-> impl Parser<'src, &'src [Token], u64, extra::Err<ParseError<'src>>> + Clone {
    message_count()
        .then_ignore(kw(Identifier::Messages))
        .boxed()
}

fn duration_bound<'src>()
-> impl Parser<'src, &'src [Token], String, extra::Err<ParseError<'src>>> + Clone {
    duration_lit().then_ignore(kw(Identifier::Duration)).boxed()
}

/// `WIDTH <bound> STEP <bound>`, checked as one unit.
///
/// A window bound is a message count, a duration, or one of each — never two of the same kind.
/// Spelling that out in the grammar rather than checking it after a `repeated()` is what stops
/// completion offering `DURATION` again once a duration bound is already present, and then
/// rejecting the statement the user just built from its own suggestion.
///
/// The step is constrained by the width that precedes it, so the two are validated where both are
/// known. Checking against the finished statement instead reports the failure at the statement's
/// first token, where every other `CREATE` alternative outranks it and the user is told
/// `expected ... found WINDOW`.
fn width_and_step<'src>()
-> impl Parser<'src, &'src [Token], (WindowBound, WindowBound), extra::Err<ParseError<'src>>> + Clone
{
    // The step is enumerated per width shape rather than parsed freely and checked afterwards. A
    // step may only use the kinds the width declared, and the width is already known by the time
    // the step is read, so the grammar can say so: after `WIDTH 10s DURATION STEP` the only thing
    // offered is a duration.
    let messages_only = message_bound()
        .then_ignore(kw(Identifier::Step))
        .then(message_bound())
        .map(|(width, step)| {
            (
                WindowBound::of_messages(width),
                WindowBound::of_messages(step),
            )
        });
    let duration_only = duration_bound()
        .then_ignore(kw(Identifier::Step))
        .then(duration_bound())
        .map(|(width, step)| {
            (
                WindowBound::of_duration(width),
                WindowBound::of_duration(step),
            )
        });
    // Either order, as before: `10 MESSAGES 1s DURATION` and `1s DURATION 10 MESSAGES` are the
    // same bound.
    let both = boxed_choice!(
        message_bound()
            .then(duration_bound())
            .map(|(messages, duration)| (messages, duration)),
        duration_bound()
            .then(message_bound())
            .map(|(duration, messages)| (messages, duration)),
    )
    .then_ignore(kw(Identifier::Step))
    .then(step_within_both())
    .map(|((messages, duration), step)| {
        (
            WindowBound {
                messages: Some(messages),
                duration: Some(duration),
            },
            step,
        )
    });

    kw(Identifier::Width)
        .ignore_then(boxed_choice!(both, messages_only, duration_only))
        .try_map(|(width, step), span| {
            validate_step(&width, &step, span)?;
            Ok((width, step))
        })
        .boxed()
}

/// A step for a width that declared both kinds: either kind, or both.
fn step_within_both<'src>()
-> impl Parser<'src, &'src [Token], WindowBound, extra::Err<ParseError<'src>>> + Clone {
    boxed_choice!(
        message_bound()
            .then(duration_bound())
            .map(|(messages, duration)| WindowBound {
                messages: Some(messages),
                duration: Some(duration),
            }),
        duration_bound()
            .then(message_bound())
            .map(|(duration, messages)| WindowBound {
                messages: Some(messages),
                duration: Some(duration),
            }),
        message_bound().map(WindowBound::of_messages),
        duration_bound().map(WindowBound::of_duration),
    )
}

fn validate_step<'src>(
    width: &WindowBound,
    step: &WindowBound,
    span: chumsky::span::SimpleSpan,
) -> Result<(), Rich<'src, Token>> {
    if step.messages.is_some() && width.messages.is_none() {
        return Err(Rich::custom(
            span,
            "STEP MESSAGES requires WIDTH MESSAGES".to_string(),
        ));
    }
    if step.duration.is_some() && width.duration.is_none() {
        return Err(Rich::custom(
            span,
            "STEP DURATION requires WIDTH DURATION".to_string(),
        ));
    }
    if let (Some(step), Some(width)) = (step.messages, width.messages)
        && step > width
    {
        return Err(Rich::custom(
            span,
            "STEP MESSAGES must be less than or equal to WIDTH MESSAGES".to_string(),
        ));
    }
    if let (Some(step), Some(width)) = (&step.duration, &width.duration) {
        let step = parse_duration_text(step)
            .map_err(|err| Rich::custom(span, format!("invalid STEP duration: {err}")))?;
        let width = parse_duration_text(width)
            .map_err(|err| Rich::custom(span, format!("invalid WIDTH duration: {err}")))?;
        if step > width {
            return Err(Rich::custom(
                span,
                "STEP DURATION must be less than or equal to WIDTH DURATION".to_string(),
            ));
        }
    }
    Ok(())
}

fn state_limit<'src>()
-> impl Parser<'src, &'src [Token], WindowStateLimit, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Identifier::Max, Identifier::State, Identifier::Size)
        .ignore_then(byte_size_lit())
        .try_map(|value, span| {
            let bytes = value
                .parse::<ubyte::ByteUnit>()
                .verified("byte_size_lit accepts only valid byte sizes")
                .as_u64();
            let Some(bytes) = NonZeroU64::new(bytes) else {
                return Err(Rich::custom(
                    span,
                    "MAX STATE SIZE must be greater than zero",
                ));
            };
            Ok(WindowStateLimit::MaxBytes(bytes))
        })
        .or_not()
        .map(|limit| match limit {
            Some(limit) => limit,
            None => WindowStateLimit::Unbounded,
        })
        .boxed()
}

/// What a window processor statement declares before its output routes.
struct WindowDeclaration {
    if_not_exists: bool,
    name: WindowProcessorName,
    from: ProcessorInputs,
    mode: Option<AckMode>,
    filter_where: Option<Expression>,
    width: WindowBound,
    step: WindowBound,
    state_limit: WindowStateLimit,
    parametrized_by: NodeParametrization,
    materialized_state: Vec<MaterializedStateDependency>,
    memory_request: Option<nervix_models::MemoryRequest>,
    error_arms: nervix_models::ErrorArms,
}

/// The clauses of a window processor statement before its output routes: its name and inputs,
/// acknowledgement, filter, bounds, state limit, branch, materialized state, memory request and its
/// own error arms.
fn declaration<'src>()
-> impl Parser<'src, &'src [Token], WindowDeclaration, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Create)
        .ignore_then(if_not_exists_clause())
        .then_ignore(kw_phrase2(Identifier::Window, Identifier::Processor))
        .then(window_processor_name())
        .then_ignore(kw(Identifier::From))
        .then(from_relay_clauses())
        .then(ack_mode().or_not())
        .then(filter_where_clause().or_not())
        .boxed()
        .then(width_and_step())
        .map(|(head, (width, step))| ((head, width), step))
        .boxed()
        .then(state_limit())
        .then(node_parametrization())
        .then(materialized_state_dependencies())
        .then(memory_request())
        .then(error_arms())
        .map(|parsed| {
            let (parsed, error_arms) = parsed;
            let (parsed, memory_request) = parsed;
            let (parsed, materialized_state) = parsed;
            let (parsed, parametrized_by) = parsed;
            let (parsed, state_limit) = parsed;
            let ((head, width), step) = parsed;
            let ((((if_not_exists, name), from), mode), filter_where) = head;
            WindowDeclaration {
                if_not_exists,
                name,
                from,
                mode,
                filter_where,
                width,
                step,
                state_limit,
                parametrized_by,
                materialized_state,
                memory_request,
                error_arms,
            }
        })
        .boxed()
}

pub fn create_window_processor_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateWindowProcessor>, extra::Err<ParseError<'src>>>
+ Clone {
    crate::labels::finish_creation({
        declaration()
            .then(explicit_processor_outputs())
            .map(|(declaration, output_routes)| {
                CreateStatement::new(
                    CreateWindowProcessor {
                        labels: Default::default(),
                        memory_request: declaration.memory_request,
                        name: declaration.name,
                        from: declaration.from,
                        output_routes,
                        parametrized_by: declaration.parametrized_by,
                        width: declaration.width,
                        step: declaration.step,
                        state_limit: declaration.state_limit,
                        mode: declaration.mode.unwrap_or_default(),
                        filter_where: declaration.filter_where,
                        materialized_state: declaration.materialized_state,
                        error_arms: declaration.error_arms,
                    },
                    declaration.if_not_exists,
                )
            })
            .boxed()
    })
}

/// What the value a route's `SET` assigns may call where `tokens` end, when they begin a window
/// processor statement and end inside the assignments of one of its routes: the bound the window
/// declares, which decides its aggregates, and the builtin calls the position is written inside.
///
/// The statement is read with its own clauses up to the `SET` of the route being written, after
/// every route it already completed. A position in the route's `WHERE` or error arms, or before the
/// routes, is not inside those assignments.
pub(crate) fn route_value(tokens: &[Token]) -> Option<WindowRouteValue> {
    /// Where the assignments of the route being written begin, with its window's bound.
    struct RouteAssignments {
        width: WindowBound,
        state_limit: WindowStateLimit,
        start: usize,
    }

    let route = declaration()
        .then_ignore(explicit_processor_outputs().or_not())
        .then_ignore(output_route_head())
        .then_ignore(kw(Identifier::Set))
        .map_with(|declaration, extra| RouteAssignments {
            width: declaration.width,
            state_limit: declaration.state_limit,
            start: extra.span().end,
        })
        .lazy()
        .parse(tokens)
        .into_output()?;
    let assignment = open_assignment(tokens.get(route.start..)?)?;
    Some(WindowRouteValue {
        width: route.width,
        state_limit: route.state_limit,
        enclosing_calls: open_builtin_calls(assignment),
    })
}

pub fn parse_create_window_processor_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateWindowProcessor>, Vec<ParseError<'_>>> {
    let out = create_window_processor_parser()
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

pub fn parse_create_window_processor(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateWindowProcessor>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_window_processor_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_window_processor(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_window_processor_parser())
}

/// `ALTER WINDOW PROCESSOR <name> <operation>, …`, which changes the processor's own error arms,
/// the arms of its routes and its memory request, and nothing else.
pub fn alter_window_processor_parser<'src>()
-> impl Parser<'src, &'src [Token], nervix_models::AlterWindowProcessor, extra::Err<ParseError<'src>>>
+ Clone {
    kw(Identifier::Alter)
        .ignore_then(kw_phrase2(Identifier::Window, Identifier::Processor))
        .ignore_then(crate::parser_support::window_processor_ref())
        .then(crate::parser_support::alter_host_processor_operations())
        .then_ignore(crate::parser_support::tok(Token::Semicolon).or_not())
        .map(
            |(window_processor, operations)| nervix_models::AlterWindowProcessor {
                window_processor,
                operations,
            },
        )
        .boxed()
}

pub fn parse_alter_window_processor(
    input: &str,
) -> error_stack::Result<nervix_models::AlterWindowProcessor, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    let out = alter_window_processor_parser()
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

pub fn suggest_alter_window_processor(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_window_processor_parser())
}

#[cfg(test)]
mod tests {
    use nervix_models::AckMode;

    use super::*;
    use crate::lexer::lex;

    #[test]
    fn input_acknowledgement_clause() {
        crate::conformance_support::assert_input_acknowledgement_clause(
            "CREATE WINDOW PROCESSOR tested FROM incoming",
            "WIDTH 3 MESSAGES STEP 3 MESSAGES UNPARAMETRIZED TO outgoing SET value = \
             COUNT(input.value)",
        );
        crate::conformance_support::assert_offers_exactly(
            "CREATE WINDOW PROCESSOR tested FROM incoming DETACHED ",
            &["FILTER WHERE", "WIDTH"],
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
    fn parses_create_window_processor() {
        let input = r#"
            CREATE WINDOW PROCESSOR latency_window
                FROM s1
                WIDTH 100 MESSAGES 10s DURATION
                STEP 10 MESSAGES 1s DURATION
                MAX STATE SIZE 1MiB
                PARAMETRIZED BY tenant
                TO s2
                SET latency_p99 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 99, 2048, 0, 10000, '2s'),
                    time = MAX(input.timestamp),
                    started_at = FIRST(input.timestamp);
        "#;

        let parsed =
            parse_create_window_processor_tokens(&to_tokens(input)).expect("parse should succeed");
        assert_eq!(parsed.name.as_str(), "latency_window");
        assert_eq!(parsed.from.from[0].as_str(), "s1");
        assert_eq!(
            parsed
                .output_routes
                .routes
                .first()
                .expect("output route should parse")
                .relay
                .as_str(),
            "s2"
        );
        assert_eq!(parsed.width.messages, Some(100));
        assert_eq!(parsed.width.duration.as_deref(), Some("10s"));
        assert_eq!(parsed.step.messages, Some(10));
        assert_eq!(parsed.step.duration.as_deref(), Some("1s"));
        assert!(matches!(
            parsed.state_limit,
            WindowStateLimit::MaxBytes(bytes) if bytes.get() == 1_048_576
        ));
        assert!(
            !parsed.output_routes.routes[0]
                .construction
                .assignments
                .is_empty()
        );
    }

    #[test]
    fn parses_tumbling_message_window() {
        let input = r#"
            CREATE WINDOW PROCESSOR counts
                FROM s1
                DETACHED
                WIDTH 100 MESSAGES
                STEP 100 MESSAGES
                PARAMETRIZED BY tenant
                TO s2 SET count = COUNT(input.value);
        "#;

        let parsed =
            parse_create_window_processor_tokens(&to_tokens(input)).expect("parse should succeed");
        assert_eq!(parsed.mode, AckMode::Detached);
        assert_eq!(parsed.width.messages, Some(100));
        assert_eq!(parsed.width.duration, None);
        assert_eq!(parsed.step.messages, Some(100));
        assert_eq!(parsed.step.duration, None);
        assert_eq!(parsed.state_limit, WindowStateLimit::Unbounded);
    }

    #[test]
    fn rejects_zero_state_limit() {
        let input = "CREATE WINDOW PROCESSOR p FROM s WIDTH 2s DURATION STEP 1s DURATION MAX \
                     STATE SIZE 0B UNPARAMETRIZED TO out SET n = COUNT(input.value);";
        assert!(parse_create_window_processor_tokens(&to_tokens(input)).is_err());
    }

    #[test]
    fn suggests_state_limit_after_window_step() {
        let input = "CREATE WINDOW PROCESSOR p FROM s WIDTH 2s DURATION STEP 1s DURATION ";
        let suggestions = suggest_create_window_processor(input, input.len());
        assert!(suggestions.contains(&"MAX STATE SIZE".to_string()));
        assert!(suggestions.contains(&"PARAMETRIZED BY".to_string()));
    }

    #[test]
    fn window_durations_say_why_their_text_names_no_duration() {
        for (bounds, expected) in [
            (
                "WIDTH oops DURATION STEP 1s DURATION",
                "invalid WIDTH duration: expected number at 0",
            ),
            (
                "WIDTH 2s DURATION STEP oops DURATION",
                "invalid STEP duration: expected number at 0",
            ),
        ] {
            let source = format!(
                "CREATE WINDOW PROCESSOR p FROM s {bounds} MAX STATE SIZE 1MiB UNPARAMETRIZED TO \
                 out SET n = COUNT(input.value);"
            );
            let error = crate::statement::parse_statement(&source)
                .expect_err("the window bound names no duration");
            assert!(error.to_string().contains(expected), "{source:?}: {error}");
        }
    }

    #[test]
    fn a_window_duration_longer_than_a_duration_is_refused() {
        // The duration literal itself refuses the text before the window reads it.
        let source = "CREATE WINDOW PROCESSOR p FROM s WIDTH 18446744073709551615s DURATION STEP \
                      1s DURATION MAX STATE SIZE 1MiB UNPARAMETRIZED TO out SET n = \
                      COUNT(input.value);";
        assert!(
            crate::statement::parse_statement(source).is_err(),
            "the window width is longer than a duration can be"
        );
    }

    #[test]
    fn rejects_step_larger_than_width() {
        let input = r#"
            CREATE WINDOW PROCESSOR bad
                FROM s1
                WIDTH 100 MESSAGES
                STEP 101 MESSAGES
                PARAMETRIZED BY tenant
                TO s2 SET count = COUNT(input.value);
        "#;
        assert!(parse_create_window_processor_tokens(&to_tokens(input)).is_err());
    }

    #[test]
    fn rejects_step_dimension_missing_from_width() {
        let input = r#"
            CREATE WINDOW PROCESSOR bad
                FROM s1
                WIDTH 100 MESSAGES
                STEP 1s DURATION
                PARAMETRIZED BY tenant
                TO s2 SET count = COUNT(input.value);
        "#;
        assert!(parse_create_window_processor_tokens(&to_tokens(input)).is_err());
    }

    #[test]
    fn suggests_window_processor_keywords() {
        let input = "CREATE WINDOW PROCESSOR p FROM s1 ";
        let suggestions = suggest_create_window_processor(input, input.len());
        assert!(suggestions.contains(&"WIDTH".to_string()));
    }
}
