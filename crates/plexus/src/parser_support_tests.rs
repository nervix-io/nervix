//! Unit tests for shared Plexus grammar primitives and parse diagnostics.
//!
//! Layer: test harness.
//!
//! - **Owns.** Unit tests for lexical parsers, span mapping, filter boundaries, and completion
//!   expectations built on `parser_support`.
//! - **Depends on.** The `parser_support` primitives, statement grammar, and vocabulary Models.
//! - **Must not know.** Validation, persistence or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use chumsky::{
    error::{RichPattern, RichReason},
    prelude::*,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::NamePosition;
use strum::IntoEnumIterator as _;

use super::{
    ALTER_OPERATION_HEADS, LexedInput, ParseError, current_word_prefix, duration_lit,
    filter_where_clause, format_parse_error, into_parse_error, kw, lex_input, schema_ref,
    suggestions_from_errors, token_span_to_source_span,
};
use crate::lexer::{Identifier, Token, Word};

#[test]
fn multi_span_duration_keeps_the_following_keyword() {
    let LexedInput { tokens, .. } =
        lex_input("1 min 30s MAX").assured("the input is lexical Plexus");
    let parsed = duration_lit()
        .then_ignore(kw(Identifier::Max))
        .then_ignore(end())
        .parse(tokens.as_slice())
        .into_result()
        .assured("MAX belongs to the following clause");
    assert_eq!(parsed, "1min 30s");
}

#[test]
fn duration_does_not_consume_a_count_and_its_messages_keyword() {
    let LexedInput { tokens, .. } =
        lex_input("100 MESSAGES").assured("the input is lexical Plexus");
    assert!(duration_lit().parse(tokens.as_slice()).has_errors());
}

#[test]
fn canonical_plexus_quotes_a_keyword_exactly_where_the_grammar_reads_it_as_one() {
    for keyword in Identifier::iter() {
        let spelling = <&'static str>::from(keyword).to_ascii_lowercase();
        let quoted = format!("`{spelling}`");
        assert_eq!(
            NamePosition::Qualified.spell(&spelling),
            spelling,
            "{spelling} after a scope"
        );
        assert_eq!(
            NamePosition::Called.spell(&spelling) == quoted,
            keyword.is_expression_keyword(),
            "{spelling} as a call"
        );
        let heads_an_operation = ALTER_OPERATION_HEADS.contains(&keyword);
        assert_eq!(
            NamePosition::Bare.spell(&spelling) == quoted,
            keyword.is_expression_keyword() || heads_an_operation,
            "{spelling} as a bare name"
        );
    }
}

#[test]
fn current_word_prefix_stops_at_non_identifier_boundary() {
    assert_eq!(current_word_prefix("CREATE JSON sch"), "sch");
    assert_eq!(current_word_prefix("CREATE JSON schema-"), "");
    assert_eq!(
        current_word_prefix("CREATE JSON schema_name"),
        "schema_name"
    );
    assert_eq!(current_word_prefix("CREATE JSON schema "), "");
}

#[test]
fn suggestions_filter_by_prefix_but_keep_reference_placeholders() {
    let LexedInput { tokens, .. } = lex_input("").expect("lex should succeed");
    let output = choice((
        kw(Identifier::Create),
        kw(Identifier::Client),
        schema_ref().to(()),
    ))
    .then_ignore(end())
    .parse(tokens.as_slice());

    assert_eq!(
        suggestions_from_errors(output.into_errors(), "cr"),
        vec!["CREATE", "ref:schema"]
    );
}

#[test]
fn into_parse_error_maps_parse_spans_back_to_source() {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input("create kafka").expect("lex should succeed");
    let output = kw(Identifier::Create)
        .ignore_then(kw(Identifier::Json))
        .then_ignore(end())
        .parse(tokens.as_slice());
    assert!(output.has_errors(), "parser should produce an error");

    let errors = output.into_errors();
    let error = errors
        .first()
        .verified("the has_errors check above established at least one diagnostic");
    let RichReason::ExpectedFound { expected, found } = error.reason() else {
        panic!("a keyword mismatch must retain expected and found tokens");
    };
    let mut expects_json = false;
    for pattern in expected {
        if let RichPattern::Label(label) = pattern
            && label.as_ref() == "JSON"
        {
            expects_json = true;
        }
    }
    assert!(expects_json);
    assert!(matches!(
        found.as_deref(),
        Some(Token::Word(Word::KnownWord {
            iden: Identifier::Kafka,
            ..
        }))
    ));

    let err = into_parse_error(source, &spanned_tokens, "create kafka".len(), errors);
    let diagnostics = match err.current_context() {
        super::ParseFromSourceError::Parse { diagnostics, .. } => diagnostics,
        other => panic!("expected parse error, got {other:?}"),
    };

    assert_eq!(diagnostics.len(), 1);
    assert_eq!(diagnostics[0].span, 7..12);
}

#[test]
fn token_span_to_source_span_handles_empty_and_out_of_bounds_ranges() {
    let LexedInput { spanned_tokens, .. } = lex_input("create json").expect("lex should succeed");

    assert_eq!(token_span_to_source_span(0..0, &[], 42), 0..0);
    assert_eq!(
        token_span_to_source_span(3..4, &spanned_tokens, "create json".len()),
        "create json".len().."create json".len()
    );
    assert_eq!(
        token_span_to_source_span(1..1, &spanned_tokens, "create json".len()),
        7..7
    );
}

#[test]
fn format_parse_error_preserves_custom_messages() {
    let err: ParseError<'_> = chumsky::error::Rich::custom((2..4).into(), "custom failure");
    assert_eq!(format_parse_error(&err, false), "custom failure");
}

/// The filter `source` writes before its last word, when the filter's region ends right in
/// front of that word and nothing else is left over.
fn filter_before_the_last_word(source: &str) -> Option<nervix_models::Expression> {
    let LexedInput { tokens, .. } = lex_input(source).expect("lex should succeed");
    filter_where_clause()
        .then_ignore(any())
        .then_ignore(end())
        .parse(tokens.as_slice())
        .into_result()
        .ok()
}

#[test]
fn a_keyword_written_as_a_call_a_scope_or_a_field_stays_in_the_filter() {
    for (source, expected) in [
        (
            "FILTER WHERE max(input.readings) > 10 UNPARAMETRIZED",
            "max(input.readings) > 10",
        ),
        (
            "FILTER WHERE (max(input.readings) > 10) USING",
            "max(input.readings) > 10",
        ),
        ("FILTER WHERE output.total > 0 BY", "output.total > 0"),
        (
            "FILTER WHERE input.max > 0 AND input.output < 1 MAX",
            "input.max > 0 AND input.output < 1",
        ),
    ] {
        let filter = filter_before_the_last_word(source)
            .unwrap_or_else(|| panic!("{source} must end its filter at the last word"));
        let expected =
            crate::parse_expression(expected).expect("the expected filter is an expression");
        assert_eq!(filter, expected, "{source}");
    }
}

#[test]
fn a_keyword_where_an_operand_belongs_is_a_field_and_the_filter_ends_after_it() {
    for (source, expected) in [
        ("FILTER WHERE input.total > max TIME", "input.total > max"),
        (
            "FILTER WHERE input.total > output SCHEMA",
            "input.total > output",
        ),
        (
            "FILTER WHERE by(input.total) > to BY",
            "by(input.total) > to",
        ),
        (
            "FILTER WHERE `end` > input.end UNPARAMETRIZED",
            "`end` > input.end",
        ),
    ] {
        let filter = filter_before_the_last_word(source)
            .unwrap_or_else(|| panic!("{source} must end its filter at the last word"));
        let expected =
            crate::parse_expression(expected).expect("the expected filter is an expression");
        assert_eq!(filter, expected, "{source}");
    }
}

#[test]
fn a_filter_its_grammar_goes_on_with_and_then_rejects_is_malformed() {
    for source in [
        "FILTER WHERE max(input.readings > 10 UNPARAMETRIZED",
        "FILTER WHERE input.total IS UNPARAMETRIZED",
        "FILTER WHERE input.status IN ('void', UNPARAMETRIZED",
        "FILTER WHERE end > 0 UNPARAMETRIZED",
    ] {
        assert!(
            filter_before_the_last_word(source).is_none(),
            "{source} must be rejected"
        );
    }
}

/// The first diagnostic of `rejection`, the message a caller reads.
fn first_message(rejection: &error_stack::Report<super::ParseFromSourceError>) -> String {
    let diagnostics = rejection.current_context().diagnostics();
    let first = diagnostics
        .first()
        .verified("a rejection carries at least one diagnostic");
    first.message.clone()
}

/// A statement whose embedded text is rejected, the one token of the statement the rejection
/// points at, and the message a standalone reader gives the same embedded text where the reader
/// itself rejects it. Where the embedded part is complete before that token, as a key list is
/// before a second string written after its last key, the statement rejects the token with its
/// own message instead.
struct EmbeddedRejection {
    statement: &'static str,
    token: &'static str,
    standalone: Option<String>,
}

#[test]
fn an_embedded_rejection_is_reported_at_its_token_with_the_standalone_message() {
    let expression = |text: &str| {
        let rejection = crate::parse_expression(text).expect_err("the text is rejected alone");
        Some(first_message(&rejection))
    };
    let construction = |text: &str| {
        let rejection =
            crate::parse_route_construction(text).expect_err("the construction is rejected alone");
        Some(first_message(&rejection))
    };
    let cases = [
        EmbeddedRejection {
            statement: "CREATE SUBSCRIPTION s TO r WHERE input.a > * 1;",
            token: "*",
            standalone: expression("input.a > * 1"),
        },
        EmbeddedRejection {
            statement: "CREATE JUNCTION peaks FROM sensors WHERE input.a < 1e3 UNPARAMETRIZED TO \
                        alerts INHERIT ALL FLUSH IMMEDIATE;",
            token: "1e3",
            standalone: expression("input.a < 1e3"),
        },
        EmbeddedRejection {
            statement: "CREATE JUNCTION peaks FROM sensors FILTER WHERE input.a IS NOT 'x' \
                        UNPARAMETRIZED TO alerts INHERIT ALL FLUSH IMMEDIATE;",
            token: "'x'",
            standalone: expression("input.a IS NOT 'x'"),
        },
        EmbeddedRejection {
            statement: "CREATE JUNCTION j FROM r UNPARAMETRIZED TO o SET total = input.a / * 2 \
                        FLUSH IMMEDIATE;",
            token: "*",
            standalone: construction("SET total = input.a / * 2"),
        },
        EmbeddedRejection {
            statement: "CREATE JUNCTION j FROM r UNPARAMETRIZED TO o WHERE input.a % * 2 FLUSH \
                        IMMEDIATE;",
            token: "*",
            standalone: construction("WHERE input.a % * 2"),
        },
        EmbeddedRejection {
            statement: "CREATE DEDUPLICATOR d FROM sensors DEDUPLICATE ON SCHEMA key_values SET \
                        id = input.id, note = 'a' 'b' MAX TIME 10m UNPARAMETRIZED TO o INHERIT \
                        ALL FLUSH IMMEDIATE;",
            token: "'b'",
            standalone: None,
        },
        EmbeddedRejection {
            statement: "ALTER DEDUPLICATOR d SET DEDUPLICATE ON SCHEMA key_values SET id = \
                        input.id, note = 'a' 'b';",
            token: "'b'",
            standalone: None,
        },
        EmbeddedRejection {
            statement: "CREATE DEDUPLICATOR d FROM sensors DEDUPLICATE ON SCHEMA key_values SET \
                        id = input.id, amount = * 1 MAX TIME 10m UNPARAMETRIZED TO o INHERIT ALL \
                        FLUSH IMMEDIATE;",
            token: "*",
            standalone: construction("SET id = input.id, amount = * 1"),
        },
        EmbeddedRejection {
            statement: "CREATE JUNCTION apply_defaults FROM ss1 PARAMETRIZED BY by_default_state \
                        USING MATERIALIZED STATE default_preferences DEFAULT { theme = 'x' 'y' } \
                        TO ss10 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
            token: "'y'",
            standalone: None,
        },
        EmbeddedRejection {
            statement: "CREATE CLICKHOUSE TABLE EMITTER to_ch FROM notifications TO \
                        clickhouse_client TABLE 'my_table' MODE ACK RETRY POLICY BACKOFF 250ms \
                        MAX 30s ON LOST IN FLIGHT RESEND VALUES { 'tags' = 1e9 } BATCH MAX \
                        MESSAGES 500 MAX SIZE 8MiB FLUSH IMMEDIATE;",
            token: "1e9",
            standalone: expression("1e9"),
        },
        EmbeddedRejection {
            statement: "CREATE SQS QUEUE EMITTER e FROM r TO sqs_main QUEUE 'q.fifo' FIFO GROUP \
                        input.a + / 1 SEND SINGLE MODE ACK RETRY POLICY BACKOFF 1s MAX 5s ENCODE \
                        USING c FLUSH IMMEDIATE;",
            token: "/",
            standalone: expression("input.a + / 1"),
        },
    ];
    for case in cases {
        let EmbeddedRejection {
            statement,
            token,
            standalone,
        } = case;
        let offset = statement
            .find(token)
            .unwrap_or_else(|| panic!("{token} must occur in {statement}"));
        assert_eq!(
            statement.matches(token).count(),
            1,
            "{token} must occur once in {statement}"
        );
        let rejection = crate::client_statement::parse_client_statement(statement)
            .expect_err("the statement's embedded text is rejected");
        let diagnostics = rejection.current_context().diagnostics();
        let [diagnostic] = diagnostics else {
            panic!("{statement} must be rejected once, got {diagnostics:?}");
        };
        assert_eq!(
            (diagnostic.span.start, &statement[diagnostic.span.clone()]),
            (offset, token),
            "{statement} was rejected at another token: {}",
            diagnostic.message
        );
        if let Some(standalone) = standalone {
            assert_eq!(diagnostic.message, standalone, "{statement}");
        }
    }
}

#[test]
fn completion_after_an_embedded_expression_offers_the_clauses_that_follow_it() {
    for (input, expected) in [
        (
            "CREATE JUNCTION j FROM r WHERE input.a BETWEEN 1 AND 2 ",
            vec![
                ",",
                "ATTACHED",
                "COLLECT FOR",
                "DETACHED",
                "FILTER",
                "PARAMETRIZED BY",
                "UNPARAMETRIZED",
            ],
        ),
        (
            "CREATE JUNCTION j FROM r FILTER WHERE input.a IS DISTINCT FROM 1 ",
            vec!["PARAMETRIZED BY", "UNPARAMETRIZED"],
        ),
        (
            "CREATE JUNCTION j FROM r UNPARAMETRIZED TO o SET x = CASE WHEN input.a THEN 1 END ",
            vec!["FLUSH EACH", "FLUSH IMMEDIATE"],
        ),
        (
            "CREATE DEDUPLICATOR d FROM r DEDUPLICATE ON SCHEMA key_values SET id = \
             TRY_PARSE::<I64>(input.a) ",
            vec!["MAX"],
        ),
        (
            "CREATE SQS QUEUE EMITTER e FROM r TO sqs_main QUEUE 'q.fifo' FIFO GROUP input.a ",
            vec!["SEND"],
        ),
    ] {
        assert_eq!(
            crate::client_statement::suggest_client_statement(input, input.len()),
            expected,
            "{input}"
        );
    }
}

#[test]
fn completion_at_a_non_operand_position_keeps_expression_syntax_internal() {
    for input in [
        "CREATE SUBSCRIPTION s TO r WHERE input.a IS ",
        "CREATE JUNCTION j FROM r FILTER WHERE input.a NOT ",
    ] {
        assert_eq!(
            crate::client_statement::suggest_client_statement(input, input.len()),
            Vec::<String>::new(),
            "{input}"
        );
    }
}

#[test]
fn embedded_operands_keep_the_expression_grammars_function_expectation() {
    for input in [
        "CREATE SUBSCRIPTION s TO r WHERE CASE WHEN input.a THEN ",
        "CREATE JUNCTION j FROM r UNPARAMETRIZED TO o SET x = ",
        "CREATE JUNCTION j FROM r FILTER WHERE coalesce(",
    ] {
        let suggestions = crate::client_statement::suggest_client_statement(input, input.len());
        assert!(
            suggestions.contains(&"ref:expression_function".to_string()),
            "{input}: {suggestions:?}"
        );
    }
}

#[test]
fn completion_offers_a_keyword_only_expressions_read_at_no_statement_position() {
    let expression_keywords = [
        "CASE",
        "WHEN",
        "THEN",
        "ELSE",
        "END",
        "BETWEEN",
        "IS",
        "DISTINCT",
        "TRY_CAST",
        "JSON_VALUE",
        "TRY_JSON_VALUE",
        "JSON_EXISTS",
    ];
    for input in [
        "",
        "CREATE ",
        "CREATE JUNCTION j FROM r ",
        "CREATE SUBSCRIPTION s TO r ",
        "CREATE SQS QUEUE EMITTER e FROM r TO sqs_main QUEUE 'q.fifo' FIFO GROUP ",
    ] {
        let suggestions = crate::client_statement::suggest_client_statement(input, input.len());
        for keyword in expression_keywords {
            assert!(
                !suggestions.iter().any(|suggestion| suggestion == keyword),
                "{keyword} leaked into {input:?}: {suggestions:?}"
            );
        }
    }
}
