//! Signaling protocol declaration grammar.
//!
//! Layer: language.
//! - **Owns.** Signaling formats, handshake steps and grammar-derived completion.
//! - **Depends on.** Shared Plexus tokens, parser primitives and vocabulary Models.
//! - **Must not know.** Network connections, handshake execution or registry state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    CreateSignalingProtocol, CreateStatement, RequestedResourceVersion, SignalingProtobufConfig,
    SignalingProtocolOnConnect, SignalingStep, SignalingWaitStep, SignalingWireFormat,
    parse_duration_text,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, config_entries_block, duration_lit,
        if_not_exists_clause, into_parse_error, kw, kw_phrase2, lex_input, resource_ref,
        resource_version_clause, signaling_protocol_name, string_lit, suggest_from, tok,
    },
};

fn jaq_program_list<'src>(
    label: &'static str,
) -> impl Parser<'src, &'src [Token], Vec<String>, extra::Err<ParseError<'src>>> + Clone {
    string_lit()
        .labelled(label)
        .separated_by(tok(Token::Comma))
        .at_least(1)
        .collect::<Vec<_>>()
}

/// What follows the first matcher of a `WAIT JAQ` step.
struct WaitTail {
    further_matchers: Vec<String>,
    capture: Option<String>,
    fail_matchers: Vec<String>,
    accept_data: bool,
}

impl WaitTail {
    fn into_step(self, first: String) -> SignalingWaitStep {
        SignalingWaitStep {
            matchers: std::iter::once(first)
                .chain(self.further_matchers)
                .collect(),
            capture: self.capture,
            fail_matchers: self.fail_matchers,
            accept_data: self.accept_data,
        }
    }
}

fn signaling_step<'src>()
-> impl Parser<'src, &'src [Token], SignalingStep, extra::Err<ParseError<'src>>> + Clone {
    let send = kw(Identifier::Send)
        .ignore_then(kw(Identifier::Jaq))
        .ignore_then(jaq_program_list("jaq_program"))
        .map(SignalingStep::Send);

    let step_fail = kw(Identifier::Fail)
        .ignore_then(kw(Identifier::Jaq))
        .ignore_then(jaq_program_list("jaq_matcher"))
        .or_not()
        .map(Option::unwrap_or_default);
    let accept_data = kw(Identifier::Accept)
        .ignore_then(kw(Identifier::Data))
        .or_not()
        .map(|accept| accept.is_some());
    // A capture describes the one frame that matched, so the grammar offers it only where a step
    // waits for a single matcher.
    let further_matchers = tok(Token::Comma)
        .ignore_then(string_lit().labelled("jaq_matcher"))
        .repeated()
        .at_least(1)
        .collect::<Vec<_>>()
        .then(step_fail.clone())
        .then(accept_data.clone())
        .map(|((matchers, fail_matchers), accept_data)| WaitTail {
            further_matchers: matchers,
            capture: None,
            fail_matchers,
            accept_data,
        });
    let single_matcher = step_fail
        .then(
            kw(Identifier::Capture)
                .ignore_then(string_lit().labelled("jaq_capture"))
                .or_not(),
        )
        .then(accept_data)
        .map(|((fail_matchers, capture), accept_data)| WaitTail {
            further_matchers: Vec::new(),
            capture,
            fail_matchers,
            accept_data,
        });
    let wait = kw(Identifier::Wait)
        .ignore_then(kw(Identifier::Jaq))
        .ignore_then(string_lit().labelled("jaq_matcher"))
        .then(choice((further_matchers, single_matcher)))
        .map(|(first, tail)| SignalingStep::Wait(tail.into_step(first)));

    choice((send, wait)).boxed()
}

fn signaling_wire_format<'src>() -> impl Parser<
    'src,
    &'src [Token],
    SignalingWireFormat<RequestedResourceVersion>,
    extra::Err<ParseError<'src>>,
> + Clone {
    let native = choice((
        kw(Identifier::Json).to(SignalingWireFormat::Json),
        kw(Identifier::Yaml).to(SignalingWireFormat::Yaml),
        kw(Identifier::Toml).to(SignalingWireFormat::Toml),
        kw(Identifier::Xml).to(SignalingWireFormat::Xml),
        kw(Identifier::Cbor).to(SignalingWireFormat::Cbor),
        kw(Identifier::Raw).to(SignalingWireFormat::Raw),
    ));
    let protobuf = kw(Identifier::Protobuf)
        .ignore_then(kw(Identifier::Using))
        .ignore_then(kw(Identifier::Resource))
        .ignore_then(resource_ref())
        .then(resource_version_clause())
        .then(config_entries_block())
        .boxed()
        .then_ignore(kw(Identifier::Send))
        .then_ignore(kw(Identifier::Message))
        .then(string_lit().labelled("protobuf_message"))
        .then_ignore(kw(Identifier::Wait))
        .then_ignore(kw(Identifier::Message))
        .then(string_lit().labelled("protobuf_message"))
        .map(
            |((((resource, resource_version), config), send_message), wait_message)| {
                SignalingWireFormat::Protobuf(SignalingProtobufConfig {
                    resource,
                    resource_version,
                    config,
                    send_message,
                    wait_message,
                })
            },
        )
        .boxed();
    choice((native, protobuf)).boxed()
}

pub fn create_signaling_protocol_parser<'src>() -> impl Parser<
    'src,
    &'src [Token],
    CreateStatement<CreateSignalingProtocol<RequestedResourceVersion>>,
    extra::Err<ParseError<'src>>,
> + Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw_phrase2(Identifier::Signaling, Identifier::Protocol))
            .then(signaling_protocol_name())
            .then_ignore(kw(Identifier::Format))
            .then(signaling_wire_format())
            .boxed()
            .then(
                kw(Identifier::Fail)
                    .ignore_then(kw(Identifier::Jaq))
                    .ignore_then(jaq_program_list("jaq_matcher"))
                    .or_not()
                    .map(Option::unwrap_or_default),
            )
            .then_ignore(kw(Identifier::On))
            .then_ignore(kw(Identifier::Connect))
            .then(
                kw(Identifier::Accept)
                    .ignore_then(kw(Identifier::Data))
                    .or_not()
                    .map(|accept| accept.is_some()),
            )
            .then(signaling_step().repeated().at_least(1).collect::<Vec<_>>())
            .boxed()
            .then_ignore(kw(Identifier::Timeout))
            .then(duration_lit().try_map(|timeout, span| {
                let mapping_input = parse_duration_text(&timeout).map(|_| timeout.clone());
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(error) => Err(Rich::custom(
                        span,
                        format!("invalid duration '{timeout}': {error}"),
                    )),
                }
            }))
            .map(
                |(
                    (((((if_not_exists, name), format), fail_matchers), accept_data), steps),
                    timeout,
                )| {
                    CreateStatement::new(
                        CreateSignalingProtocol {
                            labels: Default::default(),
                            name,
                            format,
                            on_connect: SignalingProtocolOnConnect {
                                accept_data,
                                steps,
                                fail_matchers,
                                timeout,
                            },
                        },
                        if_not_exists,
                    )
                },
            )
            .boxed()
    })
}

pub fn parse_create_signaling_protocol_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateSignalingProtocol<RequestedResourceVersion>>, Vec<ParseError<'_>>>
{
    let out = create_signaling_protocol_parser()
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

pub fn parse_create_signaling_protocol(
    input: &str,
) -> error_stack::Result<
    CreateStatement<CreateSignalingProtocol<RequestedResourceVersion>>,
    ParseFromSourceError,
> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_signaling_protocol_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_signaling_protocol(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_signaling_protocol_parser())
}

#[cfg(test)]
mod tests {
    use nervix_models::ClientConfigEntry;

    use super::*;
    use crate::lexer::lex;

    fn to_tokens(input: &str) -> Vec<Token> {
        lex(input)
            .expect("lexer should succeed")
            .into_iter()
            .map(|t| t.token)
            .collect()
    }

    #[test]
    fn parses_create_signaling_protocol_from_json() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL binance_style
              FORMAT JSON
              ON CONNECT
              SEND JAQ '{method: "SUBSCRIBE", id: 1}', '{method: "SUBSCRIBE", id: 2}'
              WAIT JAQ '.id == 1 and .result == null', '.id == 2 and .result == null'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "binance_style");
        assert_eq!(parsed.format, SignalingWireFormat::Json);
        assert_eq!(
            parsed.on_connect.steps,
            vec![
                SignalingStep::Send(vec![
                    r#"{method: "SUBSCRIBE", id: 1}"#.to_string(),
                    r#"{method: "SUBSCRIBE", id: 2}"#.to_string(),
                ]),
                SignalingStep::Wait(SignalingWaitStep::new(vec![
                    ".id == 1 and .result == null".to_string(),
                    ".id == 2 and .result == null".to_string(),
                ])),
            ]
        );
        assert!(parsed.on_connect.fail_matchers.is_empty());
        assert_eq!(parsed.on_connect.timeout, "5s");
    }

    #[test]
    fn signaling_timeout_says_why_its_text_names_no_duration() {
        let error = crate::statement::parse_statement(
            "CREATE SIGNALING PROTOCOL guarded FORMAT JSON ON CONNECT SEND JAQ '{id: 1}' WAIT JAQ \
             '.id == 1' TIMEOUT oops;",
        )
        .expect_err("the timeout names no duration");
        assert!(
            error
                .to_string()
                .contains("invalid duration 'oops': expected number at 0"),
            "{error}"
        );

        // The duration literal itself refuses the text before the protocol reads it.
        let too_long = crate::statement::parse_statement(
            "CREATE SIGNALING PROTOCOL guarded FORMAT JSON ON CONNECT SEND JAQ '{id: 1}' WAIT JAQ \
             '.id == 1' TIMEOUT 18446744073709551615s;",
        );
        assert!(
            too_long.is_err(),
            "the timeout is longer than a duration can be"
        );
    }

    #[test]
    fn parses_create_signaling_protocol_with_fail_matchers() {
        let tokens = to_tokens(
            r#"
            CREATE IF NOT EXISTS SIGNALING PROTOCOL guarded
              FORMAT YAML
              FAIL JAQ '.success == false', '.error'
              ON CONNECT
              SEND JAQ '{op: "subscribe"}'
              WAIT JAQ '.success == true'
              TIMEOUT 10s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        assert!(parsed.if_not_exists);
        assert_eq!(parsed.format, SignalingWireFormat::Yaml);
        assert_eq!(
            parsed.on_connect.fail_matchers,
            vec![".success == false".to_string(), ".error".to_string()]
        );
        assert_eq!(parsed.on_connect.steps.len(), 2);
    }

    #[test]
    fn parses_interleaved_clauses_as_ordered_phases() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL authenticated
              FORMAT JSON
              ON CONNECT
              SEND JAQ '{op: "auth"}'
              WAIT JAQ '.authed' CAPTURE '{token: .token}'
              SEND JAQ '{op: "subscribe", token: $state.token, id: 1}'
              WAIT JAQ '.id == 1'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        assert_eq!(
            parsed.on_connect.steps,
            vec![
                SignalingStep::Send(vec![r#"{op: "auth"}"#.to_string()]),
                SignalingStep::Wait(SignalingWaitStep {
                    matchers: vec![".authed".to_string()],
                    capture: Some("{token: .token}".to_string()),
                    fail_matchers: Vec::new(),
                    accept_data: false,
                }),
                SignalingStep::Send(vec![
                    r#"{op: "subscribe", token: $state.token, id: 1}"#.to_string(),
                ]),
                SignalingStep::Wait(SignalingWaitStep::new(vec![".id == 1".to_string()])),
            ]
        );
    }

    #[test]
    fn keeps_every_written_clause_as_its_own_step() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL batched
              FORMAT JSON
              ON CONNECT
              SEND JAQ '{id: 1}'
              SEND JAQ '{id: 2}'
              WAIT JAQ '.id == 1'
              WAIT JAQ '.id == 2'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        // Four written clauses stay four steps, run one after another.
        assert_eq!(parsed.on_connect.steps.len(), 4);
    }

    #[test]
    fn parses_a_leading_wait_before_any_send() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL challenge
              FORMAT JSON
              ON CONNECT
              WAIT JAQ '.challenge' CAPTURE '{nonce: .challenge}'
              SEND JAQ '{answer: $state.nonce}'
              WAIT JAQ '.accepted'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        let SignalingStep::Wait(first) = &parsed.on_connect.steps[0] else {
            panic!("a challenge protocol waits before it sends");
        };
        assert_eq!(first.capture.as_deref(), Some("{nonce: .challenge}"));
    }

    #[test]
    fn rejects_capture_on_a_multi_matcher_wait() {
        let input = "CREATE SIGNALING PROTOCOL bad_capture FORMAT JSON ON CONNECT SEND JAQ '{id: \
                     1}' WAIT JAQ '.id == 1', '.id == 2' CAPTURE '{token: .token}' TIMEOUT 5s ;";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn parses_create_signaling_protocol_from_raw() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL plain
              FORMAT RAW
              ON CONNECT
              SEND JAQ '"HELLO"'
              WAIT JAQ '. == "WELCOME"'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.format, SignalingWireFormat::Raw);
    }

    #[test]
    fn parses_create_signaling_protocol_from_cbor() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL binary
              FORMAT CBOR
              ON CONNECT
              SEND JAQ '{op: "subscribe"}'
              WAIT JAQ '.ok'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.format, SignalingWireFormat::Cbor);
    }

    #[test]
    fn parses_create_signaling_protocol_from_protobuf() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL proto_handshake
              FORMAT PROTOBUF USING RESOURCE proto_bundle VERSION 2
                CONFIG {file = 'signaling.proto', include = '.'}
                SEND MESSAGE 'nervix.test.Subscribe'
                WAIT MESSAGE 'nervix.test.Ack'
              ON CONNECT
              SEND JAQ '{id: 1}'
              WAIT JAQ '.id == 1'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        assert_eq!(
            parsed.format,
            SignalingWireFormat::Protobuf(SignalingProtobufConfig {
                resource: nervix_models::ResourceName::parse("proto_bundle")
                    .expect("valid identifier"),
                resource_version: RequestedResourceVersion::Number(2),
                config: vec![
                    ClientConfigEntry {
                        key: "file".to_string(),
                        value: "signaling.proto".to_string(),
                    },
                    ClientConfigEntry {
                        key: "include".to_string(),
                        value: ".".to_string(),
                    },
                ],
                send_message: "nervix.test.Subscribe".to_string(),
                wait_message: "nervix.test.Ack".to_string(),
            })
        );
    }

    #[test]
    fn parses_create_signaling_protocol_bound_to_the_latest_resource_version() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL proto_handshake
              FORMAT PROTOBUF USING RESOURCE proto_bundle VERSION LATEST
                CONFIG {file = 'signaling.proto'}
                SEND MESSAGE 'nervix.test.Subscribe'
                WAIT MESSAGE 'nervix.test.Ack'
              ON CONNECT
              SEND JAQ '{id: 1}'
              WAIT JAQ '.id == 1'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        let SignalingWireFormat::Protobuf(config) = &parsed.format else {
            panic!("expected protobuf signaling format");
        };
        assert_eq!(config.resource_version, RequestedResourceVersion::Latest);
    }

    #[test]
    fn requires_a_version_for_the_protobuf_resource() {
        let input = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                     proto_bundle CONFIG {file = 'signaling.proto'} SEND MESSAGE \
                     'nervix.test.Subscribe' WAIT MESSAGE 'nervix.test.Ack' ON CONNECT SEND JAQ \
                     '{id: 1}' WAIT JAQ '.id == 1' TIMEOUT 5s;";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn marks_the_matcher_that_opens_payload_ingestion() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL staged
              FORMAT JSON
              ON CONNECT
              SEND JAQ '{id: 1}', '{id: 2}'
              WAIT JAQ '.id == 1' ACCEPT DATA
              WAIT JAQ '.id == 2'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        // Both subscriptions are written together, then acknowledged one step at a time.
        let SignalingStep::Wait(first) = &parsed.on_connect.steps[1] else {
            panic!("the second step waits");
        };
        let SignalingStep::Wait(second) = &parsed.on_connect.steps[2] else {
            panic!("the third step waits");
        };
        assert!(first.accept_data);
        assert!(!second.accept_data);
        assert!(parsed.on_connect.accepts_data_during_handshake());
    }

    #[test]
    fn accepts_capture_and_accept_data_on_one_matcher() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL both
              FORMAT JSON
              ON CONNECT
              SEND JAQ '{op: "auth"}'
              WAIT JAQ '.authed' CAPTURE '{token: .token}' ACCEPT DATA
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        let SignalingStep::Wait(wait) = &parsed.on_connect.steps[1] else {
            panic!("the second step waits");
        };
        assert_eq!(wait.capture.as_deref(), Some("{token: .token}"));
        assert!(wait.accept_data);
    }

    #[test]
    fn omitting_accept_data_holds_payload_for_the_whole_handshake() {
        let tokens = to_tokens(
            r#"
            CREATE SIGNALING PROTOCOL held
              FORMAT JSON
              ON CONNECT
              SEND JAQ '{id: 1}'
              WAIT JAQ '.id == 1'
              TIMEOUT 5s;
            "#,
        );
        let parsed = parse_create_signaling_protocol_tokens(&tokens).expect("parse should succeed");

        assert!(!parsed.on_connect.accepts_data_during_handshake());
    }

    #[test]
    fn accepts_accept_data_on_a_matcher_list() {
        let parsed = parse_create_signaling_protocol(
            "CREATE SIGNALING PROTOCOL both FORMAT JSON ON CONNECT SEND JAQ '{id: 1}' WAIT JAQ \
             '.id == 1', '.id == 2' ACCEPT DATA TIMEOUT 5s;",
        )
        .expect("parse should succeed");

        let SignalingStep::Wait(wait) = &parsed.on_connect.steps[1] else {
            panic!("the second step waits");
        };
        assert_eq!(wait.matchers.len(), 2);
        assert!(wait.accept_data);
    }

    #[test]
    fn rejects_capture_on_a_matcher_list() {
        let input = "CREATE SIGNALING PROTOCOL bad FORMAT JSON ON CONNECT SEND JAQ '{id: 1}' WAIT \
                     JAQ '.id == 1', '.id == 2' CAPTURE '{seen: .}' TIMEOUT 5s;";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn parses_a_step_scoped_fail_guard() {
        let parsed = parse_create_signaling_protocol(
            "CREATE SIGNALING PROTOCOL guarded FORMAT JSON ON CONNECT SEND JAQ '{id: 1}' WAIT JAQ \
             '.ok' FAIL JAQ '.denied' ACCEPT DATA TIMEOUT 5s;",
        )
        .expect("parse should succeed");

        let SignalingStep::Wait(wait) = &parsed.on_connect.steps[1] else {
            panic!("the second step waits");
        };
        assert_eq!(wait.fail_matchers, vec![".denied".to_string()]);
        assert!(parsed.on_connect.fail_matchers.is_empty());
    }

    #[test]
    fn parses_a_protocol_wide_fail_before_on_connect() {
        let parsed = parse_create_signaling_protocol(
            "CREATE SIGNALING PROTOCOL guarded FORMAT JSON FAIL JAQ '.error' ON CONNECT SEND JAQ \
             '{id: 1}' WAIT JAQ '.ok' TIMEOUT 5s;",
        )
        .expect("parse should succeed");

        assert_eq!(parsed.on_connect.fail_matchers, vec![".error".to_string()]);
    }

    #[test]
    fn parses_accept_data_on_connect() {
        let parsed = parse_create_signaling_protocol(
            "CREATE SIGNALING PROTOCOL live FORMAT JSON ON CONNECT ACCEPT DATA SEND JAQ '{id: 1}' \
             WAIT JAQ '.ok' TIMEOUT 5s;",
        )
        .expect("parse should succeed");

        assert!(parsed.on_connect.accept_data);
        assert!(parsed.on_connect.accepts_data_during_handshake());
    }

    #[test]
    fn suggests_accept_after_a_single_matcher() {
        let input = "CREATE SIGNALING PROTOCOL live FORMAT JSON ON CONNECT SEND JAQ '{id: 1}' \
                     WAIT JAQ '.id == 1' ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"ACCEPT".to_string()));
        assert!(suggestions.contains(&"CAPTURE".to_string()));
    }

    #[test]
    fn suggests_data_after_accept() {
        let input = "CREATE SIGNALING PROTOCOL live FORMAT JSON ON CONNECT SEND JAQ '{id: 1}' \
                     WAIT JAQ '.id == 1' ACCEPT ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"DATA".to_string()));
    }

    #[test]
    fn rejects_legacy_send_body_syntax() {
        let input = r#"CREATE SIGNALING PROTOCOL legacy ON CONNECT SEND BODY '{"id":1}' WAIT BODY '{"id":1}' TIMEOUT 5s;"#;

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn rejects_missing_wire_format() {
        let input = "CREATE SIGNALING PROTOCOL missing_format ON CONNECT SEND JAQ '{id: 1}' WAIT \
                     JAQ '.id == 1' TIMEOUT 5s;";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn rejects_missing_wait_matcher() {
        let input = "CREATE SIGNALING PROTOCOL missing_wait FORMAT JSON ON CONNECT SEND JAQ '{id: \
                     1}' WAIT JAQ TIMEOUT 5s;";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn rejects_missing_timeout() {
        let input = "CREATE SIGNALING PROTOCOL missing_timeout FORMAT JSON ON CONNECT SEND JAQ \
                     '{id: 1}' WAIT JAQ '.id == 1';";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn rejects_invalid_timeout_duration() {
        let input = "CREATE SIGNALING PROTOCOL bad_timeout FORMAT JSON ON CONNECT SEND JAQ '{id: \
                     1}' WAIT JAQ '.id == 1' TIMEOUT 5potatoes;";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn rejects_protobuf_without_config() {
        let input = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                     proto_bundle VERSION 1 SEND MESSAGE 'nervix.test.Subscribe' WAIT MESSAGE \
                     'nervix.test.Ack' ON CONNECT SEND JAQ '{id: 1}' WAIT JAQ '.id == 1' TIMEOUT \
                     5s;";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn rejects_protobuf_without_wait_message() {
        let input = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                     proto_bundle VERSION 1 CONFIG {file = 'signaling.proto'} SEND MESSAGE \
                     'nervix.test.Subscribe' ON CONNECT SEND JAQ '{id: 1}' WAIT JAQ '.id == 1' \
                     TIMEOUT 5s;";

        assert!(parse_create_signaling_protocol(input).is_err());
    }

    #[test]
    fn suggests_signaling_protocol_name_after_keyword() {
        let suggestions = suggest_create_signaling_protocol(
            "CREATE SIGNALING PROTOCOL ",
            "CREATE SIGNALING PROTOCOL ".len(),
        );
        assert!(suggestions.contains(&"signaling_protocol_name".to_string()));
    }

    #[test]
    fn suggests_format_after_signaling_protocol_name() {
        let input = "CREATE SIGNALING PROTOCOL binance_style ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"FORMAT".to_string()));
        assert!(!suggestions.contains(&"FROM".to_string()));
    }

    #[test]
    fn suggests_wire_formats_after_format() {
        let input = "CREATE SIGNALING PROTOCOL binance_style FORMAT ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"JSON".to_string()));
        assert!(suggestions.contains(&"YAML".to_string()));
        assert!(suggestions.contains(&"TOML".to_string()));
        assert!(suggestions.contains(&"XML".to_string()));
        assert!(suggestions.contains(&"CBOR".to_string()));
        assert!(suggestions.contains(&"RAW".to_string()));
        assert!(suggestions.contains(&"PROTOBUF".to_string()));
        assert!(!suggestions.contains(&"WIRE".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_using_after_protobuf() {
        let input = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"USING".to_string()));
        assert!(!suggestions.contains(&"ON".to_string()));
    }

    #[test]
    fn suggests_only_version_after_the_protobuf_resource() {
        let input = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                     proto_bundle ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"VERSION".to_string()));
        assert!(!suggestions.contains(&"CONFIG".to_string()));
        assert!(!suggestions.contains(&"SEND".to_string()));
    }

    #[test]
    fn suggests_latest_and_a_completed_version_after_version() {
        let input = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                     proto_bundle VERSION ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"LATEST".to_string()));
        assert!(suggestions.contains(&"completed_resource_version".to_string()));
        assert!(!suggestions.contains(&"CONFIG".to_string()));
    }

    #[test]
    fn suggests_send_message_after_protobuf_config() {
        let input = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                     proto_bundle VERSION 1 CONFIG {file = 'signaling.proto'} ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"SEND".to_string()));
        assert!(!suggestions.contains(&"WAIT".to_string()));
    }

    #[test]
    fn suggests_declared_protobuf_config_keys_inside_block() {
        let input = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                     proto_bundle VERSION 1 CONFIG { ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        for expected in ["file", "files", "include", "includes", "}"] {
            assert!(
                suggestions.contains(&expected.to_string()),
                "missing '{expected}' in {suggestions:?}"
            );
        }
        assert!(!suggestions.contains(&"config_key".to_string()));
        assert!(!suggestions.contains(&"SEND".to_string()));

        let partial = "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                       proto_bundle VERSION 1 CONFIG { inc";
        let filtered = suggest_create_signaling_protocol(partial, partial.len());
        assert_eq!(
            filtered,
            vec!["include".to_string(), "includes".to_string()]
        );
    }

    #[test]
    fn rejects_invalid_protobuf_signaling_config_keys_at_the_key_span() {
        for (written_key, expected_found) in [
            ("inlcude", "inlcude"),
            ("FILE", "FILE"),
            ("Includes", "Includes"),
            ("'file'", "\"file\""),
        ] {
            let input = format!(
                "CREATE SIGNALING PROTOCOL proto_handshake FORMAT PROTOBUF USING RESOURCE \
                 proto_bundle VERSION 1 CONFIG {{ {written_key} = 'signaling.proto' }} SEND \
                 MESSAGE 'nervix.test.Subscribe' WAIT MESSAGE 'nervix.test.Ack' ON CONNECT SEND \
                 JAQ '{{id: 1}}' WAIT JAQ '.id == 1' TIMEOUT 5s;"
            );
            let err = parse_create_signaling_protocol(&input)
                .expect_err("invalid protobuf signaling CONFIG key must fail");
            let diagnostics = err.current_context().diagnostics();
            assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
            let diag = &diagnostics[0];
            let key_start = input
                .find(written_key)
                .expect("written key appears in input");
            assert_eq!(diag.span, key_start..key_start + written_key.len());
            for expected in ["file", "files", "include", "includes"] {
                assert!(
                    diag.message.contains(expected),
                    "expected '{expected}' in diagnostic: {}",
                    diag.message
                );
            }
            assert!(
                diag.message.contains(&format!("found {expected_found}")),
                "expected 'found {expected_found}' in diagnostic: {}",
                diag.message
            );
        }
    }

    #[test]
    fn suggests_jaq_program_after_send_jaq() {
        let input = "CREATE SIGNALING PROTOCOL binance_style FORMAT JSON ON CONNECT SEND JAQ ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"jaq_program".to_string()));
    }

    #[test]
    fn suggests_jaq_matcher_after_wait_jaq() {
        let input = "CREATE SIGNALING PROTOCOL binance_style FORMAT JSON ON CONNECT SEND JAQ \
                     '{id: 1}' WAIT JAQ ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"jaq_matcher".to_string()));
    }

    #[test]
    fn suggests_fail_capture_and_timeout_after_a_matcher() {
        let input = "CREATE SIGNALING PROTOCOL binance_style FORMAT JSON ON CONNECT SEND JAQ \
                     '{id: 1}' WAIT JAQ '.id == 1' ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"FAIL".to_string()));
        assert!(suggestions.contains(&"TIMEOUT".to_string()));
    }

    #[test]
    fn suggests_capture_and_a_following_phase_after_a_single_matcher() {
        let input = "CREATE SIGNALING PROTOCOL binance_style FORMAT JSON ON CONNECT SEND JAQ \
                     '{id: 1}' WAIT JAQ '.id == 1' ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"CAPTURE".to_string()));
        assert!(suggestions.contains(&"SEND".to_string()));
        assert!(suggestions.contains(&"WAIT".to_string()));
    }

    #[test]
    fn does_not_suggest_capture_after_a_matcher_list() {
        let input = "CREATE SIGNALING PROTOCOL binance_style FORMAT JSON ON CONNECT SEND JAQ \
                     '{id: 1}' WAIT JAQ '.id == 1', '.id == 2' ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(!suggestions.contains(&"CAPTURE".to_string()));
        assert!(suggestions.contains(&"TIMEOUT".to_string()));
    }

    #[test]
    fn suggests_a_capture_program_after_capture() {
        let input = "CREATE SIGNALING PROTOCOL binance_style FORMAT JSON ON CONNECT SEND JAQ \
                     '{id: 1}' WAIT JAQ '.id == 1' CAPTURE ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"jaq_capture".to_string()));
    }

    #[test]
    fn suggests_only_timeout_after_fail_matchers() {
        let input = "CREATE SIGNALING PROTOCOL binance_style FORMAT JSON ON CONNECT SEND JAQ \
                     '{id: 1}' WAIT JAQ '.id == 1' FAIL JAQ '.error' ";
        let suggestions = suggest_create_signaling_protocol(input, input.len());

        assert!(suggestions.contains(&"TIMEOUT".to_string()));
        assert!(!suggestions.contains(&"FAIL".to_string()));
    }
}
