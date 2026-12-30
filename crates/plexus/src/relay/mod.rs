use std::num::NonZeroUsize;

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    AlterRelay, AlterRelayOperation, CreateRelay, CreateStatement, MaterializedRelayState,
    RelayParametrization, default_relay_buffer,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, alter_op_separator, if_not_exists_clause,
        into_parse_error, kw, lex_input, memory_request, memory_request_alteration,
        named_parametrizer_clause, relay_name, relay_ref, schema_ref, suggest_from, tok, word_raw,
    },
};

/// The count after `CAPACITY`, parsed straight into `NonZeroUsize` so a relay buffer that could
/// never hold a message is rejected here rather than by the registry or the runtime.
fn relay_capacity<'src>()
-> impl Parser<'src, &'src [Token], NonZeroUsize, extra::Err<ParseError<'src>>> + Clone {
    choice((select! { Token::NumberLiteral(v) => v }, word_raw()))
        .labelled("relay_capacity")
        .try_map(|raw: String, span| {
            crate::parser_support::integer_literal::<NonZeroUsize>(&raw).map_err(|_| {
                Rich::custom(
                    span,
                    format!("invalid relay capacity '{raw}'; expected a positive integer"),
                )
            })
        })
}

pub fn create_relay_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateRelay>, extra::Err<ParseError<'src>>> + Clone
{
    crate::labels::finish_creation({
        let materialized_state = kw(Identifier::With)
            .ignore_then(kw(Identifier::Materialized))
            .ignore_then(kw(Identifier::State))
            .ignore_then(kw(Identifier::Last))
            .ignore_then(kw(Identifier::By))
            .ignore_then(kw(Identifier::Timestamp))
            .to(MaterializedRelayState::LastByTimestamp);

        let capacity = kw(Identifier::Capacity).ignore_then(relay_capacity());

        let parametrized_tail = named_parametrizer_clause()
            .then(capacity.clone().or_not())
            .map(|(parametrizer, buffer)| {
                (RelayParametrization::parametrized_by(parametrizer), buffer)
            });

        let unparametrized_tail = kw(Identifier::Unparametrized)
            .ignore_then(capacity.clone().or_not())
            .map(|buffer| (RelayParametrization::unparametrized(), buffer));

        let tail = choice((parametrized_tail, unparametrized_tail));

        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Relay))
            .then(relay_name())
            .then_ignore(kw(Identifier::Schema))
            .then(schema_ref())
            .then(tail)
            .then(materialized_state.or_not())
            .then(memory_request())
            .map(
                |(
                    (
                        (((if_not_exists, name), schema), (parametrization, buffer)),
                        materialized_state,
                    ),
                    memory_request,
                )| {
                    CreateStatement::new(
                        CreateRelay {
                            labels: Default::default(),
                            memory_request,
                            name,
                            schema,
                            buffer: buffer.unwrap_or_else(default_relay_buffer),
                            parametrization,
                            materialized_state,
                        },
                        if_not_exists,
                    )
                },
            )
    })
}

pub fn alter_relay_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterRelay, extra::Err<ParseError<'src>>> + Clone {
    let operation = choice((
        kw(Identifier::Set)
            .ignore_then(kw(Identifier::Capacity))
            .ignore_then(relay_capacity())
            .map(|capacity| AlterRelayOperation::SetCapacity { capacity }),
        kw(Identifier::Set)
            .ignore_then(kw(Identifier::Schema))
            .ignore_then(schema_ref())
            .map(|schema| AlterRelayOperation::SetSchema { schema }),
        kw(Identifier::Set)
            .ignore_then(named_parametrizer_clause())
            .map(|parametrizer| AlterRelayOperation::SetParametrization {
                parametrization: RelayParametrization::parametrized_by(parametrizer),
            }),
        kw(Identifier::Set)
            .ignore_then(kw(Identifier::Unparametrized))
            .to(AlterRelayOperation::SetParametrization {
                parametrization: RelayParametrization::unparametrized(),
            }),
        kw(Identifier::Set)
            .ignore_then(kw(Identifier::Materialized))
            .ignore_then(kw(Identifier::State))
            .ignore_then(kw(Identifier::Last))
            .ignore_then(kw(Identifier::By))
            .ignore_then(kw(Identifier::Timestamp))
            .to(AlterRelayOperation::SetMaterializedState),
        kw(Identifier::Drop)
            .ignore_then(kw(Identifier::Materialized))
            .ignore_then(kw(Identifier::State))
            .to(AlterRelayOperation::DropMaterializedState),
        memory_request_alteration()
            .map(|alteration| AlterRelayOperation::AlterMemoryRequest { alteration }),
    ))
    .boxed();

    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Relay))
        .ignore_then(relay_ref())
        .then(
            operation
                .separated_by(alter_op_separator())
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(relay, operations)| AlterRelay { relay, operations })
}

pub fn parse_create_stream_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateRelay>, Vec<ParseError<'_>>> {
    let out = create_relay_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_stream(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateRelay>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_stream_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn parse_alter_relay_tokens(tokens: &[Token]) -> Result<AlterRelay, Vec<ParseError<'_>>> {
    let out = alter_relay_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_alter_relay(input: &str) -> error_stack::Result<AlterRelay, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_relay_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_stream(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_relay_parser())
}

pub fn suggest_alter_relay(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_relay_parser())
}

#[cfg(test)]
mod tests {
    use nonzero_ext::nonzero;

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
    fn parses_create_stream() {
        let tokens = to_tokens("CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED;");
        let parsed = parse_create_stream_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "notifications");
        assert_eq!(parsed.schema.as_str(), "event_schema");
        assert_eq!(parsed.buffer, nonzero!(1usize));
        assert_eq!(
            parsed.parametrization,
            RelayParametrization::unparametrized()
        );
        assert_eq!(parsed.materialized_state, None);
    }

    #[test]
    fn parses_create_parametrized_stream() {
        let tokens =
            to_tokens("CREATE RELAY notifications SCHEMA event_schema PARAMETRIZED BY by_tenant;");
        let parsed = parse_create_stream_tokens(&tokens).expect("parse should succeed");

        assert_eq!(
            parsed.parametrization,
            RelayParametrization::parametrized_by(
                nervix_models::ParametrizerName::parse("by_tenant")
                    .expect("valid parametrizer name"),
            )
        );
    }

    #[test]
    fn rejects_bare_by_stream() {
        let error =
            parse_create_stream("CREATE RELAY notifications SCHEMA event_schema BY tenant_branch;")
                .expect_err("bare BY is not a relay parametrization clause");

        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse error");
        };
        assert!(!diagnostics.is_empty());
    }

    #[test]
    fn rejects_stream_without_branch_mode() {
        let error = parse_create_stream("CREATE RELAY notifications SCHEMA event_schema;")
            .expect_err("relay must declare UNPARAMETRIZED or PARAMETRIZED BY");

        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse error");
        };
        assert!(!diagnostics.is_empty());
    }

    #[test]
    fn parses_create_stream_with_explicit_capacity() {
        let tokens =
            to_tokens("CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED CAPACITY 32;");
        let parsed = parse_create_stream_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.buffer, nonzero!(32usize));
    }

    #[test]
    fn parses_alter_relay_set_capacity() {
        let tokens = to_tokens("ALTER RELAY notifications SET CAPACITY 32;");
        let parsed = parse_alter_relay_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.relay.as_str(), "notifications");
        assert_eq!(
            parsed.operations,
            vec![AlterRelayOperation::SetCapacity {
                capacity: nonzero!(32usize)
            }]
        );
    }

    #[test]
    fn parses_full_alter_relay_operation_list_in_written_order() {
        let parsed = parse_alter_relay(
            "ALTER RELAY notifications SET CAPACITY 8, SET SCHEMA event_v2, SET PARAMETRIZED BY \
             by_tenant, SET UNPARAMETRIZED, SET MATERIALIZED STATE LAST BY TIMESTAMP, DROP \
             MATERIALIZED STATE;",
        )
        .expect("full relay alter should parse");

        assert_eq!(
            parsed.operations,
            vec![
                AlterRelayOperation::SetCapacity {
                    capacity: nonzero!(8usize)
                },
                AlterRelayOperation::SetSchema {
                    schema: nervix_models::SchemaName::try_from("event_v2")
                        .expect("valid identifier"),
                },
                AlterRelayOperation::SetParametrization {
                    parametrization: RelayParametrization::parametrized_by(
                        nervix_models::ParametrizerName::try_from("by_tenant")
                            .expect("valid parametrizer name"),
                    ),
                },
                AlterRelayOperation::SetParametrization {
                    parametrization: RelayParametrization::unparametrized(),
                },
                AlterRelayOperation::SetMaterializedState,
                AlterRelayOperation::DropMaterializedState,
            ]
        );
    }

    #[test]
    fn rejects_alter_relay_zero_capacity() {
        let error = parse_alter_relay("ALTER RELAY notifications SET CAPACITY 0;")
            .expect_err("parse should fail");

        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse error");
        };
        assert!(!diagnostics.is_empty());
    }

    #[test]
    fn parses_create_stream_with_materialized_state() {
        let tokens = to_tokens(
            "CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED WITH MATERIALIZED \
             STATE LAST BY TIMESTAMP;",
        );
        let parsed = parse_create_stream_tokens(&tokens).expect("parse should succeed");

        assert_eq!(
            parsed.materialized_state,
            Some(MaterializedRelayState::LastByTimestamp)
        );
    }

    #[test]
    fn rejects_zero_capacity() {
        let error = parse_create_stream(
            "CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED CAPACITY 0;",
        )
        .expect_err("parse should fail");

        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse error");
        };
        assert!(!diagnostics.is_empty());
    }

    #[test]
    fn parses_unparametrized_without_ttl() {
        let tokens = to_tokens("CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED;");
        let parsed = parse_create_stream_tokens(&tokens).expect("parse should succeed");

        assert!(parsed.parametrization.is_unparametrized());
    }

    #[test]
    fn rejects_branch_as_relay_name() {
        let error = parse_create_stream("CREATE RELAY branch SCHEMA event_schema UNPARAMETRIZED;")
            .expect_err("reserved branch namespace must not be accepted as relay name");

        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse error");
        };
        assert!(!diagnostics.is_empty(), "expected diagnostics");
    }

    #[test]
    fn rejects_branch_as_relay_reference() {
        let error = crate::statement::parse_statement(
            "CREATE REINGESTOR fw FROM branch TO projected FLUSH IMMEDIATE PARAMETRIZED BY \
             tenant_branch VALUES { tenant = projected.tenant };",
        )
        .expect_err("reserved branch namespace must not be accepted as relay reference");

        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse error");
        };
        assert!(!diagnostics.is_empty(), "expected diagnostics");
    }

    #[test]
    fn rejects_unparametrized_with_ttl() {
        let error = parse_create_stream(
            "CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED TTL 5m;",
        )
        .expect_err("parse should fail");

        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse error");
        };
        assert!(!diagnostics.is_empty());
    }

    #[test]
    fn suggests_schema_keyword_after_relay_name() {
        let input = "CREATE RELAY notifications ";
        let suggestions = suggest_create_stream(input, input.len());
        assert!(suggestions.contains(&"SCHEMA".to_string()));
    }

    #[test]
    fn suggests_branch_mode_after_schema_reference_without_bare_by() {
        let input = "CREATE RELAY notifications SCHEMA event_schema ";
        let suggestions = suggest_create_stream(input, input.len());
        assert!(suggestions.contains(&"PARAMETRIZED BY".to_string()));
        assert!(suggestions.contains(&"UNPARAMETRIZED".to_string()));
        assert!(!suggestions.contains(&"BY".to_string()));
    }

    #[test]
    fn suggests_relay_capacity_after_capacity_keyword_without_keyword_leakage() {
        let input = "CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED CAPACITY ";
        let suggestions = suggest_create_stream(input, input.len());
        assert!(suggestions.contains(&"relay_capacity".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn suggests_alter_relay_capacity_after_capacity_keyword_without_keyword_leakage() {
        let input = "ALTER RELAY notifications SET CAPACITY ";
        let suggestions = suggest_alter_relay(input, input.len());
        assert!(suggestions.contains(&"relay_capacity".to_string()));
        assert!(!suggestions.contains(&"JSON".to_string()));
        assert!(!suggestions.contains(&"AVRO".to_string()));
    }

    #[test]
    fn does_not_suggest_ttl_after_capacity_value() {
        let input = "CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED CAPACITY 32 ";
        let suggestions = suggest_create_stream(input, input.len());
        assert!(!suggestions.contains(&"TTL".to_string()));
    }

    #[test]
    fn rejects_relay_ttl() {
        let input = "CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED TTL ";
        let error = parse_create_stream(input).expect_err("parse should fail");

        let ParseFromSourceError::Parse { diagnostics, .. } = error.current_context() else {
            panic!("expected parse error");
        };
        assert!(!diagnostics.is_empty());
    }

    #[test]
    fn suggests_materialized_after_with() {
        let input = "CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED WITH ";
        let suggestions = suggest_create_stream(input, input.len());
        assert!(suggestions.contains(&"MATERIALIZED".to_string()));
    }

    #[test]
    fn does_not_suggest_ttl_after_unparametrized() {
        let input = "CREATE RELAY notifications SCHEMA event_schema UNPARAMETRIZED ";
        let suggestions = suggest_create_stream(input, input.len());
        assert!(!suggestions.contains(&"TTL".to_string()));
    }
}
