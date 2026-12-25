//! Classifying failures from the Redis driver.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The projection of Redis driver errors into the declared Pub/Sub outcomes.
//! - **Depends on.** The Redis driver's typed error and the vocabulary's Redis reply declaration.
//! - **Must not know.** A graph's routing or retry policy, or how a connection is pooled.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "classifies the Redis driver's typed replies")
)]

use error_stack::Report;
use nervix_models::{
    ConnectorOutcome, ExternalErrorCode, ExternalOutcomeDeclaration, ExternalResponseCode,
};
use redis::{ErrorKind, RedisError, ServerErrorKind};

pub(super) fn classify(
    declared: &[ExternalOutcomeDeclaration],
    error: &RedisError,
) -> ConnectorOutcome {
    if let Some(code) = error.code()
        && let Some(outcome) =
            ExternalOutcomeDeclaration::outcome_of(declared, ExternalResponseCode::Code(code))
    {
        return outcome;
    }

    // Redis gives the replies declared by their text the generic prefix ERR. A specific prefix is
    // never read by its text.
    if let ErrorKind::Server(ServerErrorKind::ResponseError) = error.kind()
        && let Some(detail) = error.detail()
    {
        let detail = detail.to_ascii_lowercase();
        if let Some(outcome) =
            ExternalOutcomeDeclaration::outcome_of(declared, ExternalResponseCode::Text(&detail))
        {
            return outcome;
        }
    }
    ConnectorOutcome::Transient
}

/// The prefix of the error reply the server answered `error` with, as `error.external_code` holds
/// it, such as `ERR` or `NOPERM`, where the server answered with one.
pub(super) fn server_code(error: &RedisError) -> Option<ExternalErrorCode> {
    let code = error.code()?;
    ExternalErrorCode::new(code)
}

pub(super) fn misconfiguration<'a, C: error_stack::Context>(
    declared: &[ExternalOutcomeDeclaration],
    failure: &'a Report<C>,
) -> Option<&'a RedisError> {
    let cause = failure.downcast_ref::<RedisError>()?;
    if classify(declared, cause) == ConnectorOutcome::Misconfiguration {
        return Some(cause);
    }
    None
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the Redis reply projection")
)]
mod tests {
    use nervix_connector::IngestorConnector;
    use nervix_models::IngestorEntityCapabilities;
    use redis::Value;

    use super::{
        super::{EMITTER_OUTCOMES, ingestor::RedisPubSubIngestor},
        *,
    };

    fn server_reply(code: &str, detail: &str) -> RedisError {
        let encoded = format!("-{code} {detail}\r\n");
        let reply = redis::parse_redis_value(encoded.as_bytes()).expect("a complete Redis reply");
        let Value::ServerError(error) = reply else {
            panic!("the Redis driver must decode the error reply");
        };
        error.into()
    }

    #[test]
    fn a_login_to_a_server_without_a_password_is_a_misconfiguration() {
        let ingestor = IngestorEntityCapabilities::external_outcomes_of(RedisPubSubIngestor::KIND);
        // As Redis 7.4 and 8 answer, and as Redis 5 does.
        for detail in [
            "AUTH <password> called without any password configured for the default user. Are you \
             sure your configuration is correct?",
            "Client sent AUTH, but no password is set",
        ] {
            let reply = server_reply("ERR", detail);
            for declared in [ingestor, EMITTER_OUTCOMES] {
                assert_eq!(
                    classify(declared, &reply),
                    ConnectorOutcome::Misconfiguration,
                    "{reply}"
                );
            }
            assert_eq!(server_code(&reply), ExternalErrorCode::new("ERR"));
        }
    }

    #[test]
    fn bolero_redis_replies_follow_their_declared_outcomes() {
        let ingestor = IngestorEntityCapabilities::external_outcomes_of(RedisPubSubIngestor::KIND);
        bolero::check!().for_each(|bytes: &[u8]| {
            let context: String = bytes
                .iter()
                .take(128)
                .map(|byte| char::from(b'a' + byte % 26))
                .collect();
            let busy = server_reply(
                "BUSY",
                &format!(
                    "{context} client sent auth, but no password is set: string exceeds maximum \
                     allowed size"
                ),
            );
            for declared in [ingestor, EMITTER_OUTCOMES] {
                assert_eq!(classify(declared, &busy), ConnectorOutcome::Transient);
                for rule in declared {
                    let reply = match rule.answer {
                        ExternalResponseCode::Code(code) => server_reply(
                            code,
                            &format!("{context} string exceeds maximum allowed size"),
                        ),
                        ExternalResponseCode::Text(fragment) => {
                            let fragment = fragment.to_ascii_uppercase();
                            server_reply("ERR", &format!("{context}: {fragment}: {context}"))
                        }
                        ExternalResponseCode::Number(number) => {
                            panic!("Redis does not use numeric error codes: {number}");
                        }
                        ExternalResponseCode::Class(class) => {
                            panic!("Redis declares no class of error codes: {class}");
                        }
                        ExternalResponseCode::CodeWithText { code, text } => {
                            panic!("Redis declares no code together with text: {code} {text}");
                        }
                    };
                    assert_eq!(classify(declared, &reply), rule.outcome, "{reply}");
                    if rule.outcome == ConnectorOutcome::RecordRejection {
                        assert_eq!(
                            classify(ingestor, &reply),
                            ConnectorOutcome::Transient,
                            "{reply}"
                        );
                    }
                }
            }
        });
    }
}
