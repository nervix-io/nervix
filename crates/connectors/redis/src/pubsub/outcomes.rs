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
use nervix_models::{ConnectorOutcome, ExternalResponseCode, REDIS_PUBSUB_EXTERNAL_CODES};
use redis::{ErrorKind, RedisError, ServerErrorKind};

pub(super) fn classify(error: &RedisError) -> ConnectorOutcome {
    // The driver reduces a refused RESP2 AUTH to AuthenticationFailed and no longer has the
    // server's code. Give it the declared login outcome without fabricating an external code.
    let code = match error.kind() {
        ErrorKind::AuthenticationFailed => Some("WRONGPASS"),
        _ => error.code(),
    };
    if let Some(code) = code
        && let Some(outcome) =
            REDIS_PUBSUB_EXTERNAL_CODES.outcome_of(ExternalResponseCode::Code(code))
    {
        return outcome;
    }

    // Redis wraps the two size refusals in a generic ERR. A specific code's detail cannot
    // turn an unrelated failure into a record rejection.
    if let ErrorKind::Server(ServerErrorKind::ResponseError) = error.kind()
        && let Some(detail) = error.detail()
    {
        let detail = detail.to_ascii_lowercase();
        if let Some(outcome) =
            REDIS_PUBSUB_EXTERNAL_CODES.outcome_of(ExternalResponseCode::Text(&detail))
        {
            return outcome;
        }
    }
    ConnectorOutcome::Transient
}

pub(super) fn misconfiguration<C: error_stack::Context>(
    failure: &Report<C>,
) -> Option<&RedisError> {
    let cause = failure.downcast_ref::<RedisError>()?;
    if classify(cause) == ConnectorOutcome::Misconfiguration {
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
    use redis::Value;

    use super::*;

    fn server_reply(code: &str, detail: &str) -> RedisError {
        let encoded = format!("-{code} {detail}\r\n");
        let reply = redis::parse_redis_value(encoded.as_bytes()).expect("a complete Redis reply");
        let Value::ServerError(error) = reply else {
            panic!("the Redis driver must decode the error reply");
        };
        error.into()
    }

    #[test]
    fn bolero_redis_replies_follow_their_declared_outcomes() {
        bolero::check!().for_each(|bytes: &[u8]| {
            let context: String = bytes
                .iter()
                .take(128)
                .map(|byte| char::from(b'a' + byte % 26))
                .collect();
            for rule in REDIS_PUBSUB_EXTERNAL_CODES.outcomes {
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
                };
                assert_eq!(classify(&reply), rule.outcome, "{reply}");
            }
            let busy = server_reply(
                "BUSY",
                &format!("{context} string exceeds maximum allowed size"),
            );
            assert_eq!(classify(&busy), ConnectorOutcome::Transient, "{busy}");
        });
    }
}
