//! Owner checks for what a refused query says and what it means.
//!
//! Layer: test harness.
//!
//! - **Owns.** Bounded current refusals, and an outcome oracle that reads no declaration.
//! - **Depends on.** The answer reader, the classification of a failed poll and the connector
//!   contract's failures.
//! - **Must not know.** Live servers, samples, or the host's retry policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns refused query evidence")
)]

use std::time::Duration;

use nervix_connector::{BackoffHint, BackoffHintSource, IngestorError};
use nervix_models::{ConnectorOutcome, string_literal};

use super::*;
use crate::query::{
    PrometheusQueryIngestor, PrometheusQueryIngestorError, answer::PrometheusQueryResponse,
};

/// What an answer that refuses its query means, written from the alignment's table.
fn expected_outcome(status: StatusCode, word: Option<&str>) -> ConnectorOutcome {
    match (status.as_u16(), word) {
        (401 | 403, _) | (_, Some("bad_data")) => ConnectorOutcome::Misconfiguration,
        _ => ConnectorOutcome::Transient,
    }
}

/// The declared error type of a word the API defines for a query.
fn expected_error_type(word: &str) -> RejectionErrorType {
    let declared = match word {
        "bad_data" => PrometheusErrorType::BadData,
        "timeout" => PrometheusErrorType::Timeout,
        "canceled" => PrometheusErrorType::Canceled,
        "unavailable" => PrometheusErrorType::Unavailable,
        "internal" => PrometheusErrorType::Internal,
        "execution" => PrometheusErrorType::Execution,
        other => return RejectionErrorType::Other(other.to_string()),
    };
    RejectionErrorType::Declared(declared)
}

#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedStatus {
    Ok,
    BadRequest,
    Unauthorized,
    Forbidden,
    UnprocessableEntity,
    TooManyRequests,
    InternalServerError,
    ServiceUnavailable,
    Any(u16),
}

impl GeneratedStatus {
    fn code(&self) -> StatusCode {
        match self {
            Self::Ok => StatusCode::OK,
            Self::BadRequest => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Forbidden => StatusCode::FORBIDDEN,
            Self::UnprocessableEntity => StatusCode::UNPROCESSABLE_ENTITY,
            Self::TooManyRequests => StatusCode::TOO_MANY_REQUESTS,
            Self::InternalServerError => StatusCode::INTERNAL_SERVER_ERROR,
            Self::ServiceUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::Any(drawn) => StatusCode::from_u16(100 + drawn % 900)
                .expect("every number from 100 to 999 is a status code"),
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedWord {
    BadData,
    Timeout,
    Canceled,
    Unavailable,
    Internal,
    Execution,
    Other(String),
}

impl GeneratedWord {
    fn text(&self) -> &str {
        match self {
            Self::BadData => "bad_data",
            Self::Timeout => "timeout",
            Self::Canceled => "canceled",
            Self::Unavailable => "unavailable",
            Self::Internal => "internal",
            Self::Execution => "execution",
            Self::Other(text) => text,
        }
    }
}

/// The body of an answer that refuses its query.
#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedBody {
    /// The API's own words.
    Words {
        word: GeneratedWord,
        message: String,
    },
    /// The API's envelope with an `errorType` and no `error`.
    WithoutMessage(GeneratedWord),
    /// The API's envelope with an `error` and no `errorType`.
    WithoutWord(String),
    /// A page of a server in front of the API.
    Page(String),
}

impl GeneratedBody {
    fn bytes(&self) -> Vec<u8> {
        let text = match self {
            Self::Words { word, message } => serde_json::json!({
                "status": "error",
                "errorType": word.text(),
                "error": message,
            })
            .to_string(),
            Self::WithoutMessage(word) => serde_json::json!({
                "status": "error",
                "errorType": word.text(),
            })
            .to_string(),
            Self::WithoutWord(message) => serde_json::json!({
                "status": "error",
                "error": message,
            })
            .to_string(),
            Self::Page(text) => format!("<html>{text}</html>"),
        };
        text.into_bytes()
    }
}

/// One refused query: the query, and the answer that refuses it.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedRefusal {
    query: String,
    status: GeneratedStatus,
    body: GeneratedBody,
    asks_to_slow_down: bool,
}

impl GeneratedRefusal {
    /// The hint the contract reads from an answer of this status that names a wait.
    fn hint(&self, status: StatusCode) -> Option<BackoffHint> {
        if !self.asks_to_slow_down {
            return None;
        }
        match status {
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
                BackoffHint::new(Duration::from_secs(30), BackoffHintSource::RetryAfter)
            }
            _ => None,
        }
    }

    /// The failure this refusal is, with its outcome.
    fn expected(&self, status: StatusCode) -> (PrometheusQueryIngestorError, ConnectorOutcome) {
        let GeneratedBody::Words { word, message } = &self.body else {
            if status.is_success() {
                return (
                    PrometheusQueryIngestorError::DecodeResponse,
                    ConnectorOutcome::Transient,
                );
            }
            return (
                PrometheusQueryIngestorError::QueryStatus { status },
                expected_outcome(status, None),
            );
        };
        let outcome = expected_outcome(status, Some(word.text()));
        let rejection = PrometheusRejection {
            status,
            error_type: expected_error_type(word.text()),
            error: message.clone(),
        };
        let failure = match outcome {
            ConnectorOutcome::Misconfiguration => {
                PrometheusQueryIngestorError::QueryMisconfigured {
                    query: self.query.clone(),
                    rejection,
                }
            }
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                PrometheusQueryIngestorError::QueryRejected { rejection }
            }
        };
        (failure, outcome)
    }
}

/// Every refusal a server answers keeps exactly what it says and has the outcome the query entity
/// declares for it, through the reader of a poll's answer and the classification of its failure.
#[test]
fn bolero_refusals_keep_their_words_and_the_outcome_declared_for_them() {
    bolero::check!()
        .with_type::<GeneratedRefusal>()
        .for_each(|refusal| {
            let status = refusal.status.code();
            let hint = refusal.hint(status);
            let response = PrometheusQueryResponse {
                status,
                body: refusal.body.bytes(),
                backoff_hint: hint,
                _held_body: None,
            };
            let (expected, outcome) = refusal.expected(status);

            let failure = match response.samples(&refusal.query) {
                Ok(samples) => panic!("{refusal:?} must fail, but it read {samples:?}"),
                Err(failure) => failure,
            };
            assert_eq!(failure.current_context(), &expected);
            let kept = match outcome {
                ConnectorOutcome::Transient => hint,
                ConnectorOutcome::RecordRejection | ConnectorOutcome::Misconfiguration => None,
            };
            assert_eq!(failure.downcast_ref::<BackoffHint>().copied(), kept);

            let poll = PrometheusQueryIngestor::failed_poll(failure);
            assert_eq!(poll.current_context().outcome(), outcome);
            let context = match outcome {
                ConnectorOutcome::Misconfiguration => IngestorError::Misconfigured {
                    connector: "PROMETHEUS",
                },
                ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                    IngestorError::Read {
                        connector: "PROMETHEUS",
                    }
                }
            };
            assert_eq!(poll.current_context(), &context);
            assert_eq!(format!("{poll:#}"), format!("{context}: {expected}"));

            if let GeneratedBody::Words { word, message } = &refusal.body {
                let subject = match outcome {
                    ConnectorOutcome::Misconfiguration => {
                        format!("query {}", string_literal(&refusal.query))
                    }
                    ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                        "the query".to_string()
                    }
                };
                assert_eq!(
                    expected.to_string(),
                    format!(
                        "Prometheus rejected {subject} with HTTP status {status}: {}: {message}",
                        word.text()
                    )
                );
            }
        });
}
