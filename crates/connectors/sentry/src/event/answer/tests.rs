//! Owner checks for what an answer that did not take its envelope means.
//!
//! Layer: test harness.
//!
//! - **Owns.** Bounded current answers, and an outcome and back-off oracle that reads no
//!   declaration.
//! - **Depends on.** The answer owner, the connector contract's records and failures, and Bolero.
//! - **Must not know.** Live servers, envelopes, or the host's retry policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns refused envelope evidence")
)]

use std::{fmt::Write as _, time::Duration};

use error_stack::{AttachmentKind, FrameKind};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{BackoffHint, BackoffHintSource};
use nervix_models::{MessageErrorOperation, RejectedErrorClass};
use reqwest::header::{HeaderValue, RETRY_AFTER};

use super::*;

/// What a status that did not take an envelope means, written from the alignment's table.
fn expected_outcome(status: u16) -> ConnectorOutcome {
    match status {
        400 | 413 | 422 => ConnectorOutcome::RecordRejection,
        401 | 403 | 404 => ConnectorOutcome::Misconfiguration,
        _ => ConnectorOutcome::Transient,
    }
}

/// 2026-08-05T12:00:00Z.
fn received_at() -> Timestamp {
    Timestamp::from_unix_nanos(1_785_931_200_000_000_000)
}

/// The record whose envelope the answers of these checks answer.
fn record() -> EmitterRecord {
    EmitterRecord::new(
        EmitterRecordId::new(3),
        None,
        Vec::new(),
        Vec::new(),
        Timestamp::from_unix_nanos(946_684_800_000_000_000),
    )
}

#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedStatus {
    BadRequest,
    Unauthorized,
    Forbidden,
    NotFound,
    PayloadTooLarge,
    UnprocessableEntity,
    TooManyRequests,
    ServiceUnavailable,
    /// Any other status, and any of the above again.
    Any(u16),
}

impl GeneratedStatus {
    /// The status, and nothing for one that takes its envelope.
    fn refusing(&self) -> Option<StatusCode> {
        let status = match self {
            Self::BadRequest => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Forbidden => StatusCode::FORBIDDEN,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UnprocessableEntity => StatusCode::UNPROCESSABLE_ENTITY,
            Self::TooManyRequests => StatusCode::TOO_MANY_REQUESTS,
            Self::ServiceUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::Any(drawn) => StatusCode::from_u16(100 + drawn % 900)
                .assured("every number from 100 to 999 is a status code"),
        };
        if status.is_success() {
            return None;
        }
        Some(status)
    }
}

/// The `Retry-After` fields of an answer.
#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedRetryAfter {
    Absent,
    Seconds(u32),
    /// Two fields, which state no wait however valid either one is.
    Repeated(u32),
    /// A value in neither form RFC 9110 gives the field.
    Unreadable(u32),
}

impl GeneratedRetryAfter {
    fn write(&self, headers: &mut HeaderMap) {
        let (value, fields) = match self {
            Self::Absent => return,
            Self::Seconds(seconds) => (seconds.to_string(), 1),
            Self::Repeated(seconds) => (seconds.to_string(), 2),
            Self::Unreadable(seconds) => (format!("{seconds}.5"), 1),
        };
        let value = HeaderValue::from_str(&value).assured("decimal digits form a header value");
        for _ in 0..fields {
            headers.append(RETRY_AFTER, value.clone());
        }
    }

    /// The wait the fields state.
    fn wait(&self) -> Duration {
        match self {
            Self::Seconds(seconds) => Duration::from_secs(u64::from(*seconds)),
            Self::Absent | Self::Repeated(_) | Self::Unreadable(_) => Duration::ZERO,
        }
    }
}

/// One answer that did not take its envelope.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAnswer {
    status: GeneratedStatus,
    retry_after: GeneratedRetryAfter,
    /// The wait of each quota of `X-Sentry-Rate-Limits`, absent where the answer has no such field.
    quotas: Option<[u32; 3]>,
}

impl GeneratedAnswer {
    fn headers(&self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        self.retry_after.write(&mut headers);
        if let Some(quotas) = self.quotas {
            let mut value = String::new();
            for (position, seconds) in quotas.into_iter().enumerate() {
                let separator = if position == 0 { "" } else { ", " };
                write!(
                    value,
                    "{separator}{seconds}:error;transaction:organization:quota"
                )
                .assured("a String takes every write");
            }
            headers.insert(
                super::super::SENTRY_RATE_LIMITS_HEADER,
                HeaderValue::from_str(&value).assured("the quotas are visible ASCII"),
            );
        }
        headers
    }

    /// The hint the headers state: the longer of the two waits, and `Retry-After` of equal ones.
    fn expected_hint(&self) -> Option<BackoffHint> {
        let retry_after = self.retry_after.wait();
        let mut rate_limits = Duration::ZERO;
        for seconds in self.quotas.into_iter().flatten() {
            rate_limits = rate_limits.max(Duration::from_secs(u64::from(seconds)));
        }
        if rate_limits > retry_after {
            return BackoffHint::new(rate_limits, BackoffHintSource::SentryRateLimits);
        }
        BackoffHint::new(retry_after, BackoffHintSource::RetryAfter)
    }
}

/// The text the host shows of `failure`: its first printable attachment.
fn shown(failure: &Report<EmitterWriteError>) -> Option<String> {
    for frame in failure.frames() {
        if let FrameKind::Attachment(AttachmentKind::Printable(attachment)) = frame.kind() {
            return Some(attachment.to_string());
        }
    }
    None
}

/// Every answer that did not take its envelope settles the event as its status is declared, keeps
/// that status as the code of whatever it ends in, and keeps the wait it asks for if and only if it
/// is transient.
#[test]
fn bolero_answers_settle_their_event_as_their_status_is_declared() {
    bolero::check!()
        .with_type::<GeneratedAnswer>()
        .for_each(|generated| {
            let Some(status) = generated.status.refusing() else {
                return;
            };
            let headers = generated.headers();
            let answer = RefusedEnvelope {
                status,
                headers: &headers,
                received_at: received_at(),
            };
            let record = record();
            let code = ExternalErrorCode::new(status.as_u16().to_string())
                .assured("three digits are an external code");

            let outcome = expected_outcome(status.as_u16());
            let failure = match (outcome, answer.settle(&record)) {
                (ConnectorOutcome::RecordRejection, Ok(rejected)) => {
                    assert_eq!(rejected.id, record.id);
                    let error = rejected.error;
                    let class = match status {
                        StatusCode::PAYLOAD_TOO_LARGE => RejectedErrorClass::DestinationLimit,
                        _ => RejectedErrorClass::Refused,
                    };
                    assert_eq!(error.class, class);
                    assert_eq!(error.operation, MessageErrorOperation::Publish);
                    assert_eq!(error.operation_index, None);
                    assert!(error.fields.is_empty(), "{:?}", error.fields);
                    assert_eq!(error.occurred_at, record.occurred_at);
                    assert_eq!(error.external_code, Some(code));
                    assert_eq!(
                        error.message,
                        format!("Sentry rejected the event with HTTP status {status}")
                    );
                    return;
                }
                (
                    ConnectorOutcome::Misconfiguration | ConnectorOutcome::Transient,
                    Err(failure),
                ) => failure,
                (outcome, settled) => {
                    panic!("{status} is declared {outcome:?}, but it settled as {settled:?}")
                }
            };

            let connector = nervix_models::ConnectorKind::Sentry.keyword();
            let context = match outcome {
                ConnectorOutcome::Misconfiguration => {
                    EmitterWriteError::Misconfigured { connector }
                }
                ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                    EmitterWriteError::Publish { connector }
                }
            };
            assert_eq!(failure.current_context(), &context);
            assert_eq!(failure.current_context().outcome(), outcome);
            assert_eq!(
                failure.downcast_ref::<UnsentEnvelope>(),
                Some(&UnsentEnvelope { status })
            );
            assert_eq!(failure.downcast_ref::<ExternalErrorCode>(), Some(&code));
            let hint = match outcome {
                ConnectorOutcome::Transient => generated.expected_hint(),
                ConnectorOutcome::RecordRejection | ConnectorOutcome::Misconfiguration => None,
            };
            assert_eq!(failure.downcast_ref::<BackoffHint>().copied(), hint);
            let text = format!("Sentry envelope request returned HTTP status {status}");
            assert_eq!(shown(&failure), Some(text.clone()));
            assert_eq!(format!("{failure:#}"), format!("{context}: {text}"));
        });
}

/// Every status that does not take an envelope, and not only those the property draws.
#[test]
fn each_status_has_the_outcome_its_entity_declares() {
    let headers = HeaderMap::new();
    for code in 100..=999 {
        let status = StatusCode::from_u16(code).assured("the range holds only status codes");
        if status.is_success() {
            continue;
        }
        let answer = RefusedEnvelope {
            status,
            headers: &headers,
            received_at: received_at(),
        };
        assert_eq!(answer.outcome(), expected_outcome(code), "{status}");
    }
}
