//! Why signing in at Google brought no token.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The typed failures of both sign-in requests, reading the status, the declared code
//!   and the published reason out of an answer that is no token, and the connector outcome, hint
//!   and entity error each failure becomes.
//! - **Depends on.** BigQuery's declared error codes, Google's published list of error reasons and
//!   the connector contract's outcomes, deadlines and hints.
//! - **Must not know.** Tokens, how a request is sent, when a token is renewed or BigQuery's
//!   tables.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the typed failures of signing in at Google for BigQuery"
    )
)]

use std::fmt;

use error_stack::Report;
use googleapis_tonic_google_api::google::api::ErrorReason;
use nervix_connector::{
    BackoffHint, DeadlineElapsed, EntityVerificationError, MissingExternalEntity,
};
use nervix_connector_bigquery_declarations::ServiceAccountEmail;
use nervix_models::{ConnectorOutcome, ExternalErrorCode, SignInOutcome, SignInStep, Timestamp};
use reqwest::{StatusCode, header::HeaderMap};
use serde::Deserialize;
use thiserror::Error;

use crate::errors::{ClassifiedCode, RequestFailure, parse_rest_declared_code};

/// What the client's account is to the operator who reads an error about it.
const SERVICE_ACCOUNT: &str = "service account";

/// The Google service that answers `step`.
pub(crate) fn service_of(step: SignInStep) -> &'static str {
    match step {
        SignInStep::MachineIdentity => "Google's metadata server",
        SignInStep::ServiceAccount => "Google's IAM service",
    }
}

/// An answer that is not the token its request asked for, as the facts that are safe to show: the
/// service, its HTTP status, the error code this connector declares and the reason from Google's
/// published list. Nothing else of the answer is kept, because its text can repeat anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Answered {
    step: SignInStep,
    status: u16,
    code: Option<&'static str>,
    reason: Option<&'static str>,
}

impl fmt::Display for Answered {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} answered HTTP {}",
            service_of(self.step),
            self.status
        )?;
        if let Some(code) = self.code {
            write!(formatter, " {code}")?;
        }
        if let Some(reason) = self.reason {
            write!(formatter, " ({reason})")?;
        }
        Ok(())
    }
}

/// Why one sign-in brought no token.
///
/// It holds numbers and words of this program alone, so no error, log or description made from it
/// can repeat a token or what Google answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a sign-in distinguishes a refusal an operator repairs from an outage that ends \
                  by itself, and quotes neither a token nor an answer"
    )
)]
pub(crate) enum SignInError {
    #[error("{} could not be reached", service_of(*.step))]
    Unreachable { step: SignInStep },
    #[error(transparent)]
    TimedOut(DeadlineElapsed),
    /// The service asked for a pause or is not working now.
    #[error("{0}")]
    Unavailable(Answered),
    #[error("{} sent an answer of more than {limit} bytes", service_of(*.step))]
    TooLarge { step: SignInStep, limit: u64 },
    #[error("{} sent an answer that is not a token", service_of(*.step))]
    Malformed { step: SignInStep },
    #[error("{} sent a token that expires too soon to be used", service_of(*.step))]
    Expired { step: SignInStep },
    /// The machine has no Google identity to sign in with.
    #[error("this machine has no service account of its own: {0}")]
    NoMachineAccount(Answered),
    /// The machine's own account lacks the permission to act as the client's account.
    #[error("this machine's own service account may not act as it: {0}")]
    NotAuthorized(Answered),
    #[error("{0}")]
    UnknownAccount(Answered),
    /// The service refused the request for any other reason.
    #[error("{0}")]
    Declined(Answered),
    /// Something that is not Google's metadata server answers at its address.
    #[error("{} did not answer at its address, another service did", service_of(*.step))]
    AnotherService { step: SignInStep },
    /// The request named another address than its step's own, so it was not sent.
    #[error(
        "the request to {} named another address, so nothing was sent",
        service_of(*.step)
    )]
    Misdirected { step: SignInStep },
}

impl SignInError {
    /// Whether the same sign-in can succeed later without anyone changing the identity, its
    /// permissions or the machine.
    fn is_temporary(self) -> bool {
        match self {
            Self::Unreachable { .. }
            | Self::TimedOut(_)
            | Self::Unavailable(_)
            | Self::TooLarge { .. }
            | Self::Malformed { .. }
            | Self::Expired { .. } => true,
            Self::NoMachineAccount(_)
            | Self::NotAuthorized(_)
            | Self::UnknownAccount(_)
            | Self::Declined(_)
            | Self::AnotherService { .. }
            | Self::Misdirected { .. } => false,
        }
    }
}

/// Why one sign-in brought no token, with what the emitters that needed it act on. Every emitter
/// that waited for the sign-in gets the same failure.
#[derive(Debug, Clone)]
pub(crate) struct SignInFailure {
    error: SignInError,
    /// What the HTTP client met beneath a service that could not be reached: an unknown name, a
    /// refused connection, a certificate nobody vouches for.
    cause: Option<RequestFailure>,
    hint: Option<BackoffHint>,
    external_code: Option<ExternalErrorCode>,
}

impl From<SignInError> for SignInFailure {
    fn from(error: SignInError) -> Self {
        Self {
            error,
            cause: None,
            hint: None,
            external_code: None,
        }
    }
}

impl SignInFailure {
    /// The failure of a request the HTTP client could not finish, for the `error` it amounts to.
    pub(crate) fn of_request(error: SignInError, cause: reqwest::Error) -> Self {
        Self {
            cause: Some(RequestFailure::from(cause)),
            ..Self::from(error)
        }
    }

    /// Classifies an answer to `step` that is not HTTP 200.
    pub(crate) fn of_answer(
        step: SignInStep,
        status: StatusCode,
        headers: &HeaderMap,
        body: &[u8],
        received_at: Timestamp,
    ) -> Self {
        let declared = parse_rest_declared_code(body);
        let reason = published_reason(body);
        let answered = Answered {
            step,
            status: status.as_u16(),
            code: declared.map(|declared| declared.code),
            reason: reason.map(|reason| reason.as_str_name()),
        };
        let error = if asks_to_come_back(status, declared, reason) {
            SignInError::Unavailable(answered)
        } else if status.is_success() {
            SignInError::Malformed { step }
        } else {
            match (step, status) {
                (SignInStep::MachineIdentity, StatusCode::NOT_FOUND) => {
                    SignInError::NoMachineAccount(answered)
                }
                (SignInStep::ServiceAccount, StatusCode::FORBIDDEN) => {
                    SignInError::NotAuthorized(answered)
                }
                (SignInStep::ServiceAccount, StatusCode::NOT_FOUND) => {
                    SignInError::UnknownAccount(answered)
                }
                (SignInStep::MachineIdentity | SignInStep::ServiceAccount, _) => {
                    SignInError::Declined(answered)
                }
            }
        };
        let hint = if error.is_temporary() {
            BackoffHint::slow_down(status, headers, received_at)
        } else {
            None
        };
        Self {
            hint,
            external_code: declared.and_then(ClassifiedCode::external_code),
            ..Self::from(error)
        }
    }

    /// How the request that failed this way is recorded.
    pub(crate) fn outcome(&self) -> SignInOutcome {
        if self.error.is_temporary() {
            SignInOutcome::Transient
        } else {
            SignInOutcome::Misconfigured
        }
    }

    #[cfg(test)]
    pub(crate) fn error(&self) -> SignInError {
        self.error
    }

    #[cfg(test)]
    pub(crate) fn hint(&self) -> Option<BackoffHint> {
        self.hint
    }

    /// The failure as the emitter reports it: the account it could not use, and why.
    pub(crate) fn report(self, account: &ServiceAccountEmail) -> Report<EntityVerificationError> {
        let Self {
            error,
            cause,
            hint,
            external_code,
        } = self;
        let name = account.as_str().to_owned();
        let verification = match error {
            SignInError::UnknownAccount(_) => {
                EntityVerificationError::Missing(MissingExternalEntity {
                    kind: SERVICE_ACCOUNT,
                    name,
                })
            }
            _ if error.is_temporary() => EntityVerificationError::Unavailable {
                kind: SERVICE_ACCOUNT,
                name,
            },
            _ => EntityVerificationError::Refused {
                kind: SERVICE_ACCOUNT,
                name,
            },
        };
        let failed = match cause {
            Some(cause) => Report::new(cause).change_context(error),
            None => Report::new(error),
        };
        let mut report = failed.change_context(verification);
        if let Some(code) = external_code {
            report = report.attach(code);
        }
        if let Some(hint) = hint {
            report = report.attach(hint);
        }
        report
    }
}

/// Whether the answer says to come back later: the service is not working, asks for a pause or
/// counts this client over a limit, which Google also reports under HTTP 403.
fn asks_to_come_back(
    status: StatusCode,
    declared: Option<ClassifiedCode>,
    reason: Option<ErrorReason>,
) -> bool {
    if status.is_server_error()
        || status.is_redirection()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
    {
        return true;
    }
    if status != StatusCode::FORBIDDEN {
        return false;
    }
    let over_declared_limit =
        declared.is_some_and(|declared| declared.outcome == ConnectorOutcome::Transient);
    over_declared_limit
        || matches!(
            reason,
            Some(ErrorReason::RateLimitExceeded | ErrorReason::ResourceQuotaExceeded)
        )
}

/// The part of Google's error answer that says why, in the words of its published list.
#[derive(Deserialize)]
struct ReasonedAnswer {
    error: ReasonedError,
}

#[derive(Deserialize)]
struct ReasonedError {
    #[serde(default)]
    details: Vec<ErrorDetail>,
}

#[derive(Deserialize)]
struct ErrorDetail {
    reason: Option<String>,
}

/// The reason an error answer gives, when it is one Google publishes.
fn published_reason(body: &[u8]) -> Option<ErrorReason> {
    let answer: ReasonedAnswer = serde_json::from_slice(body).ok()?;
    for detail in answer.error.details {
        let Some(reason) = detail.reason else {
            continue;
        };
        match ErrorReason::from_str_name(&reason) {
            Some(ErrorReason::Unspecified) | None => {}
            Some(published) => return Some(published),
        }
    }
    None
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests the classification of Google's sign-in answers"
    )
)]
mod tests {
    use std::{net::Ipv4Addr, time::Duration};

    use nervix_primitives::{net::TcpListener, task::spawn};
    use nervix_test_environment::bigquery::ended_connection::end_with_text;

    use super::*;

    fn account() -> ServiceAccountEmail {
        ServiceAccountEmail::parse("writer@nervix-test.iam.gserviceaccount.com")
            .expect("the fixture's address is valid")
    }

    fn answered(step: SignInStep, status: StatusCode, body: &str) -> SignInFailure {
        SignInFailure::of_answer(
            step,
            status,
            &HeaderMap::new(),
            body.as_bytes(),
            Timestamp::from_unix_nanos(1_000_000_000),
        )
    }

    fn described(failure: SignInFailure) -> String {
        let report = failure.report(&account());
        EntityVerificationError::description(&report).expect("a sign-in names its account")
    }

    /// What Google's IAM service answers a machine that may not act as the account.
    const DENIED: &str = r#"{"error":{"code":403,"message":"secret text","status":
        "PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo",
        "reason":"IAM_PERMISSION_DENIED","domain":"iam.googleapis.com"}]}}"#;

    #[test]
    fn a_refusal_names_the_account_the_service_and_what_google_gave_as_its_reason() {
        for (step, status, body, expected) in [
            (
                SignInStep::ServiceAccount,
                StatusCode::FORBIDDEN,
                DENIED,
                "access to service account 'writer@nervix-test.iam.gserviceaccount.com' was \
                 refused: this machine's own service account may not act as it: Google's IAM \
                 service answered HTTP 403 PERMISSION_DENIED (IAM_PERMISSION_DENIED)",
            ),
            (
                SignInStep::ServiceAccount,
                StatusCode::UNAUTHORIZED,
                r#"{"error":{"code":401,"status":"UNAUTHENTICATED"}}"#,
                "access to service account 'writer@nervix-test.iam.gserviceaccount.com' was \
                 refused: Google's IAM service answered HTTP 401 UNAUTHENTICATED",
            ),
            (
                SignInStep::MachineIdentity,
                StatusCode::NOT_FOUND,
                "secret text",
                "access to service account 'writer@nervix-test.iam.gserviceaccount.com' was \
                 refused: this machine has no service account of its own: Google's metadata \
                 server answered HTTP 404",
            ),
            (
                SignInStep::ServiceAccount,
                StatusCode::NOT_FOUND,
                r#"{"error":{"code":404,"status":"NOT_FOUND"}}"#,
                "service account 'writer@nervix-test.iam.gserviceaccount.com' does not exist",
            ),
        ] {
            let failure = answered(step, status, body);
            assert_eq!(failure.outcome(), SignInOutcome::Misconfigured);
            assert!(failure.hint().is_none());
            assert_eq!(described(failure), expected);
        }
    }

    #[test]
    fn an_outage_and_a_limit_are_waited_out_even_where_google_reports_them_as_a_refusal() {
        for (status, body) in [
            (StatusCode::SERVICE_UNAVAILABLE, ""),
            (StatusCode::TOO_MANY_REQUESTS, "{}"),
            (StatusCode::REQUEST_TIMEOUT, ""),
            (StatusCode::FOUND, ""),
            (
                StatusCode::FORBIDDEN,
                r#"{"error":{"status":"PERMISSION_DENIED","errors":[{"reason":"rateLimitExceeded"}]}}"#,
            ),
            (
                StatusCode::FORBIDDEN,
                r#"{"error":{"status":"PERMISSION_DENIED","details":[{"reason":"RATE_LIMIT_EXCEEDED"}]}}"#,
            ),
            (
                StatusCode::FORBIDDEN,
                r#"{"error":{"details":[{"other":1},{"reason":"RESOURCE_QUOTA_EXCEEDED"}]}}"#,
            ),
        ] {
            for step in [SignInStep::MachineIdentity, SignInStep::ServiceAccount] {
                let failure = answered(step, status, body);
                assert_eq!(
                    failure.outcome(),
                    SignInOutcome::Transient,
                    "{status} {body}"
                );
                assert!(matches!(failure.error(), SignInError::Unavailable(_)));
            }
        }
    }

    #[test]
    fn only_a_service_that_asks_for_a_pause_gives_a_hint() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", "2".parse().expect("a valid header"));
        let received_at = Timestamp::from_unix_nanos(1_000_000_000);
        for (status, hinted) in [
            (StatusCode::TOO_MANY_REQUESTS, true),
            (StatusCode::SERVICE_UNAVAILABLE, true),
            (StatusCode::FORBIDDEN, false),
        ] {
            let failure = SignInFailure::of_answer(
                SignInStep::ServiceAccount,
                status,
                &headers,
                b"",
                received_at,
            );
            let delay = failure.hint().map(|hint| hint.delay());
            assert_eq!(delay, hinted.then_some(Duration::from_secs(2)), "{status}");
        }
    }

    /// An HTTP/2 server may end a connection with a text of its choice, which the HTTP client's own
    /// error repeats.
    #[nervix_primitives::test]
    async fn no_rendering_of_a_failure_repeats_the_text_a_connection_ended_with() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a free port");
        let address = listener.local_addr().expect("the listener has an address");
        let service = spawn(async move {
            let (stream, _) = listener.accept().await.expect("the client connects");
            end_with_text(stream, "secret text").await
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .http2_prior_knowledge()
            .build()
            .expect("a client that speaks HTTP/2 at once");
        let cause = client
            .get(format!("http://{address}/secret-address"))
            .send()
            .await
            .expect_err("the service ends the connection instead of answering");
        drop(client);
        service
            .await
            .expect("the service runs to its end")
            .expect("the service gets the request");

        let step = SignInStep::ServiceAccount;
        let failure = SignInFailure::of_request(SignInError::Unreachable { step }, cause);
        let report = failure.clone().report(&account());
        for rendered in [
            described(failure.clone()),
            format!("{failure:?}"),
            format!("{report:?}"),
            format!("{report:#}"),
        ] {
            assert!(!rendered.contains("secret"), "{rendered}");
        }
        assert_eq!(
            described(failure),
            format!(
                "could not verify service account '{}': Google's IAM service could not be \
                 reached: error sending request: client error (SendRequest): http2 error: the \
                 server ended the connection: detected excessive load generating behavior",
                account().as_str()
            )
        );
    }

    #[test]
    fn no_rendering_of_a_failure_repeats_what_google_answered() {
        for body in [
            DENIED,
            "secret text",
            r#"{"error":{"status":"secret text","details":[{"reason":"secret text"}]}}"#,
        ] {
            for status in [
                StatusCode::FORBIDDEN,
                StatusCode::NOT_FOUND,
                StatusCode::BAD_REQUEST,
                StatusCode::INTERNAL_SERVER_ERROR,
            ] {
                let failure = answered(SignInStep::ServiceAccount, status, body);
                let report = failure.clone().report(&account());
                for rendered in [
                    format!("{failure:?}"),
                    format!("{report:?}"),
                    format!("{report:#}"),
                ] {
                    assert!(!rendered.contains("secret text"), "{rendered}");
                }
            }
        }
    }
}
