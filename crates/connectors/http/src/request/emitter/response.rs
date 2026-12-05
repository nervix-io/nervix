//! The final response that ends one request of the outbound HTTP emitter, read from the head hyper
//! received.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Classifying a complete final status, refusing a status outside the range HTTP
//!   defines, keeping the back-off hint a final head states, and reading the one `Location` a
//!   redirect states.
//! - **Depends on.** The `http` types hyper hands back, the contract's one reading of a
//!   `Retry-After` field, the vocabulary timestamp and typed connector errors.
//! - **Must not know.** How the response was received, emitter buffers, acknowledgements or retry
//!   cadence.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::Report;
use http::{HeaderMap, Response, header::LOCATION};
use nervix_connector::BackoffHint;
use nervix_models::{ConnectorOutcome, EmitterDeclaration as _, ExternalResponseCode, Timestamp};
use thiserror::Error;

#[derive(Debug, Error)]
pub(super) enum ResponseHeadError {
    /// A status HTTP's grammar admits but its semantics leave undefined, so it has no class.
    #[error("HTTP response status {status} is outside the range HTTP defines")]
    StatusOutOfRange { status: u16 },
}

type ResponseHeadResult<T> = Result<T, Report<ResponseHeadError>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FinalStatus(u16);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Disposition {
    Delivered,
    Rejected,
    AuthenticationFailure,
    RetryableFailure,
    Misconfigured,
}

/// A complete final response head: its status, the back-off hint its one `Retry-After` value
/// states, and the one `Location` a redirect states.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FinalResponse {
    status: FinalStatus,
    backoff_hint: Option<BackoffHint>,
    location: Option<String>,
}

impl FinalResponse {
    /// The final response `response` is, which hyper delivers once its head is complete, as it
    /// arrived at `received_at`, the actual UTC its `Retry-After` date is compared with. Its body
    /// is neither awaited nor read.
    pub(super) fn read<B>(
        response: &Response<B>,
        received_at: Timestamp,
    ) -> ResponseHeadResult<Self> {
        let status = response.status().as_u16();
        if !(100..=599).contains(&status) {
            return Err(Report::new(ResponseHeadError::StatusOutOfRange { status }));
        }
        let headers = response.headers();
        Ok(Self {
            status: FinalStatus(status),
            backoff_hint: BackoffHint::retry_after(headers, received_at),
            location: Self::location_stated(status, headers),
        })
    }

    pub(super) fn status(&self) -> FinalStatus {
        self.status
    }

    /// The `Location` of a `3xx` head that states exactly one, as text. Its value is never
    /// described in a failure: a server can put anything in it.
    pub(super) fn location(&self) -> Option<&str> {
        self.location.as_deref()
    }

    /// The back-off hint this response's one valid `Retry-After` states, measured from its
    /// arrival, or `None` where it states none or asks for no wait.
    pub(super) fn backoff_hint(&self) -> Option<BackoffHint> {
        self.backoff_hint
    }

    /// The one `Location` value `headers` state for a `3xx` `status`. Two such fields state none,
    /// and so does any other status, whose `Location` no client follows.
    fn location_stated(status: u16, headers: &HeaderMap) -> Option<String> {
        if !(300..=399).contains(&status) {
            return None;
        }
        let mut values = headers.get_all(LOCATION).iter();
        let value = values.next()?;
        if values.next().is_some() {
            return None;
        }
        let text = std::str::from_utf8(value.as_bytes()).ok()?;
        Some(text.to_string())
    }
}

impl FinalStatus {
    pub(super) fn code(self) -> u16 {
        self.0
    }

    pub(super) fn disposition(self) -> Disposition {
        let answer = ExternalResponseCode::Number(u32::from(self.0));
        if let Some(codes) = nervix_models::HttpRequestEmitter::CAPABILITIES.external_code
            && let Some(outcome) = codes.outcome_of(answer)
        {
            return match outcome {
                ConnectorOutcome::RecordRejection => Disposition::Rejected,
                ConnectorOutcome::Transient => Disposition::RetryableFailure,
                ConnectorOutcome::Misconfiguration => Disposition::Misconfigured,
            };
        }
        match self.0 {
            200..=299 => Disposition::Delivered,
            401 | 407 => Disposition::AuthenticationFailure,
            408 | 425 | 429 | 500..=599 => Disposition::RetryableFailure,
            _ => Disposition::Rejected,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use http::{HeaderValue, StatusCode};

    use super::*;

    fn response(status: u16, fields: &[(&'static str, &[u8])]) -> Response<()> {
        let mut response = Response::new(());
        *response.status_mut() = StatusCode::from_u16(status).expect("the test status is valid");
        for (name, value) in fields {
            response.headers_mut().append(
                *name,
                HeaderValue::from_bytes(value).expect("the test field value is valid"),
            );
        }
        response
    }

    fn final_response(status: u16, fields: &[(&'static str, &[u8])]) -> FinalResponse {
        FinalResponse::read(&response(status, fields), received_at())
            .expect("the test status is in range")
    }

    #[test]
    fn valid_final_statuses_have_one_disposition() {
        for code in [200, 202, 204, 299] {
            assert_eq!(FinalStatus(code).disposition(), Disposition::Delivered);
        }
        for code in [101, 300, 304, 400, 404, 409, 413, 499] {
            assert_eq!(FinalStatus(code).disposition(), Disposition::Rejected);
        }
        for code in [401, 407] {
            assert_eq!(
                FinalStatus(code).disposition(),
                Disposition::AuthenticationFailure
            );
        }
        assert_eq!(FinalStatus(403).disposition(), Disposition::Misconfigured);
        for code in [408, 425, 429, 500, 503, 599] {
            assert_eq!(
                FinalStatus(code).disposition(),
                Disposition::RetryableFailure
            );
        }
    }

    #[test]
    fn a_status_outside_the_range_http_defines_has_no_class() {
        for status in [600, 999] {
            let error = FinalResponse::read(&response(status, &[]), received_at())
                .expect_err("a status above 599 has no class");
            assert!(matches!(
                error.current_context(),
                ResponseHeadError::StatusOutOfRange { status: found } if *found == status
            ));
        }
    }

    /// The RFC 9110 example instant, `Sun, 06 Nov 1994 08:49:37 GMT`.
    const EXAMPLE_DATE_SECONDS: i64 = 784_111_777;

    fn received_at() -> Timestamp {
        Timestamp::from_unix_nanos((EXAMPLE_DATE_SECONDS - 30) * 1_000_000_000)
    }

    #[test]
    fn a_final_head_keeps_the_hint_its_one_retry_after_states_from_its_arrival() {
        for (retry_after, delay) in [("120", 120), ("Sun, 06 Nov 1994 08:49:37 GMT", 30)] {
            let head = final_response(503, &[("retry-after", retry_after.as_bytes())]);
            let hint = head
                .backoff_hint()
                .expect("the head states one valid Retry-After");
            assert_eq!(
                hint.delay(),
                std::time::Duration::from_secs(delay),
                "{retry_after}"
            );
            assert_eq!(
                hint.source(),
                nervix_connector::BackoffHintSource::RetryAfter
            );
        }
    }

    #[test]
    fn a_final_head_without_one_valid_retry_after_keeps_no_hint() {
        let repeated = final_response(429, &[("retry-after", b"5"), ("retry-after", b"5")]);
        assert_eq!(repeated.backoff_hint(), None);
        assert_eq!(final_response(503, &[]).backoff_hint(), None);
        assert_eq!(
            final_response(503, &[("retry-after", b"3600.5")]).backoff_hint(),
            None
        );
    }

    #[test]
    fn a_redirect_states_its_one_location_and_no_other_status_states_any() {
        let moved = final_response(307, &[("location", b"/moved?a=1")]);
        assert_eq!(moved.location(), Some("/moved?a=1"));
        let absolute = final_response(301, &[("location", b"https://api.example.com/v2")]);
        assert_eq!(absolute.location(), Some("https://api.example.com/v2"));
        let repeated = final_response(302, &[("location", b"/first"), ("location", b"/second")]);
        assert_eq!(repeated.location(), None);
        assert_eq!(final_response(308, &[]).location(), None);
        assert_eq!(
            final_response(302, &[("location", b"/caf\xe9")]).location(),
            None
        );
        assert_eq!(
            final_response(201, &[("location", b"/events/1")]).location(),
            None
        );
        assert_eq!(
            final_response(404, &[("location", b"/elsewhere")]).location(),
            None
        );
    }
}
