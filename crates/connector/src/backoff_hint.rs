//! How long an outside system asked its client to wait before the next attempt, and the field it
//! said so in.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The back-off hint a connector reports with a transient answer, the transport fields
//!   a hint is stated in, and the one reading of an HTTP `Retry-After` field: exactly one field
//!   whose value is `delay-seconds` or an `HTTP-date`, as RFC 9110 section 10.2.3 defines it.
//! - **Depends on.** The `http` header map `reqwest` re-exports, the HTTP-date grammar of the
//!   `httpdate` crate, and the vocabulary timestamp.
//! - **Must not know.** Retry policies, cadences, buffers, or which connector reports a hint: the
//!   host alone decides whether a hint is honoured and how long it waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::time::{Duration, UNIX_EPOCH};

use nervix_models::Timestamp;
use reqwest::{
    StatusCode,
    header::{HeaderMap, RETRY_AFTER},
};

/// The transport field an outside system stated its back-off hint in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::Display, strum::EnumIter)]
pub enum BackoffHintSource {
    /// An HTTP `Retry-After` response field.
    #[strum(serialize = "Retry-After")]
    RetryAfter,
    /// The `google.rpc.RetryInfo` detail of a gRPC status, as an OTLP receiver states it.
    #[strum(serialize = "gRPC RetryInfo")]
    GrpcRetryInfo,
    /// Sentry's `X-Sentry-Rate-Limits` response field.
    #[strum(serialize = "X-Sentry-Rate-Limits")]
    SentryRateLimits,
}

/// How long an outside system asked its client to wait before the next attempt, and the field it
/// said so in.
///
/// A connector attaches one to the report of a transient answer, such as an HTTP `429` or `503`,
/// and to nothing else: a refused record is final, so a rejection carries none. The host honours
/// it only there. An emitter waits at least its declared backoff and at most its `RETRY POLICY`
/// `MAX`; a paced ingestor defers its next poll to the hinted instant, at most one `EVERY`
/// interval after that poll's beat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffHint {
    delay: Duration,
    source: BackoffHintSource,
}

impl BackoffHint {
    /// The hint an outside system stated in `source` as `delay`, or `None` when it asked for no
    /// wait at all.
    pub fn new(delay: Duration, source: BackoffHintSource) -> Option<Self> {
        if delay.is_zero() {
            return None;
        }
        Some(Self { delay, source })
    }

    /// The hint the one `Retry-After` field `headers` state, for a response that arrived at
    /// `received_at`, the actual UTC its client read it at.
    ///
    /// Seconds ask for exactly that many, measured from the response's arrival, and a date for the
    /// time until it. Two such fields state none, however valid either one is, and so does a value
    /// that is neither form, a date already past, and a delay whose end no timestamp represents.
    pub fn retry_after(headers: &HeaderMap, received_at: Timestamp) -> Option<Self> {
        let value = RetryAfterValue::stated(headers)?;
        let delay = value.delay_from(received_at)?;
        Self::new(delay, BackoffHintSource::RetryAfter)
    }

    /// The hint an HTTP answer asking its client to slow down states: the one valid `Retry-After`
    /// of a `429 Too Many Requests` or `503 Service Unavailable`, the statuses RFC 6585 and RFC
    /// 9110 give a wait before the same request is sent again, measured from `received_at`. Any
    /// other status states none, whatever its fields say.
    pub fn slow_down(
        status: StatusCode,
        headers: &HeaderMap,
        received_at: Timestamp,
    ) -> Option<Self> {
        if status != StatusCode::TOO_MANY_REQUESTS && status != StatusCode::SERVICE_UNAVAILABLE {
            return None;
        }
        Self::retry_after(headers, received_at)
    }

    /// How long the outside system asked its client to wait.
    pub fn delay(&self) -> Duration {
        self.delay
    }

    /// The field the outside system stated the hint in.
    pub fn source(&self) -> BackoffHintSource {
        self.source
    }
}

/// The value of one `Retry-After` field, in either form RFC 9110 defines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryAfterValue {
    /// `delay-seconds`: whole seconds, measured physically from the response's arrival.
    Seconds(u64),
    /// `HTTP-date`: an instant, compared with actual UTC when the response arrives.
    Date(Timestamp),
}

impl RetryAfterValue {
    /// The one `Retry-After` value `headers` state. Two such fields state none.
    fn stated(headers: &HeaderMap) -> Option<Self> {
        let mut values = headers.get_all(RETRY_AFTER).iter();
        let value = values.next()?;
        if values.next().is_some() {
            return None;
        }
        Self::parse(value.as_bytes())
    }

    /// Reads one field value: `1*DIGIT` seconds, or an IMF-fixdate, RFC 850 or asctime date,
    /// around optional whitespace. Anything else, and a number or date no timestamp represents, is
    /// `None`.
    fn parse(value: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(value).ok()?;
        let text = text.trim_matches([' ', '\t']);
        if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) {
            let seconds = text.parse::<u64>().ok()?;
            return Some(Self::Seconds(seconds));
        }
        let date = httpdate::parse_http_date(text).ok()?;
        // The grammar admits dates from 1970 through 9999; a timestamp ends in 2262.
        let since_epoch = date.duration_since(UNIX_EPOCH).ok()?;
        let unix_nanos = i64::try_from(since_epoch.as_nanos()).ok()?;
        Some(Self::Date(Timestamp::from_unix_nanos(unix_nanos)))
    }

    /// The delay this value asks for, measured from `received_at`. A date already past asks for
    /// none, and seconds whose end no timestamp represents ask for no representable delay.
    fn delay_from(self, received_at: Timestamp) -> Option<Duration> {
        match self {
            Self::Seconds(seconds) => {
                let delay = Duration::from_secs(seconds);
                if received_at.checked_add(delay).is_err() {
                    return None;
                }
                Some(delay)
            }
            Self::Date(at) => at.duration_since(received_at),
        }
    }
}

#[cfg(test)]
#[path = "backoff_hint_tests.rs"]
mod tests;
