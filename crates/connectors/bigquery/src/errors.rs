//! Typed classification of BigQuery REST `tables.get` and Storage Write API `AppendRows` answers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Mapping HTTP status codes, Google REST error reasons, `Retry-After` headers, gRPC
//!   status codes, `google.rpc.RetryInfo` / `ErrorInfo` details, and `AppendRowsResponse`
//!   `row_errors` into Nervix connector outcomes, safe `error.external_code` values and
//!   [`BackoffHint`] delays without ever quoting raw response messages that could echo row data,
//!   and showing why a request got no whole answer without what the server wrote.
//! - **Depends on.** `googleapis-tonic-google-cloud-bigquery-storage-v1`, `tonic`, `tonic-types`,
//!   `reqwest`, `nervix-connector`, and `nervix-models`.
//! - **Must not know.** Encoding buffers, connection pools, retries or graph state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns typed BigQuery REST and gRPC error classification"
    )
)]

use std::{error::Error as StdError, fmt};

use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    RowError, row_error::RowErrorCode,
};
use nervix_connector::{
    BackoffHint, BackoffHintSource, EntityVerificationError, MissingExternalEntity,
};
use nervix_models::{
    BIGQUERY_ERROR_CODES, ConnectorKind, ConnectorOutcome, ExternalErrorCode, ExternalResponseCode,
    Timestamp,
};
use nervix_primitives::sync::Arc;
use reqwest::{StatusCode, header::HeaderMap};
use serde::Deserialize;
use thiserror::Error;
use tonic::{Code as GrpcCode, Status as GrpcStatus};
use tonic_types::StatusExt as _;

const BIGQUERY: ConnectorKind = ConnectorKind::BigQuery;

/// Subset of Google's standard REST JSON error envelope.
#[derive(Debug, Deserialize)]
struct GoogleRestErrorEnvelope {
    error: Option<GoogleRestErrorBody>,
}

#[derive(Debug, Deserialize)]
struct GoogleRestErrorBody {
    status: Option<String>,
    #[serde(default)]
    errors: Vec<GoogleRestErrorReason>,
}

#[derive(Debug, Deserialize)]
struct GoogleRestErrorReason {
    reason: Option<String>,
}

/// Safe, declared external code plus its connector outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ClassifiedCode {
    pub(crate) code: &'static str,
    pub(crate) outcome: ConnectorOutcome,
}

impl ClassifiedCode {
    pub(crate) fn external_code(self) -> Option<ExternalErrorCode> {
        ExternalErrorCode::new(self.code)
    }

    /// Looks up a canonical declared BigQuery code in [`BIGQUERY_ERROR_CODES`].
    pub(crate) fn declared(raw: &str) -> Option<Self> {
        for entry in BIGQUERY_ERROR_CODES.outcomes {
            if let ExternalResponseCode::Text(code) = entry.answer
                && code == raw
            {
                return Some(Self {
                    code,
                    outcome: entry.outcome,
                });
            }
        }
        None
    }
}

/// Maps a tonic [`GrpcCode`] to its canonical Google gRPC status name.
pub(crate) fn grpc_code_name(code: GrpcCode) -> &'static str {
    match code {
        GrpcCode::Ok => "OK",
        GrpcCode::Cancelled => "CANCELLED",
        GrpcCode::Unknown => "UNKNOWN",
        GrpcCode::InvalidArgument => "INVALID_ARGUMENT",
        GrpcCode::DeadlineExceeded => "DEADLINE_EXCEEDED",
        GrpcCode::NotFound => "NOT_FOUND",
        GrpcCode::AlreadyExists => "ALREADY_EXISTS",
        GrpcCode::PermissionDenied => "PERMISSION_DENIED",
        GrpcCode::ResourceExhausted => "RESOURCE_EXHAUSTED",
        GrpcCode::FailedPrecondition => "FAILED_PRECONDITION",
        GrpcCode::Aborted => "ABORTED",
        GrpcCode::OutOfRange => "OUT_OF_RANGE",
        GrpcCode::Unimplemented => "UNIMPLEMENTED",
        GrpcCode::Internal => "INTERNAL",
        GrpcCode::Unavailable => "UNAVAILABLE",
        GrpcCode::DataLoss => "DATA_LOSS",
        GrpcCode::Unauthenticated => "UNAUTHENTICATED",
    }
}

/// Maps a numeric `google.rpc.Code` (as carried inside `AppendRowsResponse.error`) to [`GrpcCode`].
pub(crate) fn grpc_code_from_i32(code: i32) -> GrpcCode {
    GrpcCode::from_i32(code)
}

/// Maps a Storage Write API [`RowError`] code to a safe declared external code.
pub(crate) fn row_error_code(error: &RowError) -> &'static str {
    match RowErrorCode::try_from(error.code).ok() {
        Some(RowErrorCode::FieldsError) => "FIELDS_ERROR",
        Some(RowErrorCode::Unspecified) | None => "ROW_ERROR_CODE_UNSPECIFIED",
    }
}

/// Typed classification of a failed `tables.get` REST response.
#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "REST error classification reports only HTTP status and declared Google reason"
    )
)]
pub(crate) enum RestStatusError {
    #[error("{BIGQUERY} REST tables.get returned HTTP {status} ({code})")]
    Declared { status: u16, code: &'static str },
    #[error("{BIGQUERY} REST tables.get returned HTTP {status}")]
    HttpStatus { status: u16 },
    #[error("{BIGQUERY} REST tables.get returned an unexpected redirect (HTTP {status})")]
    Redirect { status: u16 },
}

impl RestStatusError {
    /// Whether BigQuery no longer accepts the token the request carried.
    pub(crate) fn refuses_token(&self) -> bool {
        match self {
            Self::Declared { status, .. } | Self::HttpStatus { status } => {
                *status == StatusCode::UNAUTHORIZED.as_u16()
            }
            Self::Redirect { .. } => false,
        }
    }
}

/// Why the HTTP client got no whole answer from one of Google's services, safe to show.
///
/// The client names what it met by a chain of causes: an unknown name, a refused connection, a
/// certificate nobody vouches for. One of them can repeat what the server wrote, because an HTTP/2
/// server may end a connection with a text of its choice. This shows that server's reason code in
/// its place, and no address. The chain is its own text rather than its `source`, so no report can
/// show it in the client's words.
#[derive(Clone)]
pub(crate) struct RequestFailure(Arc<reqwest::Error>);

impl From<reqwest::Error> for RequestFailure {
    fn from(error: reqwest::Error) -> Self {
        Self(Arc::new(error.without_url()))
    }
}

impl fmt::Display for RequestFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = self.0.to_string();
        let mut next = self.0.source();
        while let Some(cause) = next {
            if let Some(reason) = Self::reason_of_ending(cause) {
                shown.push_str(": the server ended the connection: ");
                shown.push_str(reason.description());
                break;
            }
            let text = cause.to_string();
            // A library's error can print its own cause, which comes next here.
            if !shown.ends_with(&text) {
                shown.push_str(": ");
                shown.push_str(&text);
            }
            next = cause.source();
        }
        formatter.write_str(&shown)
    }
}

impl fmt::Debug for RequestFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl StdError for RequestFailure {}

impl RequestFailure {
    /// The reason code of an HTTP/2 connection the server ended, when that is what `cause` is.
    fn reason_of_ending(cause: &(dyn StdError + 'static)) -> Option<h2::Reason> {
        let ended = cause.downcast_ref::<h2::Error>()?;
        if !ended.is_go_away() || !ended.is_remote() {
            return None;
        }
        ended.reason()
    }
}

/// Classifies a non-2xx BigQuery REST `tables.get` response without keeping raw response text.
pub(crate) fn classify_rest_error(
    table_name: &str,
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
    received_at: Timestamp,
) -> (
    error_stack::Report<EntityVerificationError>,
    Option<BackoffHint>,
    Option<ExternalErrorCode>,
) {
    if status.is_redirection() {
        let report = error_stack::Report::new(RestStatusError::Redirect {
            status: status.as_u16(),
        })
        .change_context(EntityVerificationError::Unavailable {
            kind: "table",
            name: table_name.to_owned(),
        });
        return (report, None, None);
    }

    let declared = parse_rest_declared_code(body);
    let external_code = declared.and_then(ClassifiedCode::external_code);
    let cause = match declared {
        Some(classified) => RestStatusError::Declared {
            status: status.as_u16(),
            code: classified.code,
        },
        None => RestStatusError::HttpStatus {
            status: status.as_u16(),
        },
    };

    let (verification_error, is_transient) = if status == StatusCode::NOT_FOUND
        || declared.is_some_and(|c| c.code == "notFound" || c.code == "NOT_FOUND")
    {
        (
            EntityVerificationError::Missing(MissingExternalEntity {
                kind: "table",
                name: table_name.to_owned(),
            }),
            false,
        )
    } else if declared.is_some_and(|c| c.outcome == ConnectorOutcome::Transient) {
        // Distinct reasons within HTTP 403 (e.g. rateLimitExceeded, quotaExceeded) are transient
        // throttling rather than permission refusals.
        (
            EntityVerificationError::Unavailable {
                kind: "table",
                name: table_name.to_owned(),
            },
            true,
        )
    } else if status == StatusCode::UNAUTHORIZED
        || status == StatusCode::FORBIDDEN
        || declared.is_some_and(|c| c.outcome == ConnectorOutcome::Misconfiguration)
    {
        (
            EntityVerificationError::Refused {
                kind: "table",
                name: table_name.to_owned(),
            },
            false,
        )
    } else {
        (
            EntityVerificationError::Unavailable {
                kind: "table",
                name: table_name.to_owned(),
            },
            true,
        )
    };

    let hint = if is_transient {
        BackoffHint::slow_down(status, headers, received_at)
    } else {
        None
    };

    let mut report = error_stack::Report::new(cause).change_context(verification_error);
    if let Some(code) = external_code.clone() {
        report = report.attach(code);
    }
    if let Some(hint) = hint {
        report = report.attach(hint);
    }
    (report, hint, external_code)
}

/// The declared code in one of Google's REST error answers, whichever of its services sent it.
pub(crate) fn parse_rest_declared_code(body: &[u8]) -> Option<ClassifiedCode> {
    let envelope: GoogleRestErrorEnvelope = serde_json::from_slice(body).ok()?;
    let error = envelope.error?;
    for item in &error.errors {
        if let Some(reason) = item.reason.as_deref()
            && let Some(classified) = ClassifiedCode::declared(reason)
        {
            return Some(classified);
        }
    }
    if let Some(status) = error.status.as_deref()
        && let Some(classified) = ClassifiedCode::declared(status)
    {
        return Some(classified);
    }
    None
}

/// Classification of a gRPC `Status` or `AppendRowsResponse.error` status.
#[derive(Debug, Clone)]
pub(crate) struct GrpcFailureClassification {
    pub(crate) code_name: &'static str,
    pub(crate) outcome: ConnectorOutcome,
    pub(crate) external_code: Option<ExternalErrorCode>,
    pub(crate) backoff_hint: Option<BackoffHint>,
    pub(crate) invalidates_schema: bool,
    pub(crate) missing_table: bool,
    /// Whether BigQuery no longer accepts the token the request carried.
    pub(crate) refuses_token: bool,
}

impl GrpcFailureClassification {
    pub(crate) fn from_tonic_status(status: &GrpcStatus) -> Self {
        let retry_delay = status
            .get_details_retry_info()
            .and_then(|info| info.retry_delay);
        let backoff_hint =
            retry_delay.and_then(|d| BackoffHint::new(d, BackoffHintSource::GrpcRetryInfo));

        // Prefer structured ErrorInfo reason when declared.
        let error_info_reason = status.get_details_error_info().map(|info| info.reason);

        Self::from_code_and_reason(status.code(), error_info_reason.as_deref(), backoff_hint)
    }

    pub(crate) fn from_rpc_status(code: i32) -> Self {
        Self::from_code_and_reason(grpc_code_from_i32(code), None, None)
    }

    fn from_code_and_reason(
        code: GrpcCode,
        error_info_reason: Option<&str>,
        backoff_hint: Option<BackoffHint>,
    ) -> Self {
        let code_name = grpc_code_name(code);
        let classified = if let Some(reason) = error_info_reason {
            if let Some(declared) = ClassifiedCode::declared(reason) {
                Some(declared)
            } else {
                ClassifiedCode::declared(code_name)
            }
        } else {
            ClassifiedCode::declared(code_name)
        };

        let (reported_name, outcome, external_code) = match classified {
            Some(declared) => (declared.code, declared.outcome, declared.external_code()),
            None => {
                let fallback_outcome = match code {
                    GrpcCode::Unauthenticated
                    | GrpcCode::PermissionDenied
                    | GrpcCode::NotFound
                    | GrpcCode::FailedPrecondition
                    | GrpcCode::Unimplemented => ConnectorOutcome::Misconfiguration,
                    _ => ConnectorOutcome::Transient,
                };
                (code_name, fallback_outcome, None)
            }
        };

        let missing_table = matches!(code, GrpcCode::NotFound);
        let invalidates_schema = matches!(
            code,
            GrpcCode::NotFound | GrpcCode::FailedPrecondition | GrpcCode::InvalidArgument
        ) || reported_name == "SCHEMA_MISMATCH";

        Self {
            code_name: reported_name,
            outcome,
            external_code,
            backoff_hint,
            invalidates_schema,
            missing_table,
            refuses_token: code == GrpcCode::Unauthenticated,
        }
    }
}

/// Validated per-row rejection extracted from a proven whole-append refusal (`row_errors`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedRowRejection {
    pub(crate) index: usize,
    pub(crate) code: &'static str,
}

/// Validates every index in `row_errors` against `batch_len`.
///
/// Returns `Some(rejections)` only when `row_errors` is non-empty and EVERY entry names a valid
/// row position in `0..batch_len`. If any index is negative, out of range, or the list is empty,
/// returns `None` so malformed or service-level errors never manufacture rejected rows.
pub(crate) fn validate_row_errors(
    row_errors: &[RowError],
    batch_len: usize,
) -> Option<Vec<ValidatedRowRejection>> {
    if row_errors.is_empty() {
        return None;
    }
    let mut seen = vec![false; batch_len];
    let mut validated = Vec::with_capacity(row_errors.len());
    for err in row_errors {
        let index = usize::try_from(err.index).ok()?;
        let slot = seen.get_mut(index)?;
        if !*slot {
            *slot = true;
            validated.push(ValidatedRowRejection {
                index,
                code: row_error_code(err),
            });
        }
    }
    Some(validated)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests BigQuery REST and gRPC error classification")
)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn validates_row_errors_strictly_against_batch_bounds() {
        let valid = vec![
            RowError {
                index: 1,
                code: i32::from(RowErrorCode::FieldsError),
                message: "row value secret-should-not-leak".into(),
            },
            RowError {
                index: 0,
                code: i32::from(RowErrorCode::Unspecified),
                message: "bad".into(),
            },
        ];
        let parsed = validate_row_errors(&valid, 3).expect("valid indices accepted");
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].index, 1);
        assert_eq!(parsed[0].code, "FIELDS_ERROR");
        assert_eq!(parsed[1].index, 0);
        assert_eq!(parsed[1].code, "ROW_ERROR_CODE_UNSPECIFIED");

        let out_of_range = vec![RowError {
            index: 3,
            code: 0,
            message: String::new(),
        }];
        assert!(validate_row_errors(&out_of_range, 3).is_none());

        let negative = vec![RowError {
            index: -1,
            code: 0,
            message: String::new(),
        }];
        assert!(validate_row_errors(&negative, 3).is_none());
        assert!(validate_row_errors(&[], 3).is_none());
    }

    #[test]
    fn rest_error_classification_keeps_declared_reason_and_drops_message_text() {
        let body = br#"{"error":{"code":403,"message":"sensitive secret row data","errors":[{"reason":"accessDenied"}]}}"#;
        let (report, _hint, code) = classify_rest_error(
            "Readings",
            StatusCode::FORBIDDEN,
            &HeaderMap::new(),
            body,
            Timestamp::from_unix_nanos(1_000_000_000),
        );
        assert!(matches!(
            report.current_context(),
            EntityVerificationError::Refused { .. }
        ));
        assert_eq!(
            code.as_ref().map(ExternalErrorCode::as_str),
            Some("accessDenied")
        );
        assert!(!format!("{report:?}").contains("sensitive secret"));
    }

    #[test]
    fn rest_403_distinguishes_throttling_from_permission_and_parses_retry_after() {
        let now = Timestamp::from_unix_nanos(10_000_000_000);
        let throttle_body = br#"{"error":{"code":403,"errors":[{"reason":"rateLimitExceeded"}]}}"#;
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", "7".parse().expect("header"));
        let (report_403, hint_403, code_403) = classify_rest_error(
            "Readings",
            StatusCode::FORBIDDEN,
            &headers,
            throttle_body,
            now,
        );
        assert!(matches!(
            report_403.current_context(),
            EntityVerificationError::Unavailable { .. }
        ));
        assert_eq!(
            code_403.as_ref().map(ExternalErrorCode::as_str),
            Some("rateLimitExceeded")
        );
        assert!(hint_403.is_none());

        let (report_429, hint_429, code_429) = classify_rest_error(
            "Readings",
            StatusCode::TOO_MANY_REQUESTS,
            &headers,
            throttle_body,
            now,
        );
        assert!(matches!(
            report_429.current_context(),
            EntityVerificationError::Unavailable { .. }
        ));
        assert_eq!(
            code_429.as_ref().map(ExternalErrorCode::as_str),
            Some("rateLimitExceeded")
        );
        assert!(hint_429.is_some());
    }

    #[test]
    fn bolero_bigquery_row_errors_validation_enforces_strict_bounds() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(128)
            .for_each(|bytes: &[u8]| {
                let batch_len = usize::from(bytes.first().copied().unwrap_or(0) % 16);
                let mut errors = Vec::new();
                for chunk in bytes.get(1..).unwrap_or(&[]).as_chunks::<3>().0 {
                    let index = i64::from(i16::from_le_bytes([chunk[0], chunk[1]]));
                    let code = i32::from(chunk[2] % 4);
                    errors.push(RowError {
                        index,
                        code,
                        message: "ignored".into(),
                    });
                }
                if let Some(validated) = validate_row_errors(&errors, batch_len) {
                    assert!(!validated.is_empty());
                    let mut seen = BTreeSet::new();
                    for item in &validated {
                        assert!(item.index < batch_len);
                        assert!(seen.insert(item.index));
                    }
                    // Every input index must have been in bounds.
                    for raw in &errors {
                        assert!(raw.index >= 0 && usize::try_from(raw.index).unwrap() < batch_len);
                    }
                }
            });
    }
}

#[cfg(kani)]
mod kani_proofs {
    use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::RowError;

    use super::validate_row_errors;

    #[kani::proof]
    #[kani::unwind(5)]
    fn validate_row_errors_accepts_only_in_bounds_unique_indices() {
        let batch_len: usize = kani::any();
        kani::assume(batch_len <= 4);
        let idx0: i64 = kani::any();
        let idx1: i64 = kani::any();
        let code0: i32 = kani::any();
        let code1: i32 = kani::any();
        let errors = [
            RowError {
                index: idx0,
                code: code0,
                message: String::new(),
            },
            RowError {
                index: idx1,
                code: code1,
                message: String::new(),
            },
        ];
        let result = validate_row_errors(&errors, batch_len);
        let parsed0 = usize::try_from(idx0).ok().filter(|&i| i < batch_len);
        let parsed1 = usize::try_from(idx1).ok().filter(|&i| i < batch_len);
        if let (Some(u0), Some(u1)) = (parsed0, parsed1) {
            let parsed = result.as_ref().expect("in-bounds indices must succeed");
            if u0 == u1 {
                assert_eq!(parsed.len(), 1);
                assert_eq!(parsed[0].index, u0);
            } else {
                assert_eq!(parsed.len(), 2);
                assert_eq!(parsed[0].index, u0);
                assert_eq!(parsed[1].index, u1);
            }
        } else {
            assert!(result.is_none());
        }
        kani::cover!(
            result.is_some() && idx0 != idx1,
            "two distinct valid indices"
        );
        kani::cover!(
            result.is_some() && idx0 == idx1,
            "duplicate valid index deduplicated"
        );
        kani::cover!(idx0 < 0 && result.is_none(), "negative index rejected");
        kani::cover!(
            parsed0.is_none() && idx0 >= 0 && result.is_none(),
            "out-of-range index rejected"
        );
    }
}
