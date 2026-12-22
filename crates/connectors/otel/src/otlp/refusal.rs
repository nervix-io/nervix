//! What an OTLP receiver's answer other than success settles for the Export request it answers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The status a receiver answered with over either transport and the wait it asked
//!   for, the status's outcome under the OTEL emitters' declared status table, the rejection of a
//!   refused request's one record, the division of a refused request of several records into one
//!   Export request for each record, and the misconfiguration a `413` for several records names.
//! - **Depends on.** The connector contract, the declared OTLP status table, the OTLP protocol
//!   messages and their protobuf encoding, and the parent module's Export requests and failures.
//! - **Must not know.** The host's retained requests, retries, runtime batches, or another
//!   connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{fmt, num::NonZeroUsize};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BackoffHint, EmitterRecordId, EmitterWriteError, HeldLine, RejectedEmitterMember,
    RowRequestDivision, RowRequestPart,
};
use nervix_models::{
    ConnectorOutcome, ExternalErrorCode, ExternalResponseCode, OTEL_EXPORT_STATUS_CODES,
    PayloadSizeLimit, Timestamp,
};
use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
        trace::v1::ExportTraceServiceRequest,
    },
    metrics::v1::metric,
};
use otel_prost::Message as _;
use reqwest::StatusCode;
use thiserror::Error;
use tonic::Code as GrpcCode;
use tracing::debug;

use super::{OtelExportRequest, OtelExportService, OtlpEncoder, request_memory::RequestMemory};

/// A status other than success an OTLP receiver answered an Export request with, and the wait its
/// answer asked for, if it asked for one.
#[derive(Debug)]
pub(super) struct OtlpAnswer {
    pub(super) status: OtlpStatus,
    pub(super) hint: Option<BackoffHint>,
}

/// A status an OTLP receiver answered an Export request with, in the code space of the transport
/// that carried it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OtlpStatus {
    Http(StatusCode),
    Grpc(GrpcCode),
}

impl OtlpStatus {
    /// The status as `error.external_code` holds it and the OTEL emitters declare outcomes for it:
    /// an HTTP status's three digits, such as `400`, or a gRPC status code's decimal number, such
    /// as `3` for `INVALID_ARGUMENT`, which is how each transport carries it.
    pub(super) fn number(self) -> u32 {
        match self {
            Self::Http(status) => u32::from(status.as_u16()),
            Self::Grpc(code) => {
                u32::try_from(i32::from(code)).assured("tonic's gRPC status codes run from 0 to 16")
            }
        }
    }

    pub(super) fn external_code(self) -> Option<ExternalErrorCode> {
        ExternalErrorCode::new(self.number().to_string())
    }

    /// What the status says of the request: the outcome the OTEL emitters declare for it in
    /// [`OTEL_EXPORT_STATUS_CODES`], and for a status they name nowhere, a transient failure when
    /// it is an HTTP server error and a misconfiguration otherwise.
    pub(super) fn outcome(self) -> ConnectorOutcome {
        let answer = ExternalResponseCode::Number(self.number());
        if let Some(declared) = OTEL_EXPORT_STATUS_CODES.outcome_of(answer) {
            return declared;
        }
        match self {
            Self::Http(status) if status.is_server_error() => ConnectorOutcome::Transient,
            Self::Http(_) | Self::Grpc(_) => ConnectorOutcome::Misconfiguration,
        }
    }

    /// Whether the receiver says the request is larger than it takes.
    pub(super) fn is_too_large(self) -> bool {
        self == Self::Http(StatusCode::PAYLOAD_TOO_LARGE)
    }
}

/// The status as an OTEL message names it, such as `HTTP 400 Bad Request` or `gRPC status 3 (Client
/// specified an invalid argument)`.
impl fmt::Display for OtlpStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(status) => write!(formatter, "HTTP {status}"),
            Self::Grpc(code) => write!(formatter, "gRPC status {} ({code})", self.number()),
        }
    }
}

/// An answer other than success that ends the write it answers, holding the status the receiver
/// answered with: the receiver asks for the request again, or refuses it in a way no resend
/// changes.
#[derive(Debug, Error)]
pub(super) enum OtlpAnswerError {
    #[error("OTEL HTTP export returned status {status}")]
    HttpRetry { status: StatusCode },
    #[error("OTEL gRPC export failed with {code}")]
    GrpcRetry { code: GrpcCode },
    #[error("OTEL HTTP export returned non-retryable status {status}")]
    HttpRefused { status: StatusCode },
    #[error("OTEL gRPC export failed with non-retryable {code}")]
    GrpcRefused { code: GrpcCode },
    /// A `413` for a request of `members` records: the emitter's requests are larger than the
    /// receiver takes in one request.
    #[error(
        "OTEL HTTP export of {members} records returned non-retryable status {}: the receiver \
         takes less than BATCH MAX SIZE {max_size} in one request",
        StatusCode::PAYLOAD_TOO_LARGE
    )]
    TooLarge {
        members: NonZeroUsize,
        max_size: PayloadSizeLimit,
    },
}

impl OtlpAnswerError {
    /// The receiver asks for the request again: what `status` says when its outcome is transient.
    fn transient(status: OtlpStatus) -> Self {
        match status {
            OtlpStatus::Http(status) => Self::HttpRetry { status },
            OtlpStatus::Grpc(code) => Self::GrpcRetry { code },
        }
    }

    /// The receiver refuses the request as the emitter is configured: what `status` says when
    /// its outcome is a misconfiguration.
    fn misconfiguration(status: OtlpStatus) -> Self {
        match status {
            OtlpStatus::Http(status) => Self::HttpRefused { status },
            OtlpStatus::Grpc(code) => Self::GrpcRefused { code },
        }
    }

    /// The failure the host retries on its declared backoff, or once the wait the receiver asked
    /// for, `hint`, has passed. The answer stays beneath it, and its rendering is the description
    /// the host shows as the emitter's transient error.
    fn retried(self, hint: Option<BackoffHint>) -> Report<EmitterWriteError> {
        let answer = Report::new(self);
        let description = format!("{answer:#}");
        let failure = answer
            .change_context(EmitterWriteError::Publish {
                connector: OtlpEncoder::connector_name(),
            })
            .attach_printable(description);
        match hint {
            Some(hint) => failure.attach(hint),
            None => failure,
        }
    }

    /// The misconfiguration no resend of the same request changes. The answer stays beneath it,
    /// and its rendering is the description the host shows as the emitter's misconfiguration.
    fn misconfigured(self) -> Report<EmitterWriteError> {
        let answer = Report::new(self);
        let description = format!("{answer:#}");
        answer
            .change_context(EmitterWriteError::Misconfigured {
                connector: OtlpEncoder::connector_name(),
            })
            .attach_printable(description)
    }
}

/// `failure` keeping the status the receiver answered with, so an export the emitter gives up on
/// names it as `error.external_code`.
fn answered(failure: Report<EmitterWriteError>, status: OtlpStatus) -> Report<EmitterWriteError> {
    match status.external_code() {
        Some(code) => failure.attach(code),
        None => failure,
    }
}

impl OtlpEncoder {
    /// What the receiver's answer `answer`, a status other than success, settles for `export`.
    pub(super) fn settle(&self, export: RefusedExport<'_>, answer: OtlpAnswer) -> SettledExport {
        let OtlpAnswer { status, hint } = answer;
        match status.outcome() {
            ConnectorOutcome::RecordRejection => {
                if export.members == NonZeroUsize::MIN {
                    let message = format!("OTEL receiver rejected the request with {status}");
                    let rejected = if status.is_too_large() {
                        RejectedEmitterMember::over_destination_limit(
                            export.id,
                            export.occurred_at,
                            message,
                            status.external_code(),
                        )
                    } else {
                        RejectedEmitterMember::external(
                            export.id,
                            export.occurred_at,
                            message,
                            status.external_code(),
                        )
                    };
                    return SettledExport::Rejected(rejected);
                }
                if status.is_too_large() {
                    let answer = OtlpAnswerError::TooLarge {
                        members: export.members,
                        max_size: self.batch_max_size,
                    };
                    return SettledExport::Failed(answered(answer.misconfigured(), status));
                }
                debug!(
                    records = export.members.get(),
                    %status,
                    "OTEL receiver refused an Export request as a whole; sending each record alone"
                );
                SettledExport::Divided(self.service.divide(
                    export.id,
                    export.body,
                    self.buffer_memory.as_ref(),
                ))
            }
            ConnectorOutcome::Transient => {
                let failure = OtlpAnswerError::transient(status).retried(hint);
                SettledExport::Failed(answered(failure, status))
            }
            ConnectorOutcome::Misconfiguration => {
                let failure = OtlpAnswerError::misconfiguration(status).misconfigured();
                SettledExport::Failed(answered(failure, status))
            }
        }
    }
}

/// An Export request a receiver answered with a status other than success.
pub(super) struct RefusedExport<'body> {
    pub(super) id: EmitterRecordId,
    /// How many records the request carries.
    pub(super) members: NonZeroUsize,
    /// Exactly the bytes the request was sent with.
    pub(super) body: &'body [u8],
    pub(super) occurred_at: Timestamp,
}

/// What an answer other than success settles for the request it answers.
pub(super) enum SettledExport {
    /// The request's one record is rejected, and the write goes on.
    Rejected(RejectedEmitterMember<EmitterRecordId>),
    /// The request is divided into one request for each of its records, which ends the write.
    Divided(RowRequestDivision),
    /// The write ends, leaving the request unanswered.
    Failed(Report<EmitterWriteError>),
}

impl OtelExportService {
    /// The Export request whose exact bytes are `body`, read as this service's request.
    pub(super) fn decode_request(
        self,
        body: &[u8],
    ) -> Result<OtelExportRequest, otel_prost::DecodeError> {
        match self {
            Self::Logs => ExportLogsServiceRequest::decode(body).map(OtelExportRequest::Logs),
            Self::Traces => ExportTraceServiceRequest::decode(body).map(OtelExportRequest::Traces),
            Self::Metrics => {
                ExportMetricsServiceRequest::decode(body).map(OtelExportRequest::Metrics)
            }
        }
    }

    /// Divides the request `id`, whose bytes are `body`, into one Export request for each record
    /// it carries, in the order it carries them: each with the request's resource and scope, and
    /// with its record exactly as the request carried it, observed time included.
    pub(super) fn divide(
        self,
        id: EmitterRecordId,
        body: &[u8],
        buffer_memory: Option<&HeldLine>,
    ) -> RowRequestDivision {
        let request = self.decode_request(body).assured(
            "the host hands back exactly the bytes an OTEL emitter of this signal encoded from \
             one Export request",
        );
        let _decoded = request.hold_allocations(buffer_memory);
        let records = request.record_count();
        let mut parts = Vec::with_capacity(records);
        let mut encoded = RequestMemory::new(buffer_memory);
        for record in 0..records {
            let end = record
                .checked_add(1)
                .verified("the record is below the request's record count");
            let part = request.members(record..end);
            let _held_part = part.hold_allocations(buffer_memory);
            let body = part.encode_to_vec();
            encoded.add(body.capacity());
            parts.push(RowRequestPart {
                members: NonZeroUsize::MIN,
                body,
            });
        }
        RowRequestDivision { id, parts }
    }
}

impl OtelExportRequest {
    /// How many records the request carries: its log records, its spans, or the data points of
    /// its one metric.
    fn record_count(&self) -> usize {
        match self {
            Self::Logs(request) => {
                let resource = request
                    .resource_logs
                    .first()
                    .assured("the OTEL logs request constructor always installs one resource");
                let scope = resource
                    .scope_logs
                    .first()
                    .assured("the OTEL logs request constructor always installs one scope");
                scope.log_records.len()
            }
            Self::Traces(request) => {
                let resource = request
                    .resource_spans
                    .first()
                    .assured("the OTEL trace request constructor always installs one resource");
                let scope = resource
                    .scope_spans
                    .first()
                    .assured("the OTEL trace request constructor always installs one scope");
                scope.spans.len()
            }
            Self::Metrics(request) => {
                let resource = request
                    .resource_metrics
                    .first()
                    .assured("the OTEL metric request constructor always installs one resource");
                let scope = resource
                    .scope_metrics
                    .first()
                    .assured("the OTEL metric request constructor always installs one scope");
                let metric = scope
                    .metrics
                    .first()
                    .assured("the OTEL metric request constructor always installs one metric");
                let data = metric
                    .data
                    .as_ref()
                    .assured("the OTEL metric request constructor always installs metric data");
                let data_points = match data {
                    metric::Data::Gauge(gauge) => Some(gauge.data_points.len()),
                    metric::Data::Sum(sum) => Some(sum.data_points.len()),
                    metric::Data::Histogram(histogram) => Some(histogram.data_points.len()),
                    _ => None,
                };
                data_points.assured(
                    "the OTEL metric constructor builds only gauge, sum, or histogram data",
                )
            }
        }
    }
}
