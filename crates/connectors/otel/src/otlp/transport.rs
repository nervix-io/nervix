//! Sends prepared OpenTelemetry exports over HTTP and gRPC.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The request bytes and their charge during transport, wire encoding and compression,
//!   and the classification of the collector's answer.
//! - **Depends on.** The prepared export, the connector's memory handle, reqwest and tonic.
//! - **Must not know.** How rows become exports, when to retry them, or graph state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "sends prepared OpenTelemetry export requests")
)]

use std::io::Write;

use flate2::{Compression as GzipLevel, write::GzEncoder};
use meticulous::ResultExt as _;
use nervix_connector::{BackoffHint, BackoffHintSource, EmitterWriteResult, HeldBytes, HeldLine};
use nervix_models::OTEL_GRPC_RESPONSE_BYTES;
use otel_prost::bytes::{BufMut as _, Bytes};
use otel_tonic::{
    Code as GrpcCode, Request as GrpcRequest, Status as GrpcStatus,
    client::Grpc as GrpcClient,
    codec::{Codec, CompressionEncoding, DecodeBuf, Decoder, EncodeBuf, Encoder},
    codegen::http::uri::PathAndQuery,
    metadata::MetadataMap,
    transport::Channel,
};
use otel_tonic_types::StatusExt;
use reqwest::{
    Client as HttpClient,
    header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderMap},
};

use super::{
    OtelClient, OtelCompression, OtelExportService, OtelPartialSuccess, OtelTransport,
    OtelTransportOutcome,
    grpc_response::{CollectorStatus, ExportChannel},
    publish_failure,
    refusal::{OtlpAnswer, OtlpStatus},
};

const OTLP_PROTOBUF_CONTENT_TYPE: &str = "application/x-protobuf";

/// Shared transport views keep the original request allocation and its charge alive together.
pub(super) struct TransportBody {
    bytes: Vec<u8>,
    _held: HeldBytes,
}

impl TransportBody {
    pub(super) fn into_bytes(bytes: Vec<u8>, held: Option<HeldBytes>) -> Bytes {
        match held {
            Some(_held) => Bytes::from_owner(Self { bytes, _held }),
            None => Bytes::from(bytes),
        }
    }
}

impl AsRef<[u8]> for TransportBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl OtelClient {
    pub(super) async fn export(
        &self,
        service: OtelExportService,
        body: Bytes,
        buffer_memory: Option<&HeldLine>,
    ) -> OtelTransportOutcome {
        self.transport.export(service, body, buffer_memory).await
    }
}

impl OtelTransport {
    /// Sends one prepared Export request's bytes to `service`, compressed as the client is
    /// configured, and classifies the answer.
    pub(super) async fn export(
        &self,
        service: OtelExportService,
        body: Bytes,
        buffer_memory: Option<&HeldLine>,
    ) -> OtelTransportOutcome {
        match self {
            Self::Grpc {
                channel,
                metadata,
                compression,
            } => Self::export_grpc(channel, metadata, *compression, service, body).await,
            Self::HttpProtobuf {
                client,
                endpoint,
                headers,
                compression,
            } => {
                Self::export_http(
                    client,
                    endpoint,
                    headers,
                    *compression,
                    service,
                    body,
                    buffer_memory,
                )
                .await
            }
        }
    }

    fn grpc_request<T>(value: T, metadata: &MetadataMap) -> GrpcRequest<T> {
        let mut request = GrpcRequest::new(value);
        *request.metadata_mut() = metadata.clone();
        request
    }

    async fn export_grpc(
        channel: &Channel,
        metadata: &MetadataMap,
        compression: OtelCompression,
        service: OtelExportService,
        body: Bytes,
    ) -> OtelTransportOutcome {
        let limit = usize::try_from(OTEL_GRPC_RESPONSE_BYTES)
            .assured("the 4 MiB OTLP response bound fits a supported platform's usize");
        let mut client =
            GrpcClient::new(ExportChannel(channel.clone())).max_decoding_message_size(limit);
        if compression == OtelCompression::Gzip {
            client = client.send_compressed(CompressionEncoding::Gzip);
        }
        // A channel that cannot take a request has not sent it. The failure keeps its cause, so it
        // classifies as an export without an answer and the host retries it.
        if let Err(error) = client.ready().await {
            return Self::grpc_failure(GrpcStatus::from_error(error.into()));
        }
        let exported = client
            .unary(
                Self::grpc_request(body, metadata),
                PathAndQuery::from_static(service.grpc_path()),
                PreparedExportCodec { service },
            )
            .await;
        match exported {
            Ok(response) => OtelTransportOutcome::Accepted(response.into_inner()),
            Err(status) => Self::grpc_failure(status),
        }
    }

    /// Classifies a gRPC export that did not succeed.
    ///
    /// The response adapter marks collector statuses whose codes collide with tonic's local
    /// receive-size failures. Only a local size failure ends the export without an automatic
    /// resend. A transport failure remains retryable, and a collector answer retains its status
    /// code and `RetryInfo` for the declared outcome policy.
    pub(super) fn grpc_failure(status: GrpcStatus) -> OtelTransportOutcome {
        let source = std::error::Error::source(&status);
        let from_collector = source
            .and_then(|source| source.downcast_ref::<CollectorStatus>())
            .is_some();
        if source.is_none()
            && matches!(
                status.code(),
                GrpcCode::OutOfRange | GrpcCode::ResourceExhausted
            )
        {
            return OtelTransportOutcome::OversizedGrpcResponse;
        }
        if source.is_some() && !from_collector {
            return OtelTransportOutcome::Failed(publish_failure(format!(
                "OTEL gRPC export ended without an answer from the receiver: {} ({})",
                status.code(),
                status.message()
            )));
        }
        let retry_delay = status
            .get_details_retry_info()
            .and_then(|info| info.retry_delay);
        let hint = match retry_delay {
            Some(delay) => BackoffHint::new(delay, BackoffHintSource::GrpcRetryInfo),
            None => None,
        };
        OtelTransportOutcome::Answered(OtlpAnswer {
            status: OtlpStatus::Grpc(status.code()),
            hint,
        })
    }

    async fn export_http(
        client: &HttpClient,
        endpoint: &url::Url,
        headers: &HeaderMap,
        compression: OtelCompression,
        service: OtelExportService,
        body: Bytes,
        buffer_memory: Option<&HeldLine>,
    ) -> OtelTransportOutcome {
        let body = match Self::http_body(body, compression, buffer_memory) {
            Ok(body) => body,
            Err(error) => return OtelTransportOutcome::Failed(error),
        };
        let mut url = endpoint.clone();
        let base_path = url.path().trim_end_matches('/');
        url.set_path(&format!("{base_path}/v1/{}", service.http_path()));
        let mut request = client
            .post(url)
            .headers(headers.clone())
            .header(CONTENT_TYPE, OTLP_PROTOBUF_CONTENT_TYPE);
        if compression == OtelCompression::Gzip {
            request = request.header(CONTENT_ENCODING, "gzip");
        }
        let response = match request.body(body).send().await {
            Ok(response) => response,
            Err(error) => {
                return OtelTransportOutcome::Failed(publish_failure(format!(
                    "OTEL HTTP export request failed: {error}"
                )));
            }
        };
        let status = response.status();
        if !status.is_success() {
            // The wait a `Retry-After` asks for, which only a transient answer honours.
            let hint = BackoffHint::retry_after(
                response.headers(),
                nervix_connector::physical_time::actual_utc_now(),
            );
            return OtelTransportOutcome::Answered(OtlpAnswer {
                status: OtlpStatus::Http(status),
                hint,
            });
        }
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                return OtelTransportOutcome::Failed(publish_failure(format!(
                    "failed to read OTEL HTTP response: {error}"
                )));
            }
        };
        match service.decode_response(&body[..]) {
            Ok(partial) => OtelTransportOutcome::Accepted(partial),
            Err(error) => OtelTransportOutcome::Failed(publish_failure(format!(
                "failed to decode OTEL HTTP protobuf response: {error}"
            ))),
        }
    }

    fn http_body(
        body: Bytes,
        compression: OtelCompression,
        buffer_memory: Option<&HeldLine>,
    ) -> EmitterWriteResult<Bytes> {
        if compression == OtelCompression::None {
            return Ok(body);
        }
        let mut encoder = GzEncoder::new(Vec::new(), GzipLevel::default());
        encoder.write_all(&body).map_err(|error| {
            publish_failure(format!("failed to gzip OTEL HTTP request: {error}"))
        })?;
        let compressed = encoder.finish().map_err(|error| {
            publish_failure(format!("failed to finish OTEL HTTP gzip request: {error}"))
        })?;
        let bytes = u64::try_from(compressed.capacity())
            .assured("the compressed request allocation fits u64");
        let held = buffer_memory.map(|line| line.hold(bytes));
        Ok(TransportBody::into_bytes(compressed, held))
    }
}

/// The gRPC codec that sends a prepared Export request's bytes exactly as they were prepared and
/// reads the receiver's response for one export service.
struct PreparedExportCodec {
    service: OtelExportService,
}

impl Codec for PreparedExportCodec {
    type Encode = Bytes;
    type Decode = Option<OtelPartialSuccess>;
    type Encoder = PreparedExportEncoder;
    type Decoder = ExportResponseDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        PreparedExportEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        ExportResponseDecoder {
            service: self.service,
        }
    }
}

/// Writes a prepared request's bytes as the gRPC message, unchanged.
struct PreparedExportEncoder;

impl Encoder for PreparedExportEncoder {
    type Item = Bytes;
    type Error = GrpcStatus;

    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), GrpcStatus> {
        dst.put_slice(&item);
        Ok(())
    }
}

/// Reads the receiver's Export response for one service.
struct ExportResponseDecoder {
    service: OtelExportService,
}

impl Decoder for ExportResponseDecoder {
    type Item = Option<OtelPartialSuccess>;
    type Error = GrpcStatus;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, GrpcStatus> {
        match self.service.decode_response(src) {
            Ok(partial_success) => Ok(Some(partial_success)),
            // A response that cannot be read says nothing about whether the export was accepted,
            // so the status keeps the decode error as its ingestor and classifies as no answer.
            Err(error) => Err(GrpcStatus::from_error(Box::new(error))),
        }
    }
}
