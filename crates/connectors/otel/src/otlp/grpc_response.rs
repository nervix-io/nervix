//! Identifies collector gRPC statuses before tonic's local response decoder can use the same code.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The provenance of a collector's gRPC status in response headers or trailers.
//! - **Depends on.** Tonic's maintained HTTP body, status and transport services.
//! - **Must not know.** Export records, retries, source rows or graph decisions.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{FutureExt as _, future::Map};
use http_body::{Body as HttpBody, Frame, SizeHint};
use otel_prost::bytes::Bytes;
use otel_tonic::{
    Code as GrpcCode, Status as GrpcStatus,
    body::Body as GrpcBody,
    codegen::{
        Service,
        http::{HeaderMap, Request, Response},
    },
    transport::{Channel, Error as TransportError},
};
use thiserror::Error;

/// A status actually sent by the collector. Tonic otherwise gives a local receive-size refusal
/// and an equally coded collector answer the same source-free `Status`.
#[derive(Debug, Error)]
#[error("collector answered {status}")]
pub(super) struct CollectorStatus {
    #[source]
    status: GrpcStatus,
}

impl CollectorStatus {
    pub(super) fn marked(status: GrpcStatus) -> GrpcStatus {
        GrpcStatus::from_error(Box::new(Self { status }))
    }

    fn collides_with_local_limit(code: GrpcCode) -> bool {
        matches!(code, GrpcCode::OutOfRange | GrpcCode::ResourceExhausted)
    }
}

/// Delegates every request unchanged while preserving provenance of the two status codes tonic
/// also uses for local response-size errors.
pub(super) struct ExportChannel(pub Channel);

type GrpcResponse = Response<GrpcBody>;
type MarkedResponse = Response<MarkedBody>;
type ChannelResult = Result<GrpcResponse, TransportError>;

impl Service<Request<GrpcBody>> for ExportChannel {
    type Response = MarkedResponse;
    type Error = GrpcStatus;
    type Future = Map<
        <Channel as Service<Request<GrpcBody>>>::Future,
        fn(ChannelResult) -> Result<MarkedResponse, GrpcStatus>,
    >;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0
            .poll_ready(cx)
            .map_err(|error| GrpcStatus::from_error(Box::new(error)))
    }

    fn call(&mut self, request: Request<GrpcBody>) -> Self::Future {
        let map: fn(ChannelResult) -> Result<MarkedResponse, GrpcStatus> = mark_response;
        self.0.call(request).map(map)
    }
}

fn mark_response(result: ChannelResult) -> Result<MarkedResponse, GrpcStatus> {
    let response = result.map_err(|error| GrpcStatus::from_error(Box::new(error)))?;
    if let Some(status) = colliding_collector_status(response.headers()) {
        return Err(CollectorStatus::marked(status));
    }
    Ok(response.map(|body| MarkedBody { body }))
}

fn colliding_collector_status(headers: &HeaderMap) -> Option<GrpcStatus> {
    let code = headers
        .get("grpc-status")
        .map(|value| GrpcCode::from_bytes(value.as_bytes()))?;
    if !CollectorStatus::collides_with_local_limit(code) {
        return None;
    }
    GrpcStatus::from_header_map(headers)
}

/// A gRPC trailer carrying a collector status is already parsed by tonic's status parser. Only
/// colliding errors become typed body errors; other frames and trailers pass through unchanged.
pub(super) struct MarkedBody {
    body: GrpcBody,
}

impl HttpBody for MarkedBody {
    type Data = Bytes;
    type Error = GrpcStatus;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.body).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                let trailers = match frame.into_trailers() {
                    Ok(trailers) => trailers,
                    Err(frame) => return Poll::Ready(Some(Ok(frame))),
                };
                if let Some(status) = colliding_collector_status(&trailers) {
                    return Poll::Ready(Some(Err(CollectorStatus::marked(status))));
                }
                Poll::Ready(Some(Ok(Frame::trailers(trailers))))
            }
            other => other,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}
