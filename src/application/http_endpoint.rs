//! The HTTP and HTTPS listener that feeds configured endpoints.
//!
//! Layer: edges.
//!
//! - **Owns.** Endpoint request routing, the WebSocket upgrade, reading the metadata and the UTF-8
//!   header values of a request and a WebSocket frame, and the responses an endpoint returns to a
//!   client.
//! - **Depends on.** The runtime's endpoint dispatch and its signaling protocols.
//! - **Must not know.** Transactions, scheduling or how an ingested payload is processed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{convert::Infallible, net::SocketAddr, time::Duration};

use arch_into::ArchInto as _;
use error_stack::Report;
use http_body_util::{Either, Empty, Full};
use hyper::{
    Method, Request as HyperRequest, Response as HyperResponse, StatusCode,
    body::{Bytes, Incoming as HyperIncoming},
    header::{
        ALLOW, CONNECTION, HOST, RETRY_AFTER, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY,
        SEC_WEBSOCKET_VERSION, UPGRADE,
    },
    upgrade,
};
use hyper_util::rt::TokioIo;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    IngestMessageHeaders, IngestMetadataRow, IngestRowHeaders, RetainedIngestHeaders,
    WebsocketDataFrame, WebsocketSignalingDelivery, WebsocketSignalingHost,
};
use nervix_connector_websockets::{
    WebsocketSessionSocket, WebsocketSignalingError, WebsocketSignalingSession,
};
use nervix_models::EndpointType;
use nervix_primitives::{
    sync::{Arc, CancellationToken},
    task::JoinSet,
    time::Instant,
};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::derive_accept_key,
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};
use tracing::warn;

use super::{
    listener_io::{OwedAnswers, http_service_fn},
    listener_settings::ListenerSettings,
    node_initialization::NodeInitialization,
    public_listener::PublicListener,
    service_tasks::ServiceTasks,
    tls::HttpsListenerCertificates,
};
use crate::runtime::{
    EndpointDispatchOutcome, EndpointFramePause, EndpointPayload, EndpointRequestOutcome,
    EndpointRequestReply, EndpointResolution, HttpEndpointRequestMetadata, ResolvedEndpointRoute,
    Runtime, WebsocketsEndpointFrameMetadata,
};

type EndpointResponseBody = Either<Empty<Bytes>, Full<Bytes>>;

fn empty_body() -> Empty<Bytes> {
    Empty::new()
}

pub(in crate::application) fn response_with_status(
    status: StatusCode,
) -> HyperResponse<Empty<Bytes>> {
    HyperResponse::builder()
        .status(status)
        .body(empty_body())
        .assured(
            "the status and header values are typed constants or generated ASCII, which the http \
             builder always accepts",
        )
}

fn endpoint_rejection_response(retry_after: Option<Duration>) -> HyperResponse<Empty<Bytes>> {
    let mut response = HyperResponse::builder().status(StatusCode::SERVICE_UNAVAILABLE);
    if let Some(retry_after) = retry_after {
        // `Retry-After` is whole seconds, so a sub-second remainder rounds the wait up.
        let seconds = retry_after
            .as_secs()
            .checked_add(u64::from(retry_after.subsec_nanos() > 0))
            .assured("a Duration's whole seconds leave room for the rounding increment");
        response = response.header(RETRY_AFTER, seconds.to_string());
    }
    response.body(empty_body()).assured(
        "the status and header values are typed constants or generated ASCII, which the http \
         builder always accepts",
    )
}

fn endpoint_dispatch_response(
    outcome: EndpointDispatchOutcome,
) -> HyperResponse<EndpointResponseBody> {
    let reply = match outcome {
        EndpointDispatchOutcome::Ack(reply) => reply,
        EndpointDispatchOutcome::NoAck(admission) if admission.interrupted => {
            EndpointRequestReply {
                outcome: EndpointRequestOutcome::Interrupted,
                retry_after: None,
            }
        }
        EndpointDispatchOutcome::NoAck(admission) => {
            let response = if admission.is_accepted() {
                response_with_status(StatusCode::ACCEPTED)
            } else {
                endpoint_rejection_response(admission.retry_after)
            };
            return response.map(Either::Left);
        }
    };
    let status = match reply.outcome {
        EndpointRequestOutcome::Completed => StatusCode::OK,
        EndpointRequestOutcome::Refused(_) => StatusCode::BAD_REQUEST,
        EndpointRequestOutcome::NotAdmitted(_)
        | EndpointRequestOutcome::ProcessingFailed(_)
        | EndpointRequestOutcome::Interrupted => StatusCode::SERVICE_UNAVAILABLE,
    };
    let mut response = response_with_bytes(status, reply.body(), "application/json");
    if status == StatusCode::SERVICE_UNAVAILABLE {
        let rejection = endpoint_rejection_response(reply.retry_after);
        if let Some(value) = rejection.headers().get(RETRY_AFTER) {
            response.headers_mut().insert(RETRY_AFTER, value.clone());
        }
    }
    response.map(Either::Right)
}

pub(in crate::application) fn response_with_bytes(
    status: StatusCode,
    body: impl Into<Bytes>,
    content_type: &'static str,
) -> HyperResponse<Full<Bytes>> {
    HyperResponse::builder()
        .status(status)
        .header(hyper::header::CONTENT_TYPE, content_type)
        .body(Full::new(body.into()))
        .assured(
            "the status and header values are typed constants or generated ASCII, which the http \
             builder always accepts",
        )
}

pub(in crate::application) fn text_response(
    status: StatusCode,
    body: impl Into<Bytes>,
) -> HyperResponse<Full<Bytes>> {
    response_with_bytes(status, body, "text/plain; charset=utf-8")
}

fn prometheus_exposition_response(
    method: &Method,
    registry: &nervix_connector_prometheus::PrometheusExpositionRegistry,
) -> HyperResponse<EndpointResponseBody> {
    if method != Method::GET {
        let mut response = response_with_status(StatusCode::METHOD_NOT_ALLOWED);
        response
            .headers_mut()
            .insert(ALLOW, hyper::header::HeaderValue::from_static("GET"));
        return response.map(Either::Left);
    }

    let families = registry.gather();
    let body = match prometheus::TextEncoder::new().encode_to_string(&families) {
        Ok(body) => body,
        Err(error) => {
            warn!(%error, "failed to encode Prometheus endpoint exposition");
            return response_with_status(StatusCode::INTERNAL_SERVER_ERROR).map(Either::Left);
        }
    };
    response_with_bytes(
        StatusCode::OK,
        body,
        "text/plain; version=0.0.4; charset=utf-8",
    )
    .map(Either::Right)
}

fn header_contains_token(value: &hyper::header::HeaderValue, expected: &str) -> bool {
    value.to_str().ok().is_some_and(|raw| {
        raw.split(',')
            .any(|part| part.trim().eq_ignore_ascii_case(expected))
    })
}

/// The WebSocket configuration of an endpoint session: incoming frames and messages within their
/// declared bounds, and writes that collect up to the declared write buffer and hold at most one
/// more message of the declared message size.
fn endpoint_websocket_config(settings: &ListenerSettings) -> WebSocketConfig {
    WebSocketConfig {
        max_message_size: Some(
            usize::try_from(settings.websocket_message_bytes().as_u64())
                .assured("WebSocket size-setting validation checks usize representation"),
        ),
        max_frame_size: Some(
            usize::try_from(settings.websocket_frame_bytes().as_u64())
                .assured("WebSocket size-setting validation checks usize representation"),
        ),
        write_buffer_size: usize::try_from(settings.websocket_write_buffer_bytes().as_u64())
            .assured("WebSocket size-setting validation checks usize representation"),
        max_write_buffer_size: settings.endpoint_websocket_write_capacity(),
        // RFC 6455 section 5.1: a server closes the connection on an unmasked client frame.
        accept_unmasked_frames: false,
        ..WebSocketConfig::default()
    }
}

pub(in crate::application) fn is_websocket_upgrade_request(
    request: &HyperRequest<HyperIncoming>,
) -> bool {
    request.method() == Method::GET
        && request
            .headers()
            .get(CONNECTION)
            .is_some_and(|value| header_contains_token(value, "upgrade"))
        && request
            .headers()
            .get(UPGRADE)
            .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket"))
        && request
            .headers()
            .get(SEC_WEBSOCKET_VERSION)
            .is_some_and(|value| value.as_bytes() == b"13")
}

/// One server-side WebSocket connection, which serves its session and hands every data frame it
/// dispatches the route it selected when it opened, the snapshot of its upgrade request's headers,
/// the peer that opened it and the path its upgrade request named.
struct EndpointWebsocketConnection {
    route: ResolvedEndpointRoute,
    headers: Arc<RetainedIngestHeaders>,
    remote_addr: SocketAddr,
    path: String,
    /// The client is owed a frame's outcome while the route's ingestors decide it.
    answers: OwedAnswers,
}

impl EndpointWebsocketConnection {
    /// Dispatches `frame` to the ingestors bound to the connection's route, each reading the frame's
    /// metadata and the connection's headers.
    async fn dispatch(
        &self,
        runtime: &Runtime,
        frame: &WebsocketDataFrame,
        received_at: Instant,
        shutdown: &CancellationToken,
        pause: Option<&EndpointFramePause>,
    ) -> EndpointDispatchOutcome {
        let metadata = WebsocketsEndpointFrameMetadata {
            payload_bytes: frame.payload().len(),
            frame_type: frame.frame_type(),
            remote_addr: self.remote_addr,
            path: &self.path,
        };
        let row = IngestMetadataRow {
            fields: &metadata,
            headers: IngestRowHeaders::Shared(&self.headers),
            position: None,
        };
        self.route
            .dispatch_received(
                runtime,
                EndpointPayload {
                    bytes: frame.payload(),
                    metadata: row,
                    received_at,
                },
                shutdown,
                pause,
            )
            .await
    }

    /// Serves the connection once its upgrade completes: runs the route's signaling protocol when
    /// it has one, then dispatches every data frame until the client closes the connection, a
    /// reply cannot be sent or the node shuts down.
    async fn serve(
        self,
        runtime: Runtime,
        on_upgrade: upgrade::OnUpgrade,
        host: String,
        shutdown: CancellationToken,
        settings: super::listener_settings::ListenerSettings,
    ) {
        let upgraded = nervix_primitives::select! {
            _ = shutdown.cancelled() => return,
            upgraded = on_upgrade => upgraded,
        };
        let upgraded = match upgraded {
            Ok(upgraded) => upgraded,
            Err(error) => {
                warn!(
                    error = %error,
                    host,
                    path = self.path.as_str(),
                    "http upgrade failed"
                );
                return;
            }
        };
        let io = TokioIo::new(upgraded);
        let config = endpoint_websocket_config(&settings);
        let mut websocket = WebSocketStream::from_raw_socket(io, Role::Server, Some(config)).await;
        let mut websocket = WebsocketSessionSocket::new(&mut websocket);

        let intake = EndpointWebsocketIntake {
            runtime: &runtime,
            connection: &self,
            shutdown: &shutdown,
            held_frames: runtime
                .executor()
                .held_memory()
                .line(nervix_models::HeldMemoryHolder::Ingest),
        };
        if let Some(protocol) = self.route.signaling_protocol() {
            let session = WebsocketSignalingSession::new(protocol.clone());
            let signaling_host = WebsocketSignalingHost::new(&intake);
            let session_result = nervix_primitives::select! {
                _ = shutdown.cancelled() => return,
                result = session.run_on_socket(&mut websocket, &signaling_host) => result,
            };
            if let Err(error) = session_result {
                if let WebsocketSignalingError::Ended = error.current_context() {
                    return;
                }
                warn!(
                    error = %format_args!("{error:#}"),
                    host,
                    path = self.path.as_str(),
                    "websocket signaling failed"
                );
                return;
            }
        }

        loop {
            nervix_primitives::task::consume_budget().await;
            let message = nervix_primitives::select! {
                _ = shutdown.cancelled() => break,
                message = websocket.next() => message,
            };
            let Some(message) = message else {
                break;
            };
            let frame = match message {
                Ok(Message::Text(text)) => WebsocketDataFrame::Text(text),
                Ok(Message::Binary(bytes)) => WebsocketDataFrame::Binary(bytes),
                Ok(Message::Ping(payload)) => {
                    if websocket.send(Message::Pong(payload)).await.is_err() {
                        break;
                    }
                    continue;
                }
                Ok(Message::Close(_)) => break,
                Ok(Message::Pong(_)) | Ok(Message::Frame(_)) => continue,
                Err(error) => {
                    warn!(
                        error = %error,
                        host,
                        path = self.path.as_str(),
                        "websocket session failed"
                    );
                    break;
                }
            };
            match intake.respond(frame, &mut websocket).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    warn!(
                        error = %format_args!("{error:#}"),
                        host,
                        path = self.path.as_str(),
                        "websocket data response failed"
                    );
                    break;
                }
            }
        }
    }
}

/// Delivers and answers data frames on a server-side endpoint throughout the connection.
struct EndpointWebsocketIntake<'a> {
    runtime: &'a Runtime,
    connection: &'a EndpointWebsocketConnection,
    shutdown: &'a CancellationToken,
    /// The node's line for ingest, resolved when the connection was upgraded: each frame counts in
    /// it as a payload the endpoint holds before decoding.
    held_frames: nervix_execution::HeldLine,
}

impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send>
    WebsocketSignalingDelivery<WebsocketSessionSocket<'_, S>, WebsocketSignalingError>
    for EndpointWebsocketIntake<'_>
{
    async fn deliver_data(
        &self,
        frame: WebsocketDataFrame,
        websocket: &mut WebsocketSessionSocket<'_, S>,
    ) -> error_stack::Result<(), WebsocketSignalingError> {
        if self.respond(frame, websocket).await? {
            return Ok(());
        }
        Err(error_stack::Report::new(WebsocketSignalingError::Ended))
    }
}

enum EndpointFrameOutcome {
    Dispatched(EndpointDispatchOutcome),
    ConnectionEnded,
    FrameAlreadyWaiting,
}

impl EndpointWebsocketIntake<'_> {
    /// Delivers one data frame and answers it, and returns whether the connection goes on. A frame
    /// no ingestor takes closes it, also while the connection still signals: without a per-frame
    /// answer, closing is the only way its client learns to send the frame again.
    async fn respond<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        &self,
        frame: WebsocketDataFrame,
        websocket: &mut WebsocketSessionSocket<'_, S>,
    ) -> error_stack::Result<bool, WebsocketSignalingError> {
        let answer = self.dispatch_and_reply(&frame, websocket);
        Self::await_frame_answer(&frame, &self.held_frames, answer).await
    }

    /// Counts the frame from before dispatch until its answer has been sent or the wait ends.
    async fn await_frame_answer(
        frame: &WebsocketDataFrame,
        held_frames: &nervix_execution::HeldLine,
        answer: impl Future<Output = error_stack::Result<bool, WebsocketSignalingError>>,
    ) -> error_stack::Result<bool, WebsocketSignalingError> {
        let payload_bytes: u64 = frame.payload().len().arch_into();
        let _held = held_frames.hold(payload_bytes);
        answer.await
    }

    async fn dispatch_and_reply<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        &self,
        frame: &WebsocketDataFrame,
        websocket: &mut WebsocketSessionSocket<'_, S>,
    ) -> error_stack::Result<bool, WebsocketSignalingError> {
        let received_at = websocket
            .take_deferred_arrival()
            .unwrap_or_else(Instant::now);
        // From the frame's arrival until its outcome, the client waits on the node, not idly, as
        // the sender of a request does.
        let outcome = {
            let decision = std::pin::pin!(self.decide(frame, received_at, websocket));
            self.connection.answers.owe_until_ready(decision).await?
        };
        let reply = match outcome {
            EndpointFrameOutcome::ConnectionEnded => return Ok(false),
            EndpointFrameOutcome::FrameAlreadyWaiting => Some(Self::retry_close()),
            EndpointFrameOutcome::Dispatched(outcome) if outcome.pause_buffer_full() => {
                Some(Self::retry_close())
            }
            EndpointFrameOutcome::Dispatched(outcome) => self
                .reply(outcome)
                .or_else(|| (!outcome.is_accepted()).then(Self::retry_close)),
        };
        let Some(reply) = reply else {
            return Ok(true);
        };
        let closing = matches!(reply, Message::Close(_));
        websocket.send(reply).await?;
        Ok(!closing)
    }

    /// Dispatches one data frame, and returns what became of it.
    async fn decide<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        &self,
        frame: &WebsocketDataFrame,
        received_at: Instant,
        websocket: &mut WebsocketSessionSocket<'_, S>,
    ) -> error_stack::Result<EndpointFrameOutcome, WebsocketSignalingError> {
        if self.connection.route.holds_frames_in_a_pause() {
            return self
                .dispatch_until_reply_or_close(frame, received_at, websocket)
                .await;
        }
        let outcome = self
            .connection
            .dispatch(self.runtime, frame, received_at, self.shutdown, None)
            .await;
        Ok(EndpointFrameOutcome::Dispatched(outcome))
    }

    /// Reads for peer closure only after a frame is buffered. If another data frame arrives while
    /// every ingestor still holds the first, the first is called off: dropping dispatch removes it
    /// before the socket closes. Once an ingestor took the first frame, the other stays in serial
    /// order behind it.
    async fn dispatch_until_reply_or_close<
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    >(
        &self,
        frame: &WebsocketDataFrame,
        received_at: Instant,
        websocket: &mut WebsocketSessionSocket<'_, S>,
    ) -> error_stack::Result<EndpointFrameOutcome, WebsocketSignalingError> {
        let pause = EndpointFramePause::default();
        let dispatch = self.connection.dispatch(
            self.runtime,
            frame,
            received_at,
            self.shutdown,
            Some(&pause),
        );
        let mut dispatch = std::pin::pin!(dispatch);
        nervix_primitives::select! {
            biased;
            outcome = &mut dispatch => return Ok(EndpointFrameOutcome::Dispatched(outcome)),
            () = pause.wait_until_buffered() => {}
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let message = nervix_primitives::select! {
                biased;
                outcome = &mut dispatch => return Ok(EndpointFrameOutcome::Dispatched(outcome)),
                message = websocket.next() => message,
            };
            match message {
                None | Some(Ok(Message::Close(_))) => {
                    return Ok(EndpointFrameOutcome::ConnectionEnded);
                }
                Some(Ok(message @ (Message::Text(_) | Message::Binary(_)))) => {
                    if pause.call_off() {
                        return Ok(EndpointFrameOutcome::FrameAlreadyWaiting);
                    }
                    websocket.put_back(message, Instant::now());
                    return Ok(EndpointFrameOutcome::Dispatched(dispatch.await));
                }
                Some(Ok(Message::Ping(payload))) => {
                    let sent = nervix_primitives::select! {
                        biased;
                        outcome = &mut dispatch => return Ok(EndpointFrameOutcome::Dispatched(outcome)),
                        sent = websocket.send(Message::Pong(payload)) => sent,
                    };
                    sent?;
                }
                Some(Ok(Message::Pong(_) | Message::Frame(_))) => {}
                Some(Err(error)) => {
                    return Err(error_stack::Report::new(WebsocketSignalingError::Receive(
                        Box::new(error),
                    )));
                }
            }
        }
    }

    fn retry_close() -> Message {
        Message::Close(Some(CloseFrame {
            code: CloseCode::Again,
            reason: "Try Again Later".into(),
        }))
    }

    fn reply(&self, outcome: EndpointDispatchOutcome) -> Option<Message> {
        let reply = outcome.acknowledgement()?;
        let Some(protocol) = self.connection.route.signaling_protocol() else {
            warn!(
                "the selected endpoint route cannot encode its acknowledgement without a \
                 signaling protocol"
            );
            return Some(Message::Close(Some(CloseFrame {
                code: CloseCode::Error,
                reason: "acknowledgement protocol unavailable".into(),
            })));
        };
        match protocol.encode_acknowledgement(reply.value()) {
            Ok(frame) => Some(frame),
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "failed to encode an endpoint acknowledgement");
                Some(Message::Close(Some(CloseFrame {
                    code: CloseCode::Error,
                    reason: "acknowledgement encoding failed".into(),
                })))
            }
        }
    }
}

/// The headers of one borrowed request, skipping values that are not UTF-8.
struct HyperRequestHeaders<'a>(&'a hyper::HeaderMap);

impl HyperRequestHeaders<'_> {
    /// How many of the request's header values are not UTF-8, which no ingestor reads.
    fn undecodable_values(&self) -> usize {
        self.0
            .values()
            .filter(|value| std::str::from_utf8(value.as_bytes()).is_err())
            .count()
    }
}

impl IngestMessageHeaders for HyperRequestHeaders<'_> {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        for (name, value) in self.0 {
            if let Ok(value) = std::str::from_utf8(value.as_bytes()) {
                visit(name.as_str(), value);
            }
        }
    }
}

/// A connection an endpoint listener accepted, with the answers its node will owe the client.
struct AcceptedEndpointConnection<S> {
    stream: S,
    remote_addr: SocketAddr,
    answers: OwedAnswers,
}

/// What each request of an endpoint connection reaches of its connection.
#[derive(Clone)]
struct EndpointRequestConnection {
    remote_addr: SocketAddr,
    accounting: super::listener_input::InputAccounting,
    /// Marked while the endpoint prepares a request's answer, so the client waiting for it does not
    /// count as idle.
    answers: OwedAnswers,
}

async fn handle_http_request(
    runtime: Runtime,
    initialization: Arc<NodeInitialization>,
    request_tasks: ServiceTasks,
    shutdown: CancellationToken,
    connection: EndpointRequestConnection,
    request: HyperRequest<HyperIncoming>,
) -> Result<HyperResponse<EndpointResponseBody>, Infallible> {
    if shutdown.is_cancelled() || !initialization.is_ready() {
        return Ok(endpoint_rejection_response(None).map(Either::Left));
    }
    dispatch_http_request(runtime, request_tasks, shutdown, connection, request).await
}

async fn dispatch_http_request(
    runtime: Runtime,
    request_tasks: ServiceTasks,
    shutdown: CancellationToken,
    connection: EndpointRequestConnection,
    mut request: HyperRequest<HyperIncoming>,
) -> Result<HyperResponse<EndpointResponseBody>, Infallible> {
    let EndpointRequestConnection {
        remote_addr,
        accounting,
        answers,
    } = connection;
    let mut host = String::new();
    if let Some(value) = request.headers().get(HOST)
        && let Ok(value) = value.to_str()
    {
        host = value.to_string();
    }
    let path = request.uri().path().to_string();

    let route = match runtime.resolve_endpoint(&host, &path) {
        EndpointResolution::Routed(route) => route,
        EndpointResolution::Unrouted => {
            return Ok(response_with_status(StatusCode::NOT_FOUND).map(Either::Left));
        }
        // Before its first revision the node cannot tell a route the cluster binds from one no
        // domain declares, so a missing route is temporarily unavailable rather than not found.
        EndpointResolution::Uninstalled => {
            return Ok(endpoint_rejection_response(None).map(Either::Left));
        }
    };
    let endpoint_type = route.endpoint_type();
    if endpoint_type == EndpointType::Websockets {
        if !is_websocket_upgrade_request(&request) {
            return Ok(response_with_status(StatusCode::UPGRADE_REQUIRED).map(Either::Left));
        }
        if let Some(refusal) = route.refusal() {
            return Ok(endpoint_dispatch_response(refusal));
        }

        let Some(sec_websocket_key) = request.headers().get(SEC_WEBSOCKET_KEY) else {
            return Ok(response_with_status(StatusCode::BAD_REQUEST).map(Either::Left));
        };
        let Ok(sec_websocket_key) = sec_websocket_key.to_str() else {
            return Ok(response_with_status(StatusCode::BAD_REQUEST).map(Either::Left));
        };
        let sec_websocket_key = sec_websocket_key.to_owned();

        let request_headers = HyperRequestHeaders(request.headers());
        route.count_dropped_header_values(request_headers.undecodable_values());
        // The session outlives the upgrade request, so its handshake headers are copied
        // once here and shared by every later frame.
        let connection = EndpointWebsocketConnection {
            route,
            headers: Arc::new(RetainedIngestHeaders::capture(&request_headers)),
            remote_addr,
            path,
            answers,
        };

        let response = HyperResponse::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "websocket")
            .header(
                SEC_WEBSOCKET_ACCEPT,
                derive_accept_key(sec_websocket_key.as_bytes()),
            )
            .body(empty_body())
            .assured(
                "the status and header values are typed constants or generated ASCII, which the \
                 http builder always accepts",
            );

        let on_upgrade = upgrade::on(&mut request);
        request_tasks.spawn(connection.serve(
            runtime,
            on_upgrade,
            host,
            shutdown,
            accounting.settings(),
        ));

        return Ok(response.map(Either::Left));
    }

    if endpoint_type == EndpointType::Http {
        if request.method() != Method::POST {
            return Ok(response_with_status(StatusCode::METHOD_NOT_ALLOWED).map(Either::Left));
        }
        if let Some(refusal) = route.refusal() {
            return Ok(endpoint_dispatch_response(refusal));
        }
        let body = match super::listener_input::collect(
            request.body_mut(),
            runtime.executor(),
            &accounting,
        )
        .await
        {
            Ok(body) => body,
            Err(error) => {
                let refusal = *error.current_context();
                warn!(error = %format_args!("{error:#}"), host, path, "HTTP input refused");
                accounting.mark_refused();
                let mut response = text_response(refusal.status(), refusal.to_string());
                response
                    .headers_mut()
                    .insert(CONNECTION, hyper::header::HeaderValue::from_static("close"));
                return Ok(response.map(Either::Right));
            }
        };
        let received_at = Instant::now();
        if shutdown.is_cancelled() {
            return Ok(endpoint_rejection_response(None).map(Either::Left));
        }

        let request_headers = HyperRequestHeaders(request.headers());
        route.count_dropped_header_values(request_headers.undecodable_values());
        let metadata = HttpEndpointRequestMetadata::new(
            request.method().as_str(),
            &path,
            request.uri().query(),
            remote_addr,
            &host,
            body.len(),
        );
        let row = IngestMetadataRow {
            fields: &metadata,
            headers: IngestRowHeaders::Borrowed(&request_headers),
            position: None,
        };
        // From the complete body until its outcome, the client waits on the node, not idly: that
        // wait ends as the ingestor's mode declares, at its ACK TIMEOUT, the client's disconnect or
        // the intake's end.
        let dispatch = std::pin::pin!(route.dispatch_received(
            &runtime,
            EndpointPayload {
                bytes: body.as_ref(),
                metadata: row,
                received_at,
            },
            &shutdown,
            None,
        ));
        let outcome = answers.owe_until_ready(dispatch).await;
        return Ok(endpoint_dispatch_response(outcome));
    }

    if let Some(registry) = route.prometheus_registry() {
        return Ok(prometheus_exposition_response(request.method(), registry));
    }

    Ok(response_with_status(StatusCode::NOT_FOUND).map(Either::Left))
}

/// Admission shutdown refuses further requests while finishing active responses. The caller's
/// existing node shutdown deadline bounds joining these connections.
async fn serve_endpoint_connection<S>(
    accepted: AcceptedEndpointConnection<S>,
    runtime: Runtime,
    initialization: Arc<NodeInitialization>,
    request_tasks: ServiceTasks,
    shutdown: CancellationToken,
    settings: super::listener_settings::ListenerSettings,
) -> Result<(), hyper::Error>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let AcceptedEndpointConnection {
        stream,
        remote_addr,
        answers,
    } = accepted;
    let request_shutdown = shutdown.clone();
    let accounting = super::listener_input::InputAccounting::new(settings);
    let stream = super::listener_input::AccountedIo::new(stream, accounting.clone());
    // The service owns its handle while serving; this owner keeps one through final teardown.
    let request_connection = EndpointRequestConnection {
        remote_addr,
        accounting: accounting.clone(),
        answers,
    };
    let mut connection = super::listener_io::http_builder(settings)
        .serve_connection(
            TokioIo::new(stream),
            http_service_fn(move |request| {
                handle_http_request(
                    runtime.clone(),
                    initialization.clone(),
                    request_tasks.clone(),
                    request_shutdown.clone(),
                    request_connection.clone(),
                    request,
                )
            }),
        )
        .with_upgrades();
    let result = nervix_primitives::select! {
        result = &mut connection => result,
        () = shutdown.cancelled() => {
            std::pin::Pin::new(&mut connection).graceful_shutdown();
            (&mut connection).await
        }
    };
    if result.is_ok()
        && accounting.was_refused()
        && let Some(parts) = connection.into_parts()
    {
        let stream = parts.io.into_inner().into_inner();
        // Reuse the declared read-buffer capacity after Hyper's own buffer is released.
        drop(parts.read_buf);
        drop(parts.service);
        accounting.finish_refusal(stream, &shutdown).await;
    }
    result
}

pub(in crate::application) async fn serve_http(
    runtime: Runtime,
    initialization: Arc<NodeInitialization>,
    request_tasks: ServiceTasks,
    mut listener: PublicListener,
    shutdown: CancellationToken,
) {
    let settings = listener.settings();
    let mut connection_tasks = JoinSet::new();

    loop {
        nervix_primitives::task::consume_budget().await;
        let (mut stream, remote_addr) = nervix_primitives::select! {
            _ = shutdown.cancelled() => {
                break;
            }
            _ = connection_tasks.join_next(), if !connection_tasks.is_empty() => continue,
            accepted = listener.accept() => accepted,
        };
        let answers = stream.owed_answers();
        let runtime = runtime.clone();
        let initialization = initialization.clone();
        let request_tasks = request_tasks.clone();
        let request_shutdown = shutdown.clone();
        connection_tasks.spawn(async move {
            if let Err(error) = serve_endpoint_connection(
                AcceptedEndpointConnection {
                    stream,
                    remote_addr,
                    answers,
                },
                runtime,
                initialization,
                request_tasks,
                request_shutdown,
                settings,
            )
            .await
            {
                // The connection's own failure, such as its idle expiry, lies beneath Hyper's.
                let error = Report::new(error);
                warn!(error = %format_args!("{error:#}"), "http connection failed");
            }
        });
    }
    while connection_tasks.join_next().await.is_some() {}
}

pub(in crate::application) async fn serve_https(
    runtime: Runtime,
    initialization: Arc<NodeInitialization>,
    request_tasks: ServiceTasks,
    certificates: HttpsListenerCertificates,
    mut listener: PublicListener,
    shutdown: CancellationToken,
) {
    let settings = listener.settings();
    let mut connection_tasks = JoinSet::new();

    loop {
        nervix_primitives::task::consume_budget().await;
        let (mut stream, remote_addr) = nervix_primitives::select! {
            _ = shutdown.cancelled() => {
                break;
            }
            _ = connection_tasks.join_next(), if !connection_tasks.is_empty() => continue,
            accepted = listener.accept() => accepted,
        };
        let answers = stream.owed_answers();
        let runtime = runtime.clone();
        let initialization = initialization.clone();
        let request_tasks = request_tasks.clone();
        let request_shutdown = shutdown.clone();
        let certificates = certificates.clone();
        connection_tasks.spawn(async move {
            let Some(tls_config) = certificates.server_config() else {
                warn!("https connection rejected because no VHOST TLS configuration is loaded");
                return;
            };
            let acceptor = TlsAcceptor::from(tls_config);
            let accepted = nervix_primitives::select! {
                () = request_shutdown.cancelled() => return,
                accepted = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::timeout(settings.tls_timeout(), acceptor.accept(stream))) => accepted,
            };
            match accepted {
                Ok(Ok(tls_stream)) => {
                    if let Err(error) = serve_endpoint_connection(
                        AcceptedEndpointConnection {
                            stream: tls_stream,
                            remote_addr,
                            answers,
                        },
                        runtime,
                        initialization,
                        request_tasks,
                        request_shutdown,
                        settings,
                    )
                    .await
                    {
                        // The connection's own failure, such as its idle expiry, lies beneath
                        // Hyper's.
                        let error = Report::new(error);
                        warn!(error = %format_args!("{error:#}"), "https connection failed");
                    }
                }
                Ok(Err(error)) => {
                    warn!(error = %error, "tls accept failed");
                }
                Err(error) => warn!(%error, "HTTPS handshake timeout"),
            }
        });
    }
    while connection_tasks.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use nervix_execution::HeldMemory;
    use nervix_models::HeldMemoryHolder;
    use nervix_primitives::sync::oneshot;

    use super::*;
    use crate::application::listener_settings::ListenerOverrides;

    #[nervix_primitives::test]
    async fn websocket_frame_counts_in_ingest_memory_until_its_answer_arrives() {
        let memory = HeldMemory::new();
        let ingest = HeldMemoryHolder::Ingest;
        let held_frames = memory.line(ingest);
        let frame = WebsocketDataFrame::Text("café".into());
        let (send_answer, answer) = oneshot::channel();
        let respond = EndpointWebsocketIntake::await_frame_answer(&frame, &held_frames, async {
            answer.await.assured("the test sends the frame's answer");
            Ok(true)
        });
        let mut respond = std::pin::pin!(respond);

        assert!(futures_util::poll!(respond.as_mut()).is_pending());
        assert_eq!(
            memory.report().bytes_of(ingest),
            Some(5),
            "the pending frame counts its UTF-8 bytes in ingest memory"
        );

        send_answer
            .send(())
            .assured("the response is still waiting for the answer");
        assert!(matches!(
            futures_util::poll!(respond.as_mut()),
            std::task::Poll::Ready(Ok(true))
        ));
        assert_eq!(
            memory.report().bytes_of(ingest),
            Some(0),
            "the answered frame releases its count before the response future is dropped"
        );
    }

    #[test]
    fn an_endpoint_websocket_writes_within_its_declared_buffer_and_message_bound() {
        let settings = ListenerSettings::resolve(ListenerOverrides {
            websocket_write_buffer_bytes: Some(ubyte::ByteUnit::Kibibyte(32)),
            websocket_message_bytes: Some(ubyte::ByteUnit::Kibibyte(512)),
            websocket_frame_bytes: Some(ubyte::ByteUnit::Kibibyte(256)),
            ..Default::default()
        })
        .assured("the declared WebSocket bounds are valid");
        let config = endpoint_websocket_config(&settings);
        assert_eq!(config.write_buffer_size, 32 * 1024);
        // The write buffer, one more message of the declared size and its 14-byte frame header.
        assert_eq!(config.max_write_buffer_size, 32 * 1024 + 512 * 1024 + 14);
        assert_eq!(config.max_message_size, Some(512 * 1024));
        assert_eq!(config.max_frame_size, Some(256 * 1024));
        assert!(!config.accept_unmasked_frames);
    }

    /// HTTP ENDPOINT and WEBSOCKETS ENDPOINT ingestors declare repeats by name with lowercase
    /// names: a request's fields are visited under their lowercase names, every value of a
    /// repeated field together and in the order the request carried them.
    #[test]
    fn request_fields_are_visited_lowercase_with_every_value_of_a_field_together() {
        let mut fields = hyper::HeaderMap::new();
        for (name, value) in [
            ("X-Trace", "a"),
            ("Tenant", "x"),
            ("x-trace", "b"),
            ("TENANT", "y"),
        ] {
            fields.append(
                hyper::header::HeaderName::from_bytes(name.as_bytes())
                    .expect("each name is a valid field name"),
                hyper::header::HeaderValue::from_static(value),
            );
        }
        let mut visited: Vec<(String, String)> = Vec::new();
        HyperRequestHeaders(&fields)
            .visit(&mut |name, value| visited.push((name.to_string(), value.to_string())));

        // The order of different names is not declared, so only each name's values are compared,
        // after checking that a name's values arrive together.
        let mut finished = std::collections::BTreeSet::new();
        let mut current: Option<&str> = None;
        let mut values: std::collections::BTreeMap<&str, Vec<&str>> =
            std::collections::BTreeMap::new();
        for (name, value) in &visited {
            if current != Some(name.as_str()) {
                if let Some(previous) = current {
                    finished.insert(previous);
                }
                assert!(
                    !finished.contains(name.as_str()),
                    "every value of {name} is visited together: {visited:?}"
                );
                current = Some(name);
            }
            values
                .entry(name.as_str())
                .or_default()
                .push(value.as_str());
        }
        let expected = std::collections::BTreeMap::from([
            ("tenant", vec!["x", "y"]),
            ("x-trace", vec!["a", "b"]),
        ]);
        assert_eq!(values, expected);
    }

    /// A request's header value reaches its ingestors when it is UTF-8, beyond ASCII included, and
    /// is skipped and counted when it is not.
    #[test]
    fn request_header_values_are_read_when_utf8_and_counted_when_not() {
        let mut fields = hyper::HeaderMap::new();
        fields.append(
            "x-city",
            hyper::header::HeaderValue::from_bytes("Zürich ✓".as_bytes())
                .expect("UTF-8 bytes are a valid field value"),
        );
        fields.append(
            "x-latin1",
            hyper::header::HeaderValue::from_bytes(b"Z\xfcrich")
                .expect("an obs-text byte is a valid field value"),
        );
        fields.append("x-plain", hyper::header::HeaderValue::from_static("ascii"));
        let headers = HyperRequestHeaders(&fields);
        let mut visited: Vec<(String, String)> = Vec::new();
        headers.visit(&mut |name, value| visited.push((name.to_string(), value.to_string())));
        visited.sort();

        assert_eq!(
            visited,
            vec![
                ("x-city".to_string(), "Zürich ✓".to_string()),
                ("x-plain".to_string(), "ascii".to_string()),
            ]
        );
        assert_eq!(headers.undecodable_values(), 1);
    }

    #[test]
    fn http_request_helpers_detect_upgrade_tokens() {
        let header = hyper::header::HeaderValue::from_static("keep-alive, Upgrade");
        assert!(header_contains_token(&header, "upgrade"));
        assert!(!header_contains_token(&header, "websocket"));
    }
}
