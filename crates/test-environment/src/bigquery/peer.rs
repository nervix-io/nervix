//! Outside the layer order: scripted local peers for the BigQuery test fixture.
//!
//! - **Owns.** Ordered expectations and independently controlled replies on the public APIs.
//! - **Depends on.** The test authority, Hyper, Tonic and the published BigQuery messages.
//! - **Must not know.** The connector's retry implementation, error classes or state.

use std::{collections::VecDeque, convert::Infallible, future::pending, io, net::Ipv4Addr};

use futures_util::{
    future::BoxFuture,
    stream::{BoxStream, try_unfold},
};
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, AppendRowsResponse,
};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    Method, Request as HttpRequest, Response as HttpResponse, StatusCode,
    body::{Bytes, Incoming},
    header::{AUTHORIZATION, CONTENT_TYPE, HOST},
    service::service_fn,
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use meticulous::ResultExt as _;
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{Arc, CancellationToken, DropGuard, Mutex, StdArc, oneshot},
    task::{JoinHandle, JoinSet, consume_budget, spawn},
};
use nervix_recovery::{Discarded as _, NoReceiver as _};
use prost::{Message as _, bytes::BufMut as _};
use reqwest::Url;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
use serde_json::Value;
use tokio_rustls::TlsAcceptor;
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    codec::{Codec, EncodeBuf, Encoder},
    metadata::AsciiMetadataValue,
    server::{Grpc, StreamingService},
};

use super::ended_connection::end_with_text;
use crate::{DependencyEnvironment, TlsMaterials};

const APPEND_ROWS: &str = "/google.cloud.bigquery.storage.v1.BigQueryWrite/AppendRows";
// Bound the test peer's unary request and gRPC message buffers. Fixture scripts use small rows.
const SCRIPT_MESSAGE_BYTES: usize = 1024 * 1024;

/// Tests own the end of a held reply. A stall lasts until the test client or peer closes it.
pub enum ReplyTime {
    Now,
    OnRelease(oneshot::Receiver<()>),
    Stalled,
}

impl ReplyTime {
    async fn released(self) -> bool {
        match self {
            Self::Now => true,
            Self::OnRelease(signal) => signal.await.is_ok(),
            Self::Stalled => pending().await,
        }
    }
}

pub enum RestBody {
    Json(Value),
    Malformed(Vec<u8>),
    Empty,
    /// The request opens a connection, and the peer ends that connection with this text instead of
    /// answering. The step's other expectations are not checked.
    EndsConnection(&'static str),
}

/// An HTTP interaction. The authorization value is compared without recording it in diagnostics.
pub struct RestStep {
    pub method: Method,
    pub target: String,
    pub authorization: Option<&'static str>,
    pub request_body: Option<Value>,
    pub received: Option<oneshot::Sender<()>>,
    pub timing: ReplyTime,
    pub status: StatusCode,
    pub response: RestBody,
}

pub enum WriteReply {
    /// The peer takes the append and never opens its side of the stream, so the client has sent
    /// rows on a stream it is still waiting for.
    NeverOpens,
    Message(AppendRowsResponse),
    /// The peer answers the append and then ends the stream with this status, before the client
    /// sends another.
    MessageThenFailure(AppendRowsResponse, Status),
    Failure(Status),
    DisconnectBeforeAcceptance,
    DisconnectAfterAcceptance(oneshot::Sender<()>),
    EndWithoutReply,
    Malformed(Vec<u8>),
}

/// The complete protobuf message is the expectation, including the supplied writer descriptor.
pub struct WriteStep {
    pub authorization: Option<&'static str>,
    pub request: AppendRowsRequest,
    pub received: Option<oneshot::Sender<()>>,
    pub timing: ReplyTime,
    pub reply: WriteReply,
}

struct Script {
    authority: String,
    rest: Mutex<VecDeque<RestStep>>,
    writes: Mutex<VecDeque<WriteStep>>,
}

/// A standalone TLS test peer. Its requests cannot reach the emulator or a cloud service.
pub struct Peer {
    origin: Url,
    authority_pem: Vec<u8>,
    script: Arc<Script>,
    stop: DropGuard,
    serve: JoinHandle<io::Result<()>>,
}

impl DependencyEnvironment {
    pub async fn start_bigquery_peer(
        &mut self,
        rest: Vec<RestStep>,
        writes: Vec<WriteStep>,
    ) -> io::Result<Peer> {
        Peer::start(self.ensure_tls()?, rest, writes).await
    }
}

impl Peer {
    async fn start(
        tls: &TlsMaterials,
        rest: Vec<RestStep>,
        writes: Vec<WriteStep>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let authority = listener.local_addr()?.to_string();
        let origin = Url::parse(&format!("https://{authority}")).map_err(io::Error::other)?;
        let script = Arc::new(Script {
            authority,
            rest: Mutex::new(rest.into()),
            writes: Mutex::new(writes.into()),
        });
        let end = CancellationToken::new();
        let stop = end.clone().drop_guard();
        let serve = spawn(serve(listener, peer_tls(tls)?, script.clone(), end));
        Ok(Self {
            origin,
            authority_pem: tls.ca_pem.clone(),
            script,
            stop,
            serve,
        })
    }

    pub fn origin(&self) -> &Url {
        &self.origin
    }

    pub fn authority(&self) -> &[u8] {
        &self.authority_pem
    }

    pub async fn close(self) -> io::Result<()> {
        drop(self.stop);
        self.serve
            .await
            .assured("the test peer serves until the owner closes it")?;
        let remaining_rest = self.script.rest.lock().await.len();
        let remaining_writes = self.script.writes.lock().await.len();
        if remaining_rest != 0 || remaining_writes != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "unobserved BigQuery requests: {remaining_rest} REST, {remaining_writes} \
                     Storage Write"
                ),
            ));
        }
        Ok(())
    }
}

fn peer_tls(tls: &TlsMaterials) -> io::Result<TlsAcceptor> {
    let certificates = CertificateDer::pem_slice_iter(&tls.node_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    let key = PrivateKeyDer::from_pem_slice(&tls.node_key_pem).map_err(io::Error::other)?;
    let mut config =
        rustls::ServerConfig::builder_with_provider(nervix_crypto::tls::fips_provider())
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_no_client_auth()
            .with_single_cert(certificates, key)
            .map_err(io::Error::other)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(StdArc::new(config)))
}

async fn serve(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    script: Arc<Script>,
    end: CancellationToken,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    loop {
        consume_budget().await;
        nervix_primitives::select! {
            () = end.cancelled() => break,
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                connections.spawn(serve_connection(stream, acceptor.clone(), script.clone()));
            },
            Some(finished) = connections.join_next(), if !connections.is_empty() => {
                finished.discarded("a test peer's connection may be cancelled by its owner");
            },
        }
    }
    connections.shutdown().await;
    Ok(())
}

async fn serve_connection(stream: TcpStream, acceptor: TlsAcceptor, script: Arc<Script>) {
    let Ok(stream) = acceptor.accept(stream).await else {
        return;
    };
    if let Some(text) = script.text_that_ends_the_connection().await {
        end_with_text(stream, text)
            .await
            .discarded("the scripted peer expects its client to leave at any time");
        return;
    }
    let disconnect = CancellationToken::new();
    let end = disconnect.clone();
    let builder = Builder::new(TokioExecutor::new());
    let connection = builder.serve_connection(
        TokioIo::new(stream),
        service_fn(move |request| {
            let script = script.clone();
            let disconnect = disconnect.clone();
            async move { Ok::<_, Infallible>(respond(script, request, disconnect).await) }
        }),
    );
    nervix_primitives::select! {
        () = end.cancelled() => {},
        result = connection => result.discarded("the scripted peer expects clients to close requests in flight"),
    }
}

async fn respond(
    script: Arc<Script>,
    request: HttpRequest<Incoming>,
    disconnect: CancellationToken,
) -> HttpResponse<Body> {
    let authority = request
        .uri()
        .authority()
        .map(hyper::http::uri::Authority::as_str);
    let host = request
        .headers()
        .get(HOST)
        .and_then(|value| value.to_str().ok());
    if (authority.is_none() && host.is_none())
        || authority.is_some_and(|authority| authority != script.authority)
        || host.is_some_and(|host| host != script.authority)
    {
        return rest_response(StatusCode::MISDIRECTED_REQUEST, RestBody::Empty);
    }
    if request.uri().path() == APPEND_ROWS && request.method() == Method::POST {
        let mut grpc = Grpc::new(WireCodec)
            .max_decoding_message_size(SCRIPT_MESSAGE_BYTES)
            .max_encoding_message_size(SCRIPT_MESSAGE_BYTES);
        return grpc.streaming(Append { script, disconnect }, request).await;
    }
    script.rest_response(request).await
}

impl Script {
    /// The text a new connection ends with, when the next REST step ends its own.
    async fn text_that_ends_the_connection(&self) -> Option<&'static str> {
        let mut rest = self.rest.lock().await;
        let RestBody::EndsConnection(text) = rest.front()?.response else {
            return None;
        };
        rest.pop_front();
        Some(text)
    }

    async fn rest_response(&self, request: HttpRequest<Incoming>) -> HttpResponse<Body> {
        let Some(step) = self.rest.lock().await.pop_front() else {
            return rest_response(StatusCode::PRECONDITION_FAILED, RestBody::Empty);
        };
        let path = request
            .uri()
            .path_and_query()
            .map(hyper::http::uri::PathAndQuery::as_str);
        let authorization = request
            .headers()
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok());
        if request.method() != step.method
            || path != Some(&step.target)
            || authorization != step.authorization
        {
            return rest_response(StatusCode::PRECONDITION_FAILED, RestBody::Empty);
        }
        let bytes = match Limited::new(request.into_body(), SCRIPT_MESSAGE_BYTES)
            .collect()
            .await
        {
            Ok(collected) => collected.to_bytes(),
            Err(_) => return rest_response(StatusCode::BAD_REQUEST, RestBody::Empty),
        };
        let matched_body = match step.request_body {
            Some(expected) => {
                serde_json::from_slice::<Value>(&bytes).is_ok_and(|body| body == expected)
            }
            None => bytes.is_empty(),
        };
        if !matched_body {
            return rest_response(StatusCode::PRECONDITION_FAILED, RestBody::Empty);
        }
        if let Some(received) = step.received {
            received
                .send(())
                .means_peer_left("BigQuery REST script observer");
        }
        if !step.timing.released().await {
            return rest_response(StatusCode::SERVICE_UNAVAILABLE, RestBody::Empty);
        }
        rest_response(step.status, step.response)
    }
}

fn rest_response(status: StatusCode, reply: RestBody) -> HttpResponse<Body> {
    let bytes = match reply {
        // A connection that was open before such a step is not ended by it.
        RestBody::Empty | RestBody::EndsConnection(_) => Bytes::new(),
        RestBody::Json(value) => serde_json::to_vec(&value)
            .assured("a JSON value has a JSON representation")
            .into(),
        RestBody::Malformed(bytes) => bytes.into(),
    };
    let mut response = HttpResponse::new(Body::new(Full::new(bytes)));
    *response.status_mut() = status;
    response.headers_mut().insert(
        CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    response
}

struct Append {
    script: Arc<Script>,
    disconnect: CancellationToken,
}

impl StreamingService<AppendRowsRequest> for Append {
    type Response = WriteFrame;
    type ResponseStream = BoxStream<'static, Result<WriteFrame, Status>>;
    type Future = BoxFuture<'static, Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<Streaming<AppendRowsRequest>>) -> Self::Future {
        let authorization = request.metadata().get("authorization").cloned();
        let script = self.script.clone();
        let disconnect = self.disconnect.clone();
        Box::pin(async move {
            let mut incoming = request.into_inner();
            if script.holds_the_next_stream().await
                && let Some(message) = incoming.message().await?
            {
                script.take_append(message, authorization.as_ref()).await?;
                return pending().await;
            }
            let replies = try_unfold((incoming, None), move |(mut incoming, ending)| {
                let script = script.clone();
                let disconnect = disconnect.clone();
                let authorization = authorization.clone();
                async move {
                    if let Some(status) = ending {
                        return Err(status);
                    }
                    let Some(message) = incoming.message().await? else {
                        return Ok(None);
                    };
                    let taken = script.take_append(message, authorization.as_ref()).await?;
                    if !taken.timing.released().await {
                        return Err(Status::cancelled(
                            "the script ended before releasing the append",
                        ));
                    }
                    let ending = taken.reply.ending();
                    let frame = taken.reply.frame(disconnect).await?;
                    Ok(frame.map(|frame| (frame, (incoming, ending))))
                }
            });
            let stream: Self::ResponseStream = Box::pin(replies);
            Ok(Response::new(stream))
        })
    }
}

/// An append that matched its step, and how the script answers it.
struct TakenAppend {
    timing: ReplyTime,
    reply: WriteReply,
}

impl Script {
    /// Whether the next append arrives on a stream the peer never opens.
    async fn holds_the_next_stream(&self) -> bool {
        let writes = self.writes.lock().await;
        writes
            .front()
            .is_some_and(|step| matches!(step.reply, WriteReply::NeverOpens))
    }

    /// Matches `message` with the next step of the script and tells the step's observer that it
    /// arrived.
    async fn take_append(
        &self,
        message: AppendRowsRequest,
        authorization: Option<&AsciiMetadataValue>,
    ) -> Result<TakenAppend, Status> {
        let Some(step) = self.writes.lock().await.pop_front() else {
            return Err(Status::failed_precondition("unexpected BigQuery append"));
        };
        let authorization = authorization.and_then(|value| value.to_str().ok());
        if step.authorization != authorization || step.request != message {
            return Err(Status::failed_precondition(
                "the BigQuery append did not match its script",
            ));
        }
        if let Some(received) = step.received {
            received
                .send(())
                .means_peer_left("BigQuery Storage Write script observer");
        }
        Ok(TakenAppend {
            timing: step.timing,
            reply: step.reply,
        })
    }
}

impl WriteReply {
    /// The status that ends the stream right after this reply.
    fn ending(&self) -> Option<Status> {
        match self {
            Self::MessageThenFailure(_, status) => Some(status.clone()),
            _ => None,
        }
    }

    async fn frame(self, disconnect: CancellationToken) -> Result<Option<WriteFrame>, Status> {
        match self {
            Self::NeverOpens => Err(Status::failed_precondition(
                "the script holds a stream that is open already",
            )),
            Self::Message(reply) | Self::MessageThenFailure(reply, _) => {
                Ok(Some(WriteFrame::Message(reply)))
            }
            Self::Failure(status) => Err(status),
            Self::DisconnectBeforeAcceptance => {
                disconnect.cancel();
                pending().await
            }
            Self::DisconnectAfterAcceptance(accepted) => {
                accepted
                    .send(())
                    .means_peer_left("BigQuery accepted-append observer");
                disconnect.cancel();
                pending().await
            }
            Self::EndWithoutReply => Ok(None),
            Self::Malformed(bytes) => Ok(Some(WriteFrame::Malformed(bytes))),
        }
    }
}

enum WriteFrame {
    Message(AppendRowsResponse),
    Malformed(Vec<u8>),
}

struct WireCodec;
struct WireEncoder;

impl Codec for WireCodec {
    type Encode = WriteFrame;
    type Decode = AppendRowsRequest;
    type Encoder = WireEncoder;
    type Decoder = tonic_prost::ProstDecoder<AppendRowsRequest>;

    fn encoder(&mut self) -> Self::Encoder {
        WireEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        tonic_prost::ProstCodec::<AppendRowsResponse, AppendRowsRequest>::default().decoder()
    }
}

impl Encoder for WireEncoder {
    type Item = WriteFrame;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, buffer: &mut EncodeBuf<'_>) -> Result<(), Status> {
        match item {
            WriteFrame::Message(reply) => {
                let Err(cause) = reply.encode(buffer) else {
                    return Ok(());
                };
                let mut status = Status::internal("cannot encode the scripted BigQuery response");
                status.set_source(StdArc::new(cause));
                Err(status)
            }
            WriteFrame::Malformed(bytes) => {
                // Tonic still owns gRPC framing. Only the test protobuf body is malformed.
                buffer.put_slice(&bytes);
                Ok(())
            }
        }
    }
}
