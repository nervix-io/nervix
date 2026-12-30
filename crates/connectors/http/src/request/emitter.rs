//! Outbound HTTP request emitter connector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** One bounded physical HTTP exchange at a time; the request head its plan fixes, with
//!   each declared client secret rendered when it opens; the connection each request travels: DNS
//!   and address attempts within its budget, TLS with the HTTP versions it offers, and the declared
//!   proxy's tunnel; the exact request it hands hyper over that connection; how one attempt's
//!   timeout is divided between its requests, and within each between its lookup, its address
//!   attempts and its exchange; the redirects its client follows; the body of a final response, read
//!   whole within the statement's bound only when the arms test it; one outcome for each request;
//!   the retry delay a retryable response asks for; and the description of a failed attempt: its
//!   cause and the response's code, never its target, a header value, a body or a credential.
//! - **Depends on.** The emitter contract with its host's DNS, outward TLS, client-places, executor
//!   and actual-UTC services; the TLS and proxy settings, client transport, declared headers and
//!   response arms both entities share; the node resolver and its operation budget; vocabulary
//!   request fields; Tokio I/O and rustls for connections; and Hyper, which alone speaks HTTP.
//! - **Must not know.** How bodies were prepared, runtime batches, relays, branches,
//!   acknowledgements, registry state or when the host retries.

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
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        executor,
        pool,
        tls_policy,
        reason = "the HTTP request emitter dials through its node's resolver under the node's \
                  outward TLS policy, runs its response arms' programs on the node's bounded \
                  executor and reports the response bodies it holds for them"
    )
)]

impl nervix_connector::ConnectorDeclarations for HttpRequestEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        http_decl::HttpDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for HttpRequestEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = HttpRequestEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}

#[cfg(test)]
mod request_tests;
mod response;

use std::{borrow::Cow, future::Future, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use http::{
    HeaderMap, HeaderValue, Method, Request, Response, Uri,
    header::{ACCEPT, CONNECTION, CONTENT_LENGTH, HOST, PROXY_AUTHORIZATION},
};
use http_body_util::{BodyExt as _, Full};
use hyper::{
    body::{Body as _, Frame, Incoming},
    client::conn::{http1, http2},
};
use hyper_util::rt::TokioIo;
use meticulous::OptionExt as _;
#[cfg(test)]
use nervix_connector::HttpRequestEmitter as _;
use nervix_connector::{
    BodyChunk, BoundedBody, ClientConfigReader, ClientPlaces, ConfiguredDeadline, DeclaredProxy,
    EmitterFinish, EmitterFinishResult, EmitterHost, EmitterHttpRequest, EmitterLifecycle,
    EmitterOpenError, EmitterRecordId, EmitterStartResult, EmitterWriteError, EmitterWriteResult,
    HeldLine, Http2Windows, HttpClientConfig, OutwardTlsPolicy, PerRecordOutcome,
    PooledClientLease, RustlsClientConfigProvider, physical_time::actual_utc_now,
};
use nervix_connector_http_declarations as http_decl;
use nervix_dns::{AddressAttempt, DnsResolver, LookupShare, OperationBudget};
use nervix_execution::Executor;
use nervix_models::{
    ClientConfigEntry, ExternalErrorCode, HTTP_MAX_RESPONSE_SIZE_CLAUSE, HTTP_RESPONSE_BODY,
    HTTP_RESPONSE_FORMAT_CLAUSE, HttpHeaderLimits, HttpMethod, HttpRequestHeader,
    HttpResponseOutcome, HttpResponseRules, HttpTarget, PayloadSizeLimit,
};
use nervix_primitives::{
    net::TcpStream,
    sync::{CancellationToken, StdArc},
    time::Instant,
};
use nervix_recovery::Discarded as _;
use rustls::ClientConfig as RustlsClientConfig;
use rustls_pki_types::ServerName;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::TlsConnector;
use url::{Host, Position, Url};

use self::response::FinalResponse;
use super::{
    HTTP, NEXT_BODY_BYTES,
    arms::{BodyTest, ByStatus, ResponseArms, Verdict},
    headers::declared_headers,
    transport::{ClientTransport, RedirectAnswer, Redirects},
};

/// How many times its name lookup's share goes into what a request has of its attempt's
/// `timeout_ms`: the fixed share the HTTP REQUEST declaration publishes, so whatever the name
/// servers do, the address attempts, TLS and the request keep the rest of it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the HTTP REQUEST emitter's declaration and the Name Resolution chapter give a \
                  request's name lookup at most half of what is left of its timeout_ms"
    )
)]
const LOOKUP_SHARE_DIVISOR: u32 = 2;

const _: () = assert!(
    LOOKUP_SHARE_DIVISOR > 1,
    "the lookup must leave part of the timeout to the connection and the request"
);

/// The ALPN identifier of HTTP/2, which an endpoint's TLS may choose.
const HTTP2_PROTOCOL: &[u8] = b"h2";
/// The ALPN identifier of HTTP/1.1.
const HTTP1_PROTOCOL: &[u8] = b"http/1.1";

/// What the emitter opens with, from its typed plan: its client's resolved settings, the head
/// every request sends and the statement's arms that say what each answer means.
///
/// The node-owned resolver every request resolves its endpoint or proxy through, and the outward
/// TLS policy its handshakes take, reach the emitter through its host handle.
pub struct HttpRequestEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub head: HttpRequestHead,
    /// The statement's `ON RESPONSE` arms, which give every answer its outcome, with how those that
    /// test a body read it.
    pub responses: HttpResponseRules,
    /// The cluster's application-header bounds when the emitter opens, which the declared headers
    /// keep to once their client secrets are rendered.
    pub header_limits: HttpHeaderLimits,
}

/// The head the statement fixes for every request the emitter sends: its method, its target on
/// the client's origin and its declared application headers, which the registry checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequestHead {
    pub method: HttpMethod,
    pub target: HttpTarget,
    pub headers: Vec<HttpRequestHeader>,
}

/// The head every request sends, as the emitter opened it: each declared field with the value its
/// client renders, a secret's marked sensitive so that no rendering of a request prints it.
#[derive(Debug, Clone)]
struct SentHead {
    method: HttpMethod,
    target: HttpTarget,
    headers: HeaderMap,
}

impl SentHead {
    /// `head` with its declared fields rendered from `reader` and held to `limits`.
    fn open(
        head: HttpRequestHead,
        reader: ClientConfigReader<'_>,
        limits: HttpHeaderLimits,
    ) -> EmitterStartResult<Self> {
        let headers = declared_headers(&head.headers, reader, limits).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: HTTP.keyword(),
            },
        )?;
        Ok(Self {
            method: head.method,
            target: head.target,
            headers,
        })
    }
}

/// Each publish call sends its requests sequentially, each with the one head the emitter opened. A
/// fresh connection serves one request; dropping it after the final headers, or after the body
/// where the statement's arms test it, means no incomplete response body can be reused.
pub struct HttpRequestEmitter {
    head: SentHead,
    /// What each answer means, as the statement's arms say.
    arms: ResponseArms,
    /// How long the body of an answer the arms test may stay silent, where the client says.
    idle: Option<ConfiguredDeadline>,
    /// The figure that counts the one such body the emitter holds at a time.
    buffer_memory: Option<HeldLine>,
    dns: DnsResolver,
    places: Option<PooledClientLease<ClientPlaces>>,
    /// TLS to an endpoint, offering HTTP/2 and HTTP/1.1.
    endpoint_tls: StdArc<RustlsClientConfig>,
    /// TLS to an `https` proxy, which carries tunnels and forwarded requests over HTTP/1.1.
    proxy_tls: StdArc<RustlsClientConfig>,
    /// The one deadline of an attempt: a request and every redirect it follows.
    timeout: Duration,
    redirects: Redirects,
    proxy: Option<DeclaredProxy>,
    /// The HTTP/2 receive windows its client sets, which bound the response data the server may
    /// send before the emitter drops the response.
    http2_windows: Http2Windows,
}

trait HttpStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> HttpStream for T {}

/// The HTTP version a connection speaks: HTTP/2 where its TLS negotiated it, HTTP/1.1 otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HttpVersion {
    Http1,
    Http2,
}

/// A connection ready for hyper: its stream and the version it speaks.
struct Established {
    stream: Box<dyn HttpStream>,
    version: HttpVersion,
}

/// How a request names its target, which the route it travels decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequestForm<'a> {
    /// Straight to the endpoint, or inside a proxy's tunnel to it.
    Direct,
    /// To a proxy that forwards it, with the credentials the proxy asks for.
    Forwarded { authorization: Option<&'a str> },
}

/// Runs, as tasks of the node's runtime, what hyper's HTTP/2 client starts for an exchange: the
/// connection itself, which owns its stream, the request's body and the wait for its response.
///
/// Dropping hyper's handles only asks such a connection to close, which an endpoint that keeps a
/// stream open, or never grants the window the rest of a body needs, can put off indefinitely. So
/// each task ends when its exchange ends, by its final head, its failure or its timeout, and the
/// connection ends with it.
#[derive(Debug, Clone, Default)]
struct ConnectionTasks {
    /// Cancelled when the exchange that started these tasks ends.
    exchange: CancellationToken,
}

impl<F> hyper::rt::Executor<F> for ConnectionTasks
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, future: F) {
        // Nothing waits for the task's outcome; it ends with its exchange at the latest.
        nervix_primitives::task::spawn(self.exchange.clone().run_until_cancelled_owned(future));
    }
}

/// The code an answer gives the failure it caused: its final status, and the service's own code
/// where the arm that decided took one from the body.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AnswerCode {
    status: u16,
    service: Option<ExternalErrorCode>,
}

impl AnswerCode {
    /// The code as `error.external_code` holds it: the service's own, or else the status.
    fn external(&self) -> Option<ExternalErrorCode> {
        match &self.service {
            Some(code) => Some(code.clone()),
            None => status_code(self.status),
        }
    }
}

/// `status 429`, or `status 200 and code 'ratelimited'`. The service wrote the code, so a character
/// a status line cannot show is escaped.
impl std::fmt::Display for AnswerCode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "status {}", self.status)?;
        match &self.service {
            Some(code) => write!(formatter, " and code '{}'", code.as_str().escape_debug()),
            None => Ok(()),
        }
    }
}

/// One request of an attempt: where it was sent, and how many redirects led there, which decide
/// whether its answer is followed.
#[derive(Debug, Clone, Copy)]
struct RequestTurn<'a> {
    url: &'a Url,
    followed: usize,
}

/// How one request of an attempt was answered.
enum Answered<'a> {
    /// By a redirect its client follows to this URL. None of its body was read.
    Redirected(Url),
    /// By the attempt's final answer.
    Finally(FinalAnswer<'a>),
}

/// The final answer of an attempt, whose exchange has ended.
struct FinalAnswer<'a> {
    head: FinalResponse,
    judged_by: JudgedBy<'a>,
}

/// What the statement's arms judge a final answer by.
enum JudgedBy<'a> {
    /// Its status, which gave it this outcome. None of its body was read.
    Status(HttpResponseOutcome),
    /// Its body, read whole.
    Body {
        test: BodyTest<'a>,
        body: BoundedBody,
    },
    /// Its body, which is larger than the statement lets the arms read. None of it is kept.
    OversizedBody { limit: PayloadSizeLimit },
}

/// The driver of one exchange's connection, which performs the connection's I/O whenever the
/// exchange waits for anything on it.
struct Driven<'a, D> {
    /// Present until the connection ends.
    driver: Option<std::pin::Pin<&'a mut D>>,
}

impl<D: Future<Output = hyper::Result<()>>> Driven<'_, D> {
    /// What `awaited` resolves with, while the driver performs the connection's I/O. A connection
    /// can end in the same step that delivers what is awaited, which then waits in hyper's channel,
    /// and one that ended without it has already settled it with the reason; either way the awaited
    /// future's own outcome is the answer, and it is ready once the driver has ended.
    async fn while_awaiting<T>(&mut self, awaited: impl Future<Output = T>) -> T {
        let mut awaited = std::pin::pin!(awaited);
        if let Some(driver) = &mut self.driver {
            nervix_primitives::select! {
                biased;
                outcome = &mut awaited => return outcome,
                ended = driver.as_mut() => {
                    ended.discarded("hyper settles the request, or the rest of its response, with the reason its connection ended");
                }
            }
            self.driver = None;
        }
        awaited.await
    }
}

#[derive(Debug, Error)]
enum HttpAttemptError {
    #[error("HTTP request timed out before complete final response headers")]
    Timeout,
    /// The attempt ran out of its `timeout_ms` while it read the body of an answer the arms test.
    #[error("HTTP request timed out before its complete response body")]
    BodyTimeout,
    #[error("HTTP DNS resolution failed")]
    Dns,
    #[error("HTTP connection failed")]
    Connection,
    #[error("HTTP TLS handshake failed")]
    Tls,
    #[error("HTTP request send failed")]
    Send,
    #[error("HTTP response header exchange failed")]
    Response,
    #[error("HTTP request has an invalid destination")]
    Destination,
    /// A prepared field HTTP's own types refuse, which the vocabulary's rules already exclude.
    #[error("HTTP request field could not be sent")]
    Field,
    /// The body of an answer the arms test broke off, or fell silent for the client's
    /// `idle_timeout_ms`.
    #[error("HTTP response body could not be read")]
    Body,
    /// The arms could not be run on an answer's body, for a reason of the node's own.
    #[error("HTTP response could not be judged")]
    Judgement,
    /// An answer the statement's `ON RESPONSE` arms call a misconfiguration.
    #[error("HTTP endpoint answered with misconfigured {code}")]
    Misconfigured { code: AnswerCode },
    /// An answer the arms have the request tried again for.
    #[error("HTTP endpoint answered with retryable {code}")]
    Retryable { code: AnswerCode },
    /// The client's declared proxy was not reached: its lookup, its connection or its TLS failed,
    /// as the cause beneath states.
    #[error("HTTP proxy could not be reached")]
    Proxy,
    /// The proxy did not answer the request for a tunnel, or did not hand the tunnel over.
    #[error("HTTP proxy tunnel request failed")]
    Tunnel,
    #[error("HTTP proxy refused the tunnel with status {status}")]
    TunnelRefused { status: u16 },
}

impl HttpAttemptError {
    /// The code the endpoint or the proxy answered the attempt with, where one answered.
    fn external_code(&self) -> Option<ExternalErrorCode> {
        match self {
            Self::Misconfigured { code } | Self::Retryable { code } => code.external(),
            Self::TunnelRefused { status } => status_code(*status),
            Self::Timeout
            | Self::BodyTimeout
            | Self::Body
            | Self::Judgement
            | Self::Dns
            | Self::Connection
            | Self::Tls
            | Self::Send
            | Self::Response
            | Self::Destination
            | Self::Field
            | Self::Proxy
            | Self::Tunnel => None,
        }
    }
}

/// An HTTP status as `error.external_code` holds it: its three decimal digits, such as `422`.
fn status_code(status: u16) -> Option<ExternalErrorCode> {
    ExternalErrorCode::new(status.to_string())
}

type HttpAttemptResult<T> = Result<T, Report<HttpAttemptError>>;

/// A resolved address that accepted no connection before its share of the attempt's timeout ended.
#[derive(Debug, Error)]
#[error("no connection was accepted within the address's share of timeout_ms")]
struct AddressShareElapsed;

impl HttpRequestEmitter {
    fn prepare(config: HttpRequestEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        // A node without its resolver cannot open the emitter at all, so that is reported before
        // anything its configuration says.
        let dns = host.dns().change_context(EmitterOpenError::Initialize {
            connector: HTTP.keyword(),
        })?;
        let tls_policy = host.tls_policy();
        let mut emitter = Self::prepare_client(config, dns, &tls_policy, host.executor())?;
        emitter.places = host.client_places();
        emitter.buffer_memory = host.held_buffer_line(HTTP_RESPONSE_BODY);
        Ok(emitter)
    }

    /// The emitter `config` declares: its client transport, its proxy, its TLS settings, the head
    /// its requests send and the arms that judge their answers, read locally without contacting the
    /// endpoint. Its requests resolve through `dns`, its node's resolver, its handshakes take
    /// `tls_policy`, its node's outward TLS policy, and its arms run their programs through
    /// `executor`, its node's bounded executor.
    fn prepare_client(
        config: HttpRequestEmitterConfig,
        dns: DnsResolver,
        tls_policy: &OutwardTlsPolicy,
        executor: Executor,
    ) -> EmitterStartResult<Self> {
        let reader =
            ClientConfigReader::for_connector::<http_decl::HttpDeclarations>(&config.config);
        let head = SentHead::open(config.head, reader, config.header_limits)?;
        let arms = ResponseArms::open(config.responses, None, executor).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: HTTP.keyword(),
            },
        )?;
        let transport = ClientTransport::declared(reader).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: HTTP.keyword(),
            },
        )?;
        let idle = ConfiguredDeadline::idle(reader).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: HTTP.keyword(),
            },
        )?;
        let proxy = HttpClientConfig::new(reader, HTTP.keyword(), &dns, tls_policy)
            .with_proxy(&http_decl::PROXY)
            .proxy()
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: HTTP.keyword(),
            })?;
        let http2_windows = Http2Windows::read(reader, HTTP.keyword()).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: HTTP.keyword(),
            },
        )?;
        let tls = RustlsClientConfigProvider::new(reader, tls_policy)
            .build_with_default_roots()
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: HTTP.keyword(),
            })?;
        // rustls requires a standard Arc. An endpoint's TLS chooses the HTTP version among those
        // offered; a proxy's carries HTTP/1.1, which tunnels and forwarded requests speak.
        let mut endpoint_tls = (*tls).clone();
        endpoint_tls.alpn_protocols = vec![HTTP2_PROTOCOL.to_vec(), HTTP1_PROTOCOL.to_vec()];
        let mut proxy_tls = (*tls).clone();
        proxy_tls.alpn_protocols = vec![HTTP1_PROTOCOL.to_vec()];
        Ok(Self {
            head,
            arms,
            idle,
            buffer_memory: None,
            dns,
            places: None,
            endpoint_tls: StdArc::new(endpoint_tls),
            proxy_tls: StdArc::new(proxy_tls),
            timeout: transport.timeout,
            redirects: transport.redirects,
            proxy,
            http2_windows,
        })
    }

    /// The most of `available` a request's name lookup may take.
    fn lookup_share(available: Duration) -> LookupShare {
        let share = available
            .checked_div(LOOKUP_SHARE_DIVISOR)
            .assured("LOOKUP_SHARE_DIVISOR is a nonzero constant");
        LookupShare::AtMost(share)
    }

    /// One attempt: the request, and every redirect its client follows, which sends the same
    /// request again to the redirect's `Location`. They share the attempt's one physical
    /// `timeout_ms`, so each request has what is left of it when it starts.
    async fn send(&self, request: &EmitterHttpRequest) -> HttpAttemptResult<FinalAnswer<'_>> {
        let _place = match &self.places {
            Some(lease) => Some(lease.checkout(lease.client().acquire()).await),
            None => None,
        };
        let attempt = OperationBudget::start(self.timeout, LookupShare::Whole);
        let mut url = Cow::Borrowed(self.head.target.url());
        let mut followed = 0_usize;
        loop {
            nervix_primitives::task::consume_budget().await;
            let turn = RequestTurn {
                url: &url,
                followed,
            };
            let next = match self.send_once(turn, request, attempt.remaining()).await? {
                Answered::Redirected(next) => next,
                Answered::Finally(answer) => return Ok(answer),
            };
            url = Cow::Owned(next);
            followed = followed
                .checked_add(1)
                .verified("a followed redirect is below the declared limit");
        }
    }

    /// One request of an attempt, at its `turn`, within `available`: its DNS, connection, the
    /// proxy's TLS and tunnel, TLS, the exchange, its complete final headers and, for an answer the
    /// statement's arms test the body of, that whole body. One budget divides `available`: the
    /// lookup of the endpoint's host, or the declared proxy's, takes at most its share, each
    /// resolved address an equal share of what is left when its attempt starts, and the rest
    /// whatever remains once an address accepts.
    ///
    /// Each failure keeps its cause beneath the attempt's own: the resolver's lookup failure, the
    /// socket or TLS error, the share an address ran out of, or hyper's error, beneath the proxy's
    /// own failure when it is the proxy that was not reached. They describe the connection, never
    /// the request.
    async fn send_once(
        &self,
        turn: RequestTurn<'_>,
        request: &EmitterHttpRequest,
        available: Duration,
    ) -> HttpAttemptResult<Answered<'_>> {
        let budget = OperationBudget::start(available, Self::lookup_share(available));
        // Set once the exchange waits only for the body, so a timeout names what it waited for.
        let mut reads_body = false;
        let exchanged = match &self.proxy {
            None => {
                let connection = self.connect(turn.url, &budget).await?;
                nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    nervix_primitives::time::timeout(
                        budget.remaining(),
                        self.exchange_directly(connection, turn, request, &mut reads_body),
                    )
                )
                .await
            }
            Some(proxy) => {
                let connection = self
                    .connect(proxy.address(), &budget)
                    .await
                    .change_context(HttpAttemptError::Proxy)?;
                nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    nervix_primitives::time::timeout(
                        budget.remaining(),
                        self.exchange_through(proxy, connection, turn, request, &mut reads_body),
                    )
                )
                .await
            }
        };
        match exchanged {
            Ok(result) => result,
            Err(_) if reads_body => Err(Report::new(HttpAttemptError::BodyTimeout)),
            Err(_) => Err(Report::new(HttpAttemptError::Timeout)),
        }
    }

    /// TLS for an `https` target, then the request in the version its TLS negotiated.
    async fn exchange_directly(
        &self,
        connection: TcpStream,
        turn: RequestTurn<'_>,
        request: &EmitterHttpRequest,
        reads_body: &mut bool,
    ) -> HttpAttemptResult<Answered<'_>> {
        let url = turn.url;
        let established = Self::secure(Box::new(connection), url, &self.endpoint_tls).await?;
        let prepared = Self::http_request(
            &self.head,
            request.body.as_deref(),
            url,
            established.version,
            RequestForm::Direct,
        )?;
        self.exchange(established, prepared, turn, reads_body).await
    }

    /// TLS for an `https` proxy; then, for an `https` target, a tunnel through the proxy, TLS for
    /// the target inside it and the request in the version that TLS negotiated; for an `http`
    /// target, the request in absolute form, which the proxy forwards with its credentials.
    async fn exchange_through(
        &self,
        proxy: &DeclaredProxy,
        connection: TcpStream,
        turn: RequestTurn<'_>,
        request: &EmitterHttpRequest,
        reads_body: &mut bool,
    ) -> HttpAttemptResult<Answered<'_>> {
        let url = turn.url;
        let to_proxy = Self::secure(Box::new(connection), proxy.address(), &self.proxy_tls)
            .await
            .change_context(HttpAttemptError::Proxy)?;
        if url.scheme() == "https" {
            let tunnel = Self::tunnel(to_proxy, url, proxy.authorization()).await?;
            let established = Self::secure(tunnel, url, &self.endpoint_tls).await?;
            let prepared = Self::http_request(
                &self.head,
                request.body.as_deref(),
                url,
                established.version,
                RequestForm::Direct,
            )?;
            return self.exchange(established, prepared, turn, reads_body).await;
        }
        let form = RequestForm::Forwarded {
            authorization: proxy.authorization(),
        };
        let prepared = Self::http_request(
            &self.head,
            request.body.as_deref(),
            url,
            to_proxy.version,
            form,
        )?;
        self.exchange(to_proxy, prepared, turn, reads_body).await
    }

    /// Sends `request` over `connection` with hyper and returns how it was answered at `turn`.
    /// hyper drives the connection until the complete final head arrives, and until the whole body
    /// does where the statement's arms test it; the connection is then dropped with the response,
    /// so no other body is awaited or read and the connection is never reused. Over HTTP/2 the
    /// tasks hyper started for the exchange end with it, whether it returns or its timeout drops it.
    async fn exchange(
        &self,
        connection: Established,
        request: Request<Full<Bytes>>,
        turn: RequestTurn<'_>,
        reads_body: &mut bool,
    ) -> HttpAttemptResult<Answered<'_>> {
        let io = TokioIo::new(connection.stream);
        match connection.version {
            HttpVersion::Http1 => {
                let (mut sender, driver) = http1::handshake(io)
                    .await
                    .map_err(|error| Report::new(error).change_context(HttpAttemptError::Send))?;
                self.answered(sender.send_request(request), driver, turn, reads_body)
                    .await
            }
            HttpVersion::Http2 => {
                let tasks = ConnectionTasks::default();
                let _ends_tasks_with_exchange = tasks.exchange.clone().drop_guard();
                let (mut sender, driver) = http2::Builder::new(tasks)
                    .initial_stream_window_size(self.http2_windows.stream)
                    .initial_connection_window_size(self.http2_windows.connection)
                    .handshake(io)
                    .await
                    .map_err(|error| Report::new(error).change_context(HttpAttemptError::Send))?;
                self.answered(sender.send_request(request), driver, turn, reads_body)
                    .await
            }
        }
    }

    /// How the request `sent` sends was answered at `turn`, while `driver` performs the
    /// connection's I/O: a redirect its client follows, or the final answer, with its whole body
    /// where the statement's arms test it. A redirect is followed whatever the arms say of its
    /// status, so its body is never read.
    async fn answered(
        &self,
        sent: impl Future<Output = hyper::Result<Response<Incoming>>>,
        driver: impl Future<Output = hyper::Result<()>>,
        turn: RequestTurn<'_>,
        reads_body: &mut bool,
    ) -> HttpAttemptResult<Answered<'_>> {
        let driver = std::pin::pin!(driver);
        let mut connection = Driven {
            driver: Some(driver),
        };
        let response = connection
            .while_awaiting(sent)
            .await
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Response))?;
        let head = FinalResponse::read(&response, actual_utc_now())
            .change_context(HttpAttemptError::Response)?;
        let status = head.status().code();
        let redirect = self.redirects.next(&RedirectAnswer {
            url: turn.url,
            method: self.head.method.as_str(),
            followed: turn.followed,
            status,
            location: head.location(),
        });
        if let Some(next) = redirect {
            return Ok(Answered::Redirected(next));
        }
        let judged_by = match self.arms.by_status(status) {
            ByStatus::Decided(outcome) => JudgedBy::Status(outcome),
            ByStatus::Undecided(test) => {
                *reads_body = true;
                let limit = test.reading().limit;
                let body = self.whole_body(response.into_body(), limit);
                match connection.while_awaiting(body).await? {
                    Some(body) => JudgedBy::Body { test, body },
                    None => JudgedBy::OversizedBody { limit },
                }
            }
        };
        Ok(Answered::Finally(FinalAnswer { head, judged_by }))
    }

    /// All of `body`, its allocation counted on the emitter's held-memory line, or `None` where it
    /// is larger than `limit`: one that announces more is not read at all, and one that carries more
    /// than it announced, or announces nothing, is read no further than the bytes that take it past
    /// the bound.
    async fn whole_body(
        &self,
        mut body: Incoming,
        limit: PayloadSizeLimit,
    ) -> HttpAttemptResult<Option<BoundedBody>> {
        let limit_bytes = limit.bytes().get();
        if body.size_hint().lower() > limit_bytes {
            return Ok(None);
        }
        let mut whole = BoundedBody::empty(limit_bytes, self.buffer_memory.as_ref());
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(frame) = self.next_frame(&mut body).await? else {
                return Ok(Some(whole));
            };
            // A frame of trailers carries nothing of the body.
            let Ok(chunk) = frame.into_data() else {
                continue;
            };
            match whole.take(&chunk) {
                BodyChunk::Taken => {}
                BodyChunk::PastBound => return Ok(None),
            }
        }
    }

    /// The next frame of `body`, or `None` at its end, waited for at most the client's
    /// `idle_timeout_ms`, where it sets one.
    async fn next_frame(&self, body: &mut Incoming) -> HttpAttemptResult<Option<Frame<Bytes>>> {
        let next = match self.idle {
            None => body.frame().await,
            Some(idle) => {
                let waited = nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    nervix_primitives::time::timeout(idle.bound(), body.frame())
                )
                .await;
                let Ok(next) = waited else {
                    return Err(Report::new(idle.elapsed(NEXT_BODY_BYTES))
                        .change_context(HttpAttemptError::Body));
                };
                next
            }
        };
        next.transpose()
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Body))
    }

    /// Asks the proxy on `connection` for a tunnel to `url`'s host and port with a `CONNECT`
    /// request hyper sends, carrying the credentials the proxy asks for, and returns the tunnel
    /// hyper hands over once the proxy answers with a `2xx`.
    async fn tunnel(
        connection: Established,
        url: &Url,
        authorization: Option<&str>,
    ) -> HttpAttemptResult<Box<dyn HttpStream>> {
        let request = Self::tunnel_request(url, authorization)?;
        let (mut sender, driver) = http1::handshake(TokioIo::new(connection.stream))
            .await
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Tunnel))?;
        let mut driver = std::pin::pin!(driver.with_upgrades());
        let mut sent = std::pin::pin!(sender.send_request(request));
        // The driver ends once it has handed the tunnel over, which can happen in the same step
        // that delivers the proxy's answer, as can its ending when the proxy refuses and closes.
        let mut ended = None;
        let answered = nervix_primitives::select! {
            biased;
            answered = &mut sent => answered,
            driven = &mut driver => {
                ended = Some(driven);
                (&mut sent).await
            }
        };
        let response = answered
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Tunnel))?;
        if !response.status().is_success() {
            return Err(Report::new(HttpAttemptError::TunnelRefused {
                status: response.status().as_u16(),
            }));
        }
        let upgrade = hyper::upgrade::on(response);
        let handed_over = match ended {
            Some(driven) => driven,
            None => driver.await,
        };
        handed_over.map_err(|error| Report::new(error).change_context(HttpAttemptError::Tunnel))?;
        let tunnel = upgrade
            .await
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Tunnel))?;
        Ok(Box::new(TokioIo::new(tunnel)))
    }

    /// The request for a tunnel to `url`'s host and port: its authority with the port written out,
    /// as `CONNECT` requires, which it also names as its `Host`, and the proxy's credentials.
    fn tunnel_request(
        url: &Url,
        authorization: Option<&str>,
    ) -> HttpAttemptResult<Request<Full<Bytes>>> {
        let host = url
            .host_str()
            .ok_or_else(|| Report::new(HttpAttemptError::Destination))?;
        let port = url
            .port_or_known_default()
            .ok_or_else(|| Report::new(HttpAttemptError::Destination))?;
        let authority = format!("{host}:{port}");
        let uri = Uri::try_from(authority.as_str())
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Destination))?;
        let host = HeaderValue::try_from(authority)
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Destination))?;
        let mut request = Request::new(Full::new(Bytes::new()));
        *request.method_mut() = Method::CONNECT;
        *request.uri_mut() = uri;
        request.headers_mut().append(HOST, host);
        if let Some(authorization) = authorization {
            let authorization = Self::credentials(authorization)?;
            request
                .headers_mut()
                .append(PROXY_AUTHORIZATION, authorization);
        }
        Ok(request)
    }

    /// The proxy's credentials as a field value hyper never prints.
    fn credentials(authorization: &str) -> HttpAttemptResult<HeaderValue> {
        let mut value = HeaderValue::try_from(authorization)
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Field))?;
        value.set_sensitive(true);
        Ok(value)
    }

    /// The connection of the first resolved address that accepts one within its share of `budget`,
    /// the addresses tried in resolution order.
    async fn connect(&self, url: &Url, budget: &OperationBudget) -> HttpAttemptResult<TcpStream> {
        let host = url
            .host_str()
            .ok_or_else(|| Report::new(HttpAttemptError::Destination))?;
        let port = url
            .port_or_known_default()
            .ok_or_else(|| Report::new(HttpAttemptError::Destination))?;
        let addresses = self
            .dns
            .resolve(host, port, budget.lookup())
            .await
            .change_context(HttpAttemptError::Dns)?;
        let mut last_failure = None;
        for attempt in budget.attempts(&addresses) {
            nervix_primitives::task::consume_budget().await;
            match Self::connect_address(attempt).await {
                Ok(connection) => return Ok(connection),
                Err(failure) => last_failure = Some(failure),
            }
        }
        // No address accepted a connection; the failure of the last one tried describes it.
        match last_failure {
            Some(failure) => Err(failure),
            None => Err(Report::new(HttpAttemptError::Connection)),
        }
    }

    /// Connects to one resolved address within its share of the attempt's timeout.
    async fn connect_address(attempt: AddressAttempt) -> HttpAttemptResult<TcpStream> {
        let connected = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(attempt.budget, TcpStream::connect(attempt.address))
        )
        .await;
        match connected {
            Ok(Ok(connection)) => Ok(connection),
            Ok(Err(error)) => Err(Report::new(error).change_context(HttpAttemptError::Connection)),
            Err(_) => {
                Err(Report::new(AddressShareElapsed).change_context(HttpAttemptError::Connection))
            }
        }
    }

    /// The connection an exchange continues on: `stream` itself, which speaks HTTP/1.1, or TLS over
    /// it to `url`'s host for an `https` URL, whether `url` names the endpoint or the proxy, which
    /// speaks the version its negotiation chose among those `tls` offers.
    async fn secure(
        stream: Box<dyn HttpStream>,
        url: &Url,
        tls: &StdArc<RustlsClientConfig>,
    ) -> HttpAttemptResult<Established> {
        if url.scheme() != "https" {
            return Ok(Established {
                stream,
                version: HttpVersion::Http1,
            });
        }
        let server_name = Self::server_name(url)?;
        let connector = TlsConnector::from(tls.clone());
        let secured = connector
            .connect(server_name, stream)
            .await
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Tls))?;
        let negotiated = secured.get_ref().1.alpn_protocol();
        let version = if negotiated == Some(HTTP2_PROTOCOL) {
            HttpVersion::Http2
        } else {
            HttpVersion::Http1
        };
        Ok(Established {
            stream: Box::new(secured),
            version,
        })
    }

    fn server_name(url: &Url) -> HttpAttemptResult<ServerName<'static>> {
        match url.host() {
            Some(Host::Domain(domain)) => ServerName::try_from(domain.to_owned())
                .map_err(|error| Report::new(error).change_context(HttpAttemptError::Destination)),
            Some(Host::Ipv4(address)) => Ok(ServerName::from(address)),
            Some(Host::Ipv6(address)) => Ok(ServerName::from(address)),
            None => Err(Report::new(HttpAttemptError::Destination)),
        }
    }

    /// The request hyper sends with `head` and `body` to `url` over a connection speaking
    /// `version`, along the route `form` names: exactly the head's method and fields, the body, and
    /// the fields the transport owns.
    ///
    /// The target is the path and query for HTTP/1.1 straight to the endpoint, and the absolute URL
    /// for HTTP/2, whose `:authority` hyper takes from it, and for a request a proxy forwards. Over
    /// HTTP/1.1 the request names its `Host` and asks for its connection to close, and through a
    /// forwarding proxy it carries the proxy's credentials. `Accept: */*` is added only when the
    /// statement declared no `Accept`. A body's length is declared by hyper from the body, and a
    /// bodyless request declares a zero length only when its method defines request content, as
    /// RFC 9110 section 8.6 asks of a client. No `Accept-Encoding`, `Content-Type`, cookie or
    /// credential is added.
    fn http_request(
        head: &SentHead,
        body: Option<&[u8]>,
        url: &Url,
        version: HttpVersion,
        form: RequestForm<'_>,
    ) -> HttpAttemptResult<Request<Full<Bytes>>> {
        let method = Method::from_bytes(head.method.as_str().as_bytes())
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Field))?;
        let absolute = version == HttpVersion::Http2 || form != RequestForm::Direct;
        let target = if absolute {
            &url[..Position::AfterQuery]
        } else {
            &url[Position::BeforePath..Position::AfterQuery]
        };
        let uri = Uri::try_from(target)
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Destination))?;
        let content = match body {
            Some(body) => Bytes::copy_from_slice(body),
            None => Bytes::new(),
        };
        let mut prepared = Request::new(Full::new(content));
        *prepared.method_mut() = method;
        *prepared.uri_mut() = uri;
        let headers = prepared.headers_mut();
        if version == HttpVersion::Http1 {
            let authority = HeaderValue::try_from(&url[Position::BeforeHost..Position::AfterPort])
                .map_err(|error| {
                    Report::new(error).change_context(HttpAttemptError::Destination)
                })?;
            headers.append(HOST, authority);
            headers.append(CONNECTION, HeaderValue::from_static("close"));
        }
        if let RequestForm::Forwarded {
            authorization: Some(authorization),
        } = form
        {
            headers.append(PROXY_AUTHORIZATION, Self::credentials(authorization)?);
        }
        if !head.headers.contains_key(ACCEPT) {
            headers.append(ACCEPT, HeaderValue::from_static("*/*"));
        }
        for (name, value) in &head.headers {
            headers.append(name.clone(), value.clone());
        }
        if body.is_none() && head.method.defines_content() {
            headers.append(CONTENT_LENGTH, HeaderValue::from_static("0"));
        }
        Ok(prepared)
    }

    /// The failure of an attempt, described by the attempt's own error and every cause beneath
    /// it, such as `HTTP endpoint answered with retryable status 503`,
    /// `HTTP endpoint answered with retryable status 200 and code 'ratelimited'` or
    /// `HTTP TLS handshake failed: invalid peer certificate: UnknownIssuer`.
    ///
    /// The emitter reports the description as its transient error while the request stays
    /// pending. Neither the attempt's errors nor their causes carry the target, a header value, a
    /// body or the proxy's credentials, so the description names none of them.
    ///
    /// A failure the endpoint or the proxy answered keeps the answer's code, its status or the
    /// service's own, so a request the emitter gives up on names it as `error.external_code`.
    fn publish_error(error: Report<HttpAttemptError>) -> Report<EmitterWriteError> {
        Self::write_failure(
            error,
            EmitterWriteError::Publish {
                connector: HTTP.keyword(),
            },
        )
    }

    fn write_failure(
        error: Report<HttpAttemptError>,
        context: EmitterWriteError,
    ) -> Report<EmitterWriteError> {
        let description = format!("{error:#}");
        let code = error.current_context().external_code();
        let mut failure = error.change_context(context);
        if let Some(code) = code {
            failure = failure.attach(code);
        }
        failure.attach_printable(description)
    }

    /// The failure of an attempt whose answer, of `code`, asks for the request to be tried again,
    /// carrying the back-off hint the one valid `Retry-After` of its `head` states, measured from
    /// its arrival. The host honours it within the emitter's retry policy.
    fn retryable(code: AnswerCode, head: &FinalResponse) -> Report<EmitterWriteError> {
        let failure = Self::publish_error(Report::new(HttpAttemptError::Retryable { code }));
        match head.backoff_hint() {
            Some(hint) => failure.attach(hint),
            None => failure,
        }
    }
}

impl HttpRequestEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Http(nervix_models::HttpEmitterEntity::Request);

    /// Settles `request` in `outcome` as the statement's arms judge its final `answer`: delivered,
    /// or rejected with the answer's code. An answer that settles nothing is the failure the request
    /// stays pending with.
    ///
    /// An answer whose body the arms test but cannot read rejects the request too: the endpoint did
    /// answer, but nothing says whether the request succeeded, and sending it again could deliver
    /// its record twice.
    async fn settle(
        request: &EmitterHttpRequest,
        answer: FinalAnswer<'_>,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> EmitterWriteResult<()> {
        let FinalAnswer { head, judged_by } = answer;
        let status = head.status().code();
        let verdict = match judged_by {
            JudgedBy::Status(outcome) => Verdict::by_status(outcome),
            JudgedBy::OversizedBody { limit } => {
                outcome.reject(request.answered_over_limit(
                    format!(
                        "HTTP endpoint answered with status {status} and a body above \
                         {HTTP_MAX_RESPONSE_SIZE_CLAUSE} {limit}"
                    ),
                    status_code(status),
                ));
                return Ok(());
            }
            JudgedBy::Body { test, body } => {
                let judged = match test.judge(body).await {
                    Ok(judged) => judged,
                    Err(error) => {
                        return Err(Self::publish_error(
                            error.change_context(HttpAttemptError::Judgement),
                        ));
                    }
                };
                match judged.verdict {
                    Ok(verdict) => verdict,
                    Err(unreadable) => {
                        let format = test.reading().format;
                        outcome.reject(request.answered_unreadably(
                            format!(
                                "HTTP endpoint answered with status {status} and a body \
                                 {HTTP_RESPONSE_FORMAT_CLAUSE} {format} cannot read: \
                                 {unreadable:#}"
                            ),
                            status_code(status),
                        ));
                        return Ok(());
                    }
                }
            }
        };
        let code = AnswerCode {
            status,
            service: verdict.code,
        };
        // A delivered or refused record is final, so its `Retry-After` is never read.
        match verdict.outcome {
            HttpResponseOutcome::Ok => outcome.deliver(request.id),
            HttpResponseOutcome::Refused => outcome.reject(request.rejected(
                format!("HTTP endpoint answered with status {status}"),
                code.external(),
            )),
            HttpResponseOutcome::RefusedAsDestinationLimit => {
                outcome.reject(request.over_destination_limit(
                    format!("HTTP endpoint answered with status {status}"),
                    code.external(),
                ));
            }
            HttpResponseOutcome::Misconfigured => {
                // A wrong setup is tried again on the retry policy alone, whatever the endpoint asks.
                return Err(Self::write_failure(
                    Report::new(HttpAttemptError::Misconfigured { code }),
                    EmitterWriteError::Misconfigured {
                        connector: HTTP.keyword(),
                    },
                ));
            }
            HttpResponseOutcome::Retry => return Err(Self::retryable(code, &head)),
        }
        Ok(())
    }
}

#[async_trait]
impl EmitterLifecycle for HttpRequestEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// Each request's response arrives, as far as the statement's arms read it, before the publish
    /// returns, so the client holds nothing.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl nervix_connector::HttpRequestEmitter for HttpRequestEmitter {
    async fn publish(
        &mut self,
        requests: Vec<EmitterHttpRequest>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(requests.len());
        for request in requests {
            nervix_primitives::task::consume_budget().await;
            let settled = match self.send(&request).await {
                Ok(answer) => Self::settle(&request, answer, &mut outcome).await,
                Err(error) => Err(Self::publish_error(error)),
            };
            if let Err(failure) = settled {
                outcome.fail(failure);
                return outcome;
            }
        }
        outcome
    }
}

#[cfg(test)]
#[path = "emitter_tests.rs"]
mod tests;
