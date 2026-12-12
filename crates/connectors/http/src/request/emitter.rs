//! Outbound HTTP request emitter connector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** One bounded physical HTTP exchange at a time; the request head its plan fixes, with
//!   each declared client secret rendered when it opens; the connection each request travels: DNS
//!   and address attempts within its budget, TLS with the HTTP versions it offers, and the
//!   declared proxy's tunnel; the exact request it hands hyper, that head with the body the host
//!   prepared, which hyper speaks as HTTP/1.1, or HTTP/2 where TLS negotiates it, over that
//!   connection; how one attempt's timeout is divided between its requests and, within each,
//!   between its lookup, its address attempts and its exchange; the redirects its client follows;
//!   one outcome for each request; the retry delay a retryable response asks for; and the
//!   description of a failed attempt, which names its cause and never its target, a header value,
//!   a body or a proxy credential.
//! - **Depends on.** The connector contract, including the emitter host's DNS, outward TLS and
//!   client-places services and its actual-UTC read; shared client TLS and proxy settings; the
//!   client transport and declared headers both entities share; the node DNS resolver and its
//!   operation budget; vocabulary request fields; Tokio I/O and rustls for connections; and
//!   Hyper, which alone speaks HTTP.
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
        pool,
        tls_policy,
        reason = "the HTTP request emitter dials through its node's resolver under the node's \
                  outward TLS policy"
    )
)]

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
    HeaderMap, HeaderValue, Method, Request, Response, StatusCode, Uri,
    header::{ACCEPT, CONNECTION, CONTENT_LENGTH, HOST, PROXY_AUTHORIZATION},
};
use http_body_util::Full;
use hyper::client::conn::{http1, http2};
use hyper_util::rt::TokioIo;
use meticulous::OptionExt as _;
#[cfg(test)]
use nervix_connector::HttpRequestEmitter as _;
use nervix_connector::{
    ClientPlaces, DeclaredProxy, EmitterFinish, EmitterFinishResult, EmitterHost,
    EmitterHttpRequest, EmitterLifecycle, EmitterOpenError, EmitterRecordId, EmitterStartResult,
    EmitterWriteError, Http2Windows, HttpClientConfig, OutwardTlsPolicy, PerRecordOutcome,
    PooledClientLease, RustlsClientConfigProvider, physical_time::actual_utc_now,
};
use nervix_dns::{AddressAttempt, DnsResolver, LookupShare, OperationBudget};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ExternalErrorCode, HttpHeaderLimits, HttpMethod,
    HttpRequestHeader, HttpTarget,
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

use self::response::{Disposition, FinalResponse};
use super::{
    headers::declared_headers,
    transport::{ClientTransport, RedirectAnswer, Redirects},
};

const HTTP_EMITTER: &str = "HTTP";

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

/// What the emitter opens with, from its typed plan: its client's resolved settings and the head
/// every request sends.
///
/// The node-owned resolver every request resolves its endpoint or proxy through, and the outward
/// TLS policy its handshakes take, reach the emitter through its host handle.
pub struct HttpRequestEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub head: HttpRequestHead,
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
    /// `head` with its declared fields rendered from `config` and held to `limits`.
    fn open(
        head: HttpRequestHead,
        config: &[ClientConfigEntry],
        limits: HttpHeaderLimits,
    ) -> EmitterStartResult<Self> {
        let headers = declared_headers(&head.headers, config, limits).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: HTTP_EMITTER,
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
/// fresh connection serves one request; dropping it after final headers means no incomplete
/// response body can be reused.
pub struct HttpRequestEmitter {
    head: SentHead,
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

#[derive(Debug, Error)]
enum HttpAttemptError {
    #[error("HTTP request timed out before complete final response headers")]
    Timeout,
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
    #[error("HTTP endpoint answered with authentication or authorization status {status}")]
    Authentication { status: u16 },
    #[error("HTTP endpoint answered with retryable status {status}")]
    RetryableStatus { status: u16 },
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
    /// The status the endpoint or the proxy answered the attempt with, where one answered.
    fn status(&self) -> Option<u16> {
        match self {
            Self::Authentication { status }
            | Self::RetryableStatus { status }
            | Self::TunnelRefused { status } => Some(*status),
            Self::Timeout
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
            connector: HTTP_EMITTER,
        })?;
        let tls_policy = host.tls_policy();
        let mut emitter = Self::prepare_client(config, dns, &tls_policy)?;
        emitter.places = host.client_places();
        Ok(emitter)
    }

    /// The emitter `config` declares: its client transport, its proxy, its TLS settings and the
    /// head its requests send, read locally without contacting the endpoint. Its requests resolve
    /// through `dns`, its node's resolver, and its handshakes take `tls_policy`, its node's
    /// outward TLS policy.
    fn prepare_client(
        config: HttpRequestEmitterConfig,
        dns: DnsResolver,
        tls_policy: &OutwardTlsPolicy,
    ) -> EmitterStartResult<Self> {
        let head = SentHead::open(config.head, &config.config, config.header_limits)?;
        let transport = ClientTransport::declared(&config.config).change_context(
            EmitterOpenError::InvalidConfiguration {
                connector: HTTP_EMITTER,
            },
        )?;
        let proxy = HttpClientConfig::new(
            &config.config,
            ConnectorKind::Http.keyword(),
            &dns,
            tls_policy,
        )
        .proxy()
        .change_context(EmitterOpenError::InvalidConfiguration {
            connector: HTTP_EMITTER,
        })?;
        let http2_windows = Http2Windows::read(&config.config, ConnectorKind::Http.keyword())
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: HTTP_EMITTER,
            })?;
        let tls = RustlsClientConfigProvider::new(&config.config, tls_policy)
            .build_with_default_roots()
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: HTTP_EMITTER,
            })?;
        // rustls requires a standard Arc. An endpoint's TLS chooses the HTTP version among those
        // offered; a proxy's carries HTTP/1.1, which tunnels and forwarded requests speak.
        let mut endpoint_tls = (*tls).clone();
        endpoint_tls.alpn_protocols = vec![HTTP2_PROTOCOL.to_vec(), HTTP1_PROTOCOL.to_vec()];
        let mut proxy_tls = (*tls).clone();
        proxy_tls.alpn_protocols = vec![HTTP1_PROTOCOL.to_vec()];
        Ok(Self {
            head,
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
    async fn send(&self, request: &EmitterHttpRequest) -> HttpAttemptResult<FinalResponse> {
        let _place = match &self.places {
            Some(lease) => Some(lease.checkout(lease.client().acquire()).await),
            None => None,
        };
        let attempt = OperationBudget::start(self.timeout, LookupShare::Whole);
        let mut url = Cow::Borrowed(self.head.target.url());
        let mut followed = 0_usize;
        loop {
            nervix_primitives::task::consume_budget().await;
            let response = self.send_once(&url, request, attempt.remaining()).await?;
            let answer = RedirectAnswer {
                url: &url,
                method: self.head.method.as_str(),
                followed,
                status: response.status().code(),
                location: response.location(),
            };
            let Some(next) = self.redirects.next(&answer) else {
                return Ok(response);
            };
            url = Cow::Owned(next);
            followed = followed
                .checked_add(1)
                .verified("a followed redirect is below the declared limit");
        }
    }

    /// One request of an attempt, to `url`, within `available`: its DNS, connection, the proxy's TLS
    /// and tunnel, TLS, the exchange and its complete final headers. One budget divides
    /// `available`: the lookup of the endpoint's host, or the declared proxy's, takes at most its
    /// share, each resolved address an equal share of what is left when its attempt starts, and
    /// the rest whatever remains once an address accepts.
    ///
    /// Each failure keeps its cause beneath the attempt's own: the resolver's lookup failure, the
    /// socket or TLS error, the share an address ran out of, or hyper's error, beneath the proxy's
    /// own failure when it is the proxy that was not reached. They describe the connection, never
    /// the request.
    async fn send_once(
        &self,
        url: &Url,
        request: &EmitterHttpRequest,
        available: Duration,
    ) -> HttpAttemptResult<FinalResponse> {
        let budget = OperationBudget::start(available, Self::lookup_share(available));
        let exchanged = match &self.proxy {
            None => {
                let connection = self.connect(url, &budget).await?;
                nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    nervix_primitives::time::timeout(
                        budget.remaining(),
                        self.exchange_directly(connection, url, request),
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
                        self.exchange_through(proxy, connection, url, request),
                    )
                )
                .await
            }
        };
        match exchanged {
            Ok(result) => result,
            Err(_) => Err(Report::new(HttpAttemptError::Timeout)),
        }
    }

    /// TLS for an `https` target, then the request in the version its TLS negotiated.
    async fn exchange_directly(
        &self,
        connection: TcpStream,
        url: &Url,
        request: &EmitterHttpRequest,
    ) -> HttpAttemptResult<FinalResponse> {
        let established = Self::secure(Box::new(connection), url, &self.endpoint_tls).await?;
        let prepared = Self::http_request(
            &self.head,
            request.body.as_deref(),
            url,
            established.version,
            RequestForm::Direct,
        )?;
        Self::exchange(established, prepared, self.http2_windows).await
    }

    /// TLS for an `https` proxy; then, for an `https` target, a tunnel through the proxy, TLS for
    /// the target inside it and the request in the version that TLS negotiated; for an `http`
    /// target, the request in absolute form, which the proxy forwards with its credentials.
    async fn exchange_through(
        &self,
        proxy: &DeclaredProxy,
        connection: TcpStream,
        url: &Url,
        request: &EmitterHttpRequest,
    ) -> HttpAttemptResult<FinalResponse> {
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
            return Self::exchange(established, prepared, self.http2_windows).await;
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
        Self::exchange(to_proxy, prepared, self.http2_windows).await
    }

    /// Sends `request` over `connection` with hyper and returns its complete final head. hyper
    /// drives the connection only until that head arrives; the connection is then dropped with the
    /// response, so its body is neither awaited nor read and the connection is never reused. Over
    /// HTTP/2 the tasks hyper started for the exchange end with it, whether it returns or its
    /// timeout drops it.
    async fn exchange(
        connection: Established,
        request: Request<Full<Bytes>>,
        windows: Http2Windows,
    ) -> HttpAttemptResult<FinalResponse> {
        let io = TokioIo::new(connection.stream);
        match connection.version {
            HttpVersion::Http1 => {
                let (mut sender, driver) = http1::handshake(io)
                    .await
                    .map_err(|error| Report::new(error).change_context(HttpAttemptError::Send))?;
                Self::final_head(sender.send_request(request), driver).await
            }
            HttpVersion::Http2 => {
                let tasks = ConnectionTasks::default();
                let _ends_tasks_with_exchange = tasks.exchange.clone().drop_guard();
                let (mut sender, driver) = http2::Builder::new(tasks)
                    .initial_stream_window_size(windows.stream)
                    .initial_connection_window_size(windows.connection)
                    .handshake(io)
                    .await
                    .map_err(|error| Report::new(error).change_context(HttpAttemptError::Send))?;
                Self::final_head(sender.send_request(request), driver).await
            }
        }
    }

    /// The final head `sent` resolves with, while `driver` performs the connection's I/O.
    async fn final_head<B>(
        sent: impl Future<Output = hyper::Result<Response<B>>>,
        driver: impl Future<Output = hyper::Result<()>>,
    ) -> HttpAttemptResult<FinalResponse> {
        let answered = Self::answered(sent, driver).await;
        let response = answered
            .map_err(|error| Report::new(error).change_context(HttpAttemptError::Response))?;
        FinalResponse::read(&response, actual_utc_now()).change_context(HttpAttemptError::Response)
    }

    /// What `sent` resolves with, while `driver` performs the connection's I/O. A connection can
    /// end in the same step that delivers its response's head, which then waits in hyper's channel,
    /// and one that ended without it has already settled the request with the reason; either way
    /// the request's own outcome is the answer, and it is ready once the driver has ended.
    async fn answered<T>(
        sent: impl Future<Output = hyper::Result<T>>,
        driver: impl Future<Output = hyper::Result<()>>,
    ) -> hyper::Result<T> {
        let mut sent = std::pin::pin!(sent);
        let driver = std::pin::pin!(driver);
        nervix_primitives::select! {
            biased;
            answered = &mut sent => answered,
            ended = driver => {
                ended.discarded("hyper settles the request with the reason its connection ended");
                (&mut sent).await
            }
        }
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
                .map_err(|_| Report::new(HttpAttemptError::Destination)),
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
    /// it, such as `HTTP endpoint answered with retryable status 503` or
    /// `HTTP TLS handshake failed: invalid peer certificate: UnknownIssuer`.
    ///
    /// The emitter reports the description as its transient error while the request stays
    /// pending. Neither the attempt's errors nor their causes carry the target, a header value, a
    /// body or the proxy's credentials, so the description names none of them.
    ///
    /// A failure the endpoint or the proxy answered with a status keeps that status, so a request
    /// the emitter gives up on names it as `error.external_code`.
    fn publish_error(error: Report<HttpAttemptError>) -> Report<EmitterWriteError> {
        Self::write_failure(
            error,
            EmitterWriteError::Publish {
                connector: HTTP_EMITTER,
            },
        )
    }

    fn write_failure(
        error: Report<HttpAttemptError>,
        context: EmitterWriteError,
    ) -> Report<EmitterWriteError> {
        let description = format!("{error:#}");
        let code = match error.current_context().status() {
            Some(status) => status_code(status),
            None => None,
        };
        let mut failure = error.change_context(context);
        if let Some(code) = code {
            failure = failure.attach(code);
        }
        failure.attach_printable(description)
    }

    /// The failure of an attempt whose endpoint answered with a status to retry, carrying the
    /// back-off hint the response's one valid `Retry-After` states, measured from its arrival. The
    /// host honours it within the emitter's retry policy.
    fn retryable_status_error(
        error: HttpAttemptError,
        response: &FinalResponse,
    ) -> Report<EmitterWriteError> {
        let failure = Self::publish_error(Report::new(error));
        match response.backoff_hint() {
            Some(hint) => failure.attach(hint),
            None => failure,
        }
    }
}

impl HttpRequestEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Http(nervix_models::HttpEmitterEntity::Request);
}

#[async_trait]
impl EmitterLifecycle for HttpRequestEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// Each request's response headers arrive before the publish returns, so the client holds
    /// nothing.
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
            let response = match self.send(&request).await {
                Ok(response) => response,
                Err(error) => {
                    outcome.fail(Self::publish_error(error));
                    return outcome;
                }
            };
            let status = response.status();
            // A delivered or rejected record is final, so its `Retry-After` is never read.
            match status.disposition() {
                Disposition::Delivered => outcome.deliver(request.id),
                Disposition::Rejected => {
                    let message = format!("HTTP endpoint answered with status {}", status.code());
                    let code = status_code(status.code());
                    // 413 Content Too Large: the endpoint refuses a request larger than it takes.
                    outcome.reject(if status.code() == StatusCode::PAYLOAD_TOO_LARGE.as_u16() {
                        request.over_destination_limit(message, code)
                    } else {
                        request.rejected(message, code)
                    });
                }
                Disposition::AuthenticationFailure => {
                    outcome.fail(Self::retryable_status_error(
                        HttpAttemptError::Authentication {
                            status: status.code(),
                        },
                        &response,
                    ));
                    return outcome;
                }
                Disposition::Misconfigured => {
                    let error = Report::new(HttpAttemptError::Authentication {
                        status: status.code(),
                    });
                    outcome.fail(Self::write_failure(
                        error,
                        EmitterWriteError::Misconfigured {
                            connector: HTTP_EMITTER,
                        },
                    ));
                    return outcome;
                }
                Disposition::RetryableFailure => {
                    outcome.fail(Self::retryable_status_error(
                        HttpAttemptError::RetryableStatus {
                            status: status.code(),
                        },
                        &response,
                    ));
                    return outcome;
                }
            }
        }
        outcome
    }
}

#[cfg(test)]
#[path = "emitter_tests.rs"]
mod tests;
