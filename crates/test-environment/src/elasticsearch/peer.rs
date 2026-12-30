//! Outside the layer order: controlled HTTPS fault proxy for the Elasticsearch test fixture.
//!
//! - **Owns.** Recording original requests over verified TLS and injecting controlled faults
//!   (lost connection after acceptance, incomplete bulk item arrays, delays and service errors)
//!   while forwarding to the real local Elasticsearch service.
//! - **Depends on.** The test authority, Hyper, Reqwest and the local Elasticsearch origin.
//! - **Must not know.** Nervix connector plans, retry policy, error classes or graph state.

use std::{
    collections::VecDeque,
    convert::Infallible,
    future::pending,
    io,
    net::{Ipv4Addr, SocketAddr},
};

use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    Method, Request as HttpRequest, Response as HttpResponse, StatusCode,
    body::{Bytes, Incoming},
    header::{AUTHORIZATION, CONTENT_TYPE},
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
use reqwest::Url;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
use serde_json::Value;
use tokio_rustls::TlsAcceptor;

use crate::{
    DependencyEnvironment, TlsMaterials,
    elasticsearch::{HOST_DNS, REQUEST_TIMEOUT},
};

const PROXY_BODY_LIMIT_BYTES: usize = 4 * 1024 * 1024;

/// Deterministic timing control owned by the test.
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

/// Which side of upstream forwarding a delay applies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DelayStage {
    BeforeForward,
    AfterForward,
}

/// Controlled action for one proxied HTTPS request.
///
/// No action may convert a real upstream failure into a synthetic success.
pub enum ProxyAction {
    /// Forwards the request to Elasticsearch and relays the exact upstream response.
    Forward {
        received: Option<oneshot::Sender<()>>,
    },
    /// Holds the request before or after forwarding until `timing` releases, then relays the exact
    /// upstream response.
    Delay {
        stage: DelayStage,
        timing: ReplyTime,
        received: Option<oneshot::Sender<()>>,
    },
    /// Forwards the request to Elasticsearch. Only if Elasticsearch actually accepts the request
    /// (HTTP 2xx, and for `_bulk` responses no item errors), notifies `accepted`, optionally waits
    /// on `release_drop` (so an independent reader can verify storage first), and closes the
    /// client connection without sending a reply. If Elasticsearch rejects the request, relays the
    /// real failure unchanged.
    DropAfterAcceptance {
        accepted: oneshot::Sender<()>,
        release_drop: Option<oneshot::Receiver<()>>,
    },
    /// Forwards the request to Elasticsearch. Only if Elasticsearch returns HTTP 200 with a JSON
    /// `"items"` array longer than `keep_items` and `"errors": false`, truncates `"items"` to
    /// `keep_items`. Real upstream errors are relayed unchanged.
    IncompleteBulkItems {
        keep_items: usize,
        received: Option<oneshot::Sender<()>>,
    },
    /// Returns a controlled non-2xx service error without forwarding to Elasticsearch.
    ServiceError {
        status: StatusCode,
        body: Value,
        received: Option<oneshot::Sender<()>>,
    },
}

/// Sanitized record of an HTTP request observed by the proxy. Raw credentials are never retained.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedRequest {
    pub method: String,
    pub path_and_query: String,
    pub authorization_scheme: Option<String>,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}

struct ProxyState {
    upstream_origin: Url,
    upstream_client: reqwest::Client,
    actions: Mutex<VecDeque<QueuedAction>>,
    observed: Mutex<Vec<ObservedRequest>>,
}

struct QueuedAction {
    bulk_only: bool,
    action: ProxyAction,
}

/// A local verified-HTTPS proxy in front of the real Elasticsearch fixture.
pub struct FaultProxy {
    origin: Url,
    port: u16,
    authority_pem: Vec<u8>,
    state: Arc<ProxyState>,
    stop: DropGuard,
    serve: JoinHandle<io::Result<()>>,
}

impl DependencyEnvironment {
    /// Starts a verified-HTTPS fault proxy forwarding to the running local Elasticsearch fixture.
    pub async fn start_elasticsearch_fault_proxy(
        &mut self,
        actions: Vec<ProxyAction>,
    ) -> io::Result<FaultProxy> {
        for action in &actions {
            if let ProxyAction::ServiceError { status, .. } = action
                && status.is_success()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ProxyAction::ServiceError must use a non-2xx HTTP status",
                ));
            }
        }
        let upstream_origin = self.elasticsearch()?.origin().clone();
        let upstream_port = self.elasticsearch()?.port();
        let tls = self.ensure_tls()?.clone();
        FaultProxy::start(&tls, upstream_origin, upstream_port, actions).await
    }
}

impl FaultProxy {
    async fn start(
        tls: &TlsMaterials,
        upstream_origin: Url,
        upstream_port: u16,
        actions: Vec<ProxyAction>,
    ) -> io::Result<Self> {
        let certificate = reqwest::Certificate::from_pem(&tls.ca_pem).map_err(io::Error::other)?;
        let upstream_client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .tls_certs_only([certificate])
            .resolve(
                HOST_DNS,
                SocketAddr::from((Ipv4Addr::LOCALHOST, upstream_port)),
            )
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(io::Error::other)?;

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        let origin = Url::parse(&format!("https://{HOST_DNS}:{port}")).map_err(io::Error::other)?;
        let state = Arc::new(ProxyState {
            upstream_origin,
            upstream_client,
            actions: Mutex::new(
                actions
                    .into_iter()
                    .map(|action| QueuedAction {
                        bulk_only: false,
                        action,
                    })
                    .collect(),
            ),
            observed: Mutex::new(Vec::new()),
        });
        let end = CancellationToken::new();
        let stop = end.clone().drop_guard();
        let serve = spawn(serve(listener, proxy_tls(tls)?, state.clone(), end));
        Ok(Self {
            origin,
            port,
            authority_pem: tls.ca_pem.clone(),
            state,
            stop,
            serve,
        })
    }

    pub fn origin(&self) -> &Url {
        &self.origin
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn authority(&self) -> &[u8] {
        &self.authority_pem
    }

    /// Shortens the next successful bulk reply while allowing metadata requests through.
    pub async fn shorten_next_bulk_reply(&self, keep_items: usize) {
        self.script_next_bulk(ProxyAction::IncompleteBulkItems {
            keep_items,
            received: None,
        })
        .await;
    }

    /// Applies a transport fault to the next write, leaving read-only verification alone.
    pub async fn script_next_bulk(&self, action: ProxyAction) {
        self.state.actions.lock().await.push_back(QueuedAction {
            bulk_only: true,
            action,
        });
    }

    pub async fn observed_requests(&self) -> Vec<ObservedRequest> {
        self.state.observed.lock().await.clone()
    }

    /// Stops the proxy, requires every scripted action to have been exercised, and returns the
    /// sanitized request log.
    pub async fn close(self) -> io::Result<Vec<ObservedRequest>> {
        drop(self.stop);
        self.serve
            .await
            .assured("the Elasticsearch fault proxy serves until its owner closes it")?;
        let remaining = self.state.actions.lock().await.len();
        if remaining != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unobserved Elasticsearch proxy actions remaining: {remaining}"),
            ));
        }
        let observed = self.state.observed.lock().await.clone();
        Ok(observed)
    }
}

fn proxy_tls(tls: &TlsMaterials) -> io::Result<TlsAcceptor> {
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
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(StdArc::new(config)))
}

async fn serve(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    state: Arc<ProxyState>,
    end: CancellationToken,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    loop {
        consume_budget().await;
        nervix_primitives::select! {
            () = end.cancelled() => break,
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                connections.spawn(serve_connection(stream, acceptor.clone(), state.clone()));
            },
            Some(finished) = connections.join_next(), if !connections.is_empty() => {
                finished.discarded("an Elasticsearch fault proxy connection ended");
            },
        }
    }
    connections.shutdown().await;
    Ok(())
}

async fn serve_connection(stream: TcpStream, acceptor: TlsAcceptor, state: Arc<ProxyState>) {
    let Ok(stream) = acceptor.accept(stream).await else {
        return;
    };
    let disconnect = CancellationToken::new();
    let end = disconnect.clone();
    let builder = Builder::new(TokioExecutor::new());
    let connection = builder.serve_connection(
        TokioIo::new(stream),
        service_fn(move |request| {
            let state = state.clone();
            let disconnect = disconnect.clone();
            async move { Ok::<_, Infallible>(handle_request(state, request, disconnect).await) }
        }),
    );
    nervix_primitives::select! {
        () = end.cancelled() => {},
        result = connection => {
            result.discarded("the Elasticsearch fault proxy may close connections on demand");
        }
    }
}

async fn handle_request(
    state: Arc<ProxyState>,
    request: HttpRequest<Incoming>,
    disconnect: CancellationToken,
) -> HttpResponse<Full<Bytes>> {
    let method = request.method().clone();
    let is_bulk = method == Method::POST && request.uri().path().ends_with("/_bulk");
    let path_and_query = match request.uri().path_and_query() {
        Some(pq) => pq.as_str().to_owned(),
        None => "/".to_owned(),
    };
    let authorization_header = request.headers().get(AUTHORIZATION).cloned();
    let authorization_scheme = if let Some(value) = &authorization_header
        && let Ok(text) = value.to_str()
        && let Some(scheme) = text.split_whitespace().next()
    {
        Some(scheme.to_owned())
    } else {
        None
    };
    let content_type_header = request.headers().get(CONTENT_TYPE).cloned();
    let content_type = if let Some(value) = &content_type_header
        && let Ok(text) = value.to_str()
    {
        Some(text.to_owned())
    } else {
        None
    };

    let body = match Limited::new(request.into_body(), PROXY_BODY_LIMIT_BYTES)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &serde_json::json!({ "error": "request body exceeded proxy limit" }),
            );
        }
    };

    state.observed.lock().await.push(ObservedRequest {
        method: method.as_str().to_owned(),
        path_and_query: path_and_query.clone(),
        authorization_scheme,
        content_type: content_type.clone(),
        body: body.to_vec(),
    });

    let action = {
        let mut actions = state.actions.lock().await;
        if actions
            .front()
            .is_some_and(|queued| !queued.bulk_only || is_bulk)
        {
            actions.pop_front().map(|queued| queued.action)
        } else {
            None
        }
    }
    .unwrap_or(ProxyAction::Forward { received: None });

    match action {
        ProxyAction::Forward { received } => {
            notify(received);
            forward_to_upstream(
                &state,
                method,
                &path_and_query,
                authorization_header,
                content_type_header,
                body,
            )
            .await
        }
        ProxyAction::Delay {
            stage,
            timing,
            received,
        } => {
            if stage == DelayStage::BeforeForward {
                notify(received);
                if !timing.released().await {
                    return json_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        &serde_json::json!({ "error": "proxy delay cancelled before forward" }),
                    );
                }
                forward_to_upstream(
                    &state,
                    method,
                    &path_and_query,
                    authorization_header,
                    content_type_header,
                    body,
                )
                .await
            } else {
                let upstream = forward_to_upstream(
                    &state,
                    method,
                    &path_and_query,
                    authorization_header,
                    content_type_header,
                    body,
                )
                .await;
                notify(received);
                if !timing.released().await {
                    return json_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        &serde_json::json!({ "error": "proxy delay cancelled after forward" }),
                    );
                }
                upstream
            }
        }
        ProxyAction::DropAfterAcceptance {
            accepted,
            release_drop,
        } => {
            let upstream = forward_raw(
                &state,
                method,
                &path_and_query,
                authorization_header,
                content_type_header,
                body,
            )
            .await;
            let Ok((status, content_type, bytes)) = upstream else {
                return json_response(
                    StatusCode::BAD_GATEWAY,
                    &serde_json::json!({ "error": "upstream Elasticsearch unreachable" }),
                );
            };
            if !upstream_accepted(status, &path_and_query, &bytes) {
                return build_response(status, content_type.as_deref(), bytes);
            }
            accepted
                .send(())
                .means_peer_left("Elasticsearch drop-after-acceptance observer");
            if let Some(release) = release_drop {
                release.await.discarded(
                    "the test may drop the release signal when disconnecting the writer",
                );
            }
            disconnect.cancel();
            pending().await
        }
        ProxyAction::IncompleteBulkItems {
            keep_items,
            received,
        } => {
            notify(received);
            let upstream = forward_raw(
                &state,
                method,
                &path_and_query,
                authorization_header,
                content_type_header,
                body,
            )
            .await;
            let Ok((status, content_type, bytes)) = upstream else {
                return json_response(
                    StatusCode::BAD_GATEWAY,
                    &serde_json::json!({ "error": "upstream Elasticsearch unreachable" }),
                );
            };
            if let Some(truncated) = truncate_successful_bulk_items(status, &bytes, keep_items) {
                return build_response(status, content_type.as_deref(), truncated);
            }
            build_response(status, content_type.as_deref(), bytes)
        }
        ProxyAction::ServiceError {
            status,
            body,
            received,
        } => {
            notify(received);
            json_response(status, &body)
        }
    }
}

fn notify(signal: Option<oneshot::Sender<()>>) {
    if let Some(sender) = signal {
        sender
            .send(())
            .means_peer_left("Elasticsearch proxy observer");
    }
}

/// Checks whether upstream Elasticsearch genuinely accepted the request (never treating a real
/// failure or bulk item error as accepted).
pub fn upstream_accepted(status: StatusCode, path_and_query: &str, body: &[u8]) -> bool {
    if !status.is_success() {
        return false;
    }
    let path = path_and_query.split('?').next().unwrap_or(path_and_query);
    if path.ends_with("/_bulk") || path == "/_bulk" {
        let Ok(parsed) = serde_json::from_slice::<Value>(body) else {
            return false;
        };
        if parsed["errors"] != Value::Bool(false) {
            return false;
        }
        let Some(items) = parsed["items"].as_array() else {
            return false;
        };
        return !items.is_empty()
            && items.iter().all(|item| {
                let Some(obj) = item.as_object() else {
                    return false;
                };
                let Some(entry) = obj.values().next() else {
                    return false;
                };
                let Some(code) = entry["status"].as_u64() else {
                    return false;
                };
                (200..300).contains(&code)
            });
    }
    true
}

/// Truncates the `"items"` array of a successful bulk response, never rewriting an upstream
/// failure into a success.
pub fn truncate_successful_bulk_items(
    status: StatusCode,
    body: &[u8],
    keep_items: usize,
) -> Option<Bytes> {
    if status != StatusCode::OK {
        return None;
    }
    let mut parsed: Value = serde_json::from_slice(body).ok()?;
    if parsed["errors"] != Value::Bool(false) {
        return None;
    }
    let items = parsed.get_mut("items")?.as_array_mut()?;
    if items.len() <= keep_items {
        return None;
    }
    items.truncate(keep_items);
    let encoded = serde_json::to_vec(&parsed).ok()?;
    Some(Bytes::from(encoded))
}

async fn forward_to_upstream(
    state: &ProxyState,
    method: Method,
    path_and_query: &str,
    authorization: Option<hyper::header::HeaderValue>,
    content_type: Option<hyper::header::HeaderValue>,
    body: Bytes,
) -> HttpResponse<Full<Bytes>> {
    match forward_raw(
        state,
        method,
        path_and_query,
        authorization,
        content_type,
        body,
    )
    .await
    {
        Ok((status, content_type, bytes)) => build_response(status, content_type.as_deref(), bytes),
        Err(error) => json_response(
            StatusCode::BAD_GATEWAY,
            &serde_json::json!({
                "error": format!("upstream Elasticsearch request failed: {error}")
            }),
        ),
    }
}

async fn forward_raw(
    state: &ProxyState,
    method: Method,
    path_and_query: &str,
    authorization: Option<hyper::header::HeaderValue>,
    content_type: Option<hyper::header::HeaderValue>,
    body: Bytes,
) -> io::Result<(StatusCode, Option<String>, Bytes)> {
    let url = format!(
        "{}{}",
        state.upstream_origin.as_str().trim_end_matches('/'),
        path_and_query
    );
    let mut request = state.upstream_client.request(method, url).body(body);
    if let Some(auth) = authorization {
        request = request.header(AUTHORIZATION, auth);
    }
    if let Some(ct) = content_type {
        request = request.header(CONTENT_TYPE, ct);
    }
    let response = request
        .send()
        .await
        .map_err(|error| io::Error::other(error.without_url().to_string()))?;
    let status = response.status();
    let content_type = if let Some(value) = response.headers().get(CONTENT_TYPE)
        && let Ok(text) = value.to_str()
    {
        Some(text.to_owned())
    } else {
        None
    };
    let bytes = response
        .bytes()
        .await
        .map_err(|error| io::Error::other(error.without_url().to_string()))?;
    Ok((status, content_type, bytes))
}

fn build_response(
    status: StatusCode,
    content_type: Option<&str>,
    body: Bytes,
) -> HttpResponse<Full<Bytes>> {
    let mut response = HttpResponse::new(Full::new(body));
    *response.status_mut() = status;
    if let Some(ct) = content_type
        && let Ok(value) = hyper::header::HeaderValue::from_str(ct)
    {
        response.headers_mut().insert(CONTENT_TYPE, value);
    }
    response
}

fn json_response(status: StatusCode, body: &Value) -> HttpResponse<Full<Bytes>> {
    let bytes = serde_json::to_vec(body)
        .assured("a JSON value has a JSON representation")
        .into();
    build_response(status, Some("application/json"), bytes)
}

#[cfg(test)]
mod tests {
    use hyper::StatusCode;
    use serde_json::json;

    use super::{truncate_successful_bulk_items, upstream_accepted};

    #[test]
    fn fault_proxy_never_treats_real_failures_as_accepted_or_rewrites_them() {
        let bulk_ok = serde_json::to_vec(&json!({
            "errors": false,
            "items": [
                { "create": { "_id": "1", "status": 201 } },
                { "create": { "_id": "2", "status": 201 } }
            ]
        }))
        .expect("serialize bulk_ok");
        assert!(upstream_accepted(StatusCode::OK, "/idx/_bulk", &bulk_ok));
        let truncated = truncate_successful_bulk_items(StatusCode::OK, &bulk_ok, 1)
            .expect("should truncate valid bulk items");
        let parsed: serde_json::Value =
            serde_json::from_slice(&truncated).expect("parse truncated");
        assert_eq!(parsed["items"].as_array().map(Vec::len), Some(1));

        let bulk_partial_error = serde_json::to_vec(&json!({
            "errors": true,
            "items": [
                { "create": { "_id": "1", "status": 201 } },
                { "create": { "_id": "2", "status": 400 } }
            ]
        }))
        .expect("serialize bulk_partial_error");
        assert!(!upstream_accepted(
            StatusCode::OK,
            "/idx/_bulk",
            &bulk_partial_error
        ));
        assert!(truncate_successful_bulk_items(StatusCode::OK, &bulk_partial_error, 1).is_none());

        assert!(!upstream_accepted(
            StatusCode::FORBIDDEN,
            "/idx/_bulk",
            br#"{"error":"denied"}"#
        ));
        assert!(
            truncate_successful_bulk_items(StatusCode::INTERNAL_SERVER_ERROR, &bulk_ok, 1)
                .is_none()
        );
    }
}
