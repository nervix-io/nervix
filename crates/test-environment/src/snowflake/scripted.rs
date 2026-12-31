//! Outside the layer order: independent scripted HTTPS peer for Snowflake SQL API v2 cases that
//! Fakesnow cannot accurately emulate.
//!
//! - **Owns.** An in-process verified-TLS HTTP/1.1 server signed by a test CA that serves scripted
//!   JSON responses, authentication/throttling refusals, truncated, stalled and missing answers,
//!   malformed metadata, nanosecond pre-epoch timestamps and accurate structured `ARRAY` metadata
//!   (`ELEMENT_TYPES` and query-bound `DESCRIBE RESULT`), and the record of each request a
//!   Snowflake peer of this crate receives.
//! - **Depends on.** `hyper`, `tokio-rustls`, `rcgen`, `nervix-crypto`, `nervix-primitives` and
//!   `serde_json`.
//! - **Must not know.** Nervix product connectors, Docker containers or live Snowflake accounts.

use std::{
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    future::pending,
    io,
    net::{Ipv4Addr, SocketAddr},
};

use error_stack::Report;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, request::Parts};
use http_body_util::{BodyExt as _, Full};
use hyper::{body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use nervix_primitives::{
    net::TcpListener,
    sync::{
        Arc, StdArc,
        atomic::{AtomicU64, Ordering},
        blocking::Mutex,
    },
    task::{AbortOnDropHandle, consume_budget, spawn},
};
use nervix_recovery::Discarded as _;
use thiserror::Error;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_rustls::TlsAcceptor;

use super::front::{VerifiedKeyPairJwt, verify_keypair_jwt_at};

/// The header that names the kind of credential a request carries.
const TOKEN_TYPE: &str = "x-snowflake-authorization-token-type";

/// Independent JWT verification configuration for [`ScriptedSnowflakeServer`].
#[derive(Clone)]
struct ScriptedJwtVerifier {
    public_keys: Arc<BTreeMap<(String, String), Vec<u8>>>,
    now_secs: Arc<AtomicU64>,
}

/// A captured incoming HTTP request received by a Snowflake peer of this crate.
///
/// The `Authorization` header value is recorded only as presence (`has_authorization`), never as a
/// plaintext secret. When key-pair verification is enabled, the verified public JWT claims are
/// recorded in `verified_jwt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedRequest {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub has_authorization: bool,
    /// The kind of credential the request named, if it named one.
    pub token_type: Option<String>,
    /// How the client named itself, if it did.
    pub user_agent: Option<String>,
    /// Verified `KEYPAIR_JWT` claims when the peer checks signatures.
    pub verified_jwt: Option<VerifiedKeyPairJwt>,
    pub body: Vec<u8>,
}

impl CapturedRequest {
    pub(super) fn of(parts: &Parts, body: Vec<u8>) -> Self {
        Self::of_with_jwt(parts, body, None)
    }

    pub(super) fn of_with_jwt(
        parts: &Parts,
        body: Vec<u8>,
        verified_jwt: Option<VerifiedKeyPairJwt>,
    ) -> Self {
        let named = |name: &str| {
            let value = parts.headers.get(name)?;
            Some(String::from_utf8_lossy(value.as_bytes()).into_owned())
        };
        Self {
            method: parts.method.as_str().to_owned(),
            path: parts.uri.path().to_owned(),
            query: parts.uri.query().map(ToOwned::to_owned),
            has_authorization: parts.headers.contains_key(http::header::AUTHORIZATION),
            token_type: named(TOKEN_TYPE),
            user_agent: named(http::header::USER_AGENT.as_str()),
            verified_jwt,
            body,
        }
    }
}

/// A peer ends a connection instead of answering, which `hyper` does for a service that fails.
#[derive(Debug, Error)]
#[error("the peer ended the connection before its answer")]
pub(super) struct ConnectionEnded;

/// One scripted response queued on [`ScriptedSnowflakeServer`].
#[derive(Debug, Clone)]
pub enum ScriptedReply {
    /// A well-formed HTTP/1.1 JSON response served through `hyper`.
    Json {
        status: StatusCode,
        headers: Vec<(String, String)>,
        body: String,
    },
    /// A raw HTTP/1.1 response body (for malformed/non-JSON payloads).
    Raw {
        status: StatusCode,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
    /// A deliberately truncated HTTP/1.1 body written directly over TLS with a `Content-Length`
    /// larger than the bytes sent before closing the connection.
    TruncatedBody {
        status: StatusCode,
        advertised_length: usize,
        partial_bytes: Vec<u8>,
    },
    /// The same beginning of a body, after which the connection stays open and silent.
    StalledBody {
        status: StatusCode,
        advertised_length: usize,
        partial_bytes: Vec<u8>,
    },
    /// The request is read whole, and the connection ends without an answer to it.
    Disconnect,
    /// The request is read whole and never answered.
    Silence,
}

impl ScriptedReply {
    /// The answer this reply gives to a request that was read whole, or `None` where the
    /// connection ends instead.
    pub(super) async fn answer(self) -> Option<http::Response<Full<Bytes>>> {
        match self {
            Self::Disconnect => None,
            Self::Silence => pending().await,
            reply => Some(build_http_response(reply)),
        }
    }

    /// Construct a JSON response with status and body.
    #[must_use]
    pub fn json(status: StatusCode, body: serde_json::Value) -> Self {
        Self::Json {
            status,
            headers: Vec::new(),
            body: body.to_string(),
        }
    }

    /// Construct a JSON response from an exact raw JSON string (preserving exact decimal tokens).
    #[must_use]
    pub fn raw_json(status: StatusCode, body: impl Into<String>) -> Self {
        Self::Json {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    /// Construct a JSON response with extra HTTP headers (such as `Retry-After`).
    #[must_use]
    pub fn json_with_headers(
        status: StatusCode,
        headers: Vec<(String, String)>,
        body: serde_json::Value,
    ) -> Self {
        Self::Json {
            status,
            headers,
            body: body.to_string(),
        }
    }
}

/// An independent local HTTPS server for Snowflake SQL API v2 edge cases absent from Fakesnow.
pub struct ScriptedSnowflakeServer {
    address: SocketAddr,
    ca_pem: Vec<u8>,
    captured: Arc<Mutex<Vec<CapturedRequest>>>,
    _server: AbortOnDropHandle<()>,
}

impl ScriptedSnowflakeServer {
    /// Start a scripted HTTPS peer with a generated test CA that serves `replies` in FIFO order.
    pub async fn start(replies: Vec<ScriptedReply>) -> io::Result<Self> {
        Self::start_inner(replies, None).await
    }

    /// Start a scripted HTTPS peer that independently verifies `KEYPAIR_JWT` signatures and
    /// expiry against `now_secs` before serving each queued reply, refusing invalid or expired
    /// JWTs with HTTP 401 (`390144`).
    pub async fn start_verifying_keypair(
        replies: Vec<ScriptedReply>,
        account: &str,
        user: &str,
        fingerprint_b64: &str,
        spki_der: Vec<u8>,
        now_secs: Arc<AtomicU64>,
    ) -> io::Result<Self> {
        let mut public_keys = BTreeMap::new();
        let subject = format!(
            "{}.{}",
            account.to_ascii_uppercase(),
            user.to_ascii_uppercase()
        );
        public_keys.insert((subject, fingerprint_b64.to_owned()), spki_der);
        let verifier = ScriptedJwtVerifier {
            public_keys: Arc::new(public_keys),
            now_secs,
        };
        Self::start_inner(replies, Some(verifier)).await
    }

    async fn start_inner(
        replies: Vec<ScriptedReply>,
        verifier: Option<ScriptedJwtVerifier>,
    ) -> io::Result<Self> {
        let (ca_pem, server_config) = generate_scripted_tls()?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let acceptor = TlsAcceptor::from(server_config);
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_for_server = captured.clone();

        let server = spawn(async move {
            loop {
                consume_budget().await;
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let acceptor = acceptor.clone();
                let queue = queue.clone();
                let captured = captured_for_server.clone();
                let verifier = verifier.clone();
                spawn(async move {
                    serve_scripted_connection(acceptor, stream, queue, captured, verifier).await;
                });
            }
        });

        Ok(Self {
            address,
            ca_pem,
            captured,
            _server: AbortOnDropHandle::new(server),
        })
    }

    /// Start a stateful structured-array metadata HTTPS peer that ties `DESCRIBE RESULT '<handle>'`
    /// to real query handles issued during the same session and answers
    /// `INFORMATION_SCHEMA.ELEMENT_TYPES`.
    pub async fn start_structured_array_peer() -> io::Result<Self> {
        let (ca_pem, server_config) = generate_scripted_tls()?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let acceptor = TlsAcceptor::from(server_config);
        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_for_server = captured.clone();
        let issued_queries = Arc::new(Mutex::new(BTreeMap::<String, String>::new()));

        let server = spawn(async move {
            loop {
                consume_budget().await;
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let acceptor = acceptor.clone();
                let captured = captured_for_server.clone();
                let issued_queries = issued_queries.clone();
                spawn(async move {
                    serve_structured_array_connection(acceptor, stream, captured, issued_queries)
                        .await;
                });
            }
        });

        Ok(Self {
            address,
            ca_pem,
            captured,
            _server: AbortOnDropHandle::new(server),
        })
    }

    /// The explicit local HTTPS origin (`https://localhost:<port>`).
    #[must_use]
    pub fn origin(&self) -> String {
        format!("https://localhost:{}", self.address.port())
    }

    /// The test CA certificate PEM that signs this peer's leaf certificate.
    #[must_use]
    pub fn ca_pem(&self) -> &[u8] {
        &self.ca_pem
    }

    /// Snapshot of every request captured so far.
    #[must_use]
    pub fn captured_requests(&self) -> Vec<CapturedRequest> {
        self.captured.lock().clone()
    }
}

async fn serve_scripted_connection(
    acceptor: TlsAcceptor,
    stream: nervix_primitives::net::TcpStream,
    queue: Arc<Mutex<VecDeque<ScriptedReply>>>,
    captured: Arc<Mutex<Vec<CapturedRequest>>>,
    verifier: Option<ScriptedJwtVerifier>,
) {
    let Ok(mut tls_stream) = acceptor.accept(stream).await else {
        return;
    };

    let next_is_partial = matches!(
        queue.lock().front(),
        Some(ScriptedReply::TruncatedBody { .. } | ScriptedReply::StalledBody { .. })
    );
    if next_is_partial {
        let partial = queue.lock().pop_front();
        let stalls = matches!(partial, Some(ScriptedReply::StalledBody { .. }));
        let Some(
            ScriptedReply::TruncatedBody {
                status,
                advertised_length,
                partial_bytes,
            }
            | ScriptedReply::StalledBody {
                status,
                advertised_length,
                partial_bytes,
            },
        ) = partial
        else {
            return;
        };
        let mut scratch = [0_u8; 4096];
        let _read = tls_stream.read(&mut scratch).await;
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: \
             {advertised_length}\r\nConnection: close\r\n\r\n",
            status.as_u16(),
            status.canonical_reason().unwrap_or("Error")
        );
        tls_stream
            .write_all(head.as_bytes())
            .await
            .discarded("peer intentionally truncates the connection");
        tls_stream
            .write_all(&partial_bytes)
            .await
            .discarded("peer intentionally truncates the connection");
        tls_stream
            .flush()
            .await
            .discarded("peer intentionally truncates the connection");
        if stalls {
            let _ended = tls_stream.read(&mut scratch).await;
            return;
        }
        tls_stream
            .shutdown()
            .await
            .discarded("peer intentionally truncates the connection");
        return;
    }

    let connection = http1::Builder::new().keep_alive(false).serve_connection(
        TokioIo::new(tls_stream),
        service_fn(move |request: http::Request<hyper::body::Incoming>| {
            let queue = queue.clone();
            let captured = captured.clone();
            let verifier = verifier.clone();
            async move {
                let (parts, body) = request.into_parts();
                let bytes = match body.collect().await {
                    Ok(collected) => collected.to_bytes().to_vec(),
                    Err(_) => Vec::new(),
                };
                let verified_jwt = if let Some(verifier) = &verifier {
                    let token_type = match parts.headers.get(TOKEN_TYPE) {
                        Some(value) => value.to_str().ok(),
                        None => None,
                    };
                    let bearer = match parts.headers.get(http::header::AUTHORIZATION) {
                        Some(value) => match value.to_str() {
                            Ok(text) => text.strip_prefix("Bearer "),
                            Err(_) => None,
                        },
                        None => None,
                    };
                    let verified = match (token_type, bearer) {
                        (Some("KEYPAIR_JWT"), Some(jwt)) => verify_keypair_jwt_at(
                            jwt,
                            &verifier.public_keys,
                            verifier.now_secs.load(Ordering::Relaxed),
                        ),
                        _ => None,
                    };
                    if verified.is_none() {
                        captured
                            .lock()
                            .push(CapturedRequest::of_with_jwt(&parts, bytes, None));
                        let refusal = ScriptedReply::json(
                            StatusCode::UNAUTHORIZED,
                            serde_json::json!({
                                "code": "390144",
                                "message": "JWT token is invalid.",
                            }),
                        );
                        return Ok(build_http_response(refusal));
                    }
                    verified
                } else {
                    None
                };
                captured
                    .lock()
                    .push(CapturedRequest::of_with_jwt(&parts, bytes, verified_jwt));
                let reply = queue.lock().pop_front().unwrap_or_else(|| {
                    ScriptedReply::json(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        serde_json::json!({
                            "code": "999999",
                            "message": "no scripted reply remaining"
                        }),
                    )
                });
                let Some(answer) = reply.answer().await else {
                    return Err(Report::new(ConnectionEnded));
                };
                Ok(answer)
            }
        }),
    );
    connection
        .await
        .discarded("a scripted test client may close its connection early");
}

async fn serve_structured_array_connection(
    acceptor: TlsAcceptor,
    stream: nervix_primitives::net::TcpStream,
    captured: Arc<Mutex<Vec<CapturedRequest>>>,
    issued_queries: Arc<Mutex<BTreeMap<String, String>>>,
) {
    let Ok(tls_stream) = acceptor.accept(stream).await else {
        return;
    };
    let connection = http1::Builder::new().keep_alive(false).serve_connection(
        TokioIo::new(tls_stream),
        service_fn(move |request: http::Request<hyper::body::Incoming>| {
            let captured = captured.clone();
            let issued_queries = issued_queries.clone();
            async move {
                let (parts, body) = request.into_parts();
                let bytes = match body.collect().await {
                    Ok(collected) => collected.to_bytes().to_vec(),
                    Err(_) => Vec::new(),
                };
                let reply = handle_structured_array_statement(&bytes, &issued_queries);
                captured.lock().push(CapturedRequest::of(&parts, bytes));
                Ok::<_, Infallible>(build_http_response(reply))
            }
        }),
    );
    connection
        .await
        .discarded("a scripted structured-array client may close its connection early");
}

fn handle_structured_array_statement(
    body: &[u8],
    issued_queries: &Mutex<BTreeMap<String, String>>,
) -> ScriptedReply {
    let parsed: serde_json::Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(_) => {
            return ScriptedReply::json(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"code": "390000", "message": "invalid JSON request"}),
            );
        }
    };
    let statement = match parsed.get("statement") {
        Some(serde_json::Value::String(text)) => text.trim(),
        _ => "",
    };

    if statement.contains("INFORMATION_SCHEMA.ELEMENT_TYPES") {
        return ScriptedReply::json(
            StatusCode::OK,
            serde_json::json!({
                "code": "090001",
                "sqlState": "00000",
                "message": "Statement executed successfully.",
                "statementHandle": "01b8-element-types-query",
                "resultSetMetaData": {
                    "format": "jsonv2",
                    "numRows": 2,
                    "rowType": [
                        {"name": "OBJECT_NAME", "type": "text", "nullable": false},
                        {"name": "COLLECTION_TYPE_IDENTIFIER", "type": "text", "nullable": false},
                        {"name": "DATA_TYPE", "type": "text", "nullable": false},
                        {"name": "NUMERIC_PRECISION", "type": "fixed", "nullable": true, "precision": 38, "scale": 0},
                        {"name": "NUMERIC_SCALE", "type": "fixed", "nullable": true, "precision": 38, "scale": 0},
                        {"name": "IS_NULLABLE", "type": "text", "nullable": false}
                    ],
                    "partitionInfo": [{"rowCount": 2}]
                },
                "data": [
                    ["STRUCTURED_ARRAYS", "IDS", "NUMBER", "20", "0", "NO"],
                    ["STRUCTURED_ARRAYS", "AMOUNTS", "NUMBER", "30", "9", "NO"]
                ]
            }),
        );
    }

    if let Some(target_handle) = parse_describe_result_handle(statement) {
        let known = issued_queries.lock().contains_key(target_handle);
        if !known {
            return ScriptedReply::json(
                StatusCode::UNPROCESSABLE_ENTITY,
                serde_json::json!({
                    "code": "002003",
                    "sqlState": "42S02",
                    "message": "Query result handle does not exist."
                }),
            );
        }
        return ScriptedReply::json(
            StatusCode::OK,
            serde_json::json!({
                "code": "090001",
                "sqlState": "00000",
                "message": "Statement executed successfully.",
                "statementHandle": "01b8-describe-result",
                "resultSetMetaData": {
                    "format": "jsonv2",
                    "numRows": 2,
                    "rowType": [
                        {"name": "name", "type": "text", "nullable": false},
                        {"name": "type", "type": "text", "nullable": false},
                        {"name": "null?", "type": "text", "nullable": false}
                    ],
                    "partitionInfo": [{"rowCount": 2}]
                },
                "data": [
                    ["IDS", "ARRAY(NUMBER(20,0) NOT NULL)", "N"],
                    ["AMOUNTS", "ARRAY(NUMBER(30,9) NOT NULL)", "N"]
                ]
            }),
        );
    }

    let handle = format!("01b8-structured-{}", uuid::Uuid::now_v7().simple());
    issued_queries
        .lock()
        .insert(handle.clone(), statement.to_string());
    // Use raw JSON so exact decimal values inside the JSON array string stay exact without any
    // intermediate floating-point conversion.
    let body = format!(
        r#"{{
  "code": "090001",
  "sqlState": "00000",
  "message": "Statement executed successfully.",
  "statementHandle": "{handle}",
  "resultSetMetaData": {{
    "format": "jsonv2",
    "numRows": 1,
    "rowType": [
      {{
        "name": "IDS",
        "type": "array",
        "nullable": false,
        "fields": [{{"type": "fixed", "nullable": false, "precision": 20, "scale": 0}}]
      }},
      {{
        "name": "AMOUNTS",
        "type": "array",
        "nullable": false,
        "fields": [{{"type": "fixed", "nullable": false, "precision": 30, "scale": 9}}]
      }}
    ],
    "partitionInfo": [{{"rowCount": 1}}]
  }},
  "data": [["[2,5,8]", "[123456789012345678901.123456789,0.000000001]"]]
}}"#
    );
    ScriptedReply::raw_json(StatusCode::OK, body)
}

fn parse_describe_result_handle(statement: &str) -> Option<&str> {
    let trimmed = statement.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();
    let prefix = "DESCRIBE RESULT '";
    if !upper.starts_with(prefix) || !trimmed.ends_with('\'') {
        return None;
    }
    let start = prefix.len();
    let end = trimmed.len().checked_sub(1)?;
    if start >= end {
        return None;
    }
    Some(&trimmed[start..end])
}

/// The HTTP response `reply` describes.
fn build_http_response(reply: ScriptedReply) -> http::Response<Full<Bytes>> {
    match reply {
        ScriptedReply::Json {
            status,
            headers,
            body,
        } => {
            let mut response = http::Response::new(Full::new(Bytes::from(body)));
            *response.status_mut() = status;
            response.headers_mut().insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            apply_headers(response.headers_mut(), &headers);
            response
        }
        ScriptedReply::Raw {
            status,
            headers,
            body,
        } => {
            let mut response = http::Response::new(Full::new(Bytes::from(body)));
            *response.status_mut() = status;
            apply_headers(response.headers_mut(), &headers);
            response
        }
        ScriptedReply::TruncatedBody { .. }
        | ScriptedReply::StalledBody { .. }
        | ScriptedReply::Disconnect
        | ScriptedReply::Silence => {
            let mut response = http::Response::new(Full::new(Bytes::new()));
            *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            response
        }
    }
}

fn apply_headers(map: &mut HeaderMap, headers: &[(String, String)]) {
    for (name, value) in headers {
        if let (Ok(header_name), Ok(header_value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            map.insert(header_name, header_value);
        }
    }
}

/// Generate a standalone self-signed CA and a leaf certificate for the HTTPS servers of this
/// fixture that run in the test process. It names `localhost`, `127.0.0.1` and
/// `snowflake.nervix.test`, the name a test's own DNS can give such a server.
pub fn generate_scripted_tls() -> io::Result<(Vec<u8>, StdArc<rustls::ServerConfig>)> {
    let failure = |error: rcgen::Error| io::Error::other(format!("scripted TLS: {error}"));
    let ca_key = rcgen::KeyPair::generate().map_err(failure)?;
    let mut ca = rcgen::CertificateParams::new(Vec::<String>::new()).map_err(failure)?;
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(rcgen::DnType::CommonName, "Snowflake scripted fixture CA");
    let ca_certificate = ca.self_signed(&ca_key).map_err(failure)?;

    let leaf_key = rcgen::KeyPair::generate().map_err(failure)?;
    let names = vec!["localhost".to_owned(), "snowflake.nervix.test".to_owned()];
    let mut leaf = rcgen::CertificateParams::new(names).map_err(failure)?;
    leaf.subject_alt_names
        .push(rcgen::SanType::IpAddress(Ipv4Addr::LOCALHOST.into()));
    let leaf_certificate = leaf
        .signed_by(&leaf_key, &ca_certificate, &ca_key)
        .map_err(failure)?;

    let chain = vec![leaf_certificate.der().clone()];
    let key = rustls::pki_types::PrivateKeyDer::try_from(leaf_key.serialize_der())
        .map_err(|error| io::Error::other(format!("scripted TLS key: {error}")))?;
    let mut config =
        rustls::ServerConfig::builder_with_provider(nervix_crypto::tls::fips_provider())
            .with_safe_default_protocol_versions()
            .map_err(|error| io::Error::other(format!("scripted TLS config: {error}")))?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|error| io::Error::other(format!("scripted TLS cert: {error}")))?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok((ca_certificate.pem().into_bytes(), StdArc::new(config)))
}
