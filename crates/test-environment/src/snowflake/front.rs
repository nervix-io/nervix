//! Outside the layer order: a recording HTTPS front before the local Snowflake service.
//!
//! - **Owns.** An in-process verified-TLS HTTP/1.1 server that passes each request to a running
//!   [`SnowflakeService`] and its answer back, the record of what was asked, and what Fakesnow
//!   leaves out of Snowflake's contract: the sign-in with an access token that can be revoked, the
//!   element types of list columns in `DESCRIBE TABLE`, the `AUTOCOMMIT` parameter of a session, an
//!   insert whose answer does not arrive at once, and one that only a cancellation ends.
//! - **Depends on.** `hyper`, `tokio-rustls`, `reqwest`, `serde_json`, and the scripted peer's
//!   test certificates, captured requests and replies.
//! - **Must not know.** Nervix product connectors, Docker containers or live Snowflake accounts.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    future::pending,
    io,
    net::{Ipv4Addr, SocketAddr},
};

use aws_lc_rs::{
    digest::{SHA256, digest as sha256_digest},
    encoding::{AsDer as _, Pkcs8V1Der, PublicKeyX509Der},
    rsa::{KeyPair as RsaKeyPair, KeySize as RsaKeySize},
    signature::{KeyPair as _, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey},
};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD as BASE64_STANDARD, URL_SAFE_NO_PAD as BASE64_URL},
};
use error_stack::{Report, ResultExt as _};
use http::{HeaderMap, HeaderValue, Method, Response, StatusCode, header, request::Parts};
use http_body_util::{BodyExt as _, Full};
use hyper::{
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{Arc, blocking::Mutex},
    task::{AbortOnDropHandle, JoinSet, consume_budget, spawn},
    time::Instant,
};
use nervix_recovery::Discarded as _;
use reqwest::{Certificate, Client, redirect::Policy};
use serde::Deserialize;
use tokio_rustls::TlsAcceptor;
use url::{Url, form_urlencoded};
use uuid::Uuid;

use super::{
    SnowflakeService,
    scripted::{CapturedRequest, ConnectionEnded, ScriptedReply, generate_scripted_tls},
};

/// The headers that describe one connection or one body's framing, which each side writes itself.
const HOP_HEADERS: [header::HeaderName; 4] = [
    header::HOST,
    header::CONNECTION,
    header::CONTENT_LENGTH,
    header::TRANSFER_ENCODING,
];

/// The query parameter with which a client asks for an answer before its statement has ended.
const ASYNC: &str = "async";

/// What a request asks Snowflake to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnowflakeOperation {
    /// Runs a statement whose first word is `keyword`, in upper case.
    Submit {
        keyword: String,
        request_id: Option<String>,
        retry: bool,
        /// Whether the client asked for an answer before the statement has ended.
        asynchronous: bool,
    },
    /// Reads the state of the statement `handle`, or one further part of its result.
    Read { handle: String },
    /// Asks to cancel the statement `handle`.
    Cancel { handle: String },
    /// Anything the SQL API does not define.
    Other,
}

impl SnowflakeOperation {
    fn of(parts: &Parts, statement: Option<&str>) -> Self {
        let segments = parts
            .uri
            .path()
            .split('/')
            .filter(|segment| !segment.is_empty())
            .collect::<Vec<_>>();
        let ["api", "v2", "statements", rest @ ..] = segments.as_slice() else {
            return Self::Other;
        };
        match (&parts.method, rest) {
            (&Method::POST, []) => {
                let mut request_id = None;
                let mut retry = false;
                let mut asynchronous = false;
                let query = parts.uri.query().unwrap_or_default();
                for (name, value) in form_urlencoded::parse(query.as_bytes()) {
                    match name.as_ref() {
                        "requestId" => request_id = Some(value.into_owned()),
                        "retry" => retry = value == "true",
                        ASYNC => asynchronous = value == "true",
                        _ => {}
                    }
                }
                let mut words = statement.unwrap_or_default().split_whitespace();
                let keyword = words.next().unwrap_or_default();
                Self::Submit {
                    keyword: keyword.to_ascii_uppercase(),
                    request_id,
                    retry,
                    asynchronous,
                }
            }
            (&Method::GET, [handle]) => Self::Read {
                handle: (*handle).to_owned(),
            },
            (&Method::POST, [handle, "cancel"]) => Self::Cancel {
                handle: (*handle).to_owned(),
            },
            _ => Self::Other,
        }
    }

    /// Whether the request runs an `INSERT`.
    #[must_use]
    pub fn is_insert(&self) -> bool {
        matches!(self, Self::Submit { keyword, .. } if keyword == "INSERT")
    }
}

/// What became of the answer to a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrontAnswer {
    /// The client was sent an answer with this status.
    Sent(StatusCode),
    /// The service answered with this status, and the connection ended before the answer left.
    Lost(StatusCode),
    /// The connection ended, and the service never had the request.
    Dropped,
}

/// A disposable synthetic RSA-2048 key pair generated for local Snowflake key-pair tests.
#[derive(Clone)]
pub struct SyntheticRsaKeyPair {
    pub private_key_pem: String,
    pub spki_der: Vec<u8>,
    pub fingerprint: String,
}

impl fmt::Debug for SyntheticRsaKeyPair {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SyntheticRsaKeyPair")
            .field("fingerprint", &self.fingerprint)
            .finish_non_exhaustive()
    }
}

/// Generates a fresh disposable synthetic 2048-bit RSA PKCS#8 PEM key pair and its SHA-256
/// SubjectPublicKeyInfo fingerprint using AWS-LC directly (independent of `nervix-crypto`).
pub fn generate_synthetic_rsa_key_pair() -> io::Result<SyntheticRsaKeyPair> {
    let key_pair = RsaKeyPair::generate(RsaKeySize::Rsa2048)
        .map_err(|_| io::Error::other("failed to generate synthetic RSA-2048 key"))?;
    let pkcs8: Pkcs8V1Der<'static> = key_pair
        .as_der()
        .map_err(|_| io::Error::other("failed to export synthetic RSA PKCS#8 DER"))?;
    let spki: PublicKeyX509Der<'static> = key_pair
        .public_key()
        .as_der()
        .map_err(|_| io::Error::other("failed to export synthetic RSA SPKI DER"))?;
    let digest = sha256_digest(&SHA256, spki.as_ref());
    let fingerprint = BASE64_STANDARD.encode(digest.as_ref());
    let encoded = BASE64_STANDARD.encode(pkcs8.as_ref());
    let mut private_key_pem = String::from("-----BEGIN PRIVATE KEY-----\n");
    let mut rest = encoded.as_str();
    while !rest.is_empty() {
        let split = rest.len().min(64);
        let (line, tail) = rest.split_at(split);
        private_key_pem.push_str(line);
        private_key_pem.push('\n');
        rest = tail;
    }
    private_key_pem.push_str("-----END PRIVATE KEY-----\n");
    Ok(SyntheticRsaKeyPair {
        private_key_pem,
        spki_der: spki.as_ref().to_vec(),
        fingerprint,
    })
}

/// Metadata recorded after independently verifying a `KEYPAIR_JWT` request.
/// Contains only public header/claim metadata, never the raw JWT or private key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedKeyPairJwt {
    pub algorithm: String,
    pub issuer: String,
    pub subject: String,
    pub fingerprint: String,
    pub issued_at: u64,
    pub expires_at: u64,
}

/// One request the front received.
#[derive(Debug, Clone)]
pub struct FrontRequest {
    pub request: CapturedRequest,
    pub operation: SnowflakeOperation,
    /// When the whole request had arrived.
    pub received_at: Instant,
    /// `None` while the service works on the request or the front holds it.
    pub answer: Option<FrontAnswer>,
    /// How many rows the service said an insert appended, in its answer to this request or to a
    /// later question about the insert, and whether or not that answer left.
    pub appended_rows: Option<u64>,
    /// Populated when the request carried a valid, independently verified `KEYPAIR_JWT`.
    pub verified_jwt: Option<VerifiedKeyPairJwt>,
}

/// What the front does with an insert instead of passing its answer back at once.
#[derive(Debug, Clone)]
pub enum InsertIntervention {
    /// The service carries the insert out, and the connection ends before its answer leaves.
    LoseAnswer,
    /// The service carries the insert out behind an answer that it still runs. The next `reads`
    /// questions about it get the same answer, and the service answers those after them.
    KeepRunning { reads: usize },
    /// The service carries the insert out behind an answer that it still runs. Every question about
    /// it gets the same answer until [`SnowflakeFront::finish_running_inserts`].
    KeepRunningUntilFinished,
    /// The insert never reaches the service, and only its client's cancellation ends it. Until then
    /// it is answered as one that still runs, and after that as cancelled. A client that asked for
    /// no answer before the insert has ended gets none, as Snowflake would hold it back.
    RunUntilCancelled,
    /// `reply` answers the insert, which never reaches the service.
    Reply(ScriptedReply),
}

/// A recording HTTPS front before a running [`SnowflakeService`].
///
/// It refuses every access token it was not told to accept, shows the element types and the
/// `AUTOCOMMIT` parameter Fakesnow leaves out, and can keep an insert's answer from arriving at
/// once. Every other answer is the service's own.
pub struct SnowflakeFront {
    address: SocketAddr,
    ca_pem: Vec<u8>,
    desk: Arc<FrontDesk>,
    _server: AbortOnDropHandle<()>,
}

impl fmt::Debug for SnowflakeFront {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SnowflakeFront")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl SnowflakeFront {
    /// Starts a front before `service`, under a certificate authority of its own, that accepts the
    /// fixture's synthetic token.
    pub async fn start(service: &SnowflakeService) -> io::Result<Self> {
        let (ca_pem, server_config) = generate_scripted_tls()?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let desk = Arc::new(FrontDesk::before(service)?);
        let server = spawn(serve(
            listener,
            TlsAcceptor::from(server_config),
            desk.clone(),
        ));
        Ok(Self {
            address,
            ca_pem,
            desk,
            _server: AbortOnDropHandle::new(server),
        })
    }

    /// The front's HTTPS origin (`https://127.0.0.1:<port>`).
    #[must_use]
    pub fn origin(&self) -> String {
        format!("https://{}", self.address)
    }

    /// The certificate authority that signs the front's certificate.
    #[must_use]
    pub fn ca_pem(&self) -> &[u8] {
        &self.ca_pem
    }

    /// Accepts `token` from now on, beside those it accepts already.
    pub fn accept_token(&self, token: impl Into<String>) {
        self.desk.state.lock().tokens.insert(token.into());
    }

    /// Refuses `token` from now on.
    pub fn revoke_token(&self, token: &str) {
        self.desk.state.lock().tokens.remove(token);
    }

    /// Registers a public key for `qualified_username` (`<ACCOUNT>.<USER>`, uppercase) beside any
    /// already-registered keys so dual-key rotation works.
    pub fn register_public_key(
        &self,
        qualified_username: impl Into<String>,
        spki_der: Vec<u8>,
        fingerprint: impl Into<String>,
    ) {
        self.desk
            .state
            .lock()
            .public_keys
            .insert((qualified_username.into(), fingerprint.into()), spki_der);
    }

    /// Revokes one registered public key for `qualified_username`.
    pub fn revoke_public_key(&self, qualified_username: &str, fingerprint: &str) {
        self.desk
            .state
            .lock()
            .public_keys
            .remove(&(qualified_username.to_owned(), fingerprint.to_owned()));
    }

    /// Shifts the front's verification clock by `offset_secs` seconds (positive = front clock is
    /// ahead of the client, making client tokens look expired; negative = front clock is behind).
    pub fn set_clock_offset_secs(&self, offset_secs: i64) {
        self.desk.state.lock().clock_offset_secs = offset_secs;
    }

    /// Forces the front to refuse authenticated requests with HTTP 403 / Snowflake code 390186
    /// (role not granted), or restores normal authorization when `false`.
    pub fn set_grant_refused(&self, refused: bool) {
        self.desk.state.lock().grant_refused = refused;
    }

    /// Shows the types in `columns`, by the name of their column, for the list columns of `table`
    /// in `DESCRIBE TABLE`, where Fakesnow shows only that a column holds a value of some type.
    /// They take the place of those shown for the table before. `table` is written as
    /// [`super::SnowflakeScope::qualified_table`] writes it.
    pub fn describe_list_columns(
        &self,
        table: impl Into<String>,
        columns: BTreeMap<String, String>,
    ) {
        self.desk
            .state
            .lock()
            .list_columns
            .insert(table.into(), columns);
    }

    /// Shows from now on whether a session commits each statement by itself, as after an
    /// administrator set `AUTOCOMMIT` for the user. It does until this says otherwise. The service
    /// commits every statement either way.
    pub fn set_autocommit(&self, is_on: bool) {
        self.desk.state.lock().autocommit = is_on;
    }

    /// Applies `intervention` to the next insert no earlier intervention takes.
    pub fn intervene_in_insert(&self, intervention: InsertIntervention) {
        self.desk.state.lock().interventions.push_back(intervention);
    }

    /// Takes every insert from now on without passing it on or answering it, until
    /// [`Self::answer_inserts`]. Its connection stays open.
    pub fn leave_inserts_unanswered(&self) {
        self.desk.state.lock().inserts_unanswered = true;
    }

    /// Passes inserts on and answers them again. One that arrived before stays without an answer.
    pub fn answer_inserts(&self) {
        self.desk.state.lock().inserts_unanswered = false;
    }

    /// How many inserts the front still calls running.
    #[must_use]
    pub fn running_inserts(&self) -> usize {
        self.desk.state.lock().running.len()
    }

    /// Ends every insert the front still calls running, so that the service answers the next
    /// question about it. One that only a cancellation ends goes on.
    pub fn finish_running_inserts(&self) {
        self.desk
            .state
            .lock()
            .running
            .retain(|_, running| matches!(running.until, RunningUntil::Cancelled));
    }

    /// Every request so far, in the order they arrived.
    #[must_use]
    pub fn requests(&self) -> Vec<FrontRequest> {
        self.desk.state.lock().requests.clone()
    }
}

/// The part of a submission the front reads.
#[derive(Deserialize)]
struct SubmittedStatement {
    statement: String,
}

/// What the front has to know of a statement the service took, to deal with its result.
enum TakenStatement {
    /// An insert. The requests recorded at these positions submitted it.
    Insert { submissions: Vec<usize> },
    /// The description of the table that has this name in a statement.
    Description { table: String },
    /// The question whether a session commits each statement by itself.
    Autocommit,
}

impl TakenStatement {
    /// What the front has to know of `statement`, which is no insert, if anything.
    fn of(statement: &str) -> Option<Self> {
        if let Some(table) = described_table(statement) {
            return Some(Self::Description {
                table: table.to_owned(),
            });
        }
        shows_autocommit(statement).then_some(Self::Autocommit)
    }
}

/// An insert the front calls running.
struct RunningInsert {
    until: RunningUntil,
    answer: Response<Bytes>,
}

/// What ends an insert that the front calls running.
enum RunningUntil {
    /// So many further questions about it.
    Read(usize),
    /// The test alone.
    Finished,
    /// The client's cancellation alone. The service does not have such an insert.
    Cancelled,
}

/// When the service answers a statement that is submitted to it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AnswerTime {
    /// As soon as it has the statement.
    AtOnce,
    /// Once the statement has ended.
    AtItsEnd,
}

/// How the front leaves a request it has dealt with.
enum Ending {
    /// The client is sent this answer.
    Answer(Response<Full<Bytes>>),
    /// The connection ends without an answer. The service had given this status, if it had the
    /// request at all.
    Disconnect(Option<StatusCode>),
}

impl Ending {
    /// What becomes of the answer this way.
    fn answer(&self) -> FrontAnswer {
        match self {
            Self::Answer(answer) => FrontAnswer::Sent(answer.status()),
            Self::Disconnect(Some(status)) => FrontAnswer::Lost(*status),
            Self::Disconnect(None) => FrontAnswer::Dropped,
        }
    }
}

struct FrontState {
    /// The access tokens a request may sign in with.
    tokens: BTreeSet<String>,
    /// Registered `(qualified_username, spki_sha256_base64) -> spki_der` public keys for
    /// independent `KEYPAIR_JWT` verification.
    public_keys: BTreeMap<(String, String), Vec<u8>>,
    /// Simulated clock offset in seconds applied during JWT `iat`/`exp` checks.
    clock_offset_secs: i64,
    /// When true, authenticated requests are refused with HTTP 403 / Snowflake code 390186.
    grant_refused: bool,
    /// The type of each list column, by table and column.
    list_columns: BTreeMap<String, BTreeMap<String, String>>,
    /// Whether a session commits each statement by itself.
    autocommit: bool,
    interventions: VecDeque<InsertIntervention>,
    inserts_unanswered: bool,
    /// The statements the service took, by their handles.
    statements: BTreeMap<String, TakenStatement>,
    /// The inserts the front calls running, by their handles.
    running: BTreeMap<String, RunningInsert>,
    /// The handles of the inserts a cancellation ended.
    cancelled: BTreeSet<String>,
    requests: Vec<FrontRequest>,
}

impl FrontState {
    /// What happens to an insert that arrives now.
    fn next_intervention(&mut self) -> Option<InsertIntervention> {
        if self.inserts_unanswered {
            return Some(InsertIntervention::Reply(ScriptedReply::Silence));
        }
        self.interventions.pop_front()
    }

    /// Keeps that the request recorded at `position` submitted the insert `handle`. A repeated
    /// submission names the insert it repeats.
    fn keep_insert(&mut self, handle: String, position: usize) {
        if let Some(TakenStatement::Insert { submissions }) = self.statements.get_mut(&handle) {
            submissions.push(position);
            return;
        }
        let insert = TakenStatement::Insert {
            submissions: vec![position],
        };
        self.statements.insert(handle, insert);
    }
}

struct FrontDesk {
    service: Url,
    http: Client,
    state: Mutex<FrontState>,
}

async fn serve(listener: TcpListener, acceptor: TlsAcceptor, desk: Arc<FrontDesk>) {
    let mut connections = JoinSet::new();
    loop {
        consume_budget().await;
        nervix_primitives::select! {
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    continue;
                };
                connections.spawn(serve_connection(stream, acceptor.clone(), desk.clone()));
            },
            Some(finished) = connections.join_next(), if !connections.is_empty() => {
                finished.discarded("a connection ends when its client or its front does");
            },
        }
    }
}

async fn serve_connection(stream: TcpStream, acceptor: TlsAcceptor, desk: Arc<FrontDesk>) {
    let Ok(stream) = acceptor.accept(stream).await else {
        return;
    };
    let connection = http1::Builder::new().serve_connection(
        TokioIo::new(stream),
        service_fn(move |request| {
            let desk = desk.clone();
            async move { desk.answer(request).await }
        }),
    );
    connection
        .await
        .discarded("the front ends a connection on purpose, and its client may do so at any time");
}

impl FrontDesk {
    fn before(service: &SnowflakeService) -> io::Result<Self> {
        let certificate = Certificate::from_pem(service.ca_pem()).map_err(io::Error::other)?;
        // The service's bodies pass through as they are, compressed ones included.
        let http = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .tls_certs_only([certificate])
            .build()
            .map_err(io::Error::other)?;
        Ok(Self {
            service: Url::parse(service.origin()).map_err(io::Error::other)?,
            http,
            state: Mutex::new(FrontState {
                tokens: BTreeSet::from([service.synthetic_token().to_owned()]),
                public_keys: BTreeMap::new(),
                clock_offset_secs: 0,
                grant_refused: false,
                list_columns: BTreeMap::new(),
                autocommit: true,
                interventions: VecDeque::new(),
                inserts_unanswered: false,
                statements: BTreeMap::new(),
                running: BTreeMap::new(),
                cancelled: BTreeSet::new(),
                requests: Vec::new(),
            }),
        })
    }

    async fn answer(
        &self,
        request: http::Request<Incoming>,
    ) -> error_stack::Result<Response<Full<Bytes>>, ConnectionEnded> {
        let (parts, body) = request.into_parts();
        let body = body.collect().await.change_context(ConnectionEnded)?;
        let body = body.to_bytes();
        let statement = match serde_json::from_slice::<SubmittedStatement>(&body) {
            Ok(submitted) => Some(submitted.statement),
            Err(_) => None,
        };
        let operation = SnowflakeOperation::of(&parts, statement.as_deref());
        let position = self.record(&parts, &body, operation.clone());

        let ending = match self.verify_auth(&parts.headers) {
            AuthOutcome::RefusedToken => Ending::Answer(refused_sign_in()),
            AuthOutcome::RefusedJwt => Ending::Answer(refused_jwt_sign_in()),
            AuthOutcome::RefusedGrant(verified_jwt) => {
                if let Some(recorded) = self.state.lock().requests.get_mut(position) {
                    recorded.verified_jwt = verified_jwt;
                }
                Ending::Answer(refused_grant())
            }
            AuthOutcome::Accepted(verified_jwt) => {
                if let Some(recorded) = self.state.lock().requests.get_mut(position) {
                    recorded.verified_jwt = verified_jwt;
                }
                if operation.is_insert() {
                    self.insert(&parts, body, &operation, position).await
                } else {
                    let answer = self
                        .other(&parts, body, &operation, statement.as_deref())
                        .await;
                    Ending::Answer(answer.map(Full::new))
                }
            }
        };
        if let Some(recorded) = self.state.lock().requests.get_mut(position) {
            recorded.answer = Some(ending.answer());
        }
        match ending {
            Ending::Answer(answer) => Ok(answer),
            Ending::Disconnect(_) => Err(Report::new(ConnectionEnded)),
        }
    }

    /// Records a request before anything answers it, and says where.
    fn record(&self, parts: &Parts, body: &Bytes, operation: SnowflakeOperation) -> usize {
        let request = FrontRequest {
            request: CapturedRequest::of(parts, body.to_vec()),
            operation,
            received_at: Instant::now(),
            answer: None,
            appended_rows: None,
            verified_jwt: None,
        };
        let mut state = self.state.lock();
        let position = state.requests.len();
        state.requests.push(request);
        position
    }

    fn verify_auth(&self, headers: &HeaderMap) -> AuthOutcome {
        let Some(presented) = headers.get(header::AUTHORIZATION) else {
            return AuthOutcome::RefusedToken;
        };
        let Some(credential) = presented.as_bytes().strip_prefix(b"Bearer ") else {
            return AuthOutcome::RefusedToken;
        };
        let Ok(credential) = std::str::from_utf8(credential) else {
            return AuthOutcome::RefusedToken;
        };
        let token_type = headers
            .get("x-snowflake-authorization-token-type")
            .and_then(|value| value.to_str().ok());
        let state = self.state.lock();
        match token_type {
            Some("PROGRAMMATIC_ACCESS_TOKEN") | None => {
                if !state.tokens.contains(credential) {
                    return AuthOutcome::RefusedToken;
                }
                if state.grant_refused {
                    AuthOutcome::RefusedGrant(None)
                } else {
                    AuthOutcome::Accepted(None)
                }
            }
            Some("KEYPAIR_JWT") => {
                let Some(verified) =
                    verify_keypair_jwt(credential, &state.public_keys, state.clock_offset_secs)
                else {
                    return AuthOutcome::RefusedJwt;
                };
                if state.grant_refused {
                    AuthOutcome::RefusedGrant(Some(verified))
                } else {
                    AuthOutcome::Accepted(Some(verified))
                }
            }
            _ => AuthOutcome::RefusedToken,
        }
    }

    /// Deals with the insert that `operation`, recorded at `position`, submits, as the next
    /// intervention says.
    async fn insert(
        &self,
        parts: &Parts,
        body: Bytes,
        operation: &SnowflakeOperation,
        position: usize,
    ) -> Ending {
        let intervention = self.state.lock().next_intervention();
        let until = match intervention {
            None => {
                let answer = self.append(parts, self.target(parts), body, position).await;
                return Ending::Answer(answer.map(Full::new));
            }
            Some(InsertIntervention::LoseAnswer) => {
                // The service answers when the insert has ended, so the test knows its outcome.
                let target = self.submission_target(parts, AnswerTime::AtItsEnd);
                let lost = self.append(parts, target, body, position).await;
                return Ending::Disconnect(Some(lost.status()));
            }
            Some(InsertIntervention::RunUntilCancelled) => {
                let SnowflakeOperation::Submit {
                    asynchronous: true, ..
                } = operation
                else {
                    return pending().await;
                };
                return Ending::Answer(self.run_until_cancelled().map(Full::new));
            }
            Some(InsertIntervention::Reply(reply)) => {
                return match reply.answer().await {
                    Some(answer) => Ending::Answer(answer),
                    None => Ending::Disconnect(None),
                };
            }
            Some(InsertIntervention::KeepRunning { reads }) => RunningUntil::Read(reads),
            Some(InsertIntervention::KeepRunningUntilFinished) => RunningUntil::Finished,
        };
        let target = self.submission_target(parts, AnswerTime::AtOnce);
        let answer = self.append(parts, target, body, position).await;
        if let Some(handle) = statement_handle(answer.body()) {
            let running = RunningInsert {
                until,
                answer: answer.clone(),
            };
            self.state.lock().running.insert(handle, running);
        }
        Ending::Answer(answer.map(Full::new))
    }

    /// Lets the service take the insert that the request recorded at `position` submits.
    async fn append(
        &self,
        parts: &Parts,
        target: Url,
        body: Bytes,
        position: usize,
    ) -> Response<Bytes> {
        let answer = self.pass_on(parts, target, body).await;
        if let Some(handle) = statement_handle(answer.body()) {
            self.state.lock().keep_insert(handle, position);
        }
        self.complete(answer)
    }

    /// Takes an insert that only its client's cancellation ends, and answers that it still runs.
    fn run_until_cancelled(&self) -> Response<Bytes> {
        let handle = Uuid::now_v7().to_string();
        let answer = statement_state(StatusCode::ACCEPTED, &handle, &STILL_RUNNING);
        let running = RunningInsert {
            until: RunningUntil::Cancelled,
            answer: answer.clone(),
        };
        self.state.lock().running.insert(handle, running);
        answer
    }

    /// Answers a request that is no insert.
    async fn other(
        &self,
        parts: &Parts,
        body: Bytes,
        operation: &SnowflakeOperation,
        statement: Option<&str>,
    ) -> Response<Bytes> {
        let own = match operation {
            SnowflakeOperation::Read { handle } => self.state_of(handle),
            SnowflakeOperation::Cancel { handle } => self.cancel(handle),
            SnowflakeOperation::Submit { .. } | SnowflakeOperation::Other => None,
        };
        if let Some(own) = own {
            return own;
        }
        let answer = self.pass_on(parts, self.target(parts), body).await;
        if let Some(taken) = statement.and_then(TakenStatement::of)
            && let Some(handle) = statement_handle(answer.body())
        {
            self.state.lock().statements.insert(handle, taken);
        }
        self.complete(answer)
    }

    /// What the insert `handle` does, as long as the front has to say it.
    fn state_of(&self, handle: &str) -> Option<Response<Bytes>> {
        let mut state = self.state.lock();
        if state.cancelled.contains(handle) {
            let status = StatusCode::UNPROCESSABLE_ENTITY;
            return Some(statement_state(status, handle, &WAS_CANCELLED));
        }
        let running = state.running.get_mut(handle)?;
        if let RunningUntil::Read(reads) = &mut running.until {
            let Some(left) = reads.checked_sub(1) else {
                state.running.remove(handle);
                return None;
            };
            *reads = left;
        }
        Some(running.answer.clone())
    }

    /// Ends the insert `handle` if it runs until that, and says so. The service answers for every
    /// other statement.
    fn cancel(&self, handle: &str) -> Option<Response<Bytes>> {
        let mut state = self.state.lock();
        if !matches!(state.running.get(handle)?.until, RunningUntil::Cancelled) {
            return None;
        }
        state.running.remove(handle);
        state.cancelled.insert(handle.to_owned());
        Some(statement_state(StatusCode::OK, handle, &CANCELLATION_TAKEN))
    }

    /// The service's answer as its client gets it. The result of an insert is counted for the
    /// requests that submitted it, and what Fakesnow leaves out of another result is added.
    fn complete(&self, answer: Response<Bytes>) -> Response<Bytes> {
        let Ok(mut result) = serde_json::from_slice::<serde_json::Value>(answer.body()) else {
            return answer;
        };
        if result.get("resultSetMetaData").is_none() {
            return answer;
        }
        let Some(handle) = statement_handle(answer.body()) else {
            return answer;
        };
        let mut state = self.state.lock();
        let FrontState {
            list_columns,
            autocommit,
            statements,
            requests,
            ..
        } = &mut *state;
        match statements.get(&handle) {
            Some(TakenStatement::Insert { submissions }) => {
                let appended_rows = appended_rows(&result);
                for position in submissions {
                    if let Some(recorded) = requests.get_mut(*position) {
                        recorded.appended_rows = appended_rows;
                    }
                }
                return answer;
            }
            Some(TakenStatement::Description { table }) => {
                let Some(columns) = list_columns.get(table) else {
                    return answer;
                };
                show_list_types(&mut result, columns);
            }
            Some(TakenStatement::Autocommit) => show_autocommit(&mut result, *autocommit),
            None => return answer,
        }
        answer.map(|_| Bytes::from(result.to_string()))
    }

    /// Where the service takes a request made to the front.
    fn target(&self, parts: &Parts) -> Url {
        let mut target = self.service.clone();
        target.set_path(parts.uri.path());
        target.set_query(parts.uri.query());
        target
    }

    /// Where the service takes a statement submitted to the front and answers it at `time`,
    /// whatever its client asked for.
    fn submission_target(&self, parts: &Parts, time: AnswerTime) -> Url {
        let mut target = self.target(parts);
        let asked = parts.uri.query().unwrap_or_default();
        let mut query = target.query_pairs_mut();
        query.clear();
        for (name, value) in form_urlencoded::parse(asked.as_bytes()) {
            if name != ASYNC {
                query.append_pair(&name, &value);
            }
        }
        if time == AnswerTime::AtOnce {
            query.append_pair(ASYNC, "true");
        }
        drop(query);
        target
    }

    /// The service's answer to a request, or a `502` that says why there is none.
    async fn pass_on(&self, parts: &Parts, target: Url, body: Bytes) -> Response<Bytes> {
        let mut headers = end_to_end(&parts.headers);
        // After the front independently verified KEYPAIR_JWT, forward the service's synthetic
        // bearer token to Fakesnow, which does not implement Snowflake JWT verification.
        if let Some(token_type) = headers.get("x-snowflake-authorization-token-type")
            && token_type == "KEYPAIR_JWT"
            && let Ok(bearer) =
                HeaderValue::from_str(&format!("Bearer {}", super::SYNTHETIC_BEARER_TOKEN))
        {
            headers.insert(header::AUTHORIZATION, bearer);
            headers.insert(
                header::HeaderName::from_static("x-snowflake-authorization-token-type"),
                HeaderValue::from_static("PROGRAMMATIC_ACCESS_TOKEN"),
            );
        }
        let request = self
            .http
            .request(parts.method.clone(), target)
            .headers(headers)
            .body(body);
        let answer = match request.send().await {
            Ok(answer) => answer,
            Err(error) => return service_failed(&error),
        };
        let status = answer.status();
        let headers = end_to_end(answer.headers());
        let body = match answer.bytes().await {
            Ok(body) => body,
            Err(error) => return service_failed(&error),
        };
        let mut passed = Response::new(body);
        *passed.status_mut() = status;
        *passed.headers_mut() = headers;
        passed
    }
}

/// Shows in the result of a `DESCRIBE TABLE` the types in `columns`, by the names of their columns.
fn show_list_types(description: &mut serde_json::Value, columns: &BTreeMap<String, String>) {
    let (Some(name), Some(data_type)) = (
        result_column(description, "name"),
        result_column(description, "type"),
    ) else {
        return;
    };
    let Some(rows) = description
        .get_mut("data")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    for row in rows {
        let Some(cells) = row.as_array_mut() else {
            continue;
        };
        let Some(column) = cells.get(name).and_then(serde_json::Value::as_str) else {
            continue;
        };
        let Some(declared) = columns.get(column) else {
            continue;
        };
        if let Some(cell) = cells.get_mut(data_type) {
            *cell = serde_json::Value::String(declared.clone());
        }
    }
}

/// Shows `AUTOCOMMIT` in the result of its `SHOW PARAMETERS`, as the one row Snowflake gives. The
/// service does not know the parameter and gives none.
fn show_autocommit(parameters: &mut serde_json::Value, is_on: bool) {
    let mut row = Vec::new();
    for name in result_columns(parameters) {
        row.push(match name {
            "key" => "AUTOCOMMIT",
            "value" if is_on => "true",
            "value" => "false",
            "default" => "true",
            // Where the value was set. The one every account starts with was set nowhere.
            "level" if is_on => "",
            "level" => "USER",
            "description" => "Whether each statement of a session is committed by itself.",
            "type" => "BOOLEAN",
            _ => "",
        });
    }
    let row = serde_json::json!([row]);
    if let Some(data) = parameters.get_mut("data") {
        *data = row;
    }
    if let Some(description) = parameters.get_mut("resultSetMetaData") {
        description["numRows"] = 1.into();
        description["partitionInfo"] = serde_json::json!([{ "rowCount": 1 }]);
    }
}

/// The headers that belong to the message itself rather than to one connection.
fn end_to_end(headers: &HeaderMap) -> HeaderMap {
    let mut kept = headers.clone();
    for hop in HOP_HEADERS {
        kept.remove(hop);
    }
    kept
}

/// The table a `DESCRIBE TABLE` names, as the statement writes it.
fn described_table(statement: &str) -> Option<&str> {
    const DESCRIBE_TABLE: &str = "DESCRIBE TABLE ";
    let statement = statement.trim();
    let head = statement.get(..DESCRIBE_TABLE.len())?;
    if !head.eq_ignore_ascii_case(DESCRIBE_TABLE) {
        return None;
    }
    statement.get(DESCRIBE_TABLE.len()..).map(str::trim)
}

/// Whether `statement` shows the `AUTOCOMMIT` parameter.
fn shows_autocommit(statement: &str) -> bool {
    const SHOW_AUTOCOMMIT: [&str; 4] = ["SHOW", "PARAMETERS", "LIKE", "'AUTOCOMMIT'"];
    let mut words = statement.split_whitespace();
    SHOW_AUTOCOMMIT.iter().all(|expected| {
        words
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case(expected))
    })
}

/// The names of the columns of `result`, in order.
fn result_columns(result: &serde_json::Value) -> Vec<&str> {
    let columns = result["resultSetMetaData"]["rowType"].as_array();
    let mut names = Vec::new();
    for column in columns.into_iter().flatten() {
        names.push(column["name"].as_str().unwrap_or_default());
    }
    names
}

/// The position of the column `name` in the rows of `result`.
fn result_column(result: &serde_json::Value, name: &str) -> Option<usize> {
    result_columns(result)
        .iter()
        .position(|column| *column == name)
}

/// The number of rows the result of an insert says it appended, if it says one.
fn appended_rows(result: &serde_json::Value) -> Option<u64> {
    let stated = result.get("data")?.get(0)?.get(0)?.as_str()?;
    stated.parse().ok()
}

/// The handle an answer names, if it names one.
fn statement_handle(answer: &[u8]) -> Option<String> {
    let answer: serde_json::Value = serde_json::from_slice(answer).ok()?;
    let handle = answer.get("statementHandle")?.as_str()?;
    Some(handle.to_owned())
}

/// What Snowflake says of a statement beside its handle.
struct StatementState {
    code: &'static str,
    sql_state: &'static str,
    message: &'static str,
}

const STILL_RUNNING: StatementState = StatementState {
    code: "333334",
    sql_state: "00000",
    message: "Statement is still running.",
};
const CANCELLATION_TAKEN: StatementState = StatementState {
    code: "000000",
    sql_state: "00000",
    message: "Statement canceled.",
};
const WAS_CANCELLED: StatementState = StatementState {
    code: "000604",
    sql_state: "57014",
    message: "Statement was canceled.",
};

/// An answer about the statement `handle`, in the form of the service's own.
fn statement_state(status: StatusCode, handle: &str, state: &StatementState) -> Response<Bytes> {
    let body = serde_json::json!({
        "code": state.code,
        "sqlState": state.sql_state,
        "message": state.message,
        "statementHandle": handle,
        "statementStatusUrl": format!("/api/v2/statements/{handle}"),
    });
    json_answer(status, &body)
}

fn json_answer(status: StatusCode, body: &serde_json::Value) -> Response<Bytes> {
    let mut answer = Response::new(Bytes::from(body.to_string()));
    *answer.status_mut() = status;
    answer.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    answer
}

enum AuthOutcome {
    Accepted(Option<VerifiedKeyPairJwt>),
    RefusedToken,
    RefusedJwt,
    RefusedGrant(Option<VerifiedKeyPairJwt>),
}

#[derive(Deserialize)]
struct JwtHeader {
    alg: String,
    typ: Option<String>,
}

#[derive(Deserialize)]
struct JwtClaims {
    iss: String,
    sub: String,
    iat: u64,
    exp: u64,
}

/// Independent RS256 Snowflake SQL API JWT verifier built directly on AWS-LC + base64url +
/// serde_json (not sharing product signing code).
fn verify_keypair_jwt(
    compact: &str,
    public_keys: &BTreeMap<(String, String), Vec<u8>>,
    clock_offset_secs: i64,
) -> Option<VerifiedKeyPairJwt> {
    let now_system = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    let now = now_system.checked_add_signed(clock_offset_secs)?;
    verify_keypair_jwt_at(compact, public_keys, now)
}

/// Independent RS256 Snowflake SQL API JWT verifier evaluated at explicit UTC second `now`.
pub(super) fn verify_keypair_jwt_at(
    compact: &str,
    public_keys: &BTreeMap<(String, String), Vec<u8>>,
    now: u64,
) -> Option<VerifiedKeyPairJwt> {
    const MAX_LIFETIME_SECS: u64 = 3600;
    const CLOCK_SKEW_SECS: u64 = 60;

    let mut segments = compact.split('.');
    let header_b64 = segments.next()?;
    let payload_b64 = segments.next()?;
    let signature_b64 = segments.next()?;
    if segments.next().is_some() {
        return None;
    }
    let header_bytes = BASE64_URL.decode(header_b64).ok()?;
    let payload_bytes = BASE64_URL.decode(payload_b64).ok()?;
    let signature_bytes = BASE64_URL.decode(signature_b64).ok()?;

    let header: JwtHeader = serde_json::from_slice(&header_bytes).ok()?;
    if header.alg != "RS256" {
        return None;
    }
    if let Some(typ) = header.typ.as_deref()
        && typ != "JWT"
    {
        return None;
    }

    let claims: JwtClaims = serde_json::from_slice(&payload_bytes).ok()?;
    let lifetime = claims.exp.checked_sub(claims.iat)?;
    if lifetime == 0 || lifetime > MAX_LIFETIME_SECS {
        return None;
    }
    let max_iat = now.checked_add(CLOCK_SKEW_SECS)?;
    if claims.iat > max_iat || claims.exp <= now {
        return None;
    }

    let expected_prefix = format!("{}.SHA256:", claims.sub);
    let fingerprint = claims.iss.strip_prefix(&expected_prefix)?.to_owned();
    let spki_der = public_keys.get(&(claims.sub.clone(), fingerprint.clone()))?;

    let signing_input = format!("{header_b64}.{payload_b64}");
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, spki_der)
        .verify(signing_input.as_bytes(), &signature_bytes)
        .ok()?;

    Some(VerifiedKeyPairJwt {
        algorithm: header.alg,
        issuer: claims.iss,
        subject: claims.sub,
        fingerprint,
        issued_at: claims.iat,
        expires_at: claims.exp,
    })
}

/// Snowflake's answer to a token it does not accept.
fn refused_sign_in() -> Response<Full<Bytes>> {
    let refusal = serde_json::json!({
        "code": "390303",
        "message": "Invalid OAuth access token.",
    });
    json_answer(StatusCode::UNAUTHORIZED, &refusal).map(Full::new)
}

/// Snowflake's answer to a key-pair JWT it does not accept.
fn refused_jwt_sign_in() -> Response<Full<Bytes>> {
    let refusal = serde_json::json!({
        "code": "390144",
        "message": "JWT token is invalid.",
    });
    json_answer(StatusCode::UNAUTHORIZED, &refusal).map(Full::new)
}

/// Snowflake's answer when the authenticated user lacks the requested role/table grant.
fn refused_grant() -> Response<Full<Bytes>> {
    let refusal = serde_json::json!({
        "code": "390186",
        "message": "Role is not granted to user.",
    });
    json_answer(StatusCode::FORBIDDEN, &refusal).map(Full::new)
}

/// What a client is told when the local service gave no answer, which only a broken test
/// environment does.
fn service_failed(error: &reqwest::Error) -> Response<Bytes> {
    let failure = serde_json::json!({
        "code": "999999",
        "message": format!("the local Snowflake service gave no answer: {error}"),
    });
    json_answer(StatusCode::BAD_GATEWAY, &failure)
}
