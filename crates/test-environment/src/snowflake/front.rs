//! Outside the layer order: a recording HTTPS front before the local Snowflake service.
//!
//! - **Owns.** An in-process verified-TLS HTTP/1.1 server that passes each request to a running
//!   [`SnowflakeService`] and its answer back, the record of what was asked, and what Fakesnow
//!   leaves out of Snowflake's contract: the sign-in with an access token that can be revoked, the
//!   element types of list columns in `DESCRIBE TABLE`, and an insert whose answer does not arrive
//!   at once.
//! - **Depends on.** `hyper`, `tokio-rustls`, `reqwest`, `serde_json`, and the scripted peer's
//!   test certificates, captured requests and replies.
//! - **Must not know.** Nervix product connectors, Docker containers or live Snowflake accounts.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt, io,
    net::{Ipv4Addr, SocketAddr},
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

/// What a request asks Snowflake to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnowflakeOperation {
    /// Runs a statement whose first word is `keyword`, in upper case.
    Submit {
        keyword: String,
        request_id: Option<String>,
        retry: bool,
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
                let query = parts.uri.query().unwrap_or_default();
                for (name, value) in form_urlencoded::parse(query.as_bytes()) {
                    match name.as_ref() {
                        "requestId" => request_id = Some(value.into_owned()),
                        "retry" => retry = value == "true",
                        _ => {}
                    }
                }
                let mut words = statement.unwrap_or_default().split_whitespace();
                let keyword = words.next().unwrap_or_default();
                Self::Submit {
                    keyword: keyword.to_ascii_uppercase(),
                    request_id,
                    retry,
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

/// One request the front received.
#[derive(Debug, Clone)]
pub struct FrontRequest {
    pub request: CapturedRequest,
    pub operation: SnowflakeOperation,
    /// When the whole request had arrived.
    pub received_at: Instant,
    /// `None` while the service works on the request or the front holds it.
    pub answer: Option<FrontAnswer>,
    /// How many rows the service said an insert appended, whether or not its answer left.
    pub appended_rows: Option<u64>,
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
    /// `reply` answers the insert, which never reaches the service.
    Reply(ScriptedReply),
}

/// A recording HTTPS front before a running [`SnowflakeService`].
///
/// It refuses every access token it was not told to accept, shows the element types Fakesnow leaves
/// out, and can keep an insert's answer from arriving at once. Every other answer is the service's
/// own.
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
    /// question about it.
    pub fn finish_running_inserts(&self) {
        self.desk.state.lock().running.clear();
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

/// An insert the service has started and the front still calls running.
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
    /// The type of each list column, by table and column.
    list_columns: BTreeMap<String, BTreeMap<String, String>>,
    interventions: VecDeque<InsertIntervention>,
    inserts_unanswered: bool,
    running: BTreeMap<String, RunningInsert>,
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
                list_columns: BTreeMap::new(),
                interventions: VecDeque::new(),
                inserts_unanswered: false,
                running: BTreeMap::new(),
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

        let ending = if !self.accepts(&parts.headers) {
            Ending::Answer(refused_sign_in())
        } else if operation.is_insert() {
            self.insert(&parts, body, position).await
        } else {
            let answer = self
                .other(&parts, body, &operation, statement.as_deref())
                .await;
            Ending::Answer(answer.map(Full::new))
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
        };
        let mut state = self.state.lock();
        let position = state.requests.len();
        state.requests.push(request);
        position
    }

    fn accepts(&self, headers: &HeaderMap) -> bool {
        let Some(presented) = headers.get(header::AUTHORIZATION) else {
            return false;
        };
        let Some(token) = presented.as_bytes().strip_prefix(b"Bearer ") else {
            return false;
        };
        let Ok(token) = std::str::from_utf8(token) else {
            return false;
        };
        self.state.lock().tokens.contains(token)
    }

    /// Deals with the insert recorded at `position` as the next intervention says.
    async fn insert(&self, parts: &Parts, body: Bytes, position: usize) -> Ending {
        let intervention = self.state.lock().next_intervention();
        let until = match intervention {
            None => {
                let answer = self.append(parts, body, position).await;
                return Ending::Answer(answer.map(Full::new));
            }
            Some(InsertIntervention::LoseAnswer) => {
                let lost = self.append(parts, body, position).await;
                return Ending::Disconnect(Some(lost.status()));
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
        let mut target = self.target(parts);
        target.query_pairs_mut().append_pair("async", "true");
        let answer = self.pass_on(parts, target, body).await;
        if let Some(handle) = statement_handle(answer.body()) {
            let running = RunningInsert {
                until,
                answer: answer.clone(),
            };
            self.state.lock().running.insert(handle, running);
        }
        Ending::Answer(answer.map(Full::new))
    }

    /// Lets the service carry an insert out, and keeps how many rows it says it appended.
    async fn append(&self, parts: &Parts, body: Bytes, position: usize) -> Response<Bytes> {
        let answer = self.pass_on(parts, self.target(parts), body).await;
        let appended_rows = appended_rows(answer.body());
        if let Some(recorded) = self.state.lock().requests.get_mut(position) {
            recorded.appended_rows = appended_rows;
        }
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
        if let SnowflakeOperation::Read { handle } = operation
            && let Some(running) = self.still_running(handle)
        {
            return running;
        }
        let answer = self.pass_on(parts, self.target(parts), body).await;
        match statement.and_then(described_table) {
            Some(table) => self.with_list_types(table, answer),
            None => answer,
        }
    }

    /// The answer that `handle` still runs, as long as the front has to give it.
    fn still_running(&self, handle: &str) -> Option<Response<Bytes>> {
        let mut state = self.state.lock();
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

    /// Where the service takes a request made to the front.
    fn target(&self, parts: &Parts) -> Url {
        let mut target = self.service.clone();
        target.set_path(parts.uri.path());
        target.set_query(parts.uri.query());
        target
    }

    /// The service's answer to a request, or a `502` that says why there is none.
    async fn pass_on(&self, parts: &Parts, target: Url, body: Bytes) -> Response<Bytes> {
        let request = self
            .http
            .request(parts.method.clone(), target)
            .headers(end_to_end(&parts.headers))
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

    /// The answer to a `DESCRIBE TABLE` of `table`, with the declared types of its list columns.
    fn with_list_types(&self, table: &str, answer: Response<Bytes>) -> Response<Bytes> {
        let Some(columns) = self.state.lock().list_columns.get(table).cloned() else {
            return answer;
        };
        let Ok(mut description) = serde_json::from_slice::<serde_json::Value>(answer.body()) else {
            return answer;
        };
        let (Some(name), Some(data_type)) = (
            result_column(&description, "name"),
            result_column(&description, "type"),
        ) else {
            return answer;
        };
        let Some(rows) = description
            .get_mut("data")
            .and_then(serde_json::Value::as_array_mut)
        else {
            return answer;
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
        answer.map(|_| Bytes::from(description.to_string()))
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

/// The position of the column `name` in the rows of `result`.
fn result_column(result: &serde_json::Value, name: &str) -> Option<usize> {
    result
        .get("resultSetMetaData")?
        .get("rowType")?
        .as_array()?
        .iter()
        .position(|column| column.get("name").and_then(serde_json::Value::as_str) == Some(name))
}

/// The number of rows an insert's answer says it appended, if it says one.
fn appended_rows(answer: &[u8]) -> Option<u64> {
    let answer: serde_json::Value = serde_json::from_slice(answer).ok()?;
    let stated = answer.get("data")?.get(0)?.get(0)?.as_str()?;
    stated.parse().ok()
}

/// The handle an answer names, if it names one.
fn statement_handle(answer: &[u8]) -> Option<String> {
    let answer: serde_json::Value = serde_json::from_slice(answer).ok()?;
    let handle = answer.get("statementHandle")?.as_str()?;
    Some(handle.to_owned())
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

/// Snowflake's answer to a token it does not accept.
fn refused_sign_in() -> Response<Full<Bytes>> {
    let refusal = serde_json::json!({
        "code": "390303",
        "message": "Invalid OAuth access token.",
    });
    json_answer(StatusCode::UNAUTHORIZED, &refusal).map(Full::new)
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
