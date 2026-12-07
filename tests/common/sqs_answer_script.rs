//! A loopback HTTP/1.1 proxy a scenario stands in front of the SQS service, so the service answers
//! what the scenario chose: a refusal for every request naming an action, or
//! the message carrying a chosen text as a message the service refuses, whether it is sent alone or
//! as one entry of a batch. Every other request reaches the service unchanged.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** One loopback listener, the connections it serves, the requests it forwards to the
//!   service, and the refusals the scenario armed it with.
//! - **Depends on.** Hyper's HTTP/1.1 server, Reqwest, `serde_json`, and the boundary's sockets,
//!   tasks, watch channel and cancellation.
//! - **Must not know.** Nervix, or the SQS JSON protocol beyond the action a request's
//!   `X-Amz-Target` names, the body of a `SendMessage` request, the entries of a
//!   `SendMessageBatch` request and of its answer, and the answer the service refuses a request
//!   with.
//!
//! # The answers it gives
//!
//! The JSON protocol names the error of a refused request twice: by the `__type` of its body, and,
//! for a service that stays compatible with the query protocol as AWS does, by the code and the
//! fault in the `x-amzn-query-error` header, `<code>;Sender`, which an AWS client prefers. The
//! script can send both forms or the JSON type alone.
//!
//! A refused action is answered with the status and error the scenario chose. A refused message
//! is answered with the code and the message the
//! scenario chose. A `SendMessage` request carrying it is refused whole and never reaches the
//! service. A `SendMessageBatch` request reaches the service without the entries carrying it, and
//! the service's answer comes back with each of them among its failed entries, by the sender's
//! fault, as the service answers an entry it refuses. A batch every entry of which carries it is
//! answered without reaching the service, which refuses a batch without entries.
//!
//! Everything the script keeps is bounded by the scenario: the actions it refuses and the one text
//! it refuses, which the scenario names.

use std::{collections::BTreeMap, convert::Infallible, io, net::SocketAddr};

use bytes::Bytes;
use http::request::Parts;
use http_body_util::{BodyExt as _, Full};
use hyper::{
    Request, Response, StatusCode,
    body::Incoming,
    header::{self, HeaderMap, HeaderName, HeaderValue},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{Arc, CancellationToken, watch},
    task::JoinHandle,
};
use nervix_recovery::Discarded as _;
use serde_json::{Value, json};
use url::Url;

/// The header whose value names a request's SQS action, as the JSON protocol sends it.
const TARGET_HEADER: &str = "x-amz-target";
/// What every SQS action name in a target header begins with.
const TARGET_PREFIX: &str = "AmazonSQS.";
/// The header a query-compatible service names the code and the fault of a refused request in.
const QUERY_ERROR_HEADER: &str = "x-amzn-query-error";
/// The content type of every answer of the JSON protocol, version 1.0.
const JSON_PROTOCOL_CONTENT_TYPE: &str = "application/x-amz-json-1.0";
/// The action that sends one message.
const SEND_MESSAGE: &str = "SendMessage";
/// The action that sends up to ten messages as the entries of one request.
const SEND_MESSAGE_BATCH: &str = "SendMessageBatch";

/// How the script refuses a whole request for one SQS action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SqsRequestRefusal {
    pub(crate) status: StatusCode,
    pub(crate) error_type: String,
    pub(crate) query_code: Option<String>,
}

/// What the service answers a refused message with: the code it names the refusal by, and its
/// message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SqsRefusal {
    pub(crate) code: String,
    pub(crate) message: String,
}

/// The message the script refuses, by the text its body carries, and how it refuses it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RefusedMessage {
    text: String,
    refusal: SqsRefusal,
}

/// Everything the scenario armed the script to refuse.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Refusals {
    /// The refusal answered to every request of each named action.
    refused_actions: BTreeMap<String, SqsRequestRefusal>,
    /// The message the script refuses, when the scenario chose one.
    refused_message: Option<RefusedMessage>,
}

/// A loopback proxy in front of the SQS service that answers what the scenario armed it to refuse,
/// and forwards every other request.
#[derive(Debug)]
pub(crate) struct SqsAnswerScript {
    local_addr: SocketAddr,
    refusals: watch::Sender<Refusals>,
    /// Cancelled to close every connection the script serves, when the script stops.
    connections: CancellationToken,
    listener: JoinHandle<()>,
}

/// What every connection the script serves answers its requests with.
struct ScriptService {
    service: Url,
    client: reqwest::Client,
    refusals: watch::Receiver<Refusals>,
}

/// How a `SendMessageBatch` request reaches the service once the script removed the entries it
/// refuses.
enum BatchSend {
    /// No entry carries the refused text, so the request reaches the service unchanged.
    Unchanged,
    /// Every entry carries it, so the script answers the request with these failed entries alone.
    AllRefused(Vec<Value>),
    /// The service receives this body, without the entries the script answers with these failed
    /// entries.
    Without { body: Bytes, failed: Vec<Value> },
}

impl SqsAnswerScript {
    /// Listens on a loopback port and forwards every request it serves to `service`, the URL of
    /// the plain SQS listener.
    pub(crate) async fn start(service: Url) -> io::Result<Self> {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let local_addr = listener.local_addr()?;
        // The script forwards what the service sends as the service sent it, compressed or not.
        let client = reqwest::Client::builder()
            .no_proxy()
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .build()
            .map_err(io::Error::other)?;
        let (refusals, armed) = watch::channel(Refusals::default());
        let service = Arc::new(ScriptService {
            service,
            client,
            refusals: armed,
        });
        let connections = CancellationToken::new();
        let listener =
            nervix_primitives::task::spawn(Self::accept(listener, service, connections.clone()));
        Ok(Self {
            local_addr,
            refusals,
            connections,
            listener,
        })
    }

    /// The port a client reaches the service through the script on.
    pub(crate) fn local_port(&self) -> u16 {
        self.local_addr.port()
    }

    /// From now on answers every request naming `action` with `refusal`.
    pub(crate) fn refuse_requests_for(&self, action: String, refusal: SqsRequestRefusal) {
        self.refusals.send_modify(|refusals| {
            refusals.refused_actions.insert(action, refusal);
        });
    }

    /// From now on refuses, with `refusal`, every message whose body carries `text`, in place of the
    /// message it refused before.
    pub(crate) fn refuse_messages_carrying(&self, text: String, refusal: SqsRefusal) {
        self.refusals.send_modify(|refusals| {
            refusals.refused_message = Some(RefusedMessage { text, refusal });
        });
    }

    /// From now on forwards every request to the service unchanged.
    pub(crate) fn pass_every_request(&self) {
        self.refusals.send_replace(Refusals::default());
    }

    async fn accept(
        listener: TcpListener,
        service: Arc<ScriptService>,
        stopped: CancellationToken,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let accepted = nervix_primitives::select! {
                _ = stopped.cancelled() => return,
                accepted = listener.accept() => accepted,
            };
            let Ok((client, _)) = accepted else {
                return;
            };
            nervix_primitives::task::spawn(Self::serve(
                client,
                Arc::clone(&service),
                stopped.clone(),
            ));
        }
    }

    /// Serves one client connection until the client closes it or the script stops.
    async fn serve(client: TcpStream, service: Arc<ScriptService>, stopped: CancellationToken) {
        let connection = http1::Builder::new().serve_connection(
            TokioIo::new(client),
            service_fn(move |request| {
                let service = Arc::clone(&service);
                async move { Ok::<_, Infallible>(service.answer(request).await) }
            }),
        );
        nervix_primitives::select! {
            _ = stopped.cancelled() => {}
            served = connection => {
                served.discarded("a connection the client ends early ends only its own requests");
            }
        }
    }
}

impl ScriptService {
    /// Answers one request: a refused action with its error, a send carrying the refused
    /// message with its refusal, and every other request as the service does.
    async fn answer(&self, request: Request<Incoming>) -> Response<Full<Bytes>> {
        let (parts, body) = request.into_parts();
        let body = match body.collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(error) => {
                return Self::bad_gateway(&format!("reading the request failed: {error}"));
            }
        };
        let refusals = self.refusals.borrow().clone();
        let Some(action) = Self::action(&parts.headers) else {
            return self.forward(parts, body).await;
        };
        if let Some(refusal) = refusals.refused_actions.get(&action) {
            return Self::request_refusal(
                refusal.status,
                &refusal.error_type,
                &format!("the scenario's answer script refuses {action}"),
                refusal.query_code.as_deref(),
            );
        }
        let Some(refused) = refusals.refused_message else {
            return self.forward(parts, body).await;
        };
        match action.as_str() {
            SEND_MESSAGE => {
                if Self::message_carries(&body, &refused.text) {
                    return Self::refusal(&refused.refusal);
                }
                self.forward(parts, body).await
            }
            SEND_MESSAGE_BATCH => self.send_batch(parts, body, &refused).await,
            _ => self.forward(parts, body).await,
        }
    }

    /// The SQS action the target header of a request names, absent when it names none.
    fn action(headers: &HeaderMap) -> Option<String> {
        let target = headers.get(TARGET_HEADER)?.to_str().ok()?;
        let action = target.strip_prefix(TARGET_PREFIX)?;
        Some(action.to_owned())
    }

    /// Whether the `SendMessage` request whose body is `body` sends a message carrying `text`.
    fn message_carries(body: &[u8], text: &str) -> bool {
        let Ok(request) = serde_json::from_slice::<Value>(body) else {
            return false;
        };
        Self::entry_carries(&request, text)
    }

    /// Whether the message body of `entry`, a request or one entry of a batch, carries `text`.
    fn entry_carries(entry: &Value, text: &str) -> bool {
        let Some(message) = entry.get("MessageBody").and_then(Value::as_str) else {
            return false;
        };
        message.contains(text)
    }

    /// Sends the `SendMessageBatch` request `parts` and `body` describe without the entries that
    /// carry the refused message, and answers with the service's answer and those entries among
    /// its failed ones.
    async fn send_batch(
        &self,
        parts: Parts,
        body: Bytes,
        refused: &RefusedMessage,
    ) -> Response<Full<Bytes>> {
        let (body, failed) = match Self::batch_without_refused(&body, refused) {
            BatchSend::Unchanged => return self.forward(parts, body).await,
            BatchSend::AllRefused(failed) => return Self::batch_answer(Vec::new(), failed),
            BatchSend::Without { body, failed } => (body, failed),
        };
        let answer = self.forward(parts, body).await;
        if answer.status() != StatusCode::OK {
            // The service refused the whole request, so its own answer stands.
            return answer;
        }
        let (parts, body) = answer.into_parts();
        let body = match body.collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(infallible) => match infallible {},
        };
        let Ok(mut answered) = serde_json::from_slice::<Value>(&body) else {
            return Self::bad_gateway("the service's batch answer is not JSON");
        };
        let Some(answered) = answered.as_object_mut() else {
            return Self::bad_gateway("the service's batch answer is not a JSON object");
        };
        let successful = match answered.remove("Successful") {
            Some(Value::Array(successful)) => successful,
            Some(_) | None => Vec::new(),
        };
        let mut all_failed = match answered.remove("Failed") {
            Some(Value::Array(service_failed)) => service_failed,
            Some(_) | None => Vec::new(),
        };
        all_failed.extend(failed);
        let mut merged = Self::batch_answer(successful, all_failed);
        *merged.status_mut() = parts.status;
        merged
    }

    /// The batch request `body` without the entries carrying the refused message, and the failed
    /// entries the script answers them with.
    fn batch_without_refused(body: &[u8], refused: &RefusedMessage) -> BatchSend {
        let Ok(mut request) = serde_json::from_slice::<Value>(body) else {
            return BatchSend::Unchanged;
        };
        let Some(entries) = request.get_mut("Entries").and_then(Value::as_array_mut) else {
            return BatchSend::Unchanged;
        };
        let mut kept = Vec::with_capacity(entries.len());
        let mut failed = Vec::new();
        for entry in entries.drain(..) {
            if !Self::entry_carries(&entry, &refused.text) {
                kept.push(entry);
                continue;
            }
            let id = match entry.get("Id") {
                Some(id) => id.clone(),
                None => Value::Null,
            };
            failed.push(json!({
                "Id": id,
                "SenderFault": true,
                "Code": refused.refusal.code,
                "Message": refused.refusal.message,
            }));
        }
        if failed.is_empty() {
            return BatchSend::Unchanged;
        }
        if kept.is_empty() {
            return BatchSend::AllRefused(failed);
        }
        *entries = kept;
        match serde_json::to_vec(&request) {
            Ok(body) => BatchSend::Without {
                body: Bytes::from(body),
                failed,
            },
            Err(_) => BatchSend::Unchanged,
        }
    }

    /// The answer to a batch whose entries `successful` were sent and `failed` were refused.
    fn batch_answer(successful: Vec<Value>, failed: Vec<Value>) -> Response<Full<Bytes>> {
        let body = json!({ "Successful": successful, "Failed": failed });
        Self::json_answer(StatusCode::OK, &body)
    }

    /// The answer to a refused request, carrying the query-compatible header when requested.
    fn request_refusal(
        status: StatusCode,
        error_type: &str,
        message: &str,
        query_code: Option<&str>,
    ) -> Response<Full<Bytes>> {
        let body = json!({
            "__type": error_type,
            "message": message,
        });
        let mut answer = Self::json_answer(status, &body);
        if let Some(code) = query_code {
            Self::name_query_error(&mut answer, code);
        }
        answer
    }

    /// The answer to a request the service refuses with `refusal`.
    fn refusal(refusal: &SqsRefusal) -> Response<Full<Bytes>> {
        Self::request_refusal(
            StatusCode::BAD_REQUEST,
            &format!("com.amazonaws.sqs#{}", refusal.code),
            &refusal.message,
            Some(&refusal.code),
        )
    }

    /// Names `code`, by the sender's fault, in the query-compatible header of `answer`.
    fn name_query_error(answer: &mut Response<Full<Bytes>>, code: &str) {
        let value = format!("{code};Sender");
        match HeaderValue::from_str(&value) {
            Ok(value) => {
                answer
                    .headers_mut()
                    .insert(HeaderName::from_static(QUERY_ERROR_HEADER), value);
            }
            Err(_) => *answer = Self::bad_gateway("a refusal's code is not a header value"),
        }
    }

    /// An answer of the JSON protocol with `status` and `body`.
    fn json_answer(status: StatusCode, body: &Value) -> Response<Full<Bytes>> {
        let mut answer = Response::new(Full::new(Bytes::from(body.to_string())));
        *answer.status_mut() = status;
        answer.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(JSON_PROTOCOL_CONTENT_TYPE),
        );
        answer
    }

    /// Sends the request `parts` and `body` describe to the service and answers with what the
    /// service answered.
    async fn forward(&self, parts: Parts, body: Bytes) -> Response<Full<Bytes>> {
        let mut url = self.service.clone();
        url.set_path(parts.uri.path());
        url.set_query(parts.uri.query());
        let mut headers = parts.headers;
        Self::remove_connection_headers(&mut headers);
        headers.remove(header::HOST);
        headers.remove(header::CONTENT_LENGTH);
        let sent = self
            .client
            .request(parts.method, url)
            .headers(headers)
            .body(body)
            .send()
            .await;
        let answer = match sent {
            Ok(answer) => answer,
            Err(error) => {
                return Self::bad_gateway(&format!("the service did not answer: {error}"));
            }
        };
        let status = answer.status();
        let mut headers = answer.headers().clone();
        let body = match answer.bytes().await {
            Ok(body) => body,
            Err(error) => {
                return Self::bad_gateway(&format!("reading the service's answer failed: {error}"));
            }
        };
        Self::remove_connection_headers(&mut headers);
        headers.remove(header::CONTENT_LENGTH);
        let mut forwarded = Response::new(Full::new(body));
        *forwarded.status_mut() = status;
        *forwarded.headers_mut() = headers;
        forwarded
    }

    /// Removes the headers that describe one hop's connection rather than the message, which each
    /// side of the script sets for its own connection.
    fn remove_connection_headers(headers: &mut HeaderMap) {
        for name in [
            header::CONNECTION,
            header::PROXY_AUTHENTICATE,
            header::PROXY_AUTHORIZATION,
            header::TE,
            header::TRAILER,
            header::TRANSFER_ENCODING,
            header::UPGRADE,
            HeaderName::from_static("keep-alive"),
        ] {
            headers.remove(name);
        }
    }

    /// The answer to a request the script could not carry to the service and back.
    fn bad_gateway(reason: &str) -> Response<Full<Bytes>> {
        let mut answer = Response::new(Full::new(Bytes::from(reason.to_string())));
        *answer.status_mut() = StatusCode::BAD_GATEWAY;
        answer
    }
}

impl Drop for SqsAnswerScript {
    fn drop(&mut self) {
        self.listener.abort();
        self.connections.cancel();
    }
}
