//! An HTTP receiver that stands in for an endpoint an operator provisioned, so a scenario can see
//! exactly what Nervix sent it and decide exactly how it answers.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** A runtime worker, one loopback listener, the connections it accepts, the scripted
//!   responses they answer with, the requests they captured, the faults they observed, its own TLS
//!   identity and the client identity it issues, and the bounded stop that ends them.
//! - **Depends on.** Tokio, Rustls and rcgen, the HTTP/1.1 request grammar through `httparse`, and
//!   hyper's HTTP/2 server.
//! - **Must not know.** Scenario state, nodes, Plexus, or what the requests it captures mean.
//!
//! # Scripted responses
//!
//! Every request is captured in full before it is answered, and each one takes the next response
//! from the script. Once the script is empty, requests take the receiver's standing response, which
//! is a complete `200` without a body until a scenario replaces it. A request for a target the
//! scenario gave its own answer takes that answer instead, so requests whose order is not part of
//! the contract, such as those of independent branches, can each be answered deliberately. A
//! response can complete normally, answer after a delay, precede its final response with an interim
//! one, carry a generated body of a given size, plain or as a gzip stream whose
//! `content-encoding` says so, declare more body than it sends and then stall,
//! never answer, answer only once the scenario releases it, close the connection without answering,
//! or write arbitrary bytes. The last four are how a scenario holds an attempt past its timeout,
//! keeps an attempt unresolved for exactly as long as it needs to observe it, loses a response the
//! endpoint already acted on, and sends framing no valid endpoint would. Generated field counts and
//! value bytes can be set independently for the interim and final block, and a `Retry-After` date is
//! computed when its response is written. Capture times precede the scripted response, so timing
//! assertions need no silence window.
//!
//! # HTTP versions
//!
//! A receiver reads and answers HTTP/1.1 itself, byte for byte, which is what lets its script write
//! framing no valid endpoint would. A TLS receiver can also offer HTTP/2 in its handshake; a client
//! that negotiates it is served by hyper's HTTP/2 server, which captures each request whole, as an
//! HTTP/1.1 request is captured, and answers it with the response its target takes. Over HTTP/2
//! only a complete response has a form: a status, its fields and exactly its body, after its delay.
//! A request that takes any other is recorded as the connection's fault and its stream is reset.
//! Every capture records the version its client spoke.
//!
//! A receiver can also be strict about framing, as some origin servers are: it then answers a
//! `POST`, `PUT` or `PATCH` that declares neither a `Content-Length` nor a chunked body with
//! `411 Length Required` before any script is consulted, and records the refusal as a fault
//! rather than capturing the request.
//!
//! # What the receiver observes of its clients
//!
//! Beyond the requests themselves, the receiver records two things about how its clients treat
//! their answers. It keeps the most requests that were ever awaiting a response at once: a request
//! awaits from its capture until the receiver begins writing its final head, or until its
//! connection ends without one, so a client that sends its next request only after reading the
//! previous final head never has two. And it counts the responses a client abandoned: those whose
//! connection the client closed while the receiver still held it, or still had part of the response
//! to write. A client that stops reading at the final head of a stalled or oversized body abandons
//! it; a stop of the receiver itself abandons nothing.
//!
//! # Bounds
//!
//! The scenario owns the receiver, which binds its socket and serves connections on one dedicated
//! runtime worker. The receiver can read and answer while scenario runtime workers are busy. A
//! request head, a request body, the number of captured requests, and the number of recorded faults
//! each have a limit, and exceeding one is recorded as a fault rather than captured. Every wait a
//! connection makes observes the receiver's cancellation, so a held response or a stalled body ends
//! when the receiver stops. Stopping gives connections [`RECEIVER_CONNECTION_STOP_BUDGET`] to end
//! before it aborts and joins the ones that remain, and reports how many it had to force.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    future::Future,
    io,
    net::SocketAddr,
    num::ParseIntError,
    path::Path,
    str::FromStr,
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    runtime::{Builder as RuntimeBuilder, Runtime},
    sync::{Arc, CancellationToken, StdArc, blocking::Mutex, watch},
    task::{AbortOnDropHandle, JoinSet},
    time::Instant,
};
use nervix_recovery::Discarded as _;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
use rustls::{RootCertStore, ServerConfig, crypto::CryptoProvider, server::WebPkiClientVerifier};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
use tempfile::TempDir;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio_rustls::TlsAcceptor;

use super::harness_join::{HarnessJoin, next_recording_panic, recording_panic};

/// How long stopping waits for connections to end on their own before it aborts and joins them,
/// in seconds. Every await a connection makes also waits for the receiver's cancellation, so the
/// only thing this waits for is the scheduler reaching each connection once. A policy input.
const RECEIVER_CONNECTION_STOP_SECONDS: u64 = 5;
/// How long joining the accept loop may take once its connections are accounted for, in seconds.
/// A policy input: the loop does nothing after its connections end but return their summary.
const RECEIVER_ACCEPT_LOOP_JOIN_SECONDS: u64 = 1;
pub(crate) const RECEIVER_CONNECTION_STOP_BUDGET: Duration =
    Duration::from_secs(RECEIVER_CONNECTION_STOP_SECONDS);
/// The whole stop, connections and accept loop together.
pub(crate) const RECEIVER_STOP_BUDGET: Duration =
    Duration::from_secs(RECEIVER_CONNECTION_STOP_SECONDS + RECEIVER_ACCEPT_LOOP_JOIN_SECONDS);

/// The application header bytes one HTTP REQUEST emitter request may carry.
const HTTP_EMITTER_HEADER_BYTES: usize = 32 * 1024;
/// The encoded request target one HTTP REQUEST emitter request may carry.
const HTTP_EMITTER_TARGET_BYTES: usize = 8 * 1024;
/// The application headers one HTTP REQUEST emitter request may carry.
const HTTP_EMITTER_HEADER_COUNT: usize = 128;
/// The largest request head the receiver reads. A policy input: large enough that a request at
/// every HTTP REQUEST emitter limit at once, with its transport framing, is captured rather than refused.
pub(crate) const MAX_REQUEST_HEAD_BYTES: usize = 256 * 1024;
/// The most header fields one request head may carry. A policy input, with the same margin.
pub(crate) const MAX_REQUEST_HEADERS: usize = 512;
/// The largest request body the receiver reads. A policy input.
pub(crate) const MAX_REQUEST_BODY_BYTES: usize = 16 * 1024 * 1024;
/// The most requests one receiver captures. A policy input.
pub(crate) const MAX_CAPTURED_REQUESTS: usize = 4096;
/// The most faults one receiver keeps. Faults beyond it are counted but not kept. A policy input.
pub(crate) const MAX_RECORDED_FAULTS: usize = 256;
/// The largest generated response header value the script permits. It reaches beyond the
/// 417,792-byte response head hyper reads without letting one scenario allocate without a bound.
const MAX_SCRIPTED_HEADER_VALUE_BYTES: usize = 1024 * 1024;
/// The largest generated response body the script permits. A policy input: many times the socket
/// buffers of a loopback connection, so a client that reads only the head cannot absorb the body
/// in its kernel buffers, and written in chunks, so the receiver never holds it in memory.
const MAX_SCRIPTED_BODY_BYTES: usize = 64 * 1024 * 1024;
/// Enough generated fields to exceed the emitter limit without unbounded fixture allocation.
const MAX_SCRIPTED_HEADER_COUNT: usize = 512;
/// The longest delay a scripted `Retry-After` date may ask for. A policy input: far longer than
/// any scenario waits, and short enough that the date it produces is always representable.
const MAX_SCRIPTED_RETRY_AFTER: Duration = Duration::from_secs(24 * 60 * 60);
/// The bytes one read takes from a connection.
const READ_CHUNK_BYTES: usize = 16 * 1024;
/// The bytes a generated response body is written from, one chunk at a time.
static GENERATED_BODY_CHUNK: [u8; READ_CHUNK_BYTES] = [b'x'; READ_CHUNK_BYTES];

const _: () = assert!(
    HTTP_EMITTER_HEADER_BYTES + HTTP_EMITTER_TARGET_BYTES < MAX_REQUEST_HEAD_BYTES,
    "a request at every HTTP REQUEST emitter limit at once must fit the receiver's request head"
);
const _: () = assert!(
    HTTP_EMITTER_HEADER_COUNT < MAX_REQUEST_HEADERS,
    "a request at the HTTP REQUEST emitter header limit must leave room for transport framing \
     fields"
);
const _: () = assert!(
    RECEIVER_CONNECTION_STOP_BUDGET.as_nanos() < RECEIVER_STOP_BUDGET.as_nanos(),
    "the whole stop must outlast the connections it waits for"
);

/// What a receiver serves its connections over.
#[derive(Clone, Debug)]
pub(crate) enum ReceiverTransport {
    Plain,
    Tls(ReceiverTlsOptions),
}

/// The certificate a TLS receiver presents, whether it demands one back, and the HTTP versions it
/// offers.
#[derive(Clone, Debug)]
pub(crate) struct ReceiverTlsOptions {
    pub(crate) algorithms: ReceiverTlsAlgorithms,
    /// The DNS names and IP addresses the receiver's certificate is valid for. A client that dials
    /// any other name fails hostname verification.
    pub(crate) certificate_hosts: Vec<String>,
    pub(crate) client_certificate: ClientCertificatePolicy,
    pub(crate) protocols: ReceiverProtocols,
}

/// The algorithm offer of the independent TLS peer, without using the product policy resolver.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ReceiverTlsAlgorithms {
    Complete,
    ChaCha20AndX25519,
}

/// The HTTP versions a TLS receiver offers in its handshake.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReceiverProtocols {
    /// HTTP/1.1 alone, so a client that offers HTTP/2 falls back to it.
    Http1,
    /// HTTP/2 ahead of HTTP/1.1, so a client that offers HTTP/2 speaks it.
    Http2AndHttp1,
}

impl ReceiverProtocols {
    /// The ALPN identifiers the receiver offers, most preferred first.
    fn alpn(self) -> Vec<Vec<u8>> {
        match self {
            Self::Http1 => vec![HTTP1_ALPN.to_vec()],
            Self::Http2AndHttp1 => vec![HTTP2_ALPN.to_vec(), HTTP1_ALPN.to_vec()],
        }
    }
}

/// The ALPN identifier of HTTP/2.
const HTTP2_ALPN: &[u8] = b"h2";
/// The ALPN identifier of HTTP/1.1.
const HTTP1_ALPN: &[u8] = b"http/1.1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClientCertificatePolicy {
    NotRequested,
    /// The handshake fails unless the client presents the certificate the receiver issued.
    Required,
}

/// Whether a receiver demands that a request declare the length of the content its method defines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LengthPolicy {
    /// Every request is captured, whatever framing it declares.
    Lenient,
    /// A `POST`, `PUT` or `PATCH`, whose methods define their request content, that declares
    /// neither a `Content-Length` nor a chunked body is answered `411 Length Required` and not
    /// captured.
    RequiredForContent,
}

impl LengthPolicy {
    /// Whether this policy refuses `request` for leaving its length undeclared.
    fn refuses(self, request: &CapturedRequest) -> bool {
        match self {
            Self::Lenient => false,
            Self::RequiredForContent => {
                let defines_content = matches!(request.method.as_str(), "POST" | "PUT" | "PATCH");
                let declares_length = !request.header_values("content-length").is_empty()
                    || !request.header_values("transfer-encoding").is_empty();
                defines_content && !declares_length
            }
        }
    }
}

/// The answer a strict receiver gives a request that leaves its length undeclared.
const LENGTH_REQUIRED_RESPONSE: &[u8] =
    b"HTTP/1.1 411 Length Required\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

/// One scripted answer to one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReceiverResponse {
    Respond(ScriptedResponse),
    /// Capture the request, then close the connection without writing anything.
    LoseResponse,
    /// Capture the request, then write nothing until the client leaves or the receiver stops.
    HoldResponse,
    /// Capture the request, then write nothing until the scenario releases held responses, and
    /// answer with the response they are released with. Released as this form again, the request
    /// is held like [`ReceiverResponse::HoldResponse`].
    HoldUntilReleased,
    /// Capture the request, write these bytes, then close the connection.
    Raw(Vec<u8>),
}

/// A response written as HTTP/1.1 framing, or sent by hyper's HTTP/2 server where it has that form.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScriptedResponse {
    status: u16,
    headers: Vec<ResponseHeader>,
    body: ResponseBody,
    interim: Option<u16>,
    interim_extra_headers: usize,
    interim_header_value_bytes: Option<usize>,
    delay: Option<Duration>,
    body_delivery: BodyDelivery,
    extra_headers: usize,
    header_value_bytes: Option<usize>,
    /// Write `Retry-After` as the HTTP date this long after the head is written.
    retry_after_date_in: Option<Duration>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ResponseHeader {
    name: String,
    value: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyDelivery {
    Complete,
    /// Declare one byte more than the body holds, send the body, then stall.
    Stalled,
}

/// The content a response carries after its head.
#[derive(Clone, Debug, PartialEq, Eq)]
enum ResponseBody {
    /// Exactly these bytes.
    Bytes(Vec<u8>),
    /// This many generated bytes, written in chunks rather than held in memory.
    Generated(usize),
    /// Parts written one after another as the steps say, with pauses and holds between them, so a
    /// client reads the body while it is still arriving. The head declares the bytes of every part.
    Steps(Vec<BodyStep>),
}

/// One step of a body written in parts.
#[derive(Clone, Debug, PartialEq, Eq)]
enum BodyStep {
    /// Write these bytes.
    Part(Vec<u8>),
    /// Write nothing for this long.
    Pause(Duration),
    /// Write nothing until the scenario lets held bodies continue.
    Hold,
}

impl ResponseBody {
    fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Generated(size) => *size,
            Self::Steps(steps) => steps
                .iter()
                .map(|step| match step {
                    BodyStep::Part(bytes) => bytes.len(),
                    BodyStep::Pause(_) | BodyStep::Hold => 0,
                })
                .sum(),
        }
    }
}

impl ScriptedResponse {
    fn status(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: ResponseBody::Bytes(Vec::new()),
            interim: None,
            interim_extra_headers: 0,
            interim_header_value_bytes: None,
            delay: None,
            body_delivery: BodyDelivery::Complete,
            extra_headers: 0,
            header_value_bytes: None,
            retry_after_date_in: None,
        }
    }

    /// Statuses whose responses carry no content and so no `Content-Length`.
    fn carries_content(&self) -> bool {
        let informational = (100..200).contains(&self.status);
        !(informational || self.status == 204 || self.status == 304)
    }

    /// The final head, built when it is written, so a `Retry-After` date is measured from then.
    fn head(&self) -> Vec<u8> {
        let mut head = status_line(self.status).into_bytes();
        for header in &self.headers {
            head.extend_from_slice(format!("{}: {}\r\n", header.name, header.value).as_bytes());
        }
        if let Some(delay) = self.retry_after_date_in {
            head.extend_from_slice(
                format!("retry-after: {}\r\n", http_date_after(delay)).as_bytes(),
            );
        }
        Self::append_generated_headers(&mut head, self.extra_headers, self.header_value_bytes);
        if self.carries_content() {
            let declared = match self.body_delivery {
                BodyDelivery::Complete => self.body.len(),
                BodyDelivery::Stalled => self
                    .body
                    .len()
                    .checked_add(1)
                    .assured("a scripted body is far shorter than the address space"),
            };
            head.extend_from_slice(format!("content-length: {declared}\r\n").as_bytes());
        }
        head.extend_from_slice(b"\r\n");
        head
    }

    /// This response as hyper's HTTP/2 server sends it: its status, its fields and exactly its
    /// body. Only a complete response has that form; one with an interim head, generated fields
    /// or body, a body written in parts, a computed `Retry-After` or a stalled body has none, and
    /// neither has a status or field HTTP's types refuse.
    fn http2(&self) -> Option<http::Response<Full<Bytes>>> {
        if self.interim.is_some()
            || self.extra_headers != 0
            || self.header_value_bytes.is_some()
            || self.retry_after_date_in.is_some()
            || self.body_delivery != BodyDelivery::Complete
        {
            return None;
        }
        let ResponseBody::Bytes(body) = &self.body else {
            return None;
        };
        let mut response = http::Response::builder().status(self.status);
        for header in &self.headers {
            response = response.header(header.name.as_str(), header.value.as_str());
        }
        response.body(Full::new(Bytes::from(body.clone()))).ok()
    }

    fn interim_head(&self) -> Option<Vec<u8>> {
        let status = self.interim?;
        let mut head = status_line(status).into_bytes();
        Self::append_generated_headers(
            &mut head,
            self.interim_extra_headers,
            self.interim_header_value_bytes,
        );
        head.extend_from_slice(b"\r\n");
        Some(head)
    }

    fn append_generated_headers(head: &mut Vec<u8>, count: usize, value_bytes: Option<usize>) {
        for index in 0..count {
            head.extend_from_slice(format!("x-fixture-extra-{index}: extra\r\n").as_bytes());
        }
        if let Some(value_bytes) = value_bytes {
            head.extend_from_slice(b"x-fixture-fill: ");
            head.extend(std::iter::repeat_n(b'x', value_bytes));
            head.extend_from_slice(b"\r\n");
        }
    }

    fn parse_clause(&mut self, clause: &str) -> Result<(), ReceiverScriptError> {
        if self.parse_body_clause(clause)? {
            return Ok(());
        }
        if let Some(bytes) = clause.strip_prefix("header value bytes ") {
            self.header_value_bytes = Some(Self::header_value_size(bytes)?);
            return Ok(());
        }
        if let Some(header) = clause.strip_prefix("header ") {
            let Some((name, value)) = header.split_once(':') else {
                return Err(ReceiverScriptError::Header {
                    clause: clause.to_string(),
                });
            };
            self.headers.push(ResponseHeader {
                name: name.trim().to_string(),
                value: value.trim().to_string(),
            });
            return Ok(());
        }
        if let Some(delay) = clause.strip_prefix("retry after date in ") {
            let delay = Self::duration(delay)?;
            if delay > MAX_SCRIPTED_RETRY_AFTER {
                return Err(ReceiverScriptError::RetryAfterDelay { delay });
            }
            self.retry_after_date_in = Some(delay);
            return Ok(());
        }
        if let Some(count) = clause.strip_prefix("interim extra headers ") {
            self.interim_extra_headers = Self::header_count(count)?;
            return Ok(());
        }
        if let Some(bytes) = clause.strip_prefix("interim header value bytes ") {
            self.interim_header_value_bytes = Some(Self::header_value_size(bytes)?);
            return Ok(());
        }
        if let Some(status) = clause.strip_prefix("interim ") {
            self.interim = Some(parse_status(status)?);
            return Ok(());
        }
        if let Some(delay) = clause.strip_prefix("after ") {
            self.delay = Some(Self::duration(delay)?);
            return Ok(());
        }
        if let Some(count) = clause.strip_prefix("extra headers ") {
            self.extra_headers = Self::header_count(count)?;
            return Ok(());
        }
        Err(ReceiverScriptError::UnknownClause {
            clause: clause.to_string(),
        })
    }

    /// Reads `clause` where it says what the response's body is or how it is delivered, and returns
    /// whether it does.
    fn parse_body_clause(&mut self, clause: &str) -> Result<bool, ReceiverScriptError> {
        if let Some(size) = clause.strip_prefix("gzip body bytes ") {
            self.body = ResponseBody::Bytes(Self::gzip_generated(Self::body_size(size)?));
            self.headers.push(ResponseHeader {
                name: "content-encoding".to_string(),
                value: "gzip".to_string(),
            });
        } else if let Some(size) = clause.strip_prefix("body bytes ") {
            self.body = ResponseBody::Generated(Self::body_size(size)?);
        } else if let Some(body) = clause.strip_prefix("body ") {
            self.body = ResponseBody::Bytes(body.as_bytes().to_vec());
        } else if let Some(size) = clause.strip_prefix("part bytes ") {
            let part = Self::generated(Self::body_size(size)?);
            self.body_steps(clause)?.push(BodyStep::Part(part));
        } else if let Some(part) = clause.strip_prefix("part ") {
            let part = unescape_raw(part)?;
            self.body_steps(clause)?.push(BodyStep::Part(part));
        } else if let Some(pause) = clause.strip_prefix("pause ") {
            let pause = Self::duration(pause)?;
            self.body_steps(clause)?.push(BodyStep::Pause(pause));
        } else if clause == "hold body" {
            self.body_steps(clause)?.push(BodyStep::Hold);
        } else if clause == "stall body" {
            self.body_delivery = BodyDelivery::Stalled;
        } else {
            return Ok(false);
        }
        Ok(true)
    }

    /// The steps of a body written in parts, which `clause` adds one to. A response that has no
    /// body yet starts one; a body written whole by `body`, `body bytes` or `gzip body bytes`
    /// cannot take a step.
    fn body_steps(&mut self, clause: &str) -> Result<&mut Vec<BodyStep>, ReceiverScriptError> {
        if let ResponseBody::Bytes(bytes) = &self.body
            && bytes.is_empty()
        {
            self.body = ResponseBody::Steps(Vec::new());
        }
        match &mut self.body {
            ResponseBody::Steps(steps) => Ok(steps),
            ResponseBody::Bytes(_) | ResponseBody::Generated(_) => {
                Err(ReceiverScriptError::MixedBody {
                    clause: clause.to_string(),
                })
            }
        }
    }

    fn duration(text: &str) -> Result<Duration, ReceiverScriptError> {
        nervix_models::parse_duration_text(text).map_err(|report| ReceiverScriptError::Duration {
            text: text.to_string(),
            source: report.current_context().clone(),
        })
    }

    fn header_count(text: &str) -> Result<usize, ReceiverScriptError> {
        let count = Self::parse_count(text)?;
        if count > MAX_SCRIPTED_HEADER_COUNT {
            return Err(ReceiverScriptError::HeaderCount { count });
        }
        Ok(count)
    }

    fn parse_count(text: &str) -> Result<usize, ReceiverScriptError> {
        text.parse().map_err(|source| ReceiverScriptError::Count {
            text: text.to_string(),
            source,
        })
    }

    fn header_value_size(text: &str) -> Result<usize, ReceiverScriptError> {
        let size = Self::parse_count(text)?;
        if size > MAX_SCRIPTED_HEADER_VALUE_BYTES {
            return Err(ReceiverScriptError::HeaderValueSize { size });
        }
        Ok(size)
    }

    fn body_size(text: &str) -> Result<usize, ReceiverScriptError> {
        let size = Self::parse_count(text)?;
        if size > MAX_SCRIPTED_BODY_BYTES {
            return Err(ReceiverScriptError::BodySize { size });
        }
        Ok(size)
    }

    /// `size` generated bytes, for a part of a body the scenario measures rather than reads.
    fn generated(size: usize) -> Vec<u8> {
        GENERATED_BODY_CHUNK
            .iter()
            .copied()
            .cycle()
            .take(size)
            .collect()
    }

    /// `size` generated bytes as one gzip stream. Generated bytes repeat, so the stream is about a
    /// thousandth of `size`, and the receiver holds it whole, as it holds every exact body.
    fn gzip_generated(size: usize) -> Vec<u8> {
        use std::io::Write as _;

        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        let mut remaining = size;
        while remaining > 0 {
            let piece = remaining.min(GENERATED_BODY_CHUNK.len());
            encoder
                .write_all(&GENERATED_BODY_CHUNK[..piece])
                .assured("a gzip stream into memory takes every byte");
            remaining -= piece;
        }
        encoder
            .finish()
            .assured("a gzip stream into memory finishes")
    }
}

fn status_line(status: u16) -> String {
    let reason = match http::StatusCode::from_u16(status) {
        Ok(code) => code.canonical_reason().unwrap_or("Fixture"),
        Err(_) => "Fixture",
    };
    format!("HTTP/1.1 {status} {reason}\r\n")
}

/// The IMF-fixdate `delay` after the current actual UTC, rounded up to a whole second, so the date
/// never asks for less than `delay` however soon a client reads it.
fn http_date_after(delay: Duration) -> String {
    let delay = chrono::TimeDelta::from_std(delay)
        .assured("a scripted Retry-After delay is at most one day, which a TimeDelta holds");
    let at = chrono::Utc::now()
        .checked_add_signed(delay)
        .assured("one day after the current date is a representable date");
    let mut seconds = at.timestamp();
    if at.timestamp_subsec_nanos() > 0 {
        seconds = seconds
            .checked_add(1)
            .assured("a representable date is far from the end of the i64 second range");
    }
    chrono::DateTime::from_timestamp(seconds, 0)
        .assured("rounding a representable date up by less than a second stays representable")
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

fn parse_status(text: &str) -> Result<u16, ReceiverScriptError> {
    let invalid = || ReceiverScriptError::Status {
        text: text.to_string(),
    };
    if text.len() != 3 {
        return Err(invalid());
    }
    let status = text.parse::<u16>().map_err(|_| invalid())?;
    if status < 100 {
        return Err(invalid());
    }
    Ok(status)
}

/// A script line that does not describe a response.
#[derive(Debug, Error)]
pub(crate) enum ReceiverScriptError {
    #[error(
        "receiver script line {line:?} is not one of `respond <status>`, `lose response`, `hold \
         response`, `hold response until released`, or `raw <bytes>`"
    )]
    UnknownForm { line: String },
    #[error("{text:?} is not a three-digit HTTP status")]
    Status { text: String },
    #[error(
        "response clause {clause:?} is not one of `header <name>: <value>`, `body <text>`, `body \
         bytes <count>`, `gzip body bytes <count>`, `part <bytes>`, `part bytes <count>`, `pause \
         <duration>`, `hold body`, `retry after date in <duration>`, `interim <status>`, `interim \
         extra headers <count>`, `interim header value bytes <count>`, `after <duration>`, `stall \
         body`, `extra headers <count>`, or `header value bytes <count>`"
    )]
    UnknownClause { clause: String },
    #[error(
        "response clause {clause:?} writes a body in parts, which a body written whole by `body`, \
         `body bytes` or `gzip body bytes` cannot take"
    )]
    MixedBody { clause: String },
    #[error(
        "a scripted Retry-After date {delay:?} ahead exceeds the receiver script limit of \
         {MAX_SCRIPTED_RETRY_AFTER:?}"
    )]
    RetryAfterDelay { delay: Duration },
    #[error("header clause {clause:?} has no `:` between its name and value")]
    Header { clause: String },
    #[error("{text:?} is not a duration")]
    Duration {
        text: String,
        #[source]
        source: nervix_models::DurationTextError,
    },
    #[error("{text:?} is not a header count")]
    Count {
        text: String,
        #[source]
        source: ParseIntError,
    },
    #[error("generated response header value of {size} bytes exceeds the receiver script limit")]
    HeaderValueSize { size: usize },
    #[error("generated response body of {size} bytes exceeds the receiver script limit")]
    BodySize { size: usize },
    #[error("{count} generated response headers exceed the receiver script limit")]
    HeaderCount { count: usize },
    #[error("raw bytes {text:?} contain an invalid escape; use `\\r`, `\\n`, `\\xHH`, or `\\\\`")]
    Escape { text: String },
}

impl FromStr for ReceiverResponse {
    type Err = ReceiverScriptError;

    /// Reads one script line: `respond <status>` followed by `;`-separated clauses,
    /// `lose response`, `hold response`, `hold response until released`, or `raw <bytes>` with
    /// `\r`, `\n`, `\xHH`, and `\\` escapes.
    fn from_str(line: &str) -> Result<Self, Self::Err> {
        let line = line.trim();
        if line == "lose response" {
            return Ok(Self::LoseResponse);
        }
        if line == "hold response" {
            return Ok(Self::HoldResponse);
        }
        if line == "hold response until released" {
            return Ok(Self::HoldUntilReleased);
        }
        if let Some(raw) = line.strip_prefix("raw ") {
            return Ok(Self::Raw(unescape_raw(raw)?));
        }
        let Some(respond) = line.strip_prefix("respond ") else {
            return Err(ReceiverScriptError::UnknownForm {
                line: line.to_string(),
            });
        };
        let mut clauses = respond.split(';').map(str::trim);
        let status = clauses.next().unwrap_or_default();
        let mut response = ScriptedResponse::status(parse_status(status)?);
        for clause in clauses {
            response.parse_clause(clause)?;
        }
        Ok(Self::Respond(response))
    }
}

fn unescape_raw(text: &str) -> Result<Vec<u8>, ReceiverScriptError> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            let mut encoded = [0_u8; 4];
            bytes.extend_from_slice(character.encode_utf8(&mut encoded).as_bytes());
            continue;
        }
        match characters.next() {
            Some('r') => bytes.push(b'\r'),
            Some('n') => bytes.push(b'\n'),
            Some('\\') => bytes.push(b'\\'),
            Some('x') => {
                let first = characters.next().and_then(|digit| digit.to_digit(16));
                let second = characters.next().and_then(|digit| digit.to_digit(16));
                let (Some(first), Some(second)) = (first, second) else {
                    return Err(ReceiverScriptError::Escape {
                        text: text.to_string(),
                    });
                };
                bytes.push(
                    u8::try_from(first * 16 + second)
                        .assured("two hexadecimal digits fit in one byte"),
                );
            }
            Some(_) | None => {
                return Err(ReceiverScriptError::Escape {
                    text: text.to_string(),
                });
            }
        }
    }
    Ok(bytes)
}

/// One request exactly as the receiver read it. Two captures are equal when their request lines,
/// the HTTP versions their clients spoke, their header fields in the order they arrived, and their
/// bodies are byte for byte the same.
#[derive(Clone, Debug)]
pub(crate) struct CapturedRequest {
    pub(crate) method: String,
    pub(crate) target: String,
    /// The HTTP version the client spoke.
    pub(crate) version: http::Version,
    headers: Vec<CapturedHeader>,
    pub(crate) body: Vec<u8>,
    /// When the receiver finished reading the request, before its scripted response began.
    pub(crate) received_at: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CapturedHeader {
    name: String,
    value: Vec<u8>,
}

/// Byte equality deliberately excludes capture time so a retry can be compared with the
/// request it repeats.
impl PartialEq for CapturedRequest {
    fn eq(&self, other: &Self) -> bool {
        self.method == other.method
            && self.target == other.target
            && self.version == other.version
            && self.headers == other.headers
            && self.body == other.body
    }
}

impl Eq for CapturedRequest {}

impl CapturedRequest {
    /// `<METHOD> <target>`, as a scenario names a request.
    pub(crate) fn request_line(&self) -> String {
        format!("{} {}", self.method, self.target)
    }

    /// Every value sent under `name`, compared without ASCII case, in the order they arrived.
    pub(crate) fn header_values(&self, name: &str) -> Vec<&[u8]> {
        self.headers
            .iter()
            .filter(|header| header.name.eq_ignore_ascii_case(name))
            .map(|header| header.value.as_slice())
            .collect()
    }
}

impl fmt::Display for CapturedRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(formatter, "received at {:?}", self.received_at)?;
        writeln!(
            formatter,
            "{} {} {:?}",
            self.method, self.target, self.version
        )?;
        for header in &self.headers {
            writeln!(
                formatter,
                "{}: {}",
                header.name,
                String::from_utf8_lossy(&header.value)
            )?;
        }
        writeln!(formatter)?;
        write!(formatter, "{}", String::from_utf8_lossy(&self.body))
    }
}

/// Something a connection did that was not a request the receiver could capture.
#[derive(Clone, Debug, Error)]
pub(crate) enum ReceiverFault {
    #[error("connection {connection} sent a request head larger than {limit} bytes")]
    RequestHeadTooLarge { connection: u64, limit: usize },
    #[error("connection {connection} sent a request body larger than {limit} bytes")]
    RequestBodyTooLarge { connection: u64, limit: usize },
    #[error("connection {connection} sent a malformed request head: {reason}")]
    MalformedRequest {
        connection: u64,
        reason: httparse::Error,
    },
    #[error("connection {connection} sent a malformed chunked body")]
    MalformedChunk { connection: u64 },
    #[error("connection {connection} sent a Content-Length that is not a length")]
    MalformedContentLength { connection: u64 },
    #[error(
        "connection {connection} sent a {method} request that declares no length, and was \
         answered 411 Length Required"
    )]
    LengthRequired { connection: u64, method: String },
    #[error("connection {connection} closed in the middle of a request")]
    IncompleteRequest { connection: u64 },
    #[error("connection {connection} failed its TLS handshake")]
    TlsHandshake {
        connection: u64,
        #[source]
        source: StdArc<io::Error>,
    },
    #[error("connection {connection} failed")]
    Connection {
        connection: u64,
        #[source]
        source: StdArc<io::Error>,
    },
    #[error("accepting a connection failed")]
    Accept {
        #[source]
        source: StdArc<io::Error>,
    },
    #[error(
        "connection {connection} sent a request after the receiver captured its limit of {limit}"
    )]
    CaptureLimit { connection: u64, limit: usize },
    #[error("connection {connection} sent an HTTP/2 request that names no path")]
    PathlessRequest { connection: u64 },
    #[error(
        "connection {connection} sent an HTTP/2 request whose scripted response HTTP/2 cannot send"
    )]
    UnsendableOverHttp2 { connection: u64 },
}

impl ReceiverFault {
    pub(crate) fn is_tls_handshake(&self) -> bool {
        matches!(self, Self::TlsHandshake { .. })
    }
}

/// A receiver could not start.
#[derive(Debug, Error)]
pub(crate) enum ReceiverStartError {
    #[error("starting the receiver's runtime worker failed")]
    Runtime(#[source] io::Error),
    #[error("the receiver's listener task was cancelled during binding")]
    BindTask(#[source] nervix_primitives::task::Cancelled),
    #[error("binding the receiver to {address} failed")]
    Bind {
        address: SocketAddr,
        #[source]
        source: io::Error,
    },
    #[error("generating the receiver's TLS identity failed")]
    Certificate(#[source] rcgen::Error),
    #[error("writing the receiver's TLS files failed")]
    TlsFiles(#[source] io::Error),
    #[error("configuring the receiver's TLS server failed")]
    TlsConfiguration(#[source] rustls::Error),
    #[error("configuring the receiver's client certificate verifier failed")]
    ClientVerifier(#[source] rustls::server::VerifierBuilderError),
}

/// A wait on a receiver ended at its deadline.
#[derive(Debug, Error)]
pub(crate) enum ReceiverWaitError {
    #[error(
        "the receiver captured {captured} of the {expected} requests expected within {waited:?}; \
         {faults} fault(s), the latest: {latest_fault}"
    )]
    Requests {
        expected: usize,
        captured: usize,
        waited: Duration,
        faults: usize,
        latest_fault: LatestFault,
    },
    #[error(
        "the receiver recorded no {description} within {waited:?}; it captured {captured} \
         request(s) and {faults} fault(s), the latest: {latest_fault}"
    )]
    Fault {
        description: &'static str,
        captured: usize,
        waited: Duration,
        faults: usize,
        latest_fault: LatestFault,
    },
    #[error(
        "the receiver captured no request {request} within {waited:?}; it captured {captured} \
         request(s) and {faults} fault(s), the latest: {latest_fault}"
    )]
    RequestLine {
        /// The request the wait looked for, as its request line or its line and body describe it.
        request: String,
        captured: usize,
        waited: Duration,
        faults: usize,
        latest_fault: LatestFault,
    },
    #[error(
        "clients abandoned {abandoned} of the {expected} unfinished responses expected within \
         {waited:?}; the receiver captured {captured} request(s)"
    )]
    Abandoned {
        expected: usize,
        abandoned: usize,
        captured: usize,
        waited: Duration,
    },
}

/// The most recent fault a failed wait reports, or that there was none.
#[derive(Debug)]
pub(crate) enum LatestFault {
    None,
    Fault(ReceiverFault),
}

impl fmt::Display for LatestFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => write!(formatter, "none"),
            Self::Fault(fault) => write!(formatter, "{fault}"),
        }
    }
}

/// The client side of a TLS receiver's identity, written where a node can mount it.
#[derive(Debug)]
struct ReceiverTlsFiles {
    directory: TempDir,
}

impl ReceiverTlsFiles {
    const CA: &'static str = "ca.pem";
    const CLIENT_CERTIFICATE: &'static str = "client.pem";
    const CLIENT_KEY: &'static str = "client-key.pem";
    const FILES: [&'static str; 3] = [Self::CA, Self::CLIENT_CERTIFICATE, Self::CLIENT_KEY];
}

struct ReceiverTlsIdentity {
    acceptor: TlsAcceptor,
    files: ReceiverTlsFiles,
}

impl ReceiverTlsIdentity {
    fn generate(options: &ReceiverTlsOptions) -> Result<Self, ReceiverStartError> {
        let ca_key = KeyPair::generate().map_err(ReceiverStartError::Certificate)?;
        let mut ca_params =
            CertificateParams::new(Vec::new()).map_err(ReceiverStartError::Certificate)?;
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "nervix http receiver ca");
        let ca_certificate = ca_params
            .self_signed(&ca_key)
            .map_err(ReceiverStartError::Certificate)?;

        let server_key = KeyPair::generate().map_err(ReceiverStartError::Certificate)?;
        let server_params = CertificateParams::new(options.certificate_hosts.clone())
            .map_err(ReceiverStartError::Certificate)?;
        let server_certificate = server_params
            .signed_by(&server_key, &ca_certificate, &ca_key)
            .map_err(ReceiverStartError::Certificate)?;

        let client_key = KeyPair::generate().map_err(ReceiverStartError::Certificate)?;
        let mut client_params =
            CertificateParams::new(Vec::new()).map_err(ReceiverStartError::Certificate)?;
        client_params
            .distinguished_name
            .push(DnType::CommonName, "nervix http receiver client");
        let client_certificate = client_params
            .signed_by(&client_key, &ca_certificate, &ca_key)
            .map_err(ReceiverStartError::Certificate)?;

        let directory = tempfile::tempdir().map_err(ReceiverStartError::TlsFiles)?;
        let write = |name: &str, contents: String| {
            std::fs::write(directory.path().join(name), contents)
                .map_err(ReceiverStartError::TlsFiles)
        };
        write(ReceiverTlsFiles::CA, ca_certificate.pem())?;
        write(
            ReceiverTlsFiles::CLIENT_CERTIFICATE,
            client_certificate.pem(),
        )?;
        write(ReceiverTlsFiles::CLIENT_KEY, client_key.serialize_pem())?;

        let mut provider = nervix_crypto::tls::outward_tls_provider().rustls();
        if matches!(options.algorithms, ReceiverTlsAlgorithms::ChaCha20AndX25519) {
            provider.cipher_suites.retain(|suite| {
                suite.suite() == rustls::CipherSuite::TLS13_CHACHA20_POLY1305_SHA256
            });
            provider
                .kx_groups
                .retain(|group| group.name() == rustls::NamedGroup::X25519);
        }
        let provider = StdArc::new(provider);
        let builder = ServerConfig::builder_with_provider(StdArc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(ReceiverStartError::TlsConfiguration)?;
        let builder = match options.client_certificate {
            ClientCertificatePolicy::NotRequested => builder.with_no_client_auth(),
            ClientCertificatePolicy::Required => {
                let verifier = Self::client_verifier(ca_certificate.der().clone(), provider)?;
                builder.with_client_cert_verifier(verifier)
            }
        };
        let server_key = PrivateKeyDer::from_pem_slice(server_key.serialize_pem().as_bytes())
            .assured("rcgen serializes the key it generated as valid PEM");
        let mut config = builder
            .with_single_cert(vec![server_certificate.der().clone()], server_key)
            .map_err(ReceiverStartError::TlsConfiguration)?;
        config.alpn_protocols = options.protocols.alpn();
        Ok(Self {
            acceptor: TlsAcceptor::from(StdArc::new(config)),
            files: ReceiverTlsFiles { directory },
        })
    }

    fn client_verifier(
        ca: CertificateDer<'static>,
        provider: StdArc<CryptoProvider>,
    ) -> Result<StdArc<dyn rustls::server::danger::ClientCertVerifier>, ReceiverStartError> {
        let mut roots = RootCertStore::empty();
        roots
            .add(ca)
            .map_err(ReceiverStartError::TlsConfiguration)?;
        WebPkiClientVerifier::builder_with_provider(StdArc::new(roots), provider)
            .build()
            .map_err(ReceiverStartError::ClientVerifier)
    }
}

/// What every connection of one receiver shares.
struct ReceiverState {
    /// Fixed when the receiver starts, so every connection judges framing the same way.
    length: LengthPolicy,
    script: Mutex<ReceiverScript>,
    captured: Mutex<Vec<CapturedRequest>>,
    faults: Mutex<RecordedFaults>,
    captured_count: watch::Sender<usize>,
    fault_count: watch::Sender<usize>,
    /// The response every request held until released answers with, once a scenario releases
    /// them. A release holds for every such request, including one held after it.
    release: watch::Sender<Option<ReceiverResponse>>,
    /// Whether a scenario let bodies written in parts go on past their `hold body` steps. Once it
    /// did, every such step, including one reached later, writes on at once.
    continued: watch::Sender<bool>,
    awaiting: Mutex<AwaitingResponses>,
    /// How many responses clients abandoned before the receiver finished them.
    abandoned_count: watch::Sender<usize>,
}

/// The requests captured but not yet answered with a final head, now and at their most.
#[derive(Default)]
struct AwaitingResponses {
    current: usize,
    most: usize,
}

/// One captured request that awaits its response until the guard is released or dropped, whichever
/// comes first.
struct AwaitingResponse {
    state: Option<Arc<ReceiverState>>,
}

impl AwaitingResponse {
    fn begin(state: &Arc<ReceiverState>) -> Self {
        {
            let mut awaiting = state.awaiting.lock();
            awaiting.current = awaiting
                .current
                .checked_add(1)
                .assured("a receiver's awaiting requests are bounded by its captures");
            awaiting.most = awaiting.most.max(awaiting.current);
        }
        Self {
            state: Some(state.clone()),
        }
    }

    /// Ends the wait, once: the receiver begins writing the final head, so a sequential client can
    /// no longer be waiting for it when it sends the next request, or the connection is ending
    /// without one. A connection releases it before it counts an abandoned response, so whoever
    /// observes the abandonment also observes the request no longer awaiting.
    fn release(&mut self) {
        if let Some(state) = self.state.take() {
            let mut awaiting = state.awaiting.lock();
            awaiting.current = awaiting
                .current
                .checked_sub(1)
                .assured("each awaiting request is released once, after it was counted");
        }
    }
}

impl Drop for AwaitingResponse {
    fn drop(&mut self) {
        self.release();
    }
}

struct ReceiverScript {
    pending: VecDeque<ReceiverResponse>,
    standing: ReceiverResponse,
    /// The answer every request for one exact target takes, ahead of the script, which it leaves
    /// untouched.
    by_target: BTreeMap<String, ReceiverResponse>,
    /// The answer every request whose body contains a text takes, after the answer of its target
    /// and ahead of the script, which it leaves untouched. The first text the body contains, in
    /// the order the scenario gave them, decides.
    by_body: Vec<(String, ReceiverResponse)>,
}

/// Whether `body` holds the bytes of `text` anywhere.
fn contains_text(body: &[u8], text: &str) -> bool {
    let text = text.as_bytes();
    text.is_empty() || body.windows(text.len()).any(|window| window == text)
}

#[derive(Default)]
struct RecordedFaults {
    kept: Vec<ReceiverFault>,
    total: usize,
}

/// Whether the receiver kept a request or had already captured its limit.
enum Capture {
    Kept,
    AtLimit,
}

impl ReceiverState {
    fn new(length: LengthPolicy) -> Self {
        Self {
            length,
            script: Mutex::new(ReceiverScript {
                pending: VecDeque::new(),
                standing: ReceiverResponse::Respond(ScriptedResponse::status(200)),
                by_target: BTreeMap::new(),
                by_body: Vec::new(),
            }),
            captured: Mutex::new(Vec::new()),
            faults: Mutex::new(RecordedFaults::default()),
            captured_count: watch::Sender::new(0),
            fault_count: watch::Sender::new(0),
            release: watch::Sender::new(None),
            continued: watch::Sender::new(false),
            awaiting: Mutex::new(AwaitingResponses::default()),
            abandoned_count: watch::Sender::new(0),
        }
    }

    /// Counts one response a client abandoned before the receiver finished it.
    fn abandoned(&self) {
        self.abandoned_count.send_modify(|abandoned| {
            *abandoned = abandoned
                .checked_add(1)
                .assured("a receiver's abandoned responses are bounded by its captures");
        });
    }

    fn has_request(&self, matches: &impl Fn(&CapturedRequest) -> bool) -> bool {
        self.captured.lock().iter().any(matches)
    }

    /// The response a request for `target` carrying `body` takes: the answer the scenario gave
    /// that target, or else the answer it gave a text the body contains, or else the next scripted
    /// response, or else the standing one.
    fn next_response(&self, target: &str, body: &[u8]) -> ReceiverResponse {
        let mut script = self.script.lock();
        if let Some(response) = script.by_target.get(target) {
            return response.clone();
        }
        for (text, response) in &script.by_body {
            if contains_text(body, text) {
                return response.clone();
            }
        }
        match script.pending.pop_front() {
            Some(response) => response,
            None => script.standing.clone(),
        }
    }

    fn capture(&self, request: CapturedRequest) -> Capture {
        // The capture lock is released before the count is published, for the same reason as a
        // fault's: a request wait reads the captures while it can still hold the count's read lock.
        let count = {
            let mut captured = self.captured.lock();
            if captured.len() >= MAX_CAPTURED_REQUESTS {
                return Capture::AtLimit;
            }
            captured.push(request);
            captured.len()
        };
        publish_observed_total(&self.captured_count, count);
        Capture::Kept
    }

    fn record(&self, fault: ReceiverFault) {
        // The fault lock is released before the count is published: a fault wait evaluates its
        // predicate, which takes the fault lock, while it holds the count's read lock.
        let total = {
            let mut faults = self.faults.lock();
            faults.total = faults
                .total
                .checked_add(1)
                .assured("one receiver cannot observe more faults than the address space holds");
            if faults.kept.len() < MAX_RECORDED_FAULTS {
                faults.kept.push(fault);
            }
            faults.total
        };
        publish_observed_total(&self.fault_count, total);
    }

    fn latest_fault(&self) -> LatestFault {
        match self.faults.lock().kept.last() {
            Some(fault) => LatestFault::Fault(fault.clone()),
            None => LatestFault::None,
        }
    }

    fn fault_total(&self) -> usize {
        self.faults.lock().total
    }

    fn has_fault(&self, expected: fn(&ReceiverFault) -> bool) -> bool {
        self.faults.lock().kept.iter().any(expected)
    }
}

/// Publishes a collection total after its lock is released. Concurrent observations can arrive
/// in reverse order, and a delayed observation must not rewind the published total.
fn publish_observed_total(counter: &watch::Sender<usize>, observed: usize) {
    counter.send_modify(|published| {
        *published = (*published).max(observed);
    });
}

/// A running receiver. Dropping it aborts every task it started; [`HttpReceiver::stop`] ends them
/// within [`RECEIVER_STOP_BUDGET`] and reports how.
pub(crate) struct HttpReceiver {
    address: SocketAddr,
    tls_files: Option<ReceiverTlsFiles>,
    state: Arc<ReceiverState>,
    cancellation: CancellationToken,
    accept_loop: AbortOnDropHandle<ConnectionSummary>,
    runtime: ReceiverRuntime,
}

/// A receiver can be stopped or dropped inside the scenario's async runtime.
struct ReceiverRuntime(Option<Runtime>);

impl Drop for ReceiverRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

impl fmt::Debug for HttpReceiver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpReceiver")
            .field("address", &self.address)
            .field("tls", &self.tls_files.is_some())
            .field("captured", &*self.state.captured_count.borrow())
            .field("faults", &*self.state.fault_count.borrow())
            .finish()
    }
}

impl HttpReceiver {
    pub(crate) async fn start(
        address: SocketAddr,
        transport: ReceiverTransport,
        length: LengthPolicy,
    ) -> Result<Self, ReceiverStartError> {
        let runtime = RuntimeBuilder::new_multi_thread()
            .worker_threads(1)
            .thread_name("http-receiver")
            .enable_all()
            .build()
            .map_err(ReceiverStartError::Runtime)?;
        let handle = runtime.handle().clone();
        let runtime = ReceiverRuntime(Some(runtime));
        // Bind on the worker too, so the socket's readiness is driven by the receiver's runtime.
        let binding = AbortOnDropHandle::new(nervix_primitives::task::spawn_on(
            &handle,
            TcpListener::bind(address),
        ));
        let listener = binding
            .await
            .map_err(ReceiverStartError::BindTask)?
            .map_err(|source| ReceiverStartError::Bind { address, source })?;
        let address = listener
            .local_addr()
            .map_err(|source| ReceiverStartError::Bind { address, source })?;
        let identity = match &transport {
            ReceiverTransport::Plain => None,
            ReceiverTransport::Tls(options) => Some(ReceiverTlsIdentity::generate(options)?),
        };
        let (acceptor, tls_files) = match identity {
            Some(identity) => (Some(identity.acceptor), Some(identity.files)),
            None => (None, None),
        };
        let state = Arc::new(ReceiverState::new(length));
        let cancellation = CancellationToken::new();
        let accept_loop = AcceptLoop {
            listener,
            acceptor,
            state: state.clone(),
            cancellation: cancellation.clone(),
        };
        Ok(Self {
            address,
            tls_files,
            state,
            cancellation,
            accept_loop: AbortOnDropHandle::new(nervix_primitives::task::spawn_on(
                &handle,
                accept_loop.run(),
            )),
            runtime,
        })
    }

    /// The origin a client dials, `http://127.0.0.1:<port>` or `https://127.0.0.1:<port>`.
    pub(crate) fn origin(&self) -> String {
        let scheme = match self.tls_files {
            Some(_) => "https",
            None => "http",
        };
        format!("{scheme}://{}", self.address)
    }

    pub(crate) fn port(&self) -> u16 {
        self.address.port()
    }

    /// The directory holding `ca.pem`, `client.pem`, and `client-key.pem`, for a TLS receiver.
    pub(crate) fn tls_files(&self) -> Option<&Path> {
        match &self.tls_files {
            Some(files) => Some(files.directory.path()),
            None => None,
        }
    }

    /// The names of the files [`HttpReceiver::tls_files`] holds.
    pub(crate) fn tls_file_names() -> [&'static str; 3] {
        ReceiverTlsFiles::FILES
    }

    /// Appends responses the next requests take, in order.
    pub(crate) fn script(&self, responses: impl IntoIterator<Item = ReceiverResponse>) {
        self.state.script.lock().pending.extend(responses);
    }

    /// Replaces the response every request takes once the script is empty.
    pub(crate) fn answer_unscripted_requests_with(&self, response: ReceiverResponse) {
        self.state.script.lock().standing = response;
    }

    /// Answers every request for exactly `target`, its path and query, with `response`, ahead of
    /// the script, which such a request leaves untouched.
    pub(crate) fn answer_requests_for(&self, target: String, response: ReceiverResponse) {
        self.state.script.lock().by_target.insert(target, response);
    }

    /// Answers every request whose body contains `text` with `response`, ahead of the script, which
    /// such a request leaves untouched. Given again for the same text, the answer replaces the
    /// earlier one.
    pub(crate) fn answer_requests_with_body_containing(
        &self,
        text: String,
        response: ReceiverResponse,
    ) {
        let mut script = self.state.script.lock();
        match script.by_body.iter_mut().find(|(given, _)| *given == text) {
            Some((_, answer)) => *answer = response,
            None => script.by_body.push((text, response)),
        }
    }

    /// Answers held requests with `response`. Clear it after they have answered to hold the next
    /// scripted group as well.
    pub(crate) fn set_held_response(&self, response: Option<ReceiverResponse>) {
        self.state.release.send_replace(response);
    }

    /// Lets every body written in parts go on past its `hold body` steps, those reached later
    /// included.
    pub(crate) fn continue_held_bodies(&self) {
        self.state.continued.send_replace(true);
    }

    pub(crate) fn captured(&self) -> Vec<CapturedRequest> {
        self.state.captured.lock().clone()
    }

    /// Waits until the receiver has captured at least `expected` requests.
    pub(crate) async fn wait_for_requests(
        &self,
        expected: usize,
        within: Duration,
    ) -> Result<Vec<CapturedRequest>, ReceiverWaitError> {
        let mut captured_count = self.state.captured_count.subscribe();
        let waited = nervix_primitives::time::timeout(
            within,
            captured_count.wait_for(|count| *count >= expected),
        )
        .await;
        match waited {
            Ok(Ok(_)) => Ok(self.captured()),
            Ok(Err(_)) | Err(_) => Err(ReceiverWaitError::Requests {
                expected,
                captured: *self.state.captured_count.borrow(),
                waited: within,
                faults: self.state.fault_total(),
                latest_fault: self.state.latest_fault(),
            }),
        }
    }

    /// Waits until the receiver has captured a request whose request line is `request_line`.
    pub(crate) async fn wait_for_request_line(
        &self,
        request_line: &str,
        within: Duration,
    ) -> Result<Vec<CapturedRequest>, ReceiverWaitError> {
        self.wait_for_request(
            &format!("with the request line '{request_line}'"),
            |request| request.request_line() == request_line,
            within,
        )
        .await
    }

    /// Waits until the receiver has captured a request `matches` accepts, which `described` names
    /// in a failure.
    pub(crate) async fn wait_for_request(
        &self,
        described: &str,
        matches: impl Fn(&CapturedRequest) -> bool,
        within: Duration,
    ) -> Result<Vec<CapturedRequest>, ReceiverWaitError> {
        let mut captured_count = self.state.captured_count.subscribe();
        let state = self.state.clone();
        let waited = nervix_primitives::time::timeout(
            within,
            captured_count.wait_for(|_| state.has_request(&matches)),
        )
        .await;
        match waited {
            Ok(Ok(_)) => Ok(self.captured()),
            Ok(Err(_)) | Err(_) => Err(ReceiverWaitError::RequestLine {
                request: described.to_string(),
                captured: *self.state.captured_count.borrow(),
                waited: within,
                faults: self.state.fault_total(),
                latest_fault: self.state.latest_fault(),
            }),
        }
    }

    /// The most captured requests that were ever awaiting their final head at once.
    pub(crate) fn most_awaiting_responses(&self) -> usize {
        self.state.awaiting.lock().most
    }

    /// Waits until clients have abandoned at least `expected` responses before the receiver
    /// finished them.
    pub(crate) async fn wait_for_abandoned_responses(
        &self,
        expected: usize,
        within: Duration,
    ) -> Result<(), ReceiverWaitError> {
        let mut abandoned = self.state.abandoned_count.subscribe();
        let waited = nervix_primitives::time::timeout(
            within,
            abandoned.wait_for(|count| *count >= expected),
        )
        .await;
        match waited {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(_)) | Err(_) => Err(ReceiverWaitError::Abandoned {
                expected,
                abandoned: *self.state.abandoned_count.borrow(),
                captured: *self.state.captured_count.borrow(),
                waited: within,
            }),
        }
    }

    /// Waits until the receiver has recorded a fault that `expected` accepts. `description` names
    /// the fault in the failure.
    pub(crate) async fn wait_for_fault(
        &self,
        description: &'static str,
        expected: fn(&ReceiverFault) -> bool,
        within: Duration,
    ) -> Result<(), ReceiverWaitError> {
        let mut fault_count = self.state.fault_count.subscribe();
        let state = self.state.clone();
        let waited = nervix_primitives::time::timeout(
            within,
            fault_count.wait_for(|_| state.has_fault(expected)),
        )
        .await;
        match waited {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(_)) | Err(_) => Err(ReceiverWaitError::Fault {
                description,
                captured: *self.state.captured_count.borrow(),
                waited: within,
                faults: self.state.fault_total(),
                latest_fault: self.state.latest_fault(),
            }),
        }
    }

    /// Stops accepting, ends every connection, and reports how the stop went.
    pub(crate) async fn stop(self) -> HttpReceiverStop {
        let started = Instant::now();
        self.cancellation.cancel();
        let Self {
            state,
            mut accept_loop,
            runtime: _runtime,
            ..
        } = self;
        let joined = nervix_primitives::time::timeout(
            RECEIVER_STOP_BUDGET,
            recording_panic(&mut accept_loop),
        )
        .await;
        let ending = match joined {
            Ok(HarnessJoin::Finished(connections)) => AcceptLoopEnding::Returned(connections),
            Ok(HarnessJoin::Cancelled) => AcceptLoopEnding::Aborted,
            Ok(HarnessJoin::Panicked(message)) => AcceptLoopEnding::Failed(message),
            Err(_) => {
                accept_loop.abort();
                match recording_panic(accept_loop).await {
                    HarnessJoin::Finished(connections) => AcceptLoopEnding::Returned(connections),
                    HarnessJoin::Cancelled => AcceptLoopEnding::Aborted,
                    HarnessJoin::Panicked(message) => AcceptLoopEnding::Failed(message),
                }
            }
        };
        HttpReceiverStop {
            elapsed: started.elapsed(),
            captured: *state.captured_count.borrow(),
            faults: state.fault_total(),
            ending,
        }
    }
}

/// How one receiver's stop went.
#[derive(Debug)]
pub(crate) struct HttpReceiverStop {
    pub(crate) elapsed: Duration,
    pub(crate) captured: usize,
    pub(crate) faults: usize,
    pub(crate) ending: AcceptLoopEnding,
}

#[derive(Debug)]
pub(crate) enum AcceptLoopEnding {
    /// The accept loop returned the summary of every connection it had started.
    Returned(ConnectionSummary),
    /// The accept loop outlived the stop budget and was aborted and joined.
    Aborted,
    /// The accept loop panicked, with this message.
    Failed(String),
}

impl HttpReceiverStop {
    /// Whether anything had to be aborted, or panicked, rather than end on its own.
    pub(crate) fn was_forced(&self) -> bool {
        match &self.ending {
            AcceptLoopEnding::Returned(connections) => {
                connections.forced > 0 || connections.panicked > 0
            }
            AcceptLoopEnding::Aborted | AcceptLoopEnding::Failed(_) => true,
        }
    }
}

impl fmt::Display for HttpReceiverStop {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.ending {
            AcceptLoopEnding::Returned(connections) => write!(
                formatter,
                "stopped {} connection(s) in {:?} of a {:?} budget, {} forced, {} panicked",
                connections.served,
                self.elapsed,
                RECEIVER_STOP_BUDGET,
                connections.forced,
                connections.panicked
            )?,
            AcceptLoopEnding::Aborted => write!(
                formatter,
                "the accept loop was still running at the {RECEIVER_STOP_BUDGET:?} budget and was \
                 aborted and joined"
            )?,
            AcceptLoopEnding::Failed(error) => {
                write!(formatter, "the accept loop failed: {error}")?;
            }
        }
        write!(
            formatter,
            "; captured {} request(s), recorded {} fault(s)",
            self.captured, self.faults
        )
    }
}

/// How the connections of one receiver ended.
#[derive(Debug, Default)]
pub(crate) struct ConnectionSummary {
    pub(crate) served: usize,
    pub(crate) forced: usize,
    pub(crate) panicked: usize,
}

impl ConnectionSummary {
    /// Counts a connection the accept loop started serving.
    pub(crate) fn started(&mut self) {
        self.served = checked_increment(self.served);
    }

    /// Counts how a connection's task ended once the accept loop joined it.
    pub(crate) fn joined(&mut self, joined: HarnessJoin<()>) {
        match joined {
            HarnessJoin::Finished(()) => {}
            HarnessJoin::Panicked(_) => {
                self.panicked = checked_increment(self.panicked);
            }
            HarnessJoin::Cancelled => self.forced = checked_increment(self.forced),
        }
    }
}

fn checked_increment(count: usize) -> usize {
    count
        .checked_add(1)
        .assured("one receiver's connections are bounded by the sockets a process can open")
}

struct AcceptLoop {
    listener: TcpListener,
    acceptor: Option<TlsAcceptor>,
    state: Arc<ReceiverState>,
    cancellation: CancellationToken,
}

impl AcceptLoop {
    async fn run(self) -> ConnectionSummary {
        let mut connections = JoinSet::new();
        let mut summary = ConnectionSummary::default();
        let mut next_connection = 0_u64;
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                () = self.cancellation.cancelled() => break,
                Some(joined) = next_recording_panic(&mut connections), if !connections.is_empty() => {
                    summary.joined(joined);
                }
                accepted = self.listener.accept() => {
                    let stream = match accepted {
                        Ok((stream, _)) => stream,
                        Err(source) => {
                            self.state.record(ReceiverFault::Accept {
                                source: StdArc::new(source),
                            });
                            continue;
                        }
                    };
                    let connection = Connection {
                        id: next_connection,
                        state: self.state.clone(),
                        cancellation: self.cancellation.clone(),
                    };
                    next_connection = next_connection
                        .checked_add(1)
                        .assured("a receiver cannot accept 2^64 connections");
                    summary.started();
                    connections.spawn(connection.serve(stream, self.acceptor.clone()));
                }
            }
        }
        let deadline = nervix_primitives::time::Instant::now() + RECEIVER_CONNECTION_STOP_BUDGET;
        loop {
            nervix_primitives::task::consume_budget().await;
            match nervix_primitives::time::timeout_at(
                deadline,
                next_recording_panic(&mut connections),
            )
            .await
            {
                Ok(Some(joined)) => summary.joined(joined),
                Ok(None) => break,
                Err(_) => {
                    connections.abort_all();
                    while let Some(joined) = next_recording_panic(&mut connections).await {
                        nervix_primitives::task::consume_budget().await;
                        summary.joined(joined);
                    }
                    break;
                }
            }
        }
        summary
    }
}

/// What the requests of one HTTP/2 connection share: the receiver that captures and answers them,
/// and the connection they arrived on.
#[derive(Clone)]
struct Http2Exchange {
    connection: u64,
    state: Arc<ReceiverState>,
    cancellation: CancellationToken,
}

/// Why a request over HTTP/2 went unanswered; hyper resets its stream.
#[derive(Debug, Error)]
enum Unanswered {
    #[error("the receiver stopped before it answered")]
    Stopped,
    #[error("the receiver recorded the request's fault")]
    Faulted,
}

impl Http2Exchange {
    /// Captures `request` whole, as an HTTP/1.1 request is captured, and answers it with the
    /// response its target takes, after that response's delay. A body beyond the receiver's limit,
    /// a body the client did not finish, a request beyond the capture limit, and a response HTTP/2
    /// cannot send are recorded as faults, and the request is not answered.
    async fn answer(
        self,
        request: http::Request<Incoming>,
    ) -> Result<http::Response<Full<Bytes>>, Unanswered> {
        let (parts, body) = request.into_parts();
        let target = match parts.uri.path_and_query() {
            Some(target) => target.as_str().to_string(),
            None => {
                return Err(self.fault(ReceiverFault::PathlessRequest {
                    connection: self.connection,
                }));
            }
        };
        let read = nervix_primitives::select! {
            () = self.cancellation.cancelled() => return Err(Unanswered::Stopped),
            read = Limited::new(body, MAX_REQUEST_BODY_BYTES).collect() => read,
        };
        let body = match read {
            Ok(read) => read.to_bytes().to_vec(),
            Err(error) if error.is::<LengthLimitError>() => {
                return Err(self.fault(ReceiverFault::RequestBodyTooLarge {
                    connection: self.connection,
                    limit: MAX_REQUEST_BODY_BYTES,
                }));
            }
            Err(_) => {
                return Err(self.fault(ReceiverFault::IncompleteRequest {
                    connection: self.connection,
                }));
            }
        };
        let mut headers = Vec::with_capacity(parts.headers.len());
        for (name, value) in &parts.headers {
            headers.push(CapturedHeader {
                name: name.as_str().to_string(),
                value: value.as_bytes().to_vec(),
            });
        }
        let sent_body = body.clone();
        let captured = CapturedRequest {
            method: parts.method.as_str().to_string(),
            target: target.clone(),
            version: parts.version,
            headers,
            body,
            received_at: Instant::now(),
        };
        match self.state.capture(captured) {
            Capture::Kept => {}
            Capture::AtLimit => {
                return Err(self.fault(ReceiverFault::CaptureLimit {
                    connection: self.connection,
                    limit: MAX_CAPTURED_REQUESTS,
                }));
            }
        }
        // The request awaits its response from its capture until hyper is handed its final head.
        let mut awaiting = AwaitingResponse::begin(&self.state);
        let ReceiverResponse::Respond(scripted) = self.state.next_response(&target, &sent_body)
        else {
            return Err(self.fault(ReceiverFault::UnsendableOverHttp2 {
                connection: self.connection,
            }));
        };
        let Some(response) = scripted.http2() else {
            return Err(self.fault(ReceiverFault::UnsendableOverHttp2 {
                connection: self.connection,
            }));
        };
        if let Some(delay) = scripted.delay {
            nervix_primitives::select! {
                () = self.cancellation.cancelled() => return Err(Unanswered::Stopped),
                () = nervix_primitives::time::sleep(delay) => {}
            }
        }
        awaiting.release();
        Ok(response)
    }

    /// Records `fault` and leaves its request unanswered.
    fn fault(&self, fault: ReceiverFault) -> Unanswered {
        self.state.record(fault);
        Unanswered::Faulted
    }
}

/// Runs what hyper's HTTP/2 server starts for a connection's streams as tasks that end when the
/// receiver stops, so its bounded stop waits on none of them.
#[derive(Clone)]
struct ReceiverTasks {
    cancellation: CancellationToken,
}

impl<F> hyper::rt::Executor<F> for ReceiverTasks
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, future: F) {
        nervix_primitives::task::spawn(self.cancellation.clone().run_until_cancelled_owned(future));
    }
}

/// Why one connection stopped serving requests.
enum ConnectionEnd {
    /// The client closed between requests, the receiver stopped, or the client abandoned a
    /// response, which the receiver has already counted.
    Closed,
    /// The connection did something the receiver recorded as a fault.
    Faulted(ReceiverFault),
}

struct Connection {
    id: u64,
    state: Arc<ReceiverState>,
    cancellation: CancellationToken,
}

impl Connection {
    async fn serve(self, stream: TcpStream, acceptor: Option<TlsAcceptor>) {
        let ending = match acceptor {
            None => self.serve_requests(stream).await,
            Some(acceptor) => {
                let accepted = nervix_primitives::select! {
                    () = self.cancellation.cancelled() => return,
                    accepted = acceptor.accept(stream) => accepted,
                };
                match accepted {
                    Ok(stream) if stream.get_ref().1.alpn_protocol() == Some(HTTP2_ALPN) => {
                        self.serve_http2(stream).await
                    }
                    Ok(stream) => self.serve_requests(stream).await,
                    Err(source) => ConnectionEnd::Faulted(ReceiverFault::TlsHandshake {
                        connection: self.id,
                        source: StdArc::new(source),
                    }),
                }
            }
        };
        match ending {
            ConnectionEnd::Closed => {}
            ConnectionEnd::Faulted(fault) => self.state.record(fault),
        }
    }

    /// Serves a connection whose TLS negotiated HTTP/2 with hyper's HTTP/2 server, which hands each
    /// request to [`Http2Exchange::answer`]. However the client leaves the connection, it ends with
    /// nothing to record: a fault belongs to a request, and its exchange records it.
    async fn serve_http2<S>(&self, stream: S) -> ConnectionEnd
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let exchange = Http2Exchange {
            connection: self.id,
            state: self.state.clone(),
            cancellation: self.cancellation.clone(),
        };
        let service = hyper::service::service_fn(move |request| exchange.clone().answer(request));
        let tasks = ReceiverTasks {
            cancellation: self.cancellation.clone(),
        };
        let serving = hyper::server::conn::http2::Builder::new(tasks)
            .serve_connection(TokioIo::new(stream), service);
        nervix_primitives::select! {
            () = self.cancellation.cancelled() => ConnectionEnd::Closed,
            served = serving => {
                served.discarded("a client ends its HTTP/2 connection however it leaves it");
                ConnectionEnd::Closed
            }
        }
    }

    async fn serve_requests<S>(&self, mut stream: S) -> ConnectionEnd
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut buffer = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let request = match self.read_request(&mut stream, &mut buffer).await {
                Ok(Some(request)) => request,
                Ok(None) => return ConnectionEnd::Closed,
                Err(fault) => return ConnectionEnd::Faulted(fault),
            };
            if self.state.length.refuses(&request.captured) {
                return self
                    .refuse_length(&mut stream, request.captured.method)
                    .await;
            }
            let closes = request.closes;
            let target = request.captured.target.clone();
            let body = request.captured.body.clone();
            match self.state.capture(request.captured) {
                Capture::Kept => {}
                Capture::AtLimit => {
                    return ConnectionEnd::Faulted(ReceiverFault::CaptureLimit {
                        connection: self.id,
                        limit: MAX_CAPTURED_REQUESTS,
                    });
                }
            }
            // The request awaits its response from its capture until the receiver begins writing a
            // final head, or until its connection ends without one.
            let mut awaiting = AwaitingResponse::begin(&self.state);
            let mut response = self.state.next_response(&target, &body);
            if let ReceiverResponse::HoldUntilReleased = response {
                response = match self.hold_until_released(&mut stream, &mut awaiting).await {
                    Ok(released) => released,
                    Err(end) => return end,
                };
            }
            let answered = match response {
                ReceiverResponse::Respond(response) => {
                    self.respond(&mut stream, &response, &mut awaiting).await
                }
                ReceiverResponse::LoseResponse => return ConnectionEnd::Closed,
                ReceiverResponse::HoldResponse | ReceiverResponse::HoldUntilReleased => {
                    return self.hold(&mut stream, &mut awaiting).await;
                }
                ReceiverResponse::Raw(bytes) => {
                    awaiting.release();
                    return match self.write(&mut stream, &bytes, &mut awaiting).await {
                        Ok(()) => ConnectionEnd::Closed,
                        Err(end) => end,
                    };
                }
            };
            match answered {
                Ok(Answered::Continue) if !closes => {}
                Ok(Answered::Continue) => return ConnectionEnd::Closed,
                Ok(Answered::Hold) => return self.hold(&mut stream, &mut awaiting).await,
                Err(end) => return end,
            }
        }
    }

    async fn respond<S>(
        &self,
        stream: &mut S,
        response: &ScriptedResponse,
        awaiting: &mut AwaitingResponse,
    ) -> Result<Answered, ConnectionEnd>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        if let Some(delay) = response.delay {
            nervix_primitives::select! {
                () = self.cancellation.cancelled() => return Err(ConnectionEnd::Closed),
                () = nervix_primitives::time::sleep(delay) => {}
            }
        }
        if let Some(interim_head) = response.interim_head() {
            self.write(stream, &interim_head, awaiting).await?;
        }
        awaiting.release();
        self.write(stream, &response.head(), awaiting).await?;
        if response.carries_content() {
            self.write_body(stream, &response.body, awaiting).await?;
        }
        if response.status == 101 {
            return Ok(Answered::Hold);
        }
        match response.body_delivery {
            BodyDelivery::Complete => Ok(Answered::Continue),
            BodyDelivery::Stalled => Ok(Answered::Hold),
        }
    }

    /// Writes `bytes` of a response. A client that is gone before they are written abandoned the
    /// response, which the receiver counts rather than records as a fault.
    /// Answers a request that left its length undeclared with `411 Length Required` and ends the
    /// connection. The request was never captured, so nothing awaits a response and nothing is
    /// abandoned, and the refusal is recorded as the connection's fault whether or not the client
    /// read the answer.
    async fn refuse_length<S>(&self, stream: &mut S, method: String) -> ConnectionEnd
    where
        S: AsyncWrite + Unpin,
    {
        let written = nervix_primitives::select! {
            () = self.cancellation.cancelled() => return ConnectionEnd::Closed,
            written = async {
                stream.write_all(LENGTH_REQUIRED_RESPONSE).await?;
                stream.flush().await
            } => written,
        };
        written
            .discarded("the fault returned below records the refusal whether or not it was read");
        ConnectionEnd::Faulted(ReceiverFault::LengthRequired {
            connection: self.id,
            method,
        })
    }

    async fn write<S>(
        &self,
        stream: &mut S,
        bytes: &[u8],
        awaiting: &mut AwaitingResponse,
    ) -> Result<(), ConnectionEnd>
    where
        S: AsyncWrite + Unpin,
    {
        let written = nervix_primitives::select! {
            () = self.cancellation.cancelled() => return Err(ConnectionEnd::Closed),
            written = async {
                stream.write_all(bytes).await?;
                stream.flush().await
            } => written,
        };
        match written {
            Ok(()) => Ok(()),
            Err(_) => {
                awaiting.release();
                self.state.abandoned();
                Err(ConnectionEnd::Closed)
            }
        }
    }

    /// Writes a response body, a generated one chunk by chunk so it is never held in memory.
    async fn write_body<S>(
        &self,
        stream: &mut S,
        body: &ResponseBody,
        awaiting: &mut AwaitingResponse,
    ) -> Result<(), ConnectionEnd>
    where
        S: AsyncWrite + Unpin,
    {
        let size = match body {
            ResponseBody::Bytes(bytes) => return self.write(stream, bytes, awaiting).await,
            ResponseBody::Generated(size) => *size,
            ResponseBody::Steps(steps) => return self.write_steps(stream, steps, awaiting).await,
        };
        let mut remaining = size;
        while remaining > 0 {
            nervix_primitives::task::consume_budget().await;
            let length = remaining.min(GENERATED_BODY_CHUNK.len());
            self.write(stream, &GENERATED_BODY_CHUNK[..length], awaiting)
                .await?;
            remaining = remaining
                .checked_sub(length)
                .verified("the chunk written is at most the bytes that remain");
        }
        Ok(())
    }

    /// Writes a body in parts: each part as it comes, nothing for each pause, and nothing at a
    /// hold until the scenario lets held bodies continue. A client that leaves meanwhile abandons
    /// the response at its next part, and the receiver stopping ends the connection.
    async fn write_steps<S>(
        &self,
        stream: &mut S,
        steps: &[BodyStep],
        awaiting: &mut AwaitingResponse,
    ) -> Result<(), ConnectionEnd>
    where
        S: AsyncWrite + Unpin,
    {
        for step in steps {
            nervix_primitives::task::consume_budget().await;
            match step {
                BodyStep::Part(bytes) => self.write(stream, bytes, awaiting).await?,
                BodyStep::Pause(pause) => {
                    nervix_primitives::select! {
                        () = self.cancellation.cancelled() => return Err(ConnectionEnd::Closed),
                        () = nervix_primitives::time::sleep(*pause) => {}
                    }
                }
                BodyStep::Hold => {
                    let mut continued = self.state.continued.subscribe();
                    nervix_primitives::select! {
                        () = self.cancellation.cancelled() => return Err(ConnectionEnd::Closed),
                        continued = continued.wait_for(|continued| *continued) => {
                            continued.map(drop).assured(
                                "the connection keeps the receiver state, and with it the \
                                 sender, alive, so the wait ends only once bodies continue",
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Writes nothing more, discarding whatever the client sends, until it leaves, which abandons
    /// the response, or the receiver stops.
    async fn hold<S>(&self, stream: &mut S, awaiting: &mut AwaitingResponse) -> ConnectionEnd
    where
        S: AsyncRead + Unpin,
    {
        let mut discard = vec![0_u8; READ_CHUNK_BYTES];
        loop {
            nervix_primitives::task::consume_budget().await;
            let read = nervix_primitives::select! {
                () = self.cancellation.cancelled() => return ConnectionEnd::Closed,
                read = stream.read(&mut discard) => read,
            };
            match read {
                Ok(0) | Err(_) => {
                    awaiting.release();
                    self.state.abandoned();
                    return ConnectionEnd::Closed;
                }
                Ok(_) => {}
            }
        }
    }

    /// Writes nothing, discarding whatever the client sends, until the scenario releases held
    /// responses, and returns the response they are released with. The client leaving or the
    /// receiver stopping ends the connection first.
    async fn hold_until_released<S>(
        &self,
        stream: &mut S,
        awaiting: &mut AwaitingResponse,
    ) -> Result<ReceiverResponse, ConnectionEnd>
    where
        S: AsyncRead + Unpin,
    {
        let mut release = self.state.release.subscribe();
        let mut discard = vec![0_u8; READ_CHUNK_BYTES];
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                () = self.cancellation.cancelled() => return Err(ConnectionEnd::Closed),
                released = release.wait_for(Option::is_some) => {
                    let released = released.assured(
                        "the connection keeps the receiver state, and with it the release sender, \
                         alive",
                    );
                    let response = released
                        .clone()
                        .verified("wait_for returns only once the release holds a response");
                    return Ok(response);
                }
                read = stream.read(&mut discard) => match read {
                    Ok(0) | Err(_) => {
                        awaiting.release();
                        self.state.abandoned();
                        return Err(ConnectionEnd::Closed);
                    }
                    Ok(_) => {}
                },
            }
        }
    }

    /// Reads one complete request, or `None` when the client closed between requests or the
    /// receiver stopped.
    async fn read_request<S>(
        &self,
        stream: &mut S,
        buffer: &mut Vec<u8>,
    ) -> Result<Option<ReadRequest>, ReceiverFault>
    where
        S: AsyncRead + Unpin,
    {
        let head = loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(head) = self.parse_head(buffer)? {
                break head;
            }
            if buffer.len() > MAX_REQUEST_HEAD_BYTES {
                return Err(ReceiverFault::RequestHeadTooLarge {
                    connection: self.id,
                    limit: MAX_REQUEST_HEAD_BYTES,
                });
            }
            match self.fill(stream, buffer).await? {
                Filled::Read => {}
                Filled::Closed if buffer.is_empty() => return Ok(None),
                Filled::Closed => {
                    return Err(ReceiverFault::IncompleteRequest {
                        connection: self.id,
                    });
                }
                Filled::Stopped => return Ok(None),
            }
        };
        buffer.drain(..head.length);
        let body = match head.framing {
            BodyFraming::Empty => Some(Vec::new()),
            BodyFraming::Length(length) => self.read_exact_body(stream, buffer, length).await?,
            BodyFraming::Chunked => self.read_chunked_body(stream, buffer).await?,
        };
        let Some(body) = body else {
            return Ok(None);
        };
        Ok(Some(ReadRequest {
            captured: CapturedRequest {
                method: head.method,
                target: head.target,
                version: head.version,
                headers: head.headers,
                body,
                received_at: Instant::now(),
            },
            closes: head.closes,
        }))
    }

    fn parse_head(&self, buffer: &[u8]) -> Result<Option<RequestHead>, ReceiverFault> {
        let mut headers = vec![httparse::EMPTY_HEADER; MAX_REQUEST_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        let parsed = request
            .parse(buffer)
            .map_err(|reason| ReceiverFault::MalformedRequest {
                connection: self.id,
                reason,
            })?;
        let httparse::Status::Complete(length) = parsed else {
            return Ok(None);
        };
        let method = request.method.unwrap_or_default().to_string();
        let target = request.path.unwrap_or_default().to_string();
        let mut captured = Vec::with_capacity(request.headers.len());
        let mut framing = BodyFraming::Empty;
        let version = match request.version {
            Some(0) => http::Version::HTTP_10,
            _ => http::Version::HTTP_11,
        };
        let mut closes = version == http::Version::HTTP_10;
        for header in request.headers.iter() {
            let name = header.name.to_string();
            if name.eq_ignore_ascii_case("content-length") {
                framing = BodyFraming::Length(self.content_length(header.value)?);
            } else if name.eq_ignore_ascii_case("transfer-encoding")
                && header.value.eq_ignore_ascii_case(b"chunked")
            {
                framing = BodyFraming::Chunked;
            } else if name.eq_ignore_ascii_case("connection") {
                closes = header.value.eq_ignore_ascii_case(b"close");
            }
            captured.push(CapturedHeader {
                name,
                value: header.value.to_vec(),
            });
        }
        Ok(Some(RequestHead {
            length,
            method,
            target,
            version,
            headers: captured,
            framing,
            closes,
        }))
    }

    fn content_length(&self, value: &[u8]) -> Result<usize, ReceiverFault> {
        let malformed = || ReceiverFault::MalformedContentLength {
            connection: self.id,
        };
        let text = std::str::from_utf8(value).map_err(|_| malformed())?;
        let length = text.trim().parse::<usize>().map_err(|_| malformed())?;
        if length > MAX_REQUEST_BODY_BYTES {
            return Err(ReceiverFault::RequestBodyTooLarge {
                connection: self.id,
                limit: MAX_REQUEST_BODY_BYTES,
            });
        }
        Ok(length)
    }

    async fn read_exact_body<S>(
        &self,
        stream: &mut S,
        buffer: &mut Vec<u8>,
        length: usize,
    ) -> Result<Option<Vec<u8>>, ReceiverFault>
    where
        S: AsyncRead + Unpin,
    {
        while buffer.len() < length {
            nervix_primitives::task::consume_budget().await;
            match self.fill(stream, buffer).await? {
                Filled::Read => {}
                Filled::Closed => {
                    return Err(ReceiverFault::IncompleteRequest {
                        connection: self.id,
                    });
                }
                Filled::Stopped => return Ok(None),
            }
        }
        Ok(Some(buffer.drain(..length).collect()))
    }

    async fn read_chunked_body<S>(
        &self,
        stream: &mut S,
        buffer: &mut Vec<u8>,
    ) -> Result<Option<Vec<u8>>, ReceiverFault>
    where
        S: AsyncRead + Unpin,
    {
        let too_large = ReceiverFault::RequestBodyTooLarge {
            connection: self.id,
            limit: MAX_REQUEST_BODY_BYTES,
        };
        let mut body = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let parsed =
                httparse::parse_chunk_size(buffer).map_err(|_| ReceiverFault::MalformedChunk {
                    connection: self.id,
                })?;
            let httparse::Status::Complete((size_line, size)) = parsed else {
                if !self.fill_body(stream, buffer).await? {
                    return Ok(None);
                }
                continue;
            };
            buffer.drain(..size_line);
            if size == 0 {
                if self.read_trailers(stream, buffer).await? {
                    return Ok(Some(body));
                }
                return Ok(None);
            }
            let Ok(size) = usize::try_from(size) else {
                return Err(too_large);
            };
            let Some(total) = body.len().checked_add(size) else {
                return Err(too_large);
            };
            if total > MAX_REQUEST_BODY_BYTES {
                return Err(too_large);
            }
            let chunk_with_delimiter = size
                .checked_add(2)
                .verified("the chunk size was checked against the body limit above");
            while buffer.len() < chunk_with_delimiter {
                nervix_primitives::task::consume_budget().await;
                if !self.fill_body(stream, buffer).await? {
                    return Ok(None);
                }
            }
            let chunk: Vec<u8> = buffer.drain(..size).collect();
            let delimiter: Vec<u8> = buffer.drain(..2).collect();
            if delimiter != b"\r\n" {
                return Err(ReceiverFault::MalformedChunk {
                    connection: self.id,
                });
            }
            body.extend_from_slice(&chunk);
        }
    }

    /// Consumes the trailer section after the last chunk. Returns `false` when the receiver
    /// stopped first.
    async fn read_trailers<S>(
        &self,
        stream: &mut S,
        buffer: &mut Vec<u8>,
    ) -> Result<bool, ReceiverFault>
    where
        S: AsyncRead + Unpin,
    {
        loop {
            nervix_primitives::task::consume_budget().await;
            if buffer.starts_with(b"\r\n") {
                buffer.drain(..2);
                return Ok(true);
            }
            if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                buffer.drain(..end);
                buffer.drain(..4);
                return Ok(true);
            }
            if buffer.len() > MAX_REQUEST_HEAD_BYTES {
                return Err(ReceiverFault::RequestHeadTooLarge {
                    connection: self.id,
                    limit: MAX_REQUEST_HEAD_BYTES,
                });
            }
            if !self.fill_body(stream, buffer).await? {
                return Ok(false);
            }
        }
    }

    /// Reads more of a body the client has started. Returns `false` when the receiver stopped.
    async fn fill_body<S>(
        &self,
        stream: &mut S,
        buffer: &mut Vec<u8>,
    ) -> Result<bool, ReceiverFault>
    where
        S: AsyncRead + Unpin,
    {
        match self.fill(stream, buffer).await? {
            Filled::Read => Ok(true),
            Filled::Closed => Err(ReceiverFault::IncompleteRequest {
                connection: self.id,
            }),
            Filled::Stopped => Ok(false),
        }
    }

    async fn fill<S>(&self, stream: &mut S, buffer: &mut Vec<u8>) -> Result<Filled, ReceiverFault>
    where
        S: AsyncRead + Unpin,
    {
        let mut chunk = vec![0_u8; READ_CHUNK_BYTES];
        let read = nervix_primitives::select! {
            () = self.cancellation.cancelled() => return Ok(Filled::Stopped),
            read = stream.read(&mut chunk) => read,
        };
        match read {
            Ok(0) => Ok(Filled::Closed),
            Ok(read) => {
                buffer.extend_from_slice(&chunk[..read]);
                Ok(Filled::Read)
            }
            Err(source) => Err(ReceiverFault::Connection {
                connection: self.id,
                source: StdArc::new(source),
            }),
        }
    }
}

/// What a connection does after it wrote a response.
enum Answered {
    /// Read the next request.
    Continue,
    /// Write nothing more until the client leaves or the receiver stops.
    Hold,
}

enum Filled {
    Read,
    Closed,
    Stopped,
}

struct RequestHead {
    length: usize,
    method: String,
    target: String,
    version: http::Version,
    headers: Vec<CapturedHeader>,
    framing: BodyFraming,
    closes: bool,
}

enum BodyFraming {
    Empty,
    Length(usize),
    Chunked,
}

struct ReadRequest {
    captured: CapturedRequest,
    /// The client asked for the connection to close after this request.
    closes: bool,
}

#[cfg(test)]
mod count_publication_tests {
    //! Layer: test harness.
    //! Owns: delayed capture and fault count publication regressions.
    //! Depends on: the real receiver state and its count publication boundary.
    //! Must not know: Nervix graphs, emitter scheduling or connection parsing.

    #[test]
    fn a_delayed_capture_observation_cannot_rewind_the_published_total() {
        use super::*;

        let state = ReceiverState::new(LengthPolicy::Lenient);
        for index in 0..4 {
            let request = CapturedRequest {
                method: "POST".to_string(),
                target: format!("/events/{index}"),
                version: http::Version::HTTP_11,
                headers: Vec::new(),
                body: Vec::new(),
                received_at: Instant::now(),
            };
            assert!(matches!(state.capture(request), Capture::Kept));
        }
        // The third capture released its collection lock before the fourth capture published.
        // Its delayed notification must leave the four real captures visible to count waiters.
        publish_observed_total(&state.captured_count, 3);
        assert_eq!(*state.captured_count.borrow(), state.captured.lock().len());
    }

    #[test]
    fn a_delayed_fault_observation_cannot_rewind_the_published_total() {
        use super::*;

        let state = ReceiverState::new(LengthPolicy::Lenient);
        for connection in 0..4 {
            state.record(ReceiverFault::IncompleteRequest { connection });
        }
        publish_observed_total(&state.fault_count, 3);
        assert_eq!(*state.fault_count.borrow(), state.fault_total());
    }
}
