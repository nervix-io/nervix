//! Signaling compilation and per-connection handshake execution.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Compiling a typed signaling plan, the compiled wire format and ordered jaq clauses,
//!   handshake state and timeout, frame encoding and matching, the bound a caller sets on the
//!   messages a session sends, accepted-data delivery through the caller's connector, and typed
//!   peer-Close and stream-end outcomes with the peer's status and reason retained.
//! - **Depends on.** The connector contract, typed signaling plans and host services, vocabulary
//!   values, jaq, protobuf reflection, execution primitives, WebSocket transport, and contextual errors.
//! - **Must not know.** Configuration Models, Plexus, registry or resource-store state, graph
//!   routing, relays, collectors, endpoint selection, or host intake and retry policy.
//!
//! Current boundary violation: the module defines `SignalingDataEmitter`. The accepted-data host
//! service belongs to the shared connector contract, not an interface owned by this integration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a decided signaling plan")
)]

use std::{fmt, future::Future, time::Duration};

use error_stack::{Report, ResultExt as _};
use futures_util::{SinkExt, StreamExt};
use nervix_jaq::{JaqNativeFormat, StatefulJaqProgram};
use nervix_models::SignalingProtocolName;
use nervix_primitives::{sync::Arc, time};
use prost::Message as ProstMessage;
use prost_reflect::{
    DeserializeOptions as ProtobufDeserializeOptions, DynamicMessage, MessageDescriptor,
    SerializeOptions as ProtobufSerializeOptions,
};
use serde_json::Value as JsonValue;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Error as WebSocketError, Message, protocol::frame::coding::CloseCode},
};

mod plan;

pub use plan::{
    SignalingPlan, SignalingPlanStep, SignalingPlanWait, SignalingProtobufDescriptors,
    SignalingWire,
};

/// How much of a rejection value is carried into the failure reason.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Ingestors manual has a signaling rejection's reason quote at most 512 bytes \
                  of the peer-chosen FAIL JAQ value, cut on a character boundary, so a peer \
                  cannot grow the diagnostic without bound"
    )
)]
const MAX_REJECTION_REASON_BYTES: usize = 512;

type SignalingFrameEncodeResult<T> = Result<T, Report<SignalingFrameEncodeError>>;

#[derive(Debug, Error)]
pub enum SignalingFrameEncodeError {
    #[error("failed to encode {format} signaling frame")]
    Native { format: &'static str },
    #[error("failed to encode {format} signaling frame as UTF-8 text")]
    Text { format: &'static str },
    #[error("failed to encode signaling frame as protobuf message '{message}'")]
    Protobuf { message: String },
}

type SignalingProtobufResult<T> = Result<T, Report<SignalingProtobufError>>;

#[derive(Debug, Error)]
enum SignalingProtobufError {
    #[error("failed to decode protobuf message '{message}'")]
    Decode {
        message: String,
        #[source]
        source: prost::DecodeError,
    },
    #[error("failed to encode protobuf message '{message}'")]
    Encode {
        message: String,
        #[source]
        source: prost::EncodeError,
    },
    #[error("failed to serialize the input JSON for protobuf message '{message}'")]
    SerializeInput {
        message: String,
        #[source]
        source: serde_json::Error,
    },
    #[error("failed to deserialize the protobuf message '{message}' from JSON")]
    DeserializeMessage {
        message: String,
        #[source]
        source: serde_json::Error,
    },
    #[error("failed to finish deserializing the protobuf message '{message}'")]
    FinishMessage {
        message: String,
        #[source]
        source: serde_json::Error,
    },
    #[error("failed to serialize the protobuf message '{message}' to JSON")]
    SerializeMessage {
        message: String,
        #[source]
        source: serde_json::Error,
    },
    #[error("failed to deserialize the protobuf JSON output for message '{message}'")]
    DeserializeOutput {
        message: String,
        #[source]
        source: serde_json::Error,
    },
}

fn decode_protobuf_payload(
    descriptor: &MessageDescriptor,
    payload: &[u8],
) -> SignalingProtobufResult<JsonValue> {
    let message_name = descriptor.full_name().to_string();
    let message = DynamicMessage::decode(descriptor.clone(), payload).map_err(|source| {
        Report::new(SignalingProtobufError::Decode {
            message: message_name.clone(),
            source,
        })
    })?;
    protobuf_message_to_json(&message_name, &message)
}

fn encode_protobuf_payload(
    descriptor: &MessageDescriptor,
    value: &JsonValue,
) -> SignalingProtobufResult<Vec<u8>> {
    let message_name = descriptor.full_name().to_string();
    let encoded_json = serde_json::to_vec(value).map_err(|source| {
        Report::new(SignalingProtobufError::SerializeInput {
            message: message_name.clone(),
            source,
        })
    })?;
    let mut deserializer = serde_json::Deserializer::from_slice(&encoded_json);
    let options = ProtobufDeserializeOptions::new().deny_unknown_fields(true);
    let message =
        DynamicMessage::deserialize_with_options(descriptor.clone(), &mut deserializer, &options)
            .map_err(|source| {
            Report::new(SignalingProtobufError::DeserializeMessage {
                message: message_name.clone(),
                source,
            })
        })?;
    deserializer.end().map_err(|source| {
        Report::new(SignalingProtobufError::FinishMessage {
            message: message_name.clone(),
            source,
        })
    })?;
    let mut encoded = Vec::new();
    message.encode(&mut encoded).map_err(|source| {
        Report::new(SignalingProtobufError::Encode {
            message: message_name,
            source,
        })
    })?;
    Ok(encoded)
}

fn protobuf_message_to_json(
    message_name: &str,
    message: &DynamicMessage,
) -> SignalingProtobufResult<JsonValue> {
    let mut encoded = Vec::new();
    let mut serializer = serde_json::Serializer::new(&mut encoded);
    let options = ProtobufSerializeOptions::new()
        .use_proto_field_name(true)
        .stringify_64_bit_integers(false);
    message
        .serialize_with_options(&mut serializer, &options)
        .map_err(|source| {
            Report::new(SignalingProtobufError::SerializeMessage {
                message: message_name.to_string(),
                source,
            })
        })?;
    serde_json::from_slice(&encoded).map_err(|source| {
        Report::new(SignalingProtobufError::DeserializeOutput {
            message: message_name.to_string(),
            source,
        })
    })
}

/// A program of the protocol that does not compile. Its jaq failure is the cause beneath it.
#[derive(Debug, Error)]
pub enum SignalingProtocolCompileError {
    #[error("signaling protocol '{protocol}' {clause} program #{index} is invalid")]
    InvalidJaqProgram {
        protocol: SignalingProtocolName,
        clause: &'static str,
        index: usize,
    },
}

/// Why a signaling handshake failed. A failure of one of the protocol's own programs, or of its
/// format, keeps that failure as the cause beneath it and names only which program failed.
#[derive(Debug, Error)]
pub enum WebsocketSignalingError {
    #[error("failed to send signaling frame")]
    Send(#[source] Box<WebSocketError>),
    #[error("failed to receive signaling frame")]
    Receive(#[source] Box<WebSocketError>),
    /// A `SEND JAQ` program did not produce exactly one value.
    #[error("SEND JAQ program #{index} failed")]
    SendProgram { index: usize },
    /// The protocol's format cannot encode what a `SEND JAQ` program produced.
    #[error("SEND JAQ program #{index} output cannot be encoded as {format}")]
    SendEncode { index: usize, format: &'static str },
    #[error("SEND JAQ program #{index} encodes {bytes} bytes, above max_message_size {maximum}")]
    SendTooLarge {
        index: usize,
        bytes: usize,
        maximum: usize,
    },
    /// A `FAIL JAQ` matcher rejected a message of the peer, with the value it produced from it.
    #[error("signaling rejected by FAIL JAQ matcher '{matcher}': {reason}")]
    Rejected {
        matcher: SignalingProgram,
        reason: SignalingRejectionReason,
    },
    /// A `CAPTURE` program failed on the message its matcher accepted.
    #[error("CAPTURE program '{capture}' failed")]
    Capture { capture: SignalingProgram },
    /// A `CAPTURE` program produced a value that is not an object, which the handshake state
    /// cannot take in.
    #[error("CAPTURE program '{capture}' did not produce an object")]
    CaptureNotObject { capture: SignalingProgram },
    /// The protocol's `TIMEOUT` passed while the current step still waited. The timer's expiry is
    /// attached, so this stays the deepest context and names the bound and the matchers.
    #[error(
        "signaling timed out after {timeout:?}; unsatisfied WAIT JAQ matchers: [{unsatisfied}]"
    )]
    Timeout {
        timeout: Duration,
        unsatisfied: UnsatisfiedMatchers,
    },
    #[error("peer closed before signaling completed with code {code}: {reason}")]
    PeerClosed { code: CloseCode, reason: String },
    #[error("peer closed without a status before signaling completed")]
    PeerClosedWithoutStatus,
    #[error("connection ended before signaling completed")]
    Ended,
}

/// One jaq program of a compiled signaling protocol, as a failure names it: by the text the
/// protocol declares it with.
#[derive(Debug, Clone)]
pub struct SignalingProgram(Arc<StatefulJaqProgram>);

impl SignalingProgram {
    pub(crate) fn of(program: &Arc<StatefulJaqProgram>) -> Self {
        Self(Arc::clone(program))
    }

    /// The text the protocol declares the program with.
    pub fn source(&self) -> &str {
        self.0.source()
    }
}

impl fmt::Display for SignalingProgram {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.source())
    }
}

/// The `WAIT JAQ` matchers a step still waited for when the protocol's `TIMEOUT` passed, in the
/// order the step declares them.
#[derive(Debug, Clone)]
pub struct UnsatisfiedMatchers(Vec<SignalingProgram>);

impl UnsatisfiedMatchers {
    pub(crate) fn waited_for(pending: &[&Arc<StatefulJaqProgram>]) -> Self {
        let mut matchers = Vec::with_capacity(pending.len());
        for matcher in pending {
            matchers.push(SignalingProgram::of(matcher));
        }
        Self(matchers)
    }

    /// The matchers, in the order the step declares them.
    pub fn programs(&self) -> &[SignalingProgram] {
        &self.0
    }
}

impl fmt::Display for UnsatisfiedMatchers {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (position, matcher) in self.0.iter().enumerate() {
            if position > 0 {
                formatter.write_str("; ")?;
            }
            fmt::Display::fmt(matcher, formatter)?;
        }
        Ok(())
    }
}

/// The value a `FAIL JAQ` matcher produced from a message of the peer, which the rejection carries
/// as its reason. The peer chose it, so it is external data: a string is kept as it is and any
/// other value as its JSON text, and only up to `MAX_REJECTION_REASON_BYTES` of that text, cut on
/// a character boundary, so a peer cannot grow the diagnostic without bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalingRejectionReason {
    /// The value's text, or its first bytes where it was longer.
    kept: String,
    /// Whether the value's text was longer than what is kept.
    cut: bool,
}

impl SignalingRejectionReason {
    pub(crate) fn of(output: &JsonValue) -> Self {
        match output {
            JsonValue::String(text) => Self::quoting(text),
            other => Self::quoting(&other.to_string()),
        }
    }

    fn quoting(text: &str) -> Self {
        let end = text.floor_char_boundary(MAX_REJECTION_REASON_BYTES);
        Self {
            kept: text[..end].to_string(),
            cut: end < text.len(),
        }
    }

    /// The value's text, or its first bytes where it was longer.
    pub fn text(&self) -> &str {
        &self.kept
    }

    /// Whether the value's text was longer than [`Self::text`].
    pub fn is_cut(&self) -> bool {
        self.cut
    }
}

/// The kept text, marked with `…` where the value went on.
impl fmt::Display for SignalingRejectionReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.kept)?;
        if self.cut {
            formatter.write_str("…")?;
        }
        Ok(())
    }
}

/// Running position of each clause kind, for one-based diagnostics across all phases.
#[derive(Default)]
struct ClauseCounts {
    sends: usize,
    waits: usize,
}

impl ClauseCounts {
    fn next_send(&mut self) -> usize {
        self.sends += 1;
        self.sends
    }

    fn next_wait(&mut self) -> usize {
        self.waits += 1;
        self.waits
    }
}

/// One step of the handshake. Steps run strictly in order: a step completes before the next one
/// starts, so a request can depend on an earlier reply.
#[derive(Debug)]
enum CompiledSignalingStep {
    Send(Vec<Arc<StatefulJaqProgram>>),
    Wait(CompiledWaitStep),
}

#[derive(Debug)]
struct CompiledWaitStep {
    matchers: Vec<Arc<StatefulJaqProgram>>,
    capture: Option<Arc<StatefulJaqProgram>>,
    fails: Vec<Arc<StatefulJaqProgram>>,
    accept_data: bool,
}

/// The programs of one protocol, compiled under the name a failure reports.
struct ProgramCompiler {
    protocol: SignalingProtocolName,
}

impl ProgramCompiler {
    /// Compiles `program`, the one its `clause` numbers `index`.
    fn compile(
        &self,
        clause: &'static str,
        index: usize,
        program: &str,
    ) -> error_stack::Result<Arc<StatefulJaqProgram>, SignalingProtocolCompileError> {
        let compiled = StatefulJaqProgram::compile(program).change_context_lazy(|| {
            SignalingProtocolCompileError::InvalidJaqProgram {
                protocol: self.protocol.clone(),
                clause,
                index,
            }
        })?;
        Ok(Arc::new(compiled))
    }

    /// Compiles every matcher of one clause, which share the number of that clause.
    fn compile_matchers(
        &self,
        clause: &'static str,
        index: usize,
        matchers: &[String],
    ) -> error_stack::Result<Vec<Arc<StatefulJaqProgram>>, SignalingProtocolCompileError> {
        let mut compiled = Vec::with_capacity(matchers.len());
        for matcher in matchers {
            compiled.push(self.compile(clause, index, matcher)?);
        }
        Ok(compiled)
    }
}

/// A signaling protocol with its jaq programs compiled and its wire format resolved.
#[derive(Debug)]
pub struct CompiledSignalingProtocol {
    wire: SignalingWire,
    accept_data: bool,
    steps: Vec<CompiledSignalingStep>,
    fails: Vec<Arc<StatefulJaqProgram>>,
    timeout: Duration,
}

impl CompiledSignalingProtocol {
    /// Encodes the host's acknowledgement value in this protocol's outbound format. RAW carries
    /// the acknowledgement's JSON text; other formats encode the value directly.
    pub fn encode_acknowledgement(
        &self,
        value: JsonValue,
    ) -> error_stack::Result<Message, SignalingFrameEncodeError> {
        let value = match &self.wire {
            SignalingWire::Native(JaqNativeFormat::Raw) => {
                use meticulous::ResultExt as _;
                let text = serde_json::to_string(&value)
                    .assured("serde_json::Value contains only JSON-representable values");
                JsonValue::String(text)
            }
            SignalingWire::Native(_) | SignalingWire::Protobuf(_) => value,
        };
        self.encode_frame(value)
    }

    /// Compiles the handshake `plan` decided.
    pub fn compile(
        plan: SignalingPlan,
    ) -> error_stack::Result<Self, SignalingProtocolCompileError> {
        let SignalingPlan {
            protocol,
            wire,
            accept_data,
            steps: planned_steps,
            fail_matchers,
            timeout,
        } = plan;
        let programs = ProgramCompiler { protocol };
        // Programs are numbered across the whole protocol so a diagnostic points at the clause the
        // operator wrote, not at an offset within some phase.
        let mut counts = ClauseCounts::default();
        let mut steps = Vec::with_capacity(planned_steps.len());
        for step in planned_steps {
            let compiled = match step {
                SignalingPlanStep::Send(sends) => {
                    let mut compiled = Vec::with_capacity(sends.len());
                    for send in sends {
                        compiled.push(programs.compile("SEND JAQ", counts.next_send(), &send)?);
                    }
                    CompiledSignalingStep::Send(compiled)
                }
                SignalingPlanStep::Wait(wait) => {
                    let index = counts.next_wait();
                    let matchers = programs.compile_matchers("WAIT JAQ", index, &wait.matchers)?;
                    let capture = match &wait.capture {
                        Some(capture) => Some(programs.compile("CAPTURE", index, capture)?),
                        None => None,
                    };
                    let fails =
                        programs.compile_matchers("FAIL JAQ", index, &wait.fail_matchers)?;
                    CompiledSignalingStep::Wait(CompiledWaitStep {
                        matchers,
                        capture,
                        fails,
                        accept_data: wait.accept_data,
                    })
                }
            };
            steps.push(compiled);
        }

        let mut fails = Vec::with_capacity(fail_matchers.len());
        for (position, matcher) in fail_matchers.iter().enumerate() {
            fails.push(programs.compile("FAIL JAQ", position + 1, matcher)?);
        }

        Ok(Self {
            wire,
            accept_data,
            steps,
            fails,
            timeout,
        })
    }

    fn format_name(&self) -> &'static str {
        match &self.wire {
            SignalingWire::Native(format) => format.name(),
            SignalingWire::Protobuf(_) => "PROTOBUF",
        }
    }

    /// Serialize one SEND program output into the frame that carries it.
    fn encode_frame(&self, value: JsonValue) -> SignalingFrameEncodeResult<Message> {
        match &self.wire {
            SignalingWire::Native(format) => {
                let encoded = format.write_value(value).change_context(
                    SignalingFrameEncodeError::Native {
                        format: format.name(),
                    },
                )?;
                if format.is_binary() {
                    return Ok(Message::Binary(encoded));
                }
                {
                    let mapping_input = String::from_utf8(encoded).map(Message::Text);
                    match mapping_input {
                        Ok(mapped_value) => Ok(mapped_value),
                        Err(source) => Err(Report::new(source).change_context(
                            SignalingFrameEncodeError::Text {
                                format: format.name(),
                            },
                        )),
                    }
                }
            }
            // The protobuf failure keeps its codec error as the frame beneath it, so the detail is
            // the whole chain.
            SignalingWire::Protobuf(SignalingProtobufDescriptors { send, .. }) => {
                let mapping_input = encode_protobuf_payload(send, &value).map(Message::Binary);
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(source) => {
                        Err(source.change_context(SignalingFrameEncodeError::Protobuf {
                            message: send.full_name().to_string(),
                        }))
                    }
                }
            }
        }
    }

    /// Decode an incoming frame into the value matchers inspect.
    ///
    /// Frames this protocol cannot read are not errors: they are data that arrived before the
    /// handshake finished.
    fn decode_frame(&self, payload: &[u8], is_text: bool) -> Option<JsonValue> {
        match &self.wire {
            // Binary formats never travel as text frames, but a text format may arrive in either
            // frame kind: peers commonly send textual payloads as binary frames.
            SignalingWire::Native(format) => {
                if format.is_binary() && is_text {
                    return None;
                }
                format.read_single_value(payload).ok()
            }
            SignalingWire::Protobuf(SignalingProtobufDescriptors { wait, .. }) => {
                if is_text {
                    return None;
                }
                decode_protobuf_payload(wait, payload).ok()
            }
        }
    }
}

/// Handshake state carried across steps.
struct SessionState {
    state: JsonValue,
    /// Whether payload frames stream to the relay yet.
    accepting: bool,
}

impl SessionState {
    /// Stream one payload frame, or drop it if the relay is not open yet.
    async fn stream<S, D>(
        &self,
        frame: WebsocketDataFrame,
        connector: &D,
        websocket: &mut WebsocketSessionSocket<'_, S>,
    ) -> error_stack::Result<(), WebsocketSignalingError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
        D: SignalingDataEmitter,
    {
        if self.accepting {
            connector.deliver_data(frame, websocket).await?;
        }
        Ok(())
    }
}

/// A connected peer that can keep one message already read at a response boundary. A handshake
/// and the established session share it, so a control frame is still interpreted by its owner.
pub struct WebsocketSessionSocket<'a, S> {
    websocket: &'a mut WebSocketStream<S>,
    next: Option<(Message, time::Instant)>,
    deferred_arrival: Option<time::Instant>,
}

impl<'a, S: AsyncRead + AsyncWrite + Unpin> WebsocketSessionSocket<'a, S> {
    pub fn new(websocket: &'a mut WebSocketStream<S>) -> Self {
        Self {
            websocket,
            next: None,
            deferred_arrival: None,
        }
    }

    pub async fn next(&mut self) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
        if let Some((message, received_at)) = self.next.take() {
            self.deferred_arrival = Some(received_at);
            return Some(Ok(message));
        }
        self.deferred_arrival = None;
        self.websocket.next().await
    }

    pub async fn send(
        &mut self,
        message: Message,
    ) -> error_stack::Result<(), WebsocketSignalingError> {
        self.websocket
            .send(message)
            .await
            .map_err(|error| Report::new(WebsocketSignalingError::Send(Box::new(error))))
    }

    /// Leaves a data message read during a response race for the next serial read to interpret.
    pub fn put_back(&mut self, message: Message, received_at: time::Instant) {
        assert!(
            self.next.is_none(),
            "the socket has just yielded the message to put back"
        );
        self.next = Some((message, received_at));
    }

    /// The original read time when the current message was read ahead of the previous reply.
    pub fn take_deferred_arrival(&mut self) -> Option<time::Instant> {
        self.deferred_arrival.take()
    }
}

/// Receives payload frames as the handshake streams them to the relay.
///
/// A trait rather than a closure: the returned future borrows the connector under one concrete
/// lifetime, which keeps it `Send` inside the spawned connection tasks that drive signaling.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the selected connector accepts each admitted signaling payload"
    )
)]
pub trait SignalingDataEmitter {
    fn accept(&self, frame: WebsocketDataFrame) -> impl Future<Output = ()> + Send;
    /// A request-scoped intake can answer an accepted data frame during signaling. Other emitters
    /// keep their ordinary one-way delivery.
    fn accept_and_reply(
        &self,
        frame: WebsocketDataFrame,
    ) -> impl Future<Output = Option<Message>> + Send {
        let accepted = self.accept(frame);
        async move {
            accepted.await;
            None
        }
    }

    /// Delivers one data message. A request-scoped endpoint can keep serving the socket while
    /// its data wait is paused. Other transports simply write their optional response.
    fn deliver_data<S: AsyncRead + AsyncWrite + Unpin + Send>(
        &self,
        frame: WebsocketDataFrame,
        websocket: &mut WebsocketSessionSocket<'_, S>,
    ) -> impl Future<Output = error_stack::Result<(), WebsocketSignalingError>> + Send {
        let accepted = self.accept_and_reply(frame);
        async move {
            if let Some(reply) = accepted.await {
                websocket.send(reply).await?;
            }
            Ok(())
        }
    }
}

/// One accepted data frame. Text owns UTF-8 text by construction; binary retains arbitrary bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebsocketDataFrame {
    Text(String),
    Binary(Vec<u8>),
}

impl WebsocketDataFrame {
    pub fn payload(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) => bytes,
        }
    }

    pub fn frame_type(&self) -> nervix_models::WebsocketsFrameType {
        match self {
            Self::Text(_) => nervix_models::WebsocketsFrameType::Text,
            Self::Binary(_) => nervix_models::WebsocketsFrameType::Binary,
        }
    }
}

pub struct WebsocketSignalingSession {
    protocol: Arc<CompiledSignalingProtocol>,
    /// The largest message this side sends, where its transport is sized for no larger one. A
    /// `SEND JAQ` output above it fails the handshake before it is written.
    largest_message: Option<usize>,
}

impl WebsocketSignalingSession {
    pub fn new(protocol: Arc<CompiledSignalingProtocol>) -> Self {
        Self {
            protocol,
            largest_message: None,
        }
    }

    /// A session whose `SEND JAQ` messages are at most `largest_message` bytes: the outbound
    /// client's `max_message_size`, which its transport's outgoing buffer is sized for.
    pub fn sending_at_most(
        protocol: Arc<CompiledSignalingProtocol>,
        largest_message: usize,
    ) -> Self {
        Self {
            protocol,
            largest_message: Some(largest_message),
        }
    }

    /// Refuses the frame `SEND JAQ` program `index` produced when it is larger than this session
    /// sends, before anything of it is written.
    fn admit(
        &self,
        index: usize,
        frame: &Message,
    ) -> error_stack::Result<(), WebsocketSignalingError> {
        let Some(maximum) = self.largest_message else {
            return Ok(());
        };
        let bytes = frame.len();
        if bytes > maximum {
            return Err(Report::new(WebsocketSignalingError::SendTooLarge {
                index,
                bytes,
                maximum,
            }));
        }
        Ok(())
    }

    /// Run the handshake, streaming payload frames to `connector` once `ACCEPT DATA` opens the relay.
    ///
    /// Steps run strictly in order. Frames that arrive before the relay is open are not payload
    /// yet and are dropped, so nothing accumulates in memory and nothing reaches the relay from a
    /// connection that was never established.
    pub async fn run<S, D>(
        &self,
        websocket: &mut WebSocketStream<S>,
        connector: &D,
    ) -> error_stack::Result<(), WebsocketSignalingError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
        D: SignalingDataEmitter,
    {
        self.run_on_socket(&mut WebsocketSessionSocket::new(websocket), connector)
            .await
    }

    pub async fn run_on_socket<S, D>(
        &self,
        websocket: &mut WebsocketSessionSocket<'_, S>,
        connector: &D,
    ) -> error_stack::Result<(), WebsocketSignalingError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
        D: SignalingDataEmitter,
    {
        // Outlives the timed future so a timeout can name what the current step was waiting on.
        let mut pending: Vec<&Arc<StatefulJaqProgram>> = Vec::new();
        let mut session = SessionState {
            state: JsonValue::Object(serde_json::Map::new()),
            accepting: self.protocol.accept_data,
        };
        let outcome = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            time::timeout(
                self.protocol.timeout,
                self.run_steps(websocket, &mut pending, &mut session, connector),
            )
        )
        .await;

        match outcome {
            Ok(result) => result,
            // The expiry is a fieldless signal. It stays attached for typed inspection, so the
            // timeout naming the protocol's bound and the matchers stays the deepest context.
            Err(elapsed) => Err(Report::new(WebsocketSignalingError::Timeout {
                timeout: self.protocol.timeout,
                unsatisfied: UnsatisfiedMatchers::waited_for(&pending),
            })
            .attach(elapsed)),
        }
    }

    async fn run_steps<'a, S, D>(
        &'a self,
        websocket: &mut WebsocketSessionSocket<'_, S>,
        pending: &mut Vec<&'a Arc<StatefulJaqProgram>>,
        session: &mut SessionState,
        connector: &D,
    ) -> error_stack::Result<(), WebsocketSignalingError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
        D: SignalingDataEmitter,
    {
        let mut sent = 0usize;

        for step in &self.protocol.steps {
            match step {
                CompiledSignalingStep::Send(programs) => {
                    for program in programs {
                        sent += 1;
                        let value = program
                            .run_single(JsonValue::Null, &session.state)
                            .change_context(WebsocketSignalingError::SendProgram { index: sent })?;
                        let frame = self.protocol.encode_frame(value).change_context(
                            WebsocketSignalingError::SendEncode {
                                index: sent,
                                format: self.protocol.format_name(),
                            },
                        )?;
                        self.admit(sent, &frame)?;
                        websocket.send(frame).await?;
                    }
                }
                CompiledSignalingStep::Wait(wait) => {
                    pending.clear();
                    pending.extend(wait.matchers.iter());
                    self.wait_for_step(websocket, wait, pending, session, connector)
                        .await?;
                    // Completing a marked step means the peer is streaming: open the relay so
                    // later frames flow while the remaining steps continue.
                    if wait.accept_data {
                        session.accepting = true;
                    }
                }
            }
        }

        Ok(())
    }

    async fn wait_for_step<'a, S, D>(
        &'a self,
        websocket: &mut WebsocketSessionSocket<'_, S>,
        step: &'a CompiledWaitStep,
        pending: &mut Vec<&'a Arc<StatefulJaqProgram>>,
        session: &mut SessionState,
        connector: &D,
    ) -> error_stack::Result<(), WebsocketSignalingError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
        D: SignalingDataEmitter,
    {
        while !pending.is_empty() {
            nervix_primitives::task::consume_budget().await;
            let Some(message) = websocket.next().await else {
                return Err(Report::new(WebsocketSignalingError::Ended));
            };
            let message = message
                .map_err(|error| Report::new(WebsocketSignalingError::Receive(Box::new(error))))?;
            let frame = match message {
                Message::Text(text) => WebsocketDataFrame::Text(text),
                Message::Binary(bytes) => WebsocketDataFrame::Binary(bytes),
                Message::Ping(ping) => {
                    websocket.send(Message::Pong(ping)).await?;
                    continue;
                }
                Message::Close(frame) => {
                    let failure = match frame {
                        Some(frame) => WebsocketSignalingError::PeerClosed {
                            code: frame.code,
                            reason: frame.reason.into_owned(),
                        },
                        None => WebsocketSignalingError::PeerClosedWithoutStatus,
                    };
                    return Err(Report::new(failure));
                }
                Message::Pong(_) | Message::Frame(_) => continue,
            };

            let is_text = frame.frame_type() == nervix_models::WebsocketsFrameType::Text;
            let Some(value) = self.protocol.decode_frame(frame.payload(), is_text) else {
                session.stream(frame, connector, websocket).await?;
                continue;
            };

            // A rejection must be recognized before a lenient matcher can consume it. The step's
            // own guards run first so a diagnostic names the closest rule.
            if let Some(rejection) = self.rejection(&step.fails, &value, &session.state) {
                return Err(rejection);
            }
            if let Some(rejection) = self.rejection(&self.protocol.fails, &value, &session.state) {
                return Err(rejection);
            }

            let Some(index) = pending
                .iter()
                .position(|matcher| matcher_is_satisfied(matcher, &value, &session.state))
            else {
                session.stream(frame, connector, websocket).await?;
                continue;
            };

            pending.remove(index);
            if pending.is_empty()
                && let Some(capture) = step.capture.as_ref()
            {
                merge_capture(capture, &value, &mut session.state)?;
            }
        }

        Ok(())
    }

    fn rejection(
        &self,
        matchers: &[Arc<StatefulJaqProgram>],
        value: &JsonValue,
        state: &JsonValue,
    ) -> Option<Report<WebsocketSignalingError>> {
        matchers.iter().find_map(|matcher| {
            let output = matcher.run_first(value.clone(), state).ok().flatten()?;
            is_truthy(&output).then(|| {
                Report::new(WebsocketSignalingError::Rejected {
                    matcher: SignalingProgram::of(matcher),
                    reason: SignalingRejectionReason::of(&output),
                })
            })
        })
    }
}

/// Merge a capture program's output into the handshake state.
///
/// The matcher already accepted the frame, so a capture that cannot run or does not describe an
/// object is operator error rather than a mismatched frame, and fails the handshake.
fn merge_capture(
    capture: &Arc<StatefulJaqProgram>,
    value: &JsonValue,
    state: &mut JsonValue,
) -> error_stack::Result<(), WebsocketSignalingError> {
    let captured = capture
        .run_single(value.clone(), state)
        .change_context_lazy(|| WebsocketSignalingError::Capture {
            capture: SignalingProgram::of(capture),
        })?;
    let JsonValue::Object(captured) = captured else {
        return Err(Report::new(WebsocketSignalingError::CaptureNotObject {
            capture: SignalingProgram::of(capture),
        }));
    };
    let JsonValue::Object(state) = state else {
        unreachable!("handshake state is always an object");
    };
    state.extend(captured);
    Ok(())
}

/// A matcher matches when it yields any value that is neither `null` nor `false`.
///
/// Matchers see frames they were not written for, so an evaluation error is a non-match rather
/// than a connection failure.
fn matcher_is_satisfied(
    matcher: &StatefulJaqProgram,
    value: &JsonValue,
    state: &JsonValue,
) -> bool {
    matcher
        .run_first(value.clone(), state)
        .ok()
        .flatten()
        .is_some_and(|output| is_truthy(&output))
}

fn is_truthy(value: &JsonValue) -> bool {
    !matches!(value, JsonValue::Null | JsonValue::Bool(false))
}

#[cfg(test)]
#[path = "signaling/representation_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "conversion properties stay outside product execution"
    )
)]
mod representation_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use error_stack::FrameKind;
    use nervix_primitives::{
        sync::{StdArc, blocking::Mutex},
        time::error::Elapsed,
    };
    use prost_reflect::{
        DescriptorPool,
        prost_types::{
            DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
            field_descriptor_proto::{Label, Type},
        },
    };
    use serde_json::json;
    use tokio_tungstenite::tungstenite::protocol::Role;

    use super::*;

    /// A handshake over `format` that has no step yet.
    fn plan(format: JaqNativeFormat) -> SignalingPlan {
        SignalingPlan {
            protocol: SignalingProtocolName::parse("handshake").expect("valid identifier"),
            wire: SignalingWire::Native(format),
            accept_data: false,
            steps: Vec::new(),
            fail_matchers: Vec::new(),
            timeout: Duration::from_secs(5),
        }
    }

    /// A handshake over `format` of one exchange, which `fail_matchers` end.
    fn one_exchange(
        format: JaqNativeFormat,
        send_programs: &[&str],
        wait_matchers: &[&str],
        fail_matchers: &[&str],
    ) -> SignalingPlan {
        SignalingPlan {
            steps: steps(send_programs, wait_matchers),
            fail_matchers: programs(fail_matchers),
            ..plan(format)
        }
    }

    fn programs(texts: &[&str]) -> Vec<String> {
        texts.iter().map(|program| program.to_string()).collect()
    }

    /// Records what reached ingestion, and when relative to the handshake finishing.
    #[derive(Default)]
    struct RecordingEmitter {
        accepted: StdArc<Mutex<Vec<WebsocketDataFrame>>>,
    }

    impl RecordingEmitter {
        fn accepted(&self) -> Vec<Vec<u8>> {
            self.accepted
                .lock()
                .iter()
                .map(|frame| frame.payload().to_vec())
                .collect()
        }
    }

    impl SignalingDataEmitter for RecordingEmitter {
        async fn accept(&self, frame: WebsocketDataFrame) {
            self.accepted.lock().push(frame);
        }
    }

    /// What a step waits for when it waits for `matchers` alone.
    fn waiting(matchers: &[&str]) -> SignalingPlanWait {
        SignalingPlanWait {
            matchers: programs(matchers),
            capture: None,
            fail_matchers: Vec::new(),
            accept_data: false,
        }
    }

    /// A send step followed by a wait step, the ordinary shape of a one-exchange handshake.
    fn steps(sends: &[&str], matchers: &[&str]) -> Vec<SignalingPlanStep> {
        vec![
            SignalingPlanStep::Send(programs(sends)),
            SignalingPlanStep::Wait(waiting(matchers)),
        ]
    }

    /// The same pair, with the wait step opening the relay when it completes.
    fn accepting_steps(sends: &[&str], matchers: &[&str]) -> Vec<SignalingPlanStep> {
        vec![
            SignalingPlanStep::Send(programs(sends)),
            SignalingPlanStep::Wait(SignalingPlanWait {
                accept_data: true,
                ..waiting(matchers)
            }),
        ]
    }

    /// The same pair, with the wait step capturing from the frame that completes it.
    fn captured_steps(sends: &[&str], matcher: &str, capture: &str) -> Vec<SignalingPlanStep> {
        vec![
            SignalingPlanStep::Send(programs(sends)),
            SignalingPlanStep::Wait(SignalingPlanWait {
                capture: Some(capture.to_string()),
                ..waiting(&[matcher])
            }),
        ]
    }

    /// A `Level` message of one `double` field, as a protobuf signaling protocol describes its
    /// frames.
    fn level_descriptor() -> MessageDescriptor {
        let field = FieldDescriptorProto {
            name: Some("level".to_string()),
            number: Some(1),
            label: Some(Label::Optional.into()),
            r#type: Some(Type::Double.into()),
            json_name: Some("level".to_string()),
            ..Default::default()
        };
        let message = DescriptorProto {
            name: Some("Level".to_string()),
            field: vec![field],
            ..Default::default()
        };
        let file = FileDescriptorProto {
            name: Some("level.proto".to_string()),
            package: Some("nervix.test".to_string()),
            message_type: vec![message],
            syntax: Some("proto3".to_string()),
            ..Default::default()
        };
        DescriptorPool::from_file_descriptor_set(FileDescriptorSet { file: vec![file] })
            .expect("the descriptor set declares one valid message")
            .get_message_by_name("nervix.test.Level")
            .expect("the pool holds the message it was built from")
    }

    #[test]
    fn protobuf_and_frame_transport_failures_name_their_cause_once() {
        let descriptor = level_descriptor();
        let undecodable = decode_protobuf_payload(&descriptor, &[0x09])
            .expect_err("a double field needs its eight bytes");
        let decode_cause = DynamicMessage::decode(descriptor.clone(), &[0x09][..])
            .expect_err("a double field needs its eight bytes");
        let unknown_field = encode_protobuf_payload(&descriptor, &json!({"unknown": 1}))
            .expect_err("the message has no field named unknown");
        let mut deserializer = serde_json::Deserializer::from_slice(br#"{"unknown":1}"#);
        let deserialize_cause = DynamicMessage::deserialize_with_options(
            descriptor.clone(),
            &mut deserializer,
            &ProtobufDeserializeOptions::new().deny_unknown_fields(true),
        )
        .expect_err("the message has no field named unknown");
        let level = CompiledSignalingProtocol::compile(SignalingPlan {
            wire: SignalingWire::Protobuf(SignalingProtobufDescriptors {
                send: descriptor.clone(),
                wait: descriptor.clone(),
            }),
            steps: steps(&["{level: 1}"], &[".level == 1"]),
            ..plan(JaqNativeFormat::Json)
        })
        .expect("the protocol compiles over its message types");
        let unencodable = level
            .encode_frame(json!({"unknown": 1}))
            .expect_err("the SEND output has no field named unknown");

        assert_eq!(
            format!("{undecodable:#}"),
            format!("failed to decode protobuf message 'nervix.test.Level': {decode_cause}")
        );
        assert_eq!(
            format!("{unknown_field:#}"),
            format!(
                "failed to deserialize the protobuf message 'nervix.test.Level' from JSON: \
                 {deserialize_cause}"
            )
        );
        assert_eq!(
            format!("{unencodable:#}"),
            format!(
                "failed to encode signaling frame as protobuf message 'nervix.test.Level': failed \
                 to deserialize the protobuf message 'nervix.test.Level' from JSON: \
                 {deserialize_cause}"
            )
        );
        assert_eq!(
            format!(
                "{:#}",
                Report::new(WebsocketSignalingError::Send(Box::new(
                    WebSocketError::ConnectionClosed
                )))
            ),
            format!(
                "failed to send signaling frame: {}",
                WebSocketError::ConnectionClosed
            )
        );
        assert_eq!(
            format!(
                "{:#}",
                Report::new(WebsocketSignalingError::Receive(Box::new(
                    WebSocketError::AlreadyClosed
                )))
            ),
            format!(
                "failed to receive signaling frame: {}",
                WebSocketError::AlreadyClosed
            )
        );
    }

    #[test]
    fn a_protobuf_frame_keeps_the_bits_of_a_double() {
        let descriptor = level_descriptor();
        let level = 1.4000000000000001_f64;

        let encoded = encode_protobuf_payload(&descriptor, &json!({"level": level}))
            .expect("the value is a Level message");
        let decoded =
            decode_protobuf_payload(&descriptor, &encoded).expect("the bytes are a Level message");

        let mut expected = vec![0x09];
        expected.extend_from_slice(&level.to_le_bytes());
        assert_eq!(encoded, expected);
        assert_eq!(
            decoded["level"].as_f64().map(f64::to_bits),
            Some(level.to_bits())
        );
    }

    #[test]
    fn compiles_a_native_protocol() {
        let compiled = CompiledSignalingProtocol::compile(one_exchange(
            JaqNativeFormat::Json,
            &["{id: 1}"],
            &[".id == 1"],
            &[".error"],
        ))
        .expect("protocol should compile");

        assert_eq!(compiled.timeout, Duration::from_secs(5));
        assert_eq!(compiled.steps.len(), 2);
        assert_eq!(compiled.fails.len(), 1);
    }

    #[test]
    fn rejects_an_invalid_send_program() {
        let error = CompiledSignalingProtocol::compile(one_exchange(
            JaqNativeFormat::Json,
            &["{id: 1}", ".["],
            &[".id == 1"],
            &[],
        ))
        .expect_err("invalid program must fail to compile");

        assert!(
            matches!(
                error.current_context(),
                SignalingProtocolCompileError::InvalidJaqProgram {
                    clause: "SEND JAQ",
                    index: 2,
                    ..
                }
            ),
            "unexpected error: {error}"
        );
        assert!(error.contains::<nervix_jaq::JaqProgramError>());
    }

    /// Two exchanges, the second of which captures and guards, under two guards of their own.
    fn two_exchanges(
        sends: [&str; 3],
        second: SignalingPlanWait,
        fail_matchers: &[&str],
    ) -> SignalingPlan {
        let [first_send, second_send, third_send] = sends;
        SignalingPlan {
            steps: vec![
                SignalingPlanStep::Send(programs(&[first_send, second_send])),
                SignalingPlanStep::Wait(waiting(&[".id == 1"])),
                SignalingPlanStep::Send(programs(&[third_send])),
                SignalingPlanStep::Wait(second),
            ],
            fail_matchers: programs(fail_matchers),
            ..plan(JaqNativeFormat::Json)
        }
    }

    #[test]
    fn an_invalid_program_names_its_clause_and_that_clauses_number_in_the_protocol() {
        const SENDS: [&str; 3] = ["{id: 1}", "{id: 2}", "{id: 3}"];
        const GUARDS: &[&str] = &[".error", ".denied"];
        let second = SignalingPlanWait {
            capture: Some("{session}".to_string()),
            fail_matchers: programs(&[".closed"]),
            ..waiting(&[".id == 3"])
        };
        CompiledSignalingProtocol::compile(two_exchanges(SENDS, second.clone(), GUARDS))
            .expect("every program of the two exchanges compiles");

        let matcher = SignalingPlanWait {
            matchers: programs(&[".id == 3", ".["]),
            ..second.clone()
        };
        let capture = SignalingPlanWait {
            capture: Some(".[".to_string()),
            ..second.clone()
        };
        let guard = SignalingPlanWait {
            fail_matchers: programs(&[".closed", ".["]),
            ..second.clone()
        };
        for (invalid, expected) in [
            (
                two_exchanges(["{id: 1}", ".[", "{id: 3}"], second.clone(), GUARDS),
                ("SEND JAQ", 2),
            ),
            (
                two_exchanges(["{id: 1}", "{id: 2}", ".["], second.clone(), GUARDS),
                ("SEND JAQ", 3),
            ),
            (two_exchanges(SENDS, matcher, GUARDS), ("WAIT JAQ", 2)),
            (two_exchanges(SENDS, capture, GUARDS), ("CAPTURE", 2)),
            (two_exchanges(SENDS, guard, GUARDS), ("FAIL JAQ", 2)),
            (
                two_exchanges(SENDS, second, &[".error", ".["]),
                ("FAIL JAQ", 2),
            ),
        ] {
            let error = CompiledSignalingProtocol::compile(invalid)
                .expect_err("one program of the two exchanges does not compile");
            let SignalingProtocolCompileError::InvalidJaqProgram {
                protocol,
                clause,
                index,
            } = error.current_context();
            assert_eq!((*clause, *index), expected);
            assert_eq!(protocol.as_str(), "handshake");
            assert!(
                matches!(
                    error.downcast_ref::<nervix_jaq::JaqProgramError>(),
                    Some(nervix_jaq::JaqProgramError::Compile { .. })
                ),
                "the compiler's failure is the cause beneath: {error:#}"
            );
        }
    }

    #[test]
    fn encodes_text_and_binary_frames_by_format() {
        let json = CompiledSignalingProtocol::compile(one_exchange(
            JaqNativeFormat::Json,
            &["{id: 1}"],
            &[".id == 1"],
            &[],
        ))
        .expect("protocol should compile");
        assert!(matches!(
            json.encode_frame(json!({"id": 1})),
            Ok(Message::Text(_))
        ));

        let cbor = CompiledSignalingProtocol::compile(one_exchange(
            JaqNativeFormat::Cbor,
            &["{id: 1}"],
            &[".id == 1"],
            &[],
        ))
        .expect("protocol should compile");
        assert!(matches!(
            cbor.encode_frame(json!({"id": 1})),
            Ok(Message::Binary(_))
        ));
    }

    #[test]
    fn rejects_a_raw_send_output_that_is_not_a_string() {
        let raw = CompiledSignalingProtocol::compile(one_exchange(
            JaqNativeFormat::Raw,
            &["{id: 1}"],
            &[". == \"ok\""],
            &[],
        ))
        .expect("protocol should compile");

        assert!(raw.encode_frame(json!({"id": 1})).is_err());
    }

    #[nervix_primitives::test]
    async fn failed_send_keeps_its_jaq_cause() {
        let error = run_against_peer(
            one_exchange(JaqNativeFormat::Json, &["empty"], &[], &[]),
            Vec::new(),
        )
        .await
        .expect_err("a SEND JAQ program must produce a frame");
        assert!(matches!(
            error.current_context(),
            WebsocketSignalingError::SendProgram { index: 1, .. }
        ));
        assert!(error.contains::<nervix_jaq::JaqProgramError>());
    }

    #[nervix_primitives::test]
    async fn failed_frame_encoding_keeps_its_format_cause() {
        let error = run_against_peer(
            one_exchange(JaqNativeFormat::Raw, &["{id: 1}"], &[], &[]),
            Vec::new(),
        )
        .await
        .expect_err("RAW SEND requires a string");
        assert!(matches!(
            error.current_context(),
            WebsocketSignalingError::SendEncode { index: 1, .. }
        ));
        assert!(error.contains::<SignalingFrameEncodeError>());
    }

    #[test]
    fn decodes_only_frames_the_format_can_carry() {
        let json = CompiledSignalingProtocol::compile(one_exchange(
            JaqNativeFormat::Json,
            &["{id: 1}"],
            &[".id == 1"],
            &[],
        ))
        .expect("protocol should compile");

        assert_eq!(
            json.decode_frame(br#"{"id":1}"#, true),
            Some(json!({"id": 1}))
        );
        // A textual format also reads payloads that arrive as binary frames.
        assert_eq!(
            json.decode_frame(br#"{"id":1}"#, false),
            Some(json!({"id": 1}))
        );
        assert_eq!(json.decode_frame(b"not json", true), None);

        let cbor = CompiledSignalingProtocol::compile(one_exchange(
            JaqNativeFormat::Cbor,
            &["{id: 1}"],
            &[".id == 1"],
            &[],
        ))
        .expect("protocol should compile");
        let encoded = JaqNativeFormat::Cbor
            .write_value(json!({"id": 1}))
            .expect("cbor encode should succeed");

        assert_eq!(cbor.decode_frame(&encoded, false), Some(json!({"id": 1})));
        assert_eq!(cbor.decode_frame(&encoded, true), None);
    }

    #[test]
    fn treats_any_non_null_non_false_output_as_a_match() {
        let matcher =
            StatefulJaqProgram::compile(".id == 1 and .result == null").expect("compiles");
        let state = json!({});

        assert!(matcher_is_satisfied(
            &matcher,
            &json!({"id": 1, "result": null, "conn_id": "abc"}),
            &state
        ));
        assert!(!matcher_is_satisfied(&matcher, &json!({"id": 2}), &state));
        // A frame of an entirely different shape errors inside jaq, which is a non-match.
        assert!(!matcher_is_satisfied(
            &matcher,
            &json!("plain text"),
            &state
        ));
    }

    #[test]
    fn renders_a_rejection_reason_from_a_string_or_json_output() {
        let text = SignalingRejectionReason::of(&json!("subscribe rejected"));
        assert_eq!(text.text(), "subscribe rejected");
        assert!(!text.is_cut());
        assert_eq!(text.to_string(), "subscribe rejected");

        let object = SignalingRejectionReason::of(&json!({"code": 2}));
        assert_eq!(object.text(), r#"{"code":2}"#);
        assert!(!object.is_cut());
        assert_eq!(object.to_string(), r#"{"code":2}"#);
    }

    #[test]
    fn keeps_a_rejection_reason_up_to_its_bound_and_cuts_a_longer_one_on_a_char_boundary() {
        let at_bound = "a".repeat(MAX_REJECTION_REASON_BYTES);
        let kept = SignalingRejectionReason::of(&JsonValue::String(at_bound.clone()));
        assert_eq!(kept.text(), at_bound);
        assert!(!kept.is_cut());
        assert_eq!(kept.to_string(), at_bound);

        let one_more = format!("{at_bound}b");
        let cut = SignalingRejectionReason::of(&JsonValue::String(one_more));
        assert_eq!(cut.text(), at_bound);
        assert!(cut.is_cut());
        assert_eq!(cut.to_string(), format!("{at_bound}…"));

        // Two-byte characters put the bound in the middle of the 257th.
        let wide = "é".repeat(400);
        let cut = SignalingRejectionReason::of(&JsonValue::String(wide.clone()));
        assert_eq!(cut.text(), "é".repeat(MAX_REJECTION_REASON_BYTES / 2));
        assert!(cut.is_cut());
        assert!(wide.starts_with(cut.text()));
        assert!(cut.to_string().ends_with('…'));
    }

    /// The text of each matcher a timeout names, in order.
    fn sources(matchers: &UnsatisfiedMatchers) -> Vec<&str> {
        let mut sources = Vec::new();
        for program in matchers.programs() {
            sources.push(program.source());
        }
        sources
    }

    /// The program `source` compiled, as the protocol holds it.
    fn compiled_program(source: &str) -> Arc<StatefulJaqProgram> {
        Arc::new(StatefulJaqProgram::compile(source).expect("the fixture program compiles"))
    }

    #[test]
    fn reports_unsatisfied_matchers_in_the_timeout_error() {
        let first = compiled_program(".id == 1");
        let second = compiled_program(".id == 2");
        let error = WebsocketSignalingError::Timeout {
            timeout: Duration::from_secs(5),
            unsatisfied: UnsatisfiedMatchers::waited_for(&[&first, &second]),
        };

        assert_eq!(
            error.to_string(),
            "signaling timed out after 5s; unsatisfied WAIT JAQ matchers: [.id == 1; .id == 2]"
        );
    }

    /// One action of the scripted peer the handshake runs against.
    enum PeerStep {
        Expect(String),
        ExpectSilence(Duration),
        Send(Message),
    }

    /// Drive a real handshake against an in-memory peer following `steps`.
    ///
    /// The peer stays connected after its script ends so an unfinished handshake times out rather
    /// than seeing a close, and any script violation fails the test rather than the peer task.
    async fn run_against_peer(
        plan: SignalingPlan,
        steps: Vec<PeerStep>,
    ) -> error_stack::Result<Vec<Vec<u8>>, WebsocketSignalingError> {
        let connector = RecordingEmitter::default();
        run_against_peer_with(plan, steps, &connector)
            .await
            .map(|()| connector.accepted())
    }

    async fn run_against_peer_with(
        plan: SignalingPlan,
        steps: Vec<PeerStep>,
        connector: &RecordingEmitter,
    ) -> error_stack::Result<(), WebsocketSignalingError> {
        let (server_io, client_io) = tokio::io::duplex(8 * 1024);
        let compiled = CompiledSignalingProtocol::compile(plan)
            .map(Arc::new)
            .expect("protocol should compile");
        let failure = StdArc::new(Mutex::new(None::<String>));
        let peer_failure = StdArc::clone(&failure);

        let peer = nervix_primitives::task::spawn(async move {
            let mut peer = WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
            for step in steps {
                match step {
                    PeerStep::Expect(expected) => match peer.next().await {
                        Some(Ok(Message::Text(actual))) if actual == expected => {}
                        other => {
                            *peer_failure.lock() =
                                Some(format!("expected frame {expected:?}, got {other:?}"));
                            return;
                        }
                    },
                    PeerStep::ExpectSilence(window) => {
                        if let Ok(frame) =
                            nervix_primitives::time::timeout(window, peer.next()).await
                        {
                            *peer_failure.lock() =
                                Some(format!("expected no frame for {window:?}, got {frame:?}"));
                            return;
                        }
                    }
                    PeerStep::Send(frame) => {
                        if peer.send(frame).await.is_err() {
                            return;
                        }
                    }
                }
            }
            std::future::pending::<()>().await;
        });

        let mut websocket = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
        let result = WebsocketSignalingSession::new(compiled)
            .run(&mut websocket, connector)
            .await;
        peer.abort();
        if let Some(failure) = failure.lock().clone() {
            panic!("peer script failed: {failure}");
        }
        result
    }

    #[nervix_primitives::test]
    async fn timing_out_names_only_the_matchers_that_never_matched() {
        let error = run_against_peer(
            SignalingPlan {
                accept_data: false,
                steps: steps(&["{id: 1}", "{id: 2}"], &[".id == 1", ".id == 2"]),
                fail_matchers: Vec::new(),
                timeout: Duration::from_millis(200),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"id": 1}"#.to_string()),
                PeerStep::Expect(r#"{"id": 2}"#.to_string()),
                PeerStep::Send(Message::Text(r#"{"id":1}"#.to_string())),
            ],
        )
        .await
        .expect_err("an unanswered matcher must time out");

        assert!(
            matches!(
                error.current_context(),
                WebsocketSignalingError::Timeout { unsatisfied, .. }
                    if sources(unsatisfied) == [".id == 2"]
            ),
            "unexpected error: {error}"
        );
    }

    #[nervix_primitives::test]
    async fn payload_arriving_before_the_relay_opens_is_dropped() {
        let buffered = run_against_peer(
            SignalingPlan {
                accept_data: false,
                steps: steps(&["{id: 1}"], &[".id == 1 and .result == null"]),
                fail_matchers: programs(&[".error"]),
                timeout: Duration::from_secs(5),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"id": 1}"#.to_string()),
                PeerStep::Send(Message::Text(r#"{"seq":1}"#.to_string())),
                // The acknowledgement carries fields the matcher never names.
                PeerStep::Send(Message::Text(
                    r#"{"id":1,"result":null,"conn_id":"abc"}"#.to_string(),
                )),
            ],
        )
        .await
        .expect("handshake should complete");

        // Nothing opened the relay, so the frame was never payload.
        assert!(buffered.is_empty());
    }

    #[nervix_primitives::test]
    async fn a_later_step_sends_with_state_captured_by_an_earlier_one() {
        let buffered = run_against_peer(
            SignalingPlan {
                accept_data: false,
                steps: captured_steps(&[r#"{op: "auth"}"#], ".authed", "{token: .data.token}")
                    .into_iter()
                    .chain(steps(
                        &[r#"{op: "subscribe", token: $state.token}"#],
                        &[".subscribed"],
                    ))
                    .collect(),
                fail_matchers: Vec::new(),
                timeout: Duration::from_secs(5),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"op": "auth"}"#.to_string()),
                PeerStep::Send(Message::Text(
                    r#"{"authed":true,"data":{"token":"tok-7f3a"}}"#.to_string(),
                )),
                // Proves the second step interpolated captured state.
                PeerStep::Expect(r#"{"op": "subscribe", "token": "tok-7f3a"}"#.to_string()),
                PeerStep::Send(Message::Text(r#"{"seq":1}"#.to_string())),
                PeerStep::Send(Message::Text(r#"{"subscribed":true}"#.to_string())),
            ],
        )
        .await
        .expect("handshake should complete");

        // The capture drove the second send; no step opened the relay, so nothing was payload.
        assert!(buffered.is_empty());
    }

    #[nervix_primitives::test]
    async fn a_later_step_withholds_its_sends_until_the_current_one_is_satisfied() {
        let error = run_against_peer(
            SignalingPlan {
                accept_data: false,
                steps: steps(&[r#"{op: "first"}"#], &[r#".acked == "first""#])
                    .into_iter()
                    .chain(steps(&[r#"{op: "second"}"#], &[r#".acked == "second""#]))
                    .collect(),
                fail_matchers: Vec::new(),
                timeout: Duration::from_millis(200),
                ..plan(JaqNativeFormat::Json)
            },
            // The peer never acknowledges the first step, so the second must never be written.
            vec![
                PeerStep::Expect(r#"{"op": "first"}"#.to_string()),
                PeerStep::ExpectSilence(Duration::from_millis(100)),
            ],
        )
        .await
        .expect_err("an unanswered step must time out");

        assert!(
            matches!(
                error.current_context(),
                WebsocketSignalingError::Timeout { unsatisfied, .. }
                    if sources(unsatisfied) == [r#".acked == "first""#]
            ),
            "unexpected error: {error}"
        );
    }

    #[nervix_primitives::test]
    async fn accept_data_opens_the_relay_mid_handshake() {
        let connector = RecordingEmitter::default();
        let error = run_against_peer_with(
            SignalingPlan {
                accept_data: false,
                // Acknowledging the first subscription opens the relay, even though the
                // handshake continues negotiating the second.
                steps: accepting_steps(&[r#"{op: "first"}"#], &[r#".acked == "first""#])
                    .into_iter()
                    .chain(steps(&[r#"{op: "second"}"#], &[r#".acked == "second""#]))
                    .collect(),
                fail_matchers: Vec::new(),
                timeout: Duration::from_millis(200),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"op": "first"}"#.to_string()),
                // Arrives before the relay opens, so it is not payload yet.
                PeerStep::Send(Message::Text(r#"{"seq":1}"#.to_string())),
                PeerStep::Send(Message::Text(r#"{"acked":"first"}"#.to_string())),
                PeerStep::Expect(r#"{"op": "second"}"#.to_string()),
                // Arrives after the relay opens, so it streams even though the handshake goes on.
                PeerStep::Send(Message::Text(r#"{"seq":2}"#.to_string())),
            ],
            &connector,
        )
        .await
        .expect_err("the second subscription is never acknowledged");

        assert!(
            matches!(
                error.current_context(),
                WebsocketSignalingError::Timeout { .. }
            ),
            "unexpected error: {error}"
        );
        // Only the frame that arrived after the relay opened reached it.
        assert_eq!(connector.accepted(), vec![br#"{"seq":2}"#.to_vec()]);
        assert_eq!(
            *connector.accepted.lock(),
            vec![WebsocketDataFrame::Text(r#"{"seq":2}"#.to_string())]
        );
    }

    #[nervix_primitives::test]
    async fn accept_data_on_connect_streams_from_the_first_frame() {
        let connector = RecordingEmitter::default();
        let error = run_against_peer_with(
            SignalingPlan {
                // The relay is open before anything is negotiated.
                accept_data: true,
                steps: steps(&[r#"{op: "subscribe"}"#], &[".subscribed"]),
                fail_matchers: Vec::new(),
                timeout: Duration::from_millis(200),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"op": "subscribe"}"#.to_string()),
                PeerStep::Send(Message::Binary(br#"{"seq":1}"#.to_vec())),
            ],
            &connector,
        )
        .await
        .expect_err("the subscription is never acknowledged");

        assert!(
            matches!(
                error.current_context(),
                WebsocketSignalingError::Timeout { .. }
            ),
            "unexpected error: {error}"
        );
        assert_eq!(connector.accepted(), vec![br#"{"seq":1}"#.to_vec()]);
        assert_eq!(
            *connector.accepted.lock(),
            vec![WebsocketDataFrame::Binary(br#"{"seq":1}"#.to_vec())]
        );
    }

    #[nervix_primitives::test]
    async fn a_step_scoped_fail_guard_rejects_during_its_own_step() {
        let error = run_against_peer(
            SignalingPlan {
                accept_data: false,
                steps: vec![
                    SignalingPlanStep::Send(programs(&[r#"{op: "subscribe"}"#])),
                    SignalingPlanStep::Wait(SignalingPlanWait {
                        fail_matchers: programs(&[".denied"]),
                        ..waiting(&[".subscribed"])
                    }),
                ],
                fail_matchers: Vec::new(),
                timeout: Duration::from_millis(200),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"op": "subscribe"}"#.to_string()),
                PeerStep::Send(Message::Text(r#"{"denied":"quota"}"#.to_string())),
            ],
        )
        .await
        .expect_err("the step guard must reject");

        assert!(
            matches!(
                error.current_context(),
                WebsocketSignalingError::Rejected { matcher, .. } if matcher.source() == ".denied"
            ),
            "unexpected error: {error}"
        );
    }

    #[nervix_primitives::test]
    async fn payload_is_dropped_when_the_opening_step_is_never_satisfied() {
        let connector = RecordingEmitter::default();
        let error = run_against_peer_with(
            SignalingPlan {
                accept_data: false,
                steps: accepting_steps(&[r#"{op: "first"}"#], &[r#".acked == "first""#])
                    .into_iter()
                    .chain(steps(&[r#"{op: "second"}"#], &[r#".acked == "second""#]))
                    .collect(),
                fail_matchers: Vec::new(),
                timeout: Duration::from_millis(200),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"op": "first"}"#.to_string()),
                // The marked matcher is never satisfied, so ingestion never opens.
                PeerStep::Send(Message::Text(r#"{"seq":1}"#.to_string())),
            ],
            &connector,
        )
        .await
        .expect_err("the first subscription is never acknowledged");

        assert!(
            matches!(
                error.current_context(),
                WebsocketSignalingError::Timeout { .. }
            ),
            "unexpected error: {error}"
        );
        assert!(
            connector.accepted().is_empty(),
            "payload must not reach the relay before a step opens it"
        );
    }

    #[nervix_primitives::test]
    async fn a_capture_that_does_not_produce_an_object_fails_the_handshake() {
        let error = run_against_peer(
            SignalingPlan {
                accept_data: false,
                steps: captured_steps(&["{id: 1}"], ".id == 1", ".id"),
                fail_matchers: Vec::new(),
                timeout: Duration::from_secs(5),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"id": 1}"#.to_string()),
                PeerStep::Send(Message::Text(r#"{"id":1}"#.to_string())),
            ],
        )
        .await
        .expect_err("a non-object capture must fail");

        assert!(
            matches!(
                error.current_context(),
                WebsocketSignalingError::CaptureNotObject { capture } if capture.source() == ".id"
            ),
            "unexpected error: {error}"
        );
        assert_eq!(
            format!("{error:#}"),
            "CAPTURE program '.id' did not produce an object",
            "the failure names its program and is the deepest cause a status shows"
        );
    }

    #[nervix_primitives::test]
    async fn failed_capture_keeps_its_jaq_cause() {
        let error = run_against_peer(
            SignalingPlan {
                accept_data: false,
                steps: captured_steps(&["{id: 1}"], ".id == 1", "empty"),
                fail_matchers: Vec::new(),
                timeout: Duration::from_secs(5),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"id": 1}"#.to_string()),
                PeerStep::Send(Message::Text(r#"{"id":1}"#.to_string())),
            ],
        )
        .await
        .expect_err("CAPTURE JAQ must produce a state object");
        assert!(matches!(
            error.current_context(),
            WebsocketSignalingError::Capture { .. }
        ));
        assert!(error.contains::<nervix_jaq::JaqProgramError>());
    }

    #[nervix_primitives::test]
    async fn a_fail_matcher_rejects_before_a_lenient_wait_matcher_consumes_the_frame() {
        let error = run_against_peer(
            SignalingPlan {
                // Deliberately lenient: the matcher would also accept the error frame.
                accept_data: false,
                steps: steps(&["{id: 1}"], &[".id == 1"]),
                fail_matchers: programs(&[".error"]),
                timeout: Duration::from_secs(5),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"id": 1}"#.to_string()),
                PeerStep::Send(Message::Text(
                    r#"{"id":1,"error":"subscription denied"}"#.to_string(),
                )),
            ],
        )
        .await
        .expect_err("a rejection must abort the handshake");

        assert!(
            matches!(
                error.current_context(),
                WebsocketSignalingError::Rejected { matcher, reason }
                    if matcher.source() == ".error"
                        && reason.text() == "subscription denied"
                        && !reason.is_cut()
            ),
            "unexpected error: {error}"
        );
    }

    /// Asserts that the context of `error` names only its own operation: no cause beneath it is
    /// printed in it again, so the rendered chain names each cause once.
    fn assert_names_its_causes_once<C: error_stack::Context>(error: &Report<C>) {
        let mut contexts = Vec::new();
        for frame in error.frames() {
            if let FrameKind::Context(context) = frame.kind() {
                contexts.push(context.to_string());
            }
        }
        let (own, causes) = contexts
            .split_first()
            .expect("a report has a context of its own");
        assert!(!causes.is_empty(), "'{own}' keeps its cause beneath it");
        for cause in causes {
            assert!(
                !own.contains(cause.as_str()),
                "'{own}' prints its cause '{cause}' again"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_failed_program_keeps_its_cause_beneath_and_names_it_once() {
        let send = run_against_peer(
            one_exchange(JaqNativeFormat::Json, &["empty"], &[], &[]),
            Vec::new(),
        )
        .await
        .expect_err("a SEND JAQ program must produce a frame");
        assert!(matches!(
            send.current_context(),
            WebsocketSignalingError::SendProgram { index: 1, .. }
        ));
        assert_names_its_causes_once(&send);

        let encode = run_against_peer(
            one_exchange(JaqNativeFormat::Raw, &["{id: 1}"], &[], &[]),
            Vec::new(),
        )
        .await
        .expect_err("RAW SEND requires a string");
        assert!(matches!(
            encode.current_context(),
            WebsocketSignalingError::SendEncode { index: 1, .. }
        ));
        assert_names_its_causes_once(&encode);

        let capture = run_against_peer(
            SignalingPlan {
                steps: captured_steps(&["{id: 1}"], ".id == 1", "empty"),
                ..plan(JaqNativeFormat::Json)
            },
            vec![
                PeerStep::Expect(r#"{"id": 1}"#.to_string()),
                PeerStep::Send(Message::Text(r#"{"id":1}"#.to_string())),
            ],
        )
        .await
        .expect_err("a CAPTURE program must produce a value");
        assert!(matches!(
            capture.current_context(),
            WebsocketSignalingError::Capture { .. }
        ));
        assert_names_its_causes_once(&capture);

        let compile = CompiledSignalingProtocol::compile(one_exchange(
            JaqNativeFormat::Json,
            &["{id: 1}", ".["],
            &[".id == 1"],
            &[],
        ))
        .expect_err("an invalid program does not compile");
        assert_names_its_causes_once(&compile);
    }

    #[nervix_primitives::test]
    async fn a_timeout_keeps_its_expiry_attached_beneath_the_bound_it_names() {
        let error = run_against_peer(
            SignalingPlan {
                steps: steps(&["{id: 1}"], &[".id == 1"]),
                timeout: Duration::from_millis(100),
                ..plan(JaqNativeFormat::Json)
            },
            vec![PeerStep::Expect(r#"{"id": 1}"#.to_string())],
        )
        .await
        .expect_err("an unanswered matcher must time out");

        assert!(
            error.contains::<Elapsed>(),
            "the timer's expiry stays attached: {error:?}"
        );
        let mut deepest = None;
        for frame in error.frames() {
            if let FrameKind::Context(context) = frame.kind() {
                deepest = Some(context.to_string());
            }
        }
        assert_eq!(
            deepest.as_deref(),
            Some("signaling timed out after 100ms; unsatisfied WAIT JAQ matchers: [.id == 1]"),
            "a status shows the bound and the matchers, not the bare expiry"
        );
    }
}
