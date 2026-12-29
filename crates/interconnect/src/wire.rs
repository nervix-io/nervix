//! Bounded rkyv payload encoding for native HTTP/2 interconnect streams.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Charging, size limits, validation, and rkyv encoding for typed stream payloads.
//! - **Depends on.** The execution budget and the interconnect message vocabulary.
//! - **Must not know.** HTTP/2 connection lifecycle, peer selection, or runtime graph semantics.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroUsize;

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_execution::{
    Attempt, BudgetedBuffer, Cancellation, Charge, ChargeReturn, ChargedBytes, CpuForm,
    CpuSemaphore, Executor, Reservation,
};
use nervix_models::{
    ClusterNodeName, NodePrerequisites, PrerequisiteMismatch, WireContractFingerprint,
};
use rkyv::{
    Archive, Deserialize, Serialize,
    api::{access_with_context, deserialize_using, high::HighSerializer},
    de::pooling::Pool,
    rancor::Error as RkyvError,
    ser::{allocator::ArenaHandle, writer::IoWriter},
    util::AlignedVec,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};

use super::{
    PoolClass, RelayAdmissionStatus, RelayDelivery, RelayGrantRefusal, RelayPayload,
    RelayPayloadBranch, RelayPayloadRoute, TransportError,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "typed message encoding starts with one 4 KiB accounting granule before charging \
                  its exact encoded size"
    )
)]
pub(crate) const INITIAL_MESSAGE_CHARGE: u64 = 4 * 1024;

/// Changes whenever the one supported interconnect contract changes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the fingerprint names the one wire contract this build speaks; peers compare it \
                  for equality in every connection handshake"
    )
)]
pub const WIRE_CONTRACT: WireContractFingerprint = WireContractFingerprint::from_digest([
    0xa6, 0x7c, 0xc2, 0x9c, 0x7d, 0xb6, 0x3b, 0x9c, 0x83, 0x9d, 0xc3, 0x94, 0xd3, 0x78, 0xbf, 0x8a,
    0xea, 0xf9, 0x96, 0x34, 0x39, 0xc1, 0xff, 0x80, 0xdd, 0xf6, 0x97, 0xf1, 0xc6, 0xf8, 0xc1, 0x36,
]);

/// A request's place among the requests of its joint stream, by which its answer names it.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct JointRequestNumber(u64);

impl JointRequestNumber {
    /// The number of a stream's first request.
    pub(crate) const FIRST: Self = Self(0);

    /// The number of the request after this one.
    pub(crate) fn next(self) -> Self {
        let next = self
            .0
            .checked_add(1)
            .assured("no stream lives long enough to carry 2^64 requests");
        Self(next)
    }
}

/// One frame the asking node writes on a joint stream.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub(crate) enum JointAsk {
    /// One typed request, numbered in the order the asking node sends them.
    Request {
        number: JointRequestNumber,
        request: crate::request::RequestEnvelope,
    },
    /// One one-way control envelope delivered to the peer's incoming queue.
    Control {
        number: JointRequestNumber,
        control: crate::ControlEnvelope,
    },
    /// One relay cancellation (`cancel = true`) or admission status query (`cancel = false`).
    RelayAdmission {
        number: JointRequestNumber,
        cancel: bool,
        request: RelayAdmissionRequest,
    },
    /// The caller of the request with this number stopped waiting for its answer, so whatever still
    /// works on it may stop. An answer that was already on its way crosses this frame.
    Withdrawn { number: JointRequestNumber },
}

/// One frame the answering node writes on a joint stream: the answer to one request, in the order
/// in which the requests' own work ends.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct JointAnswer {
    pub(crate) number: JointRequestNumber,
    pub(crate) result: Result<Vec<u8>, crate::request::RemoteRequestFailure>,
}

/// The first message of every connection: who dials, for which pool, and everything the dialing
/// node brings to the cluster.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct ConnectionHello {
    pub(crate) class: PoolClass,
    /// Position in the dialing peer's fixed array for this class.
    #[rkyv(with = nervix_models::CountAsU64)]
    pub(crate) slot: usize,
    /// Position in the dialing process's sequence of connection attempts.
    pub(crate) binding_sequence: u64,
    pub(crate) process_epoch: u64,
    pub(crate) node_id: ClusterNodeName,
    pub(crate) advertised_host: String,
    pub(crate) prerequisites: NodePrerequisites,
}

/// The accepting node's answer to a hello.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) enum ConnectionAnswer {
    /// The connection is bound, and the accepting node brings these prerequisites.
    Accepted(ConnectionAccepted),
    /// The accepting node cannot run beside the dialing one. The mismatch is seen from the accepting
    /// node: its own value is the local one.
    Refused { mismatch: PrerequisiteMismatch },
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct ConnectionAccepted {
    pub(crate) process_epoch: u64,
    pub(crate) node_id: ClusterNodeName,
    pub(crate) prerequisites: NodePrerequisites,
    /// Concurrent streams the accepting node admits on this bound connection's pool class.
    pub(crate) max_streams: u32,
}

/// What a node sends back on a peer's acknowledgement stream: how many of the stream's frames it
/// has applied, in the order they were sent.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct AcknowledgementReceipt {
    /// The frames of the stream applied so far, counted from its first.
    pub(crate) applied: u64,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub(crate) struct RelayGrantRequest {
    pub(crate) sender_epoch: u64,
    pub(crate) delivery: RelayDelivery,
    pub(crate) body_bytes: u64,
    pub(crate) metadata: RelayMetadata,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct RelayGrantResponse {
    pub(crate) receiver_epoch: u64,
    pub(crate) disposition: RelayGrantDisposition,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) enum RelayGrantDisposition {
    Resize(nervix_models::PeerReceiveBounds),
    SendBody { grant_id: u64 },
    BodyReceived,
    Admitted,
    Rejected(String),
    Cancelled,
    Retired,
    Refused(RelayGrantRefusal),
    BodyInterrupted,
    OwnedElsewhere,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct RelayAdmissionRequest {
    pub(crate) sender_epoch: u64,
    pub(crate) receiver_epoch: u64,
    pub(crate) delivery: RelayDelivery,
    /// The timing the delivery's sender captured. A cancellation that fences a position its
    /// receiver never granted keeps the watermark it records for that delivery's retention.
    pub(crate) ack_timing: nervix_models::RemoteAckTiming,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct RelayAdmissionResponse {
    pub(crate) receiver_epoch: u64,
    pub(crate) status: RelayAdmissionStatus,
}

/// A decoded value together with the charge that covers its retained allocations.
pub(crate) struct Decoded<T> {
    value: T,
    _reservation: Reservation,
}

/// An owned rkyv payload with the charge that covers its bytes through encoding or decoding.
pub(crate) struct EncodedPayload {
    bytes: Vec<u8>,
    reservation: Reservation,
}

impl EncodedPayload {
    pub(crate) fn into_parts(self) -> (Vec<u8>, Reservation) {
        (self.bytes, self.reservation)
    }
}

/// Only owned carriers whose bytes retain their reservation may enter a decoding job.
trait ChargedRkyvInput: Send + 'static {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "borrows the owned input's byte slice without allocation or synchronization"
        )
    )]
    fn as_bytes(&self) -> &[u8];
}

impl ChargedRkyvInput for ChargedBytes {
    fn as_bytes(&self) -> &[u8] {
        self.as_ref()
    }
}

impl ChargedRkyvInput for EncodedPayload {
    fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl<T> Decoded<T> {
    pub(crate) fn into_parts(self) -> (T, Reservation) {
        (self.value, self._reservation)
    }

    pub(crate) fn into_value(self) -> T {
        self.value
    }
}

/// What a receiver is told about a relay batch before the batch's Arrow body starts.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct RelayMetadata {
    /// The sender's validated policy, retained for this delivery across live updates.
    pub ack_timing: nervix_models::RemoteAckTiming,
    /// Logical decoded bytes measured by the canonical runtime batch owner.
    pub decoded_bytes: u64,
    pub route: RelayPayloadRoute,
    pub domain: nervix_models::DomainName,
    pub relay: nervix_models::RelayName,
    /// The unit of `relay` that the batch is addressed to.
    pub unit: nervix_models::Unit,
    pub branch: Option<RelayPayloadBranch>,
    pub key: nervix_models::RemoteBranchKey,
    pub metadata: Vec<nervix_models::RemoteRuntimeRecordMetadata>,
    pub acks: Vec<Option<nervix_models::RemoteAckRegistration>>,
    pub admission: Option<nervix_models::RemoteAckRegistration>,
}

impl From<RelayPayload> for RelayMetadata {
    fn from(payload: RelayPayload) -> Self {
        Self {
            ack_timing: payload.ack_timing,
            decoded_bytes: payload.decoded_bytes,
            route: payload.route,
            domain: payload.domain,
            relay: payload.relay,
            unit: payload.unit,
            branch: payload.branch,
            key: payload.key,
            metadata: payload.metadata,
            acks: payload.acks,
            admission: payload.admission,
        }
    }
}

impl RelayMetadata {
    pub(crate) fn from_payload(payload: &RelayPayload) -> Self {
        Self {
            ack_timing: payload.ack_timing,
            decoded_bytes: payload.decoded_bytes,
            route: payload.route.clone(),
            domain: payload.domain.clone(),
            relay: payload.relay.clone(),
            unit: payload.unit,
            branch: payload.branch,
            key: payload.key.clone(),
            metadata: payload.metadata.clone(),
            acks: payload.acks.clone(),
            admission: payload.admission.clone(),
        }
    }

    /// The payload that `batch_ipc` makes with this description.
    pub fn into_payload(self, delivery: RelayDelivery, batch_ipc: ChargedBytes) -> RelayPayload {
        RelayPayload {
            ack_timing: self.ack_timing,
            decoded_bytes: self.decoded_bytes,
            delivery,
            route: self.route,
            domain: self.domain,
            relay: self.relay,
            unit: self.unit,
            branch: self.branch,
            key: self.key,
            batch_ipc,
            metadata: self.metadata,
            acks: self.acks,
            admission: self.admission,
        }
    }
}

/// The serializer every typed message is written through. It writes into a budgeted buffer the
/// encoding still holds when the write fails, so the encoding can tell a class without room from a
/// value it cannot encode.
pub(crate) type MessageSerializer<'a, 'b> =
    HighSerializer<IoWriter<&'b mut BudgetedBuffer>, ArenaHandle<'a>, RkyvError>;

/// The encoding job owns the input and its optional charge together. Declaration order returns
/// the charge after the input is dropped, including when a queued job is cancelled.
struct RkyvEncoding<T> {
    value: T,
}

impl<T> RkyvEncoding<T>
where
    T: for<'a, 'b> Serialize<MessageSerializer<'a, 'b>>,
{
    /// One attempt at serializing the value under `charge`. An output that outgrows the charge
    /// while its class has no room for more hands the encoding back with the charge it needs. One
    /// that outgrows `limit` fails with the [`nervix_execution::BufferLimitExceeded`] beneath its
    /// encoding failure.
    fn encode(
        self,
        charge: Reservation,
        limit: u64,
        cancellation: &Cancellation,
    ) -> Attempt<Result<BudgetedBuffer, Report<TransportError>>, Self> {
        if let Err(cancelled) = cancellation.check() {
            return Attempt::Finished(Err(TransportError::with_cause(
                Report::new(cancelled),
                TransportError::Encode,
            )));
        }
        let mut buffer = BudgetedBuffer::with_limit(charge, limit);
        let written =
            rkyv::api::high::to_bytes_in::<_, RkyvError>(&self.value, IoWriter::new(&mut buffer));
        let Err(error) = written else {
            return Attempt::Finished(Ok(buffer));
        };
        if let Some(needed) = buffer.shortfall() {
            drop(buffer);
            return Attempt::Short {
                input: self,
                needed,
            };
        }
        // The serializer's own error does not carry why its writer refused a write.
        let failure = match buffer.limit_exceeded() {
            Some(exceeded) => {
                TransportError::with_cause(Report::new(exceeded), TransportError::Encode)
            }
            None => TransportError::with_cause(Report::new(error), TransportError::Encode),
        };
        Attempt::Finished(Err(failure))
    }

    /// One attempt at serializing the value into `room`, which comes back with the bytes, or alone
    /// when the value outgrows `limit` or needs more than the room and its class has at once.
    fn encode_keeping_room(
        self,
        room: Reservation,
        limit: u64,
        cancellation: &Cancellation,
    ) -> Result<RoomWrite, Report<TransportError>> {
        if let Err(cancelled) = cancellation.check() {
            return Err(TransportError::with_cause(
                Report::new(cancelled),
                TransportError::Encode,
            ));
        }
        let mut buffer = BudgetedBuffer::with_limit(room, limit);
        let written =
            rkyv::api::high::to_bytes_in::<_, RkyvError>(&self.value, IoWriter::new(&mut buffer));
        // The writer a successful write hands back borrows the buffer, so only its failure is kept.
        let failed = written.err();
        let shortfall = buffer.shortfall();
        let over_limit = buffer.limit_exceeded().is_some();
        let (bytes, room) = buffer.into_parts_keeping_charge();
        let Some(error) = failed else {
            let (bytes, room) = ChargedBytes::from_owned_returning(bytes, room);
            return Ok(RoomWrite::Written { bytes, room });
        };
        drop(bytes);
        if over_limit {
            return Ok(RoomWrite::OverLimit { room, limit });
        }
        if let Some(needed) = shortfall {
            return Ok(RoomWrite::Short { room, needed });
        }
        Err(TransportError::with_cause(
            Report::new(error),
            TransportError::Encode,
        ))
    }
}

/// How the codec runs one encoding attempt or decoding: inline while the message is small, and on a
/// blocking thread behind the data-path semaphore once it is larger than a cooperative unit. A
/// message's time follows its bytes, and most messages are small: acknowledgements, answers,
/// heartbeats and control requests never leave the async worker that handles them.
pub(crate) const WIRE_FORM: CpuForm = CpuForm::BySize(WIRE_SEMAPHORE);

/// The semaphore the interconnect's own messages wait behind once they are larger than an inline
/// job: what the cluster's nodes exchange is data-path work. A caller whose message serves other
/// work names that work's semaphore through the `_within` codecs of [`crate::RkyvMessage`].
const WIRE_SEMAPHORE: CpuSemaphore = CpuSemaphore::DataPath;

/// Encode `value` in [`WIRE_FORM`], starting from one small charge of `class` and growing it as the output
/// needs. An output its class has no room for now waits for room while holding nothing, and only an
/// output larger than its limit or its whole class fails.
async fn encode_rkyv_buffer<T>(
    executor: &Executor,
    class: Charge,
    limit: u64,
    value: T,
) -> Result<BudgetedBuffer, Report<TransportError>>
where
    T: Send + 'static + for<'a, 'b> Serialize<MessageSerializer<'a, 'b>>,
{
    let encoding = RkyvEncoding { value };
    executor
        .run_growing(
            WIRE_FORM,
            class,
            INITIAL_MESSAGE_CHARGE.min(limit),
            encoding,
            move |encoding, charge, cancellation| encoding.encode(charge, limit, cancellation),
        )
        .await
        .map_err(|error| TransportError::with_cause(error, TransportError::Encode))?
}

/// Serialize one typed value into `reservation`, memory its caller already holds, inline while
/// `reservation` is no larger than an inline job and behind `semaphore` above it. The writer grows
/// past `reservation` only while the class can back it at once: an output that
/// outgrows both fails with its class's [`nervix_execution::AdmissionError::BudgetExhausted`]
/// rather than waiting for room while its caller holds memory.
async fn encode_rkyv_buffer_within<T>(
    executor: &Executor,
    semaphore: CpuSemaphore,
    limit: u64,
    value: T,
    reservation: Reservation,
) -> Result<BudgetedBuffer, Report<TransportError>>
where
    T: Send + 'static + for<'a, 'b> Serialize<MessageSerializer<'a, 'b>>,
{
    let class = reservation.charge();
    let encoding = RkyvEncoding { value };
    let attempt = executor
        .run(
            CpuForm::BySize(semaphore),
            reservation,
            move |charge, cancellation| encoding.encode(charge, limit, cancellation),
        )
        .await
        .map_err(|error| TransportError::with_cause(error, TransportError::Encode))?;
    match attempt {
        Attempt::Finished(encoded) => encoded,
        Attempt::Short { needed, .. } => Err(TransportError::with_cause(
            Report::new(nervix_execution::AdmissionError::BudgetExhausted {
                class: class.as_str(),
                requested: needed,
            }),
            TransportError::Encode,
        )),
    }
}

/// Encode a stream request's envelope, which copies the payload it nests. The caller gives the
/// payload's own charge back first, so the encoding never waits for room while holding it. The
/// request's place in the incoming queue bounds the nested payload until the encoding's charge
/// covers its copy, or, for a request of a reserved kind, the stream it leased before encoding its
/// payload. An output its class has no room for now waits for room while holding nothing.
pub(crate) async fn encode_stream_request(
    executor: &Executor,
    envelope: crate::request::StreamRequestEnvelope,
) -> Result<ChargedBytes, Report<TransportError>> {
    let class = envelope.request.class;
    let limit = class.control_body_limit(executor);
    let buffer = encode_rkyv_buffer(executor, class.charge(), limit, envelope).await?;
    Ok(ChargedBytes::from_buffer(buffer))
}

/// Serialize one typed value directly into a budgeted writer, in [`WIRE_FORM`].
pub(crate) async fn encode_rkyv<T>(
    executor: &Executor,
    class: Charge,
    limit: u64,
    value: T,
) -> Result<ChargedBytes, Report<TransportError>>
where
    T: Send + 'static + for<'a, 'b> Serialize<MessageSerializer<'a, 'b>>,
{
    let buffer = encode_rkyv_buffer(executor, class, limit, value).await?;
    Ok(ChargedBytes::from_buffer(buffer))
}

/// What became of an answer [`encode_answer`] was asked to encode.
pub(crate) enum AnswerEncoding {
    /// The answer is encoded and ready to send.
    Encoded(ChargedBytes),
    /// The caller ended the exchange while the encoding waited for a place or for room. No answer
    /// can reach it any more, and the encoding gave back its place in line and its charge.
    Ended,
}

/// Run `operation` until it completes or its exchange ends, whichever comes first.
///
/// `ended` resolves once the other side ends the exchange the operation serves, by resetting its
/// stream or closing its connection. An operation that still waits for a place or for room then
/// ends with the exchange: it is dropped with its place in line and its charge, and the result is
/// `None`. A failure `ended` reports instead is returned as it is.
pub(crate) async fn until_ended<T>(
    ended: impl Future<Output = Result<(), Report<TransportError>>>,
    operation: impl Future<Output = Result<T, Report<TransportError>>>,
) -> Result<Option<T>, Report<TransportError>> {
    nervix_primitives::select! {
        result = operation => result.map(Some),
        ended = ended => {
            ended?;
            Ok(None)
        }
    }
}

/// Serialize the answer to a request whose handler already ran, as [`encode_rkyv`] does.
///
/// The answer carries work the handler already did, so a full class holds the encoding back until
/// a place or room frees rather than throwing that work away. `ended` resolves once the caller ends
/// the exchange, by resetting its stream or closing its connection, and that ends the wait: the
/// encoding is dropped with its place and its charge, and [`AnswerEncoding::Ended`] says nobody is
/// left to answer. A failure `ended` reports instead is returned as it is.
pub(crate) async fn encode_answer<T>(
    executor: &Executor,
    class: Charge,
    limit: u64,
    value: T,
    ended: impl Future<Output = Result<(), Report<TransportError>>>,
) -> Result<AnswerEncoding, Report<TransportError>>
where
    T: Send + 'static + for<'a, 'b> Serialize<MessageSerializer<'a, 'b>>,
{
    let encoding = encode_rkyv(executor, class, limit, value);
    match until_ended(ended, encoding).await? {
        Some(encoded) => Ok(AnswerEncoding::Encoded(encoded)),
        None => Ok(AnswerEncoding::Ended),
    }
}

/// Serialize a nested typed-request value while retaining its charge beside the resulting Vec.
pub(crate) async fn encode_rkyv_payload<T>(
    executor: &Executor,
    class: Charge,
    limit: u64,
    value: T,
) -> Result<EncodedPayload, Report<TransportError>>
where
    T: Send + 'static + for<'a, 'b> Serialize<MessageSerializer<'a, 'b>>,
{
    let buffer = encode_rkyv_buffer(executor, class, limit, value).await?;
    let (bytes, reservation) = buffer.into_parts();
    Ok(EncodedPayload { bytes, reservation })
}

/// Serialize a typed value as [`encode_rkyv_payload`] does, into `reservation`, memory its caller
/// already holds for it, instead of first waiting for room in the class, and behind `semaphore`
/// when `reservation` is larger than an inline job.
pub(crate) async fn encode_rkyv_payload_within<T>(
    executor: &Executor,
    semaphore: CpuSemaphore,
    limit: u64,
    value: T,
    reservation: Reservation,
) -> Result<EncodedPayload, Report<TransportError>>
where
    T: Send + 'static + for<'a, 'b> Serialize<MessageSerializer<'a, 'b>>,
{
    let buffer = encode_rkyv_buffer_within(executor, semaphore, limit, value, reservation).await?;
    let (bytes, reservation) = buffer.into_parts();
    Ok(EncodedPayload { bytes, reservation })
}

/// What writing one message into room its caller holds gave.
pub(crate) enum RoomWrite {
    /// The message, charged to all of the room, which comes back to the caller through `room` once
    /// nothing holds the message any more, rather than to its class.
    Written {
        bytes: ChargedBytes,
        room: ChargeReturn,
    },
    /// The message outgrew `limit`, so nothing of it was kept, and the room comes back as it was.
    OverLimit { room: Reservation, limit: u64 },
    /// The message needed `needed` bytes, more than the room and what its class could add at once.
    /// Nothing of it was kept, and the room comes back with whatever the writing added to it.
    Short { room: Reservation, needed: u64 },
}

/// Serialize a typed value into `room`, memory its caller already holds for it, as
/// [`encode_rkyv_payload_within`] does, and keep all of `room` beside the bytes, the part they did
/// not use included. The room comes back to the caller through the [`ChargeReturn`] of
/// [`RoomWrite::Written`] once nothing holds the bytes any more, rather than to its class, so the
/// caller writes into the same room again: a caller that writes one message after another into one
/// room finds all of it there for each of them, however long the one before was. A value the room
/// cannot hold hands the room back untouched, so the caller can write something smaller into it.
pub(crate) async fn encode_rkyv_returning<T>(
    executor: &Executor,
    semaphore: CpuSemaphore,
    limit: u64,
    value: T,
    room: Reservation,
) -> Result<RoomWrite, Report<TransportError>>
where
    T: Send + 'static + for<'a, 'b> Serialize<MessageSerializer<'a, 'b>>,
{
    let encoding = RkyvEncoding { value };
    executor
        .run(
            CpuForm::BySize(semaphore),
            room,
            move |room, cancellation| encoding.encode_keeping_room(room, limit, cancellation),
        )
        .await
        .map_err(|error| TransportError::with_cause(error, TransportError::Encode))?
}

/// The serializer a value's encoded length is counted through: the writer every message is
/// written through, writing into a sink that keeps nothing.
pub(crate) type CountingSerializer<'a, 'b> =
    HighSerializer<IoWriter<&'b mut CountedBytes>, ArenaHandle<'a>, RkyvError>;

/// A writer that keeps nothing of what is written to it and counts its bytes.
#[derive(Debug, Default)]
pub(crate) struct CountedBytes(u64);

impl std::io::Write for CountedBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written: u64 = bytes.len().arch_into();
        self.0 = self
            .0
            .checked_add(written)
            .ok_or_else(|| std::io::Error::other("a counted message past u64 bytes"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The bytes `value` encodes to, counted by writing it through the same serializer every message
/// is written through into a sink that keeps nothing, so nothing is held but the serializer's own
/// scratch. Positions and padding come from the serializer itself, so the count is exactly the
/// length the value's encoding has.
pub(crate) fn encoded_len<T>(value: &T) -> Result<u64, Report<TransportError>>
where
    T: for<'a, 'b> Serialize<CountingSerializer<'a, 'b>>,
{
    let mut counted = CountedBytes::default();
    rkyv::api::high::to_bytes_in::<_, RkyvError>(value, IoWriter::new(&mut counted))
        .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Encode))?;
    Ok(counted.0)
}

/// Validate and deserialize one body read together with the room its decoding takes, `decoding`
/// (`read_body_to_decode`). The decoding takes no charge of its own, so it never waits for room
/// behind the body it decodes, and `decoding` covers the decoded value for as long as it is
/// retained.
pub(crate) async fn decode_rkyv_within<T>(
    executor: &Executor,
    bytes: ChargedBytes,
    decoding: Reservation,
) -> Result<Decoded<T>, Report<TransportError>>
where
    T: Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    decode_rkyv_charged(executor, WIRE_SEMAPHORE, bytes, decoding).await
}

/// Validate and deserialize a payload as [`decode_rkyv_within`] does, behind `semaphore` when
/// `decoding` is larger than an inline job, for a caller whose payload serves work of that
/// semaphore.
pub(crate) async fn decode_rkyv_within_behind<T>(
    executor: &Executor,
    semaphore: CpuSemaphore,
    bytes: ChargedBytes,
    decoding: Reservation,
) -> Result<Decoded<T>, Report<TransportError>>
where
    T: Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    decode_rkyv_charged(executor, semaphore, bytes, decoding).await
}

/// Validate and deserialize one bounded rkyv payload under `decoded_charge`, which covers the
/// decoded value for as long as it is retained, inline while `decoded_charge` is no larger than an
/// inline job and behind `semaphore` above it.
async fn decode_rkyv_charged<T>(
    executor: &Executor,
    semaphore: CpuSemaphore,
    bytes: impl ChargedRkyvInput,
    decoded_charge: Reservation,
) -> Result<Decoded<T>, Report<TransportError>>
where
    T: Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    let max_depth = validation_depth(executor)?;
    executor
        .run(
            CpuForm::BySize(semaphore),
            decoded_charge,
            move |charge, cancellation| {
                cancellation.check().map_err(|error| {
                    TransportError::with_cause(Report::new(error), TransportError::Decode)
                })?;
                let bytes = bytes.as_bytes();
                let mut aligned = AlignedVec::<16>::with_capacity(bytes.len());
                aligned.extend_from_slice(bytes);
                let value = decode_aligned::<T>(&aligned, max_depth)?;
                Ok(Decoded {
                    value,
                    _reservation: charge,
                })
            },
        )
        .await
        .map_err(|error| TransportError::with_cause(error, TransportError::Decode))?
}

/// Validate and deserialize a nested typed payload. The job takes its own charge for the payload,
/// because cancellation can end its caller before a submitted CPU job exits, and one for the decoded
/// value: both as one charge, waited for while the caller holds nothing of the class. A caller
/// therefore gives back the charge of the envelope that carried the payload before it decodes it,
/// and the request's own bound covers the payload until this charge does. A request this node
/// sends keeps its place in the incoming queue until its answer is decoded, or, for a reserved
/// kind, its stream. A request it serves keeps its stream open until its handler answers.
pub(crate) async fn decode_rkyv_payload<T>(
    executor: &Executor,
    class: Charge,
    bytes: Vec<u8>,
) -> Result<Decoded<T>, Report<TransportError>>
where
    T: Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    let length: u64 = bytes.len().arch_into();
    let whole = length.checked_mul(2).ok_or_else(|| {
        Report::new(TransportError::Decode(format!(
            "a payload of {length} bytes and its decoding overflow a charge"
        )))
    })?;
    let charge = executor
        .reserve(class, whole)
        .await
        .map_err(|error| TransportError::with_cause(error, TransportError::Decode))?;
    let (reservation, decoded_charge) = charge
        .split(length)
        .map_err(|error| TransportError::with_cause(error, TransportError::Decode))?;
    let bytes = EncodedPayload { bytes, reservation };
    decode_rkyv_charged(executor, WIRE_SEMAPHORE, bytes, decoded_charge).await
}

/// Validate and deserialize a nested typed payload within `room`, which its caller took together with
/// the input that carried the payload, for the payload's copy and its decoded value: the decoding
/// takes no charge of its own, so it never waits for room behind that input. Room beyond what the
/// payload needs is given back at once.
pub(crate) async fn decode_rkyv_payload_within<T>(
    executor: &Executor,
    bytes: Vec<u8>,
    room: Reservation,
) -> Result<Decoded<T>, Report<TransportError>>
where
    T: Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    let length: u64 = bytes.len().arch_into();
    let whole = length.checked_mul(2).ok_or_else(|| {
        Report::new(TransportError::Decode(format!(
            "a payload of {length} bytes and its decoding overflow a charge"
        )))
    })?;
    if room.bytes() < whole {
        return Err(Report::new(TransportError::Decode(format!(
            "a payload of {length} bytes needs {whole} bytes to decode, more than the {} taken \
             for it",
            room.bytes()
        ))));
    }
    let (needed, spare) = room
        .split(whole)
        .map_err(|error| TransportError::with_cause(error, TransportError::Decode))?;
    drop(spare);
    let (reservation, decoded_charge) = needed
        .split(length)
        .map_err(|error| TransportError::with_cause(error, TransportError::Decode))?;
    let bytes = EncodedPayload { bytes, reservation };
    decode_rkyv_charged(executor, WIRE_SEMAPHORE, bytes, decoded_charge).await
}

fn validation_depth(executor: &Executor) -> Result<NonZeroUsize, Report<TransportError>> {
    let depth = usize::try_from(executor.limits().decoder_depth.get())
        .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Decode))?;
    let depth = NonZeroUsize::new(depth)
        .ok_or_else(|| TransportError::Decode("decoder depth must be nonzero".to_string()))?;
    Ok(depth)
}

fn decode_aligned<T>(bytes: &[u8], max_depth: NonZeroUsize) -> Result<T, Report<TransportError>>
where
    T: Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    let mut validator = Validator::new(
        ArchiveValidator::with_max_depth(bytes, Some(max_depth)),
        SharedValidator::new(),
    );
    let archived = access_with_context::<T::Archived, _, RkyvError>(bytes, &mut validator)
        .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Decode))?;
    let mut deserializer = Pool::default();
    let value = deserialize_using::<T, _, RkyvError>(archived, &mut deserializer)
        .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Decode))?;
    Ok(value)
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "wire_properties.rs"]
mod properties;

#[cfg(all(test, not(feature = "turmoil")))]
#[path = "wire_admission_tests.rs"]
mod admission_tests;

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "wire_admission_properties.rs"]
mod admission_properties;

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "wire_joint_properties.rs"]
mod joint_properties;

#[cfg(all(test, feature = "turmoil"))]
mod simulation_checks {
    use std::{
        io,
        num::NonZeroUsize,
        time::{Duration, SystemTime},
    };

    use meticulous::OptionExt as _;
    use nervix_execution::{Executor, MemoryClass};

    use super::{RelayGrantDisposition, RelayGrantResponse, decode_rkyv_within, encode_rkyv};
    use crate::simulation_runner::{
        HostSupervisor, NetworkParameters, SimulationBounds, SimulationConfig, Topology,
    };

    #[test]
    fn seeded_wire_round_trips_of_a_small_answer_run_inline_and_return_their_charges() {
        for seed in 1..=12 {
            let topology = if seed % 2 == 0 {
                Topology::Ipv6
            } else {
                Topology::Ipv4
            };
            let configuration = SimulationConfig {
                seed,
                epoch: SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000),
                topology,
                network: NetworkParameters::LOSSLESS,
                bounds: SimulationBounds {
                    simulated_duration: Duration::from_secs(1),
                    tick: Duration::from_millis(1),
                    max_steps: NonZeroUsize::new(200).assured("200 is nonzero"),
                    wall_duration: Duration::from_secs(3),
                },
            };
            let result = configuration.run("wire round trip", |simulation| {
                simulation.host("worker", || async {
                    HostSupervisor::run(async {
                        let executor = Executor::default();
                        let response = RelayGrantResponse {
                            receiver_epoch: 41,
                            disposition: RelayGrantDisposition::BodyReceived,
                        };
                        let bytes = encode_rkyv(
                            &executor,
                            MemoryClass::Management.into(),
                            4096,
                            response.clone(),
                        )
                        .await
                        .map_err(|error| io::Error::other(format!("{error:?}")))?;
                        // A receiver reads an answer together with the room its decoding takes.
                        let decoding = executor
                            .try_reserve(
                                MemoryClass::Management,
                                u64::try_from(bytes.len())
                                    .map_err(|error| io::Error::other(format!("{error:?}")))?,
                            )
                            .map_err(|error| io::Error::other(format!("{error:?}")))?;
                        let decoded =
                            decode_rkyv_within::<RelayGrantResponse>(&executor, bytes, decoding)
                                .await
                                .map_err(|error| io::Error::other(format!("{error:?}")))?;
                        assert_eq!(decoded.into_value(), response);

                        // An answer this small is encoded and decoded in its caller's poll.
                        let snapshot = executor.snapshot();
                        assert_eq!(snapshot.data_path.admitted, 0);
                        assert_eq!(snapshot.data_path.running, 0);
                        assert_eq!(snapshot.management_memory.reserved_bytes, 0);
                        Ok::<(), io::Error>(())
                    })
                    .await
                });
            });
            assert!(result.is_ok(), "seed {seed}: {result:?}");
        }
    }
}
