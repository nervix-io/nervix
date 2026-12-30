//! Ordered bidirectional frame streams between two nodes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Opening one ordered frame stream per caller, frame length validation, per-frame
//!   memory admission, the bounded codec every message of a stream is encoded and decoded with,
//!   what a receive took off the stream and has not finished, when the peer last accepted a
//!   sender's bytes, and the half-close that ends a stream.
//!
//! Receiving is cancel-safe. After a receive took bytes off the stream it can wait twice: for room
//! for the chunk they came in, and for the decoding of the frame they complete. A caller that
//! selects the receive against a timer or a command drops it whenever another arm wins. Both waits
//! therefore stay with the receiving half, with their bytes and their place in the queue of their
//! memory class, and the next receive finishes them before it reads on. So an abandoned receive
//! loses no frame and no part of one, and reorders none, however full the class is.
//!
//! What a kept wait is granted stays granted to it. A caller that abandoned a receive therefore
//! goes back to it, or drops the receiving half, before it waits for room in the same class itself.
//!
//! A decoded frame is handed to its caller together with the charge that covers it. How long a
//! decoded frame stays resident is the caller's contract, not this module's, so the charge travels
//! with the value instead of being released at the decode boundary: a caller that queues decoded
//! frames behind slow work keeps measuring the memory it is holding.
//! - **Depends on.** The authenticated connection lease and bounded execution admission.
//! - **Must not know.** What the frames carry, or why a caller keeps a stream open.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    future::poll_fn,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};

use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::Report;
use futures_util::{Stream, StreamExt as _};
use h2::{Reason, RecvStream, SendStream, client::ResponseFuture, server};
use http::{Method, Request, Response, StatusCode, Version};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{AdmissionError, Charge, ChargedBytes, Executor, Reservation};
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use super::{
    BODY_CHUNK_BYTES, ClientConnection, DUPLEX_PATH, RawDuplexRequest, StreamLease, TransportState,
    declared_length, read_body, send_decode_refusal, send_static_error, until_reset,
};

#[cfg(test)]
mod ended_stream_tests;
#[cfg(test)]
mod small_frame_tests;
#[cfg(test)]
mod waiting_chunk_tests;
#[cfg(test)]
mod write_progress_tests;
use crate::{
    PoolClass, RequestError, TransportError,
    request::{
        InterconnectDuplexRequest, RequestAdmission, RequestEnvelope, RkyvMessage,
        StreamHandlerError,
    },
    wire,
};

/// The frame length prefix. One frame carries one encoded value and nothing else.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the current duplex wire form uses a u32 length prefix"
    )
)]
const FRAME_HEADER_BYTES: usize = 4;

/// How much of the next frame may already have arrived while the current one is still incomplete.
/// A peer that buries a frame boundary further than this has stopped following the framing.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds early next-frame bytes under the current framing-abuse contract"
    )
)]
const FRAME_CARRY_SLACK_BYTES: u64 = 64 * 1024;
/// What a reader charges before it has seen how large this stream's frames are.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "initial frame accounting uses one 4 KiB charge granule before the declared \
                  length is read"
    )
)]
const INITIAL_FRAME_CHARGE: u64 = 4 * 1024;

/// The decoding of one frame a receive took off the stream, kept until a receive finishes it.
type FrameDecoding<T> =
    Pin<Box<dyn Future<Output = Result<ChargedItem<T>, Report<TransportError>>> + Send>>;

/// The wait for the charge of one chunk, kept until a receive finishes it.
type ChunkCharge =
    Pin<Box<dyn Future<Output = Result<Reservation, Report<AdmissionError>>> + Send>>;

/// A chunk a receive took off the stream when the class had no room for it. The stream's flow
/// control counts its bytes until its charge is granted and the reader buffers it.
struct WaitingChunk {
    chunk: Bytes,
    charge: ChunkCharge,
}

fn carry_limit(frame_limit: u64) -> u64 {
    frame_limit
        .checked_add(FRAME_CARRY_SLACK_BYTES)
        .assured("a configured frame limit leaves room inside a u64 for one arriving chunk")
}

/// Reads whole frames off one direction of a duplex stream.
///
/// An open stream that is simply idle is not a failure, so this applies no progress deadline of its
/// own: the caller that has work outstanding owns the deadline for its answer.
///
/// The charge follows what the reader actually buffers rather than the largest frame its class
/// allows. A stream carrying small frames therefore holds a small charge for its whole life, and
/// only a stream that really receives a large frame grows to it. A frame handed over takes its
/// bytes out of the charge, so its decoding never waits for room behind the reader.
///
/// A chunk that arrives while the class is full stays here with its wait, so a receive dropped
/// meanwhile leaves both to the next one. Nothing is read off the stream behind it.
pub(crate) struct FrameReader {
    body: RecvStream,
    carry: Vec<u8>,
    waiting: Option<WaitingChunk>,
    frame_limit: u64,
    charge: Reservation,
    executor: Executor,
    class: Charge,
    finished: bool,
}

impl FrameReader {
    pub(crate) async fn open(
        executor: &Executor,
        class: Charge,
        frame_limit: u64,
        body: RecvStream,
    ) -> Result<Self, Report<TransportError>> {
        let charge = executor
            .reserve(class, INITIAL_FRAME_CHARGE.min(carry_limit(frame_limit)))
            .await
            .map_err(|error| TransportError::with_cause(error, TransportError::Decode))?;
        Ok(Self {
            body,
            carry: Vec::new(),
            waiting: None,
            frame_limit,
            charge,
            executor: executor.clone(),
            class,
            finished: false,
        })
    }

    /// The next complete frame, or `None` once the peer half-closed its direction. It is
    /// cancel-safe: what a dropped receive took off the stream stays here, and the next receive
    /// goes on with it.
    pub(crate) async fn next_frame(&mut self) -> Result<Option<Vec<u8>>, Report<TransportError>> {
        loop {
            self.finish_waiting_chunk().await?;
            nervix_primitives::task::consume_budget().await;
            if let Some(frame) = self.take_buffered_frame()? {
                return Ok(Some(frame));
            }
            if self.finished {
                if self.carry.is_empty() {
                    return Ok(None);
                }
                return Err(Report::new(TransportError::Decode(
                    "duplex stream ended part-way through a frame".to_string(),
                )));
            }
            let Some(chunk) = self.body.data().await else {
                self.finished = true;
                continue;
            };
            let chunk = chunk.map_err(TransportError::from)?;
            match self.charge_for(chunk.len())? {
                None => self.buffer(&chunk)?,
                Some(charge) => self.waiting = Some(WaitingChunk { chunk, charge }),
            }
        }
    }

    /// Finishes the chunk that waits for its charge, if there is one: waits until the class has
    /// room and buffers it. A receive dropped during the wait leaves the chunk and its wait here.
    async fn finish_waiting_chunk(&mut self) -> Result<(), Report<TransportError>> {
        let Some(waiting) = &mut self.waiting else {
            return Ok(());
        };
        let charge = waiting.charge.as_mut().await;
        let chunk = std::mem::take(&mut waiting.chunk);
        // The wait has ended, granted or refused, so no later receive may poll it again.
        self.waiting = None;
        self.charge =
            charge.map_err(|error| TransportError::with_cause(error, TransportError::Decode))?;
        self.make_charged_room();
        self.buffer(&chunk)
    }

    /// Buffers a chunk the charge covers and gives its bytes back to the stream's flow control.
    fn buffer(&mut self, chunk: &Bytes) -> Result<(), Report<TransportError>> {
        self.body
            .flow_control()
            .release_capacity(chunk.len())
            .map_err(TransportError::from)?;
        self.carry.extend_from_slice(chunk);
        Ok(())
    }

    /// Makes the buffer as large as a charge that just grew.
    fn make_charged_room(&mut self) {
        let charged: usize = usize::try_from(self.charge.bytes())
            .assured("a charge bounded by the class limit fits the address space");
        let room = charged
            .checked_sub(self.carry.len())
            .verified("the new charge covers everything already carried");
        self.carry.reserve(room);
    }

    /// Charge the room the arriving chunk needs before it is buffered: `None` once the charge
    /// covers it. A class with no room for the larger charge now holds the chunk back: the reader
    /// gives back what it holds and answers with the wait for the whole charge, so it never waits
    /// for room while holding part of its class. Only a charge larger than the whole class fails.
    /// The chunk and the partial frame it extends are already in memory meanwhile, the chunk within
    /// the stream's HTTP/2 receive window and the partial frame within the frame limit.
    fn charge_for(
        &mut self,
        additional: usize,
    ) -> Result<Option<ChunkCharge>, Report<TransportError>> {
        let carried = u64::try_from(self.carry.len())
            .assured("supported targets have a pointer width no larger than u64");
        let additional = u64::try_from(additional)
            .assured("supported targets have a pointer width no larger than u64");
        let ceiling = carry_limit(self.frame_limit);
        let target = carried.checked_add(additional).ok_or_else(|| {
            Report::new(TransportError::Decode(
                "duplex frame exceeds u64 bytes".to_string(),
            ))
        })?;
        if target > ceiling {
            return Err(Report::new(TransportError::Decode(format!(
                "duplex peer buffered {target} bytes without completing a frame"
            ))));
        }
        if target <= self.charge.bytes() {
            return Ok(None);
        }
        // Grow geometrically so a large frame takes the budget a logarithmic number of times, and
        // a stream carrying small frames never holds room it will not use.
        let doubled = self.charge.bytes().checked_mul(2).unwrap_or(ceiling);
        let charged = target.max(doubled).min(ceiling);
        let Err(refusal) = self.charge.grow_to(charged) else {
            self.make_charged_room();
            return Ok(None);
        };
        if !matches!(
            refusal.current_context(),
            AdmissionError::BudgetExhausted { .. }
        ) {
            return Err(TransportError::with_cause(refusal, TransportError::Decode));
        }
        drop(std::mem::replace(
            &mut self.charge,
            self.executor.charge_nothing(self.class),
        ));
        let executor = self.executor.clone();
        let class = self.class;
        let wait = async move { executor.reserve(class, charged).await };
        Ok(Some(Box::pin(wait)))
    }

    fn take_buffered_frame(&mut self) -> Result<Option<Vec<u8>>, Report<TransportError>> {
        let Some(header) = self.carry.get(..FRAME_HEADER_BYTES) else {
            return Ok(None);
        };
        let mut length = [0_u8; FRAME_HEADER_BYTES];
        length.copy_from_slice(header);
        let length = u32::from_be_bytes(length);
        if u64::from(length) > self.frame_limit {
            return Err(Report::new(TransportError::Decode(format!(
                "duplex frame of {length} bytes exceeds the {} byte limit",
                self.frame_limit
            ))));
        }
        let length: usize = length.arch_into();
        let end = FRAME_HEADER_BYTES
            .checked_add(length)
            .assured("a frame length bounded by the class limit fits beside its header");
        let Some(frame) = self.carry.get(FRAME_HEADER_BYTES..end) else {
            return Ok(None);
        };
        let frame = frame.to_vec();
        self.carry.drain(..end);
        // The frame leaves with its bytes, so the reader keeps only the charge for what it still
        // carries, and the frame's decoding never waits for room behind the reader.
        self.carry.shrink_to(self.carry.len());
        let carried: u64 = self.carry.capacity().arch_into();
        if carried < self.charge.bytes() {
            let charge =
                std::mem::replace(&mut self.charge, self.executor.charge_nothing(self.class));
            let (kept, released) = charge
                .split(carried)
                .map_err(|error| TransportError::with_cause(error, TransportError::Decode))?;
            self.charge = kept;
            drop(released);
        }
        Ok(Some(frame))
    }

    /// Whether `carry` already holds at least one complete valid-length frame that
    /// [`Self::next_frame`] can return without reading more bytes from the stream.
    pub(super) fn has_buffered_frame(&self) -> bool {
        let Some(header) = self.carry.get(..FRAME_HEADER_BYTES) else {
            return false;
        };
        let mut length = [0_u8; FRAME_HEADER_BYTES];
        length.copy_from_slice(header);
        let length = u32::from_be_bytes(length);
        if u64::from(length) > self.frame_limit {
            return false;
        }
        let length: usize = length.arch_into();
        let Some(end) = FRAME_HEADER_BYTES.checked_add(length) else {
            return false;
        };
        self.carry.len() >= end
    }
}

/// A frame prepared for [`FrameWriter::send_prepared`], possibly cloned for resends across stream
/// breaks. When its payload fits one DATA frame beside its length prefix, the prefix is prepended
/// once while the caller holds the only handle, so every send—including resends—crosses in one
/// DATA frame instead of two.
#[derive(Clone)]
pub(super) struct PreparedFrame {
    bytes: ChargedBytes,
    prefixed: bool,
}

/// Writes whole frames into one direction of a duplex stream.
pub(super) struct FrameWriter {
    pub(super) stream: SendStream<Bytes>,
    send_progress: DuplexSendProgress,
}

/// A frame stream this node opened: the direction it writes, and the peer's coming answer to the
/// opening, which carries the other direction.
pub(super) struct OpeningFrameStream {
    pub(super) writer: FrameWriter,
    pub(super) response: ResponseFuture,
}

/// The two directions of a duplex stream the peer has accepted.
pub(super) struct OpenedDuplexStream {
    pub(super) writer: FrameWriter,
    pub(super) body: RecvStream,
}

impl FrameWriter {
    pub(super) fn new(stream: SendStream<Bytes>) -> Self {
        Self {
            stream,
            send_progress: DuplexSendProgress::new(),
        }
    }

    /// Write one frame, its length prefix first. A frame that fits one DATA frame beside its prefix
    /// crosses in exactly one when this writer holds its only handle, so a small frame costs both
    /// nodes one DATA frame rather than two. Any other frame sends its prefix in a DATA frame of its
    /// own and its bytes, uncopied, in DATA frames of at most one body chunk.
    pub(super) async fn send_frame(
        &mut self,
        payload: ChargedBytes,
        end_stream: bool,
    ) -> Result<(), Report<TransportError>> {
        let length = u32::try_from(payload.len()).map_err(|_| {
            Report::new(TransportError::Encode(
                "duplex frame exceeds u32 bytes".to_string(),
            ))
        })?;
        let prefix = length.to_be_bytes();
        let payload = match Self::behind_prefix(prefix, payload) {
            Ok(framed) => return self.send_all(Bytes::from_owner(framed), end_stream).await,
            Err(payload) => payload,
        };
        self.send_all(
            Bytes::copy_from_slice(&prefix),
            end_stream && payload.is_empty(),
        )
        .await?;
        let mut offset = 0;
        while offset < payload.len() {
            nervix_primitives::task::consume_budget().await;
            let remaining = payload
                .len()
                .checked_sub(offset)
                .verified("the send offset never advances beyond the frame payload");
            let end = offset
                .checked_add(remaining.min(BODY_CHUNK_BYTES))
                .verified("the next slice is bounded by the remaining frame payload");
            let chunk = payload
                .slice(offset, end)
                .verified("the slice bounds were checked against the frame payload");
            offset = end;
            self.send_all(Bytes::from_owner(chunk), end_stream && end == payload.len())
                .await?;
        }
        Ok(())
    }

    /// Prepare `payload` for one or more sends via [`Self::send_prepared`]. Small frames are
    /// combined with their length prefix once while this caller holds the only handle, so cloning
    /// the prepared frame for resend after a stream break still sends each frame in one DATA frame.
    pub(super) fn prepare_frame(
        payload: ChargedBytes,
    ) -> Result<PreparedFrame, Report<TransportError>> {
        let length = u32::try_from(payload.len()).map_err(|_| {
            Report::new(TransportError::Encode(
                "duplex frame exceeds u32 bytes".to_string(),
            ))
        })?;
        let prefix = length.to_be_bytes();
        match Self::behind_prefix(prefix, payload) {
            Ok(bytes) => Ok(PreparedFrame {
                bytes,
                prefixed: true,
            }),
            Err(bytes) => Ok(PreparedFrame {
                bytes,
                prefixed: false,
            }),
        }
    }

    /// Write one frame prepared by [`Self::prepare_frame`].
    pub(super) async fn send_prepared(
        &mut self,
        frame: PreparedFrame,
        end_stream: bool,
    ) -> Result<(), Report<TransportError>> {
        if frame.prefixed {
            return self
                .send_all(Bytes::from_owner(frame.bytes), end_stream)
                .await;
        }
        self.send_frame(frame.bytes, end_stream).await
    }

    /// Writes the opening of a stream prepared by [`Self::prepare_frame`] and waits for the peer's
    /// answer to it, as [`Self::send_opening`] does.
    async fn send_opening_prepared(
        &mut self,
        opening: PreparedFrame,
        end_stream: bool,
        mut answer: ResponseFuture,
    ) -> Result<Response<RecvStream>, Report<TransportError>> {
        if let Err(unsent) = self.send_prepared(opening, end_stream).await {
            let Poll::Ready(answered) = futures_util::poll!(&mut answer) else {
                return Err(unsent);
            };
            return Ok(answered.map_err(TransportError::from)?);
        }
        Ok(answer.await.map_err(TransportError::from)?)
    }

    /// Writes the opening of a stream and waits for the peer's answer to it. A peer can answer, or
    /// end the stream, before it took the whole opening. What it said then is the outcome, not
    /// that the rest of the opening went nowhere.
    async fn send_opening(
        &mut self,
        opening: ChargedBytes,
        end_stream: bool,
        mut answer: ResponseFuture,
    ) -> Result<Response<RecvStream>, Report<TransportError>> {
        if let Err(unsent) = self.send_frame(opening, end_stream).await {
            let Poll::Ready(answered) = futures_util::poll!(&mut answer) else {
                return Err(unsent);
            };
            return Ok(answered.map_err(TransportError::from)?);
        }
        Ok(answer.await.map_err(TransportError::from)?)
    }

    /// The frame's bytes moved behind its length prefix into one allocation under the frame's own
    /// charge, when the two fit one DATA frame and this writer holds the frame's only handle; the
    /// frame back, untouched, otherwise. The prefix's few bytes stay outside the charge, as a prefix
    /// sent on its own does.
    fn behind_prefix(
        prefix: [u8; FRAME_HEADER_BYTES],
        payload: ChargedBytes,
    ) -> Result<ChargedBytes, ChargedBytes> {
        let Some(framed_bytes) = FRAME_HEADER_BYTES.checked_add(payload.len()) else {
            return Err(payload);
        };
        if framed_bytes > BODY_CHUNK_BYTES {
            return Err(payload);
        }
        let (bytes, charge) = payload.try_into_parts()?;
        let mut framed = Vec::with_capacity(framed_bytes);
        framed.extend_from_slice(&prefix);
        framed.extend_from_slice(&bytes);
        drop(bytes);
        Ok(ChargedBytes::from_owned(framed, charge))
    }

    async fn send_all(
        &mut self,
        mut body: Bytes,
        end_stream: bool,
    ) -> Result<(), Report<TransportError>> {
        while !body.is_empty() {
            nervix_primitives::task::consume_budget().await;
            self.stream.reserve_capacity(body.len());
            // A receiver that grants no capacity is applying backpressure: the frame waits for it
            // for as long as the connection lives. Zero-capacity notifications are no grant.
            let assigned = loop {
                let Some(assigned) = poll_fn(|context| self.stream.poll_capacity(context)).await
                else {
                    return Err(Report::new(self.ended()));
                };
                let assigned = assigned.map_err(TransportError::from)?;
                if assigned > 0 {
                    break assigned;
                }
                nervix_primitives::task::consume_budget().await;
            };
            let ready = assigned.min(body.len());
            let data = body.split_to(ready);
            self.send_granted(data, end_stream && body.is_empty())?;
            // Capacity is assigned only once the peer's flow-control window has room for these
            // bytes, so this records the peer accepting them rather than this side wanting to send.
            self.send_progress.record_accepted();
        }
        if !end_stream {
            self.stream.reserve_capacity(0);
        }
        Ok(())
    }

    /// Hands the stream `data`, which fits the capacity it was assigned. Only a stream that ended
    /// after that assignment refuses it, so the report names what ended it above the refusal.
    fn send_granted(
        &mut self,
        data: Bytes,
        end_stream: bool,
    ) -> Result<(), Report<TransportError>> {
        match self.stream.send_data(data, end_stream) {
            Ok(()) => Ok(()),
            Err(refusal) => Err(Report::new(refusal).change_context(self.ended())),
        }
    }

    /// What ended this direction before it took all of a frame. HTTP/2 only says that the direction
    /// takes no more, and keeps the peer's reset or the connection's failure beside it.
    fn ended(&mut self) -> TransportError {
        let mut context = Context::from_waker(Waker::noop());
        match self.stream.poll_reset(&mut context) {
            Poll::Ready(Ok(reason)) => TransportError::from(h2::Error::from(reason)),
            Poll::Ready(Err(error)) => TransportError::from(error),
            Poll::Pending => TransportError::Decode(
                "HTTP/2 stream closed while assigning send capacity".to_string(),
            ),
        }
    }

    /// Half-close this direction. The peer sees the frame sequence end here.
    pub(super) fn finish(&mut self) -> Result<(), Report<TransportError>> {
        self.stream
            .send_data(Bytes::new(), true)
            .map_err(TransportError::from)?;
        Ok(())
    }
}

/// Both halves of one duplex stream hold the connection slot open until the last one is dropped.
struct DuplexHold {
    _lease: StreamLease,
    _admission: RequestAdmission,
}

/// When the peer last accepted bytes from one direction of a duplex stream.
///
/// The writer records it each time the peer's flow-control window takes more of a frame. It stays
/// where it is while that direction has nothing to send or waits for the peer to read, so a caller
/// awaiting answers can tell a slow answer from a peer that accepts nothing.
#[derive(Clone)]
pub struct DuplexSendProgress {
    state: Arc<SendProgressState>,
}

struct SendProgressState {
    opened_at: Instant,
    /// How long after `opened_at` the peer last accepted bytes. An offset in an atomic lets the
    /// writer record without a lock while the task awaiting answers reads it.
    accepted_after_nanos: AtomicU64,
}

impl DuplexSendProgress {
    fn new() -> Self {
        Self {
            state: Arc::new(SendProgressState {
                opened_at: Instant::now(),
                accepted_after_nanos: AtomicU64::new(0),
            }),
        }
    }

    /// When the peer last accepted bytes from this direction, or when the direction opened if the
    /// peer has accepted none yet.
    pub fn last_accepted_at(&self) -> Instant {
        let accepted_after =
            Duration::from_nanos(self.state.accepted_after_nanos.load(Ordering::Relaxed));
        self.state
            .opened_at
            .checked_add(accepted_after)
            .assured("an offset measured from this instant lands on an instant already observed")
    }

    fn record_accepted(&self) {
        let accepted_after = u64::try_from(self.state.opened_at.elapsed().as_nanos())
            .assured("u64 nanoseconds span 584 years, longer than any process keeps a stream open");
        self.state
            .accepted_after_nanos
            .store(accepted_after, Ordering::Relaxed);
    }
}

/// The bounded codec of the messages one duplex request carries: its opening message, the frames
/// its initiator submits and the answers its responder produces.
///
/// Every message of a stream is encoded and decoded under the request's pool class. The class
/// names the memory budget that charges the message and the payload limit an encoding may not grow
/// past. A message runs inline up to the executor's inline job size and behind the data-path
/// semaphore above it. Both ends of a stream hold this codec, so what one end encodes is exactly
/// what the other decodes.
///
/// Every message of a stream, its opening included, waits for room or a permit rather than being
/// refused, in both directions. A stream's frames include answers, a delivery, a settlement or a
/// durable append, and frames nobody answers, such as heartbeats, and one codec decodes each frame
/// before it knows its kind; a refusal would end the stream and make its peers repeat work it
/// already holds. Whoever holds a waiting encoding or decoding bounds the wait by
/// the stream's own lifetime: the responder stops waiting once the initiator resets the stream,
/// and the initiator once it drops its sender or receiver.
#[derive(Clone)]
pub struct DuplexCodec {
    executor: Executor,
    class: PoolClass,
    frame_limit: u64,
}

/// One encoded message and the charge that covers its bytes for as long as they are held.
pub struct EncodedMessage {
    pub bytes: Vec<u8>,
    pub charge: Reservation,
}

impl DuplexCodec {
    /// The codec of the streams `M` opens.
    pub fn of<M: InterconnectDuplexRequest>(executor: &Executor) -> Self {
        Self {
            executor: executor.clone(),
            class: M::CLASS,
            frame_limit: M::frame_limit(executor),
        }
    }

    /// Encodes one message of a stream, its opening, an item or an answer, within the stream's
    /// frame limit. A held permit or a full class holds the encoding back until a permit or room
    /// frees, holding nothing of the class meanwhile; its owner ends the wait by dropping it, an
    /// initiator with its sender and a responder once the initiator resets the stream. An encoding
    /// that would grow past the limit fails instead of being sent.
    pub fn encode<T: RkyvMessage>(
        &self,
        message: T,
    ) -> impl Future<Output = Result<EncodedMessage, Report<TransportError>>> + Send + use<T> {
        let encoding = message.encode_rkyv(self.executor.clone(), self.class, self.frame_limit);
        async move {
            let (bytes, charge) = encoding.await?;
            Ok(EncodedMessage { bytes, charge })
        }
    }

    /// Validates one encoded message within the decoder's depth bound and decodes it, handing it
    /// over with the charge that covers it. A held permit or a full class holds the decoding back
    /// until a permit or room frees, and the frame it decodes holds no charge meanwhile. The
    /// decoding borrows nothing, so a receive may keep it across the calls that finish it.
    pub fn decode<T: RkyvMessage>(
        &self,
        payload: Vec<u8>,
    ) -> impl Future<Output = Result<ChargedItem<T>, Report<TransportError>>> + Send + use<T> {
        let decoding = T::decode_rkyv(self.executor.clone(), self.class, payload);
        async move {
            let (item, charge) = decoding.await?;
            Ok(ChargedItem { item, charge })
        }
    }
}

/// The frames a caller submits, in the order it submits them.
pub struct DuplexSender<M: InterconnectDuplexRequest> {
    writer: FrameWriter,
    codec: DuplexCodec,
    node: ClusterNodeName,
    _hold: Arc<DuplexHold>,
    item: PhantomData<fn(M::Item)>,
}

impl<M: InterconnectDuplexRequest> DuplexSender<M> {
    /// Submit one frame. Frames arrive at the peer in submission order.
    ///
    /// Returns how many encoded bytes the frame carried, which is what a caller bounding its own
    /// outstanding work counts.
    pub async fn send(&mut self, item: M::Item) -> Result<u64, Report<RequestError>> {
        let encoded = self
            .codec
            .encode(item)
            .await
            .map_err(|error| error.change_context(RequestError::Encode { request: M::NAME }))?;
        let frame = ChargedBytes::from_owned(encoded.bytes, encoded.charge);
        let bytes = u64::try_from(frame.len())
            .assured("supported targets have a pointer width no larger than u64");
        self.writer
            .send_frame(frame, false)
            .await
            .map_err(|error| RequestError::stream_with_cause(error, self.node.clone(), M::NAME))?;
        Ok(bytes)
    }

    /// Stop submitting. The peer finishes the frames it already has and then ends its own
    /// direction.
    pub fn finish(&mut self) -> Result<(), Report<RequestError>> {
        self.writer
            .finish()
            .map_err(|error| RequestError::stream_with_cause(error, self.node.clone(), M::NAME))
    }

    /// When the peer last accepted bytes from this sender.
    ///
    /// The handle keeps reporting after the sender moves to another task, so whoever awaits the
    /// answers can see whether the peer still accepts what is sent.
    pub fn progress(&self) -> DuplexSendProgress {
        self.writer.send_progress.clone()
    }
}

/// The answers a peer produced, in the order it produced them.
pub struct DuplexReceiver<M: InterconnectDuplexRequest> {
    reader: FrameReader,
    codec: DuplexCodec,
    node: ClusterNodeName,
    /// The answer an abandoned receive took off the stream, still decoding.
    decoding: Option<FrameDecoding<M::Response>>,
    _hold: Arc<DuplexHold>,
    response: PhantomData<fn() -> M::Response>,
}

impl<M: InterconnectDuplexRequest> DuplexReceiver<M> {
    /// The next answer, or `None` once the peer ended its direction.
    ///
    /// This waits as long as the stream stays open. A caller with work outstanding owns the
    /// deadline for that work and applies it here, and [`DuplexSender::progress`] tells it whether
    /// the peer still accepts what it sends. It is cancel-safe: an answer a dropped receive took
    /// off the stream, whole or in part, is the next receive's.
    pub async fn next(&mut self) -> Result<Option<M::Response>, Report<RequestError>> {
        if self.decoding.is_none() {
            let frame = self.reader.next_frame().await.map_err(|error| {
                RequestError::stream_with_cause(error, self.node.clone(), M::NAME)
            })?;
            let Some(frame) = frame else {
                return Ok(None);
            };
            let decoding = self.codec.decode::<M::Response>(frame);
            self.decoding = Some(Box::pin(decoding));
        }
        let decoding = self
            .decoding
            .as_mut()
            .verified("the branch above starts a decoding whenever no receive left one");
        let decoded = decoding.await;
        self.decoding = None;
        let ChargedItem {
            item: response,
            charge: _charge,
        } = decoded
            .map_err(|error| error.change_context(RequestError::Decode { request: M::NAME }))?;
        Ok(Some(response))
    }
}

/// The frames one peer sent after it opened a duplex stream.
pub struct DuplexItems<T> {
    reader: FrameReader,
    codec: DuplexCodec,
    request: &'static str,
    /// The frame an abandoned read took off the stream, still decoding.
    decoding: Option<FrameDecoding<T>>,
    item: PhantomData<fn() -> T>,
}

impl<T> DuplexItems<T> {
    pub(crate) fn new(reader: FrameReader, codec: DuplexCodec, request: &'static str) -> Self {
        Self {
            reader,
            codec,
            request,
            decoding: None,
            item: PhantomData,
        }
    }
}

/// One decoded frame and the charge that covers it.
///
/// Dropping it returns the charge, so the class stops accounting for the frame exactly when the
/// caller stops holding it. A caller that keeps decoded frames waiting on slower work holds this
/// for as long as it keeps them, which is what makes that queue visible to the budget that bounds
/// it.
pub struct ChargedItem<T> {
    pub item: T,
    pub charge: Reservation,
}

impl<T: RkyvMessage> DuplexItems<T> {
    /// The next frame and the charge covering it, or `None` once the peer half-closed its
    /// direction. It is cancel-safe: a frame a dropped read took off the stream, whole or in part,
    /// is the next read's.
    pub async fn next(&mut self) -> Result<Option<ChargedItem<T>>, Report<StreamHandlerError>> {
        if self.decoding.is_none() {
            let frame = self
                .reader
                .next_frame()
                .await
                .map_err(StreamHandlerError::with_cause)?;
            let Some(frame) = frame else {
                return Ok(None);
            };
            let decoding = self.codec.decode::<T>(frame);
            self.decoding = Some(Box::pin(decoding));
        }
        let decoding = self
            .decoding
            .as_mut()
            .verified("the branch above starts a decoding whenever no read left one");
        let decoded = decoding.await;
        self.decoding = None;
        let item = decoded.map_err(|error| {
            Report::new(StreamHandlerError::new(format!(
                "{} frame: {error}",
                self.request
            )))
        })?;
        Ok(Some(item))
    }
}

/// A handler-owned sequence of answers, delivered in the order the handler produces them.
pub struct DuplexResponses<T> {
    items: Pin<Box<dyn Stream<Item = Result<T, Report<StreamHandlerError>>> + Send + 'static>>,
}

impl<T> DuplexResponses<T> {
    pub fn new<S>(items: S) -> Self
    where
        S: Stream<Item = Result<T, Report<StreamHandlerError>>> + Send + 'static,
    {
        Self {
            items: Box::pin(items),
        }
    }

    pub(crate) fn into_stream(
        self,
    ) -> Pin<Box<dyn Stream<Item = Result<T, Report<StreamHandlerError>>> + Send + 'static>> {
        self.items
    }
}

impl ClientConnection {
    /// Opens a frame stream at `path` without waiting for the peer to answer the opening.
    pub(super) async fn open_frame_stream(
        &self,
        path: &str,
    ) -> Result<OpeningFrameStream, Report<TransportError>> {
        if self.closed.is_cancelled() {
            return Err(Report::new(TransportError::Closed(
                self.key.endpoint.clone(),
            )));
        }
        let mut sender = self.stream_opener().await?;
        let mut request_url = url::Url::parse("https://localhost/")
            .assured("the fixed HTTPS request base is a valid URL");
        request_url
            .set_host(Some(&self.request_host))
            .map_err(|error| {
                Report::new(error)
                    .change_context(TransportError::InvalidServerName(self.request_host.clone()))
            })?;
        request_url.set_path(path);
        let request = Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(request_url.as_str())
            .body(())
            .map_err(|error| {
                TransportError::with_cause(Report::new(error), TransportError::Http)
            })?;
        let (response, stream) = sender
            .send_request(request, false)
            .map_err(TransportError::from)?;
        Ok(OpeningFrameStream {
            writer: FrameWriter::new(stream),
            response,
        })
    }

    /// Open one ordered bidirectional frame stream. Both directions stay open until their owner
    /// half-closes them, so an idle stream is a live stream, not a stalled request.
    pub(super) async fn open_duplex_prepared(
        &self,
        state: &TransportState,
        path: &str,
        class: PoolClass,
        opening: PreparedFrame,
        end_with_opening: bool,
        deadline: Option<crate::ExchangeDeadline>,
    ) -> Result<OpenedDuplexStream, Report<TransportError>> {
        let operation = async {
            let OpeningFrameStream {
                mut writer,
                response,
            } = self.open_frame_stream(path).await?;
            let response = writer
                .send_opening_prepared(opening, end_with_opening, response)
                .await?;
            let body = state.accepted_frames(class, response).await?;
            Ok(OpenedDuplexStream { writer, body })
        };
        match crate::settings::within(deadline, operation).await {
            Ok(result) => result,
            Err(deadline) => Err(Report::new(TransportError::DeadlinePassed {
                peer: self.key.node_id.clone(),
                deadline,
            })),
        }
    }

    pub(super) async fn open_duplex_raw(
        &self,
        state: &TransportState,
        path: &str,
        class: PoolClass,
        opening: ChargedBytes,
        end_with_opening: bool,
        deadline: Option<crate::ExchangeDeadline>,
    ) -> Result<OpenedDuplexStream, Report<TransportError>> {
        let operation = async {
            let OpeningFrameStream {
                mut writer,
                response,
            } = self.open_frame_stream(path).await?;
            let response = writer
                .send_opening(opening, end_with_opening, response)
                .await?;
            let body = state.accepted_frames(class, response).await?;
            Ok(OpenedDuplexStream { writer, body })
        };
        match crate::settings::within(deadline, operation).await {
            Ok(result) => result,
            Err(deadline) => Err(Report::new(TransportError::DeadlinePassed {
                peer: self.key.node_id.clone(),
                deadline,
            })),
        }
    }
}

impl TransportState {
    /// The frames a peer writes on a stream it accepted, or its refusal of the opening.
    pub(super) async fn accepted_frames(
        &self,
        class: PoolClass,
        response: Response<RecvStream>,
    ) -> Result<RecvStream, Report<TransportError>> {
        let status = response.status();
        if status.is_success() {
            return Ok(response.into_body());
        }
        let declared =
            declared_length(response.headers(), class.control_body_limit(&self.executor))?;
        let message = read_body(
            &self.executor,
            class.charge(),
            declared,
            response.into_body(),
        )
        .await?;
        Err(Report::new(TransportError::RemoteRejected {
            status: status.as_u16(),
            message: String::from_utf8_lossy(message.as_ref()).into_owned(),
        }))
    }

    pub(crate) async fn open_duplex_stream<M: InterconnectDuplexRequest>(
        &self,
        node_id: &ClusterNodeName,
        request: RawDuplexRequest,
    ) -> Result<(DuplexSender<M>, DuplexReceiver<M>), Report<TransportError>> {
        let RawDuplexRequest {
            class,
            subquota,
            body,
            end_with_opening,
            setup,
            admission,
        } = request;
        // A link bound to dialing opens within the connection-setup budget, the liveness of
        // dialing; any other waits for its peer while the peer lives.
        let deadline = match setup {
            Some(setup) => Some(crate::ExchangeDeadline::Protocol(
                Instant::now().checked_add(setup).ok_or_else(|| {
                    TransportError::InvalidOptions {
                        reason: "duplex setup deadline exceeds the monotonic clock range"
                            .to_string(),
                    }
                })?,
            )),
            None => None,
        };
        let lease = self.lease(node_id, class, subquota, deadline).await?;
        let OpenedDuplexStream { writer, body } = lease
            .connection
            .open_duplex_raw(self, DUPLEX_PATH, class, body, end_with_opening, deadline)
            .await?;
        let frame_limit = M::frame_limit(&self.executor);
        let reader = FrameReader::open(&self.executor, class.charge(), frame_limit, body).await?;
        let hold = Arc::new(DuplexHold {
            _lease: lease,
            _admission: admission,
        });
        let codec = DuplexCodec::of::<M>(&self.executor);
        Ok((
            DuplexSender {
                writer,
                codec: codec.clone(),
                node: node_id.clone(),
                _hold: hold.clone(),
                item: PhantomData,
            },
            DuplexReceiver {
                reader,
                codec,
                node: node_id.clone(),
                decoding: None,
                _hold: hold,
                response: PhantomData,
            },
        ))
    }

    pub(super) async fn handle_duplex_request(
        &self,
        peer_node_id: ClusterNodeName,
        peer_advertised_host: String,
        peer_process_epoch: u64,
        class: PoolClass,
        body: RecvStream,
        mut respond: server::SendResponse<Bytes>,
    ) -> Result<(), Report<TransportError>> {
        let frame_limit = class.control_body_limit(&self.executor);
        // The opening's reader, its frame and its decoding each wait for room or a place while the
        // opening holds part of the class, so the peer's reset ends those waits with the stream.
        let receiving = async {
            let mut reader =
                FrameReader::open(&self.executor, class.charge(), frame_limit, body).await?;
            let opening = reader.next_frame().await?;
            Ok::<_, Report<TransportError>>((reader, opening))
        };
        let Some((reader, opening)) = until_reset(&mut respond, receiving).await? else {
            return Ok(());
        };
        let Some(opening) = opening else {
            send_static_error(
                &mut respond,
                StatusCode::BAD_REQUEST,
                "duplex stream ended before its opening frame",
            )
            .await?;
            return Ok(());
        };
        let opening = until_reset(
            &mut respond,
            wire::decode_rkyv_payload::<RequestEnvelope>(&self.executor, class.charge(), opening),
        )
        .await;
        let opening = match opening {
            Ok(Some(opening)) => opening,
            Ok(None) => return Ok(()),
            Err(error) => {
                send_decode_refusal(&mut respond, class, error).await?;
                return Ok(());
            }
        };
        // The handler owns the opening from here, and its own work takes charges of this class, so
        // the opening's charge is given back before it runs. The connection's stream places bound
        // the opening meanwhile.
        let (opening, opening_reservation) = opening.into_parts();
        drop(opening_reservation);
        if opening.class != class {
            send_static_error(&mut respond, StatusCode::FORBIDDEN, "wrong pool class").await?;
            return Ok(());
        }
        let handled = nervix_primitives::select! {
            handled = self.requests.handle_duplex(
                &self.executor,
                peer_node_id,
                peer_advertised_host,
                peer_process_epoch,
                opening,
                reader,
            ) => handled,
            reset = poll_fn(|context| respond.poll_reset(context)) => {
                reset.map_err(TransportError::from)?;
                return Ok(());
            }
        };
        let handled = match handled {
            Ok(handled) => handled,
            Err(error) => {
                send_static_error(&mut respond, error.status(), &error.to_string()).await?;
                return Ok(());
            }
        };
        let (mut responses, _admission) = handled.into_parts();
        let headers = Response::builder()
            .status(StatusCode::OK)
            .version(Version::HTTP_2)
            .body(())
            .map_err(|error| {
                TransportError::with_cause(Report::new(error), TransportError::Http)
            })?;
        let mut writer = FrameWriter::new(
            respond
                .send_response(headers, false)
                .map_err(TransportError::from)?,
        );
        loop {
            nervix_primitives::task::consume_budget().await;
            // An answer whose encoding waits for a permit or for room in a full class keeps that
            // wait inside `responses`. Once the initiator resets the stream no answer can reach it,
            // so the reset ends the wait: the answers are dropped and return their permits and
            // charges.
            let frame = nervix_primitives::select! {
                frame = responses.next() => frame,
                reset = poll_fn(|context| writer.stream.poll_reset(context)) => {
                    reset.map_err(TransportError::from)?;
                    return Ok(());
                }
            };
            let Some(frame) = frame else {
                break;
            };
            let frame = match frame {
                Ok(frame) => frame,
                Err(error) => {
                    writer.stream.send_reset(Reason::INTERNAL_ERROR);
                    return Err(TransportError::with_cause(error, TransportError::Decode));
                }
            };
            writer.send_frame(frame, false).await?;
        }
        writer.finish()?;
        Ok(())
    }
}
