//! Flow-controlled consumption of streamed interconnect responses.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Opening typed response streams, how long a request may wait at its receiver,
//!   response-length enforcement, flow-control release, progress deadlines, and per-chunk memory
//!   admission.
//! - **Depends on.** The authenticated connection lease and bounded execution admission.
//! - **Must not know.** Resource contents, snapshot formats, or runtime graph behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{future::poll_fn, time::Duration};

use bytes::Bytes;
use error_stack::Report;
use futures_util::StreamExt as _;
use h2::{Reason, RecvStream, SendStream, server};
use http::{Request, Response, StatusCode, Version};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{BudgetedBuffer, ChargeReturn, ChargedBytes, Executor, Reservation};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::oneshot;

use super::{
    BODY_CHUNK_BYTES, RawRequest, STREAM_PATH, StreamLease, TransportState, declared_length,
    exchange_reset, read_body_to_decode, send_decode_refusal, send_response, send_static_error,
};
use crate::{
    ExchangeDeadline, PoolClass, RequestError, StreamRequestWait, TransportError,
    observation::TransferDirection,
    request::{
        RequestAdmission, StreamOpeningFailure, StreamPreconditionRefusal, StreamRequestEnvelope,
        StreamingResponse,
    },
    settings::within,
    wire,
};

#[cfg(test)]
mod ended_stream_tests;
#[cfg(test)]
mod send_progress_tests;

/// How long, in nanoseconds, the sender of a stream request still lets it wait for others. A request
/// without this header waits as long as its sender lives.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this header names a field of the current interconnect wire contract"
    )
)]
pub(super) const STREAM_WAIT_HEADER: &str = "x-nervix-stream-wait-nanos";

/// Answers a stream request whose time to wait is over before there is anything to answer it with.
/// The status alone says so, so neither node needs memory for the answer.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this status is an answer of the current interconnect wire contract"
    )
)]
pub(super) const WAIT_OVER_STATUS: StatusCode = StatusCode::REQUEST_TIMEOUT;

/// A bounded, flow-controlled response body. Dropping it cancels the HTTP/2 stream and releases
/// its bulk slot. A bulk stream reuses one reserved copy buffer.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained response stream consumes each admitted chunk under its progress \
                  deadline"
    )
)]
pub struct IncomingByteStream {
    body: RecvStream,
    lease: StreamLease,
    _request_admission: RequestAdmission,
    executor: Executor,
    class: PoolClass,
    node: ClusterNodeName,
    request: &'static str,
    content_length: u64,
    received: u64,
    finished: bool,
    /// What a chunk carried past the bytes [`IncomingByteStream::read_into`] last copied, and how
    /// far into it the stream has been read.
    pending: Option<(Bytes, usize)>,
    /// A whole frame stays backed by the window if its reader cancels a wait for chunk room.
    pending_chunk: Option<Bytes>,
    chunk_room: Option<ChunkRoom>,
    handed_out: Option<(usize, oneshot::Receiver<Reservation>)>,
}

enum ChunkRoom {
    Available(Reservation),
    InUse(ChargeReturn),
}

/// One chunk of a stream that still lies in the stream's receive window, which already pays for
/// it. [`IncomingByteStream::next_received`] hands it out.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the reader of a stream takes each chunk where the receive window holds it"
    )
)]
#[derive(Debug)]
pub struct ReceivedChunk {
    bytes: Bytes,
    window: Option<(Reservation, oneshot::Sender<Reservation>)>,
}

impl ReceivedChunk {
    /// What the chunk holds behind its first `taken` bytes, for a reader that took those, such as a
    /// header, on its own; `None` when the chunk is shorter.
    pub fn behind(mut self, taken: usize) -> Option<Self> {
        if taken > self.bytes.len() {
            return None;
        }
        self.bytes = self.bytes.slice(taken..);
        Some(self)
    }
}

impl AsRef<[u8]> for ReceivedChunk {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for ReceivedChunk {
    fn drop(&mut self) {
        self.bytes = Bytes::new();
        if let Some((window, returned)) = self.window.take() {
            // When the stream has already ended, the charge returns to the node.
            if let Err(window) = returned.send(window) {
                drop(window);
            }
        }
    }
}

pub(crate) struct OutboundByteStreamRequest {
    pub(crate) class: PoolClass,
    pub(crate) name: &'static str,
    pub(crate) body: ChargedBytes,
    pub(crate) admission: RequestAdmission,
    /// The stream the request leased before it encoded its payload.
    pub(crate) lease: StreamLease,
    pub(crate) chunk_room: Option<Reservation>,
    /// Until when the request may wait for others at its receiver, when its caller names a time.
    pub(crate) waits_until: Option<ExchangeDeadline>,
}

impl IncomingByteStream {
    pub fn content_length(&self) -> u64 {
        self.content_length
    }

    pub async fn next_chunk(&mut self) -> Result<Option<ChargedBytes>, Report<RequestError>> {
        self.read_by_chunk()?;
        if self.pending_chunk.is_none() {
            self.pending_chunk = self.next_data().await?;
        }
        let Some(chunk) = self.pending_chunk.as_ref() else {
            return Ok(None);
        };
        let chunk_bytes = u64::try_from(chunk.len())
            .verified("the chunk's length was measured when it was received");
        let reservation = if let Some(ChunkRoom::InUse(returned)) = &mut self.chunk_room {
            let reservation = returned.wait_for_return().await;
            self.chunk_room = None;
            reservation
        } else if let Some(ChunkRoom::Available(reservation)) = self.chunk_room.take() {
            reservation
        } else {
            self.executor
                .reserve(self.class.charge(), chunk_bytes)
                .await
                .map_err(|error| {
                    RequestError::stream_with_cause(error, self.node.clone(), self.request)
                })?
        };
        let chunk = self
            .pending_chunk
            .take()
            .assured("the buffered frame is still present");
        let bytes = chunk.to_vec();
        self.release(chunk.len())?;
        self.lease.state.observations.bulk_transferred(
            self.class,
            TransferDirection::Received,
            chunk_bytes,
        );
        if self.class.grants_bulk_receive_window() {
            let (bytes, returned) = ChargedBytes::from_owned_returning(bytes, reservation);
            self.chunk_room = Some(ChunkRoom::InUse(returned));
            return Ok(Some(bytes));
        }
        Ok(Some(ChargedBytes::from_owned(bytes, reservation)))
    }

    /// The next chunk of the stream as it lies in the receive window, taking no memory for it, so a
    /// reader that passes the bytes on, as to a file, never waits for memory while its sender waits
    /// for it. The chunk keeps the window charged until it is dropped, even if the stream ends
    /// while a storage worker still holds the chunk.
    pub async fn next_received(&mut self) -> Result<Option<ReceivedChunk>, Report<RequestError>> {
        self.read_by_chunk()?;
        let Some(chunk) = self.take_next_frame().await? else {
            return Ok(None);
        };
        let window = self
            .lease
            ._receive_window
            .take()
            .ok_or_else(|| RequestError::Stream {
                node: self.node.clone(),
                request: self.request,
                reason: "reading directly from a bulk window requires a stream with a backed \
                         window"
                    .to_string(),
            })?;
        let (returned, waiter) = oneshot::channel();
        self.handed_out = Some((chunk.len(), waiter));
        self.lease.state.observations.bulk_transferred(
            self.class,
            TransferDirection::Received,
            u64::try_from(chunk.len())
                .verified("the chunk's length was measured when it was received"),
        );
        Ok(Some(ReceivedChunk {
            bytes: chunk,
            window: Some((window, returned)),
        }))
    }

    /// Takes a frame preserved by a cancelled charged read before polling the transport.
    async fn take_next_frame(&mut self) -> Result<Option<Bytes>, Report<RequestError>> {
        match self.pending_chunk.take() {
            Some(chunk) => Ok(Some(chunk)),
            None => self.next_data().await,
        }
    }

    /// Refuses to go on by chunk behind a read that ended inside one.
    fn read_by_chunk(&self) -> Result<(), Report<RequestError>> {
        if self.pending.is_none() {
            return Ok(());
        }
        Err(Report::new(RequestError::Stream {
            node: self.node.clone(),
            request: self.request,
            reason: "a stream read in exact lengths was read by chunk".to_string(),
        }))
    }

    /// Copies exactly `length` bytes of the stream into `buffer`, whose room the caller already
    /// admitted, and takes no memory of its own: every chunk goes from the stream's receive window
    /// straight into the buffer, so the read never waits for memory while its caller holds the
    /// buffer. What a chunk carries past those bytes stays with the stream for the next read.
    pub async fn read_into(
        &mut self,
        buffer: &mut BudgetedBuffer,
        length: usize,
    ) -> Result<(), Report<RequestError>> {
        let mut left = length;
        while left > 0 {
            nervix_primitives::task::consume_budget().await;
            let (chunk, read) = match self.pending.take() {
                Some(pending) => pending,
                None => {
                    let Some(chunk) = self.take_next_frame().await? else {
                        return Err(Report::new(RequestError::Stream {
                            node: self.node.clone(),
                            request: self.request,
                            reason: "the stream ended before the bytes its reader asked for"
                                .to_string(),
                        }));
                    };
                    (chunk, 0)
                }
            };
            let available = chunk
                .len()
                .checked_sub(read)
                .verified("a chunk is never read past its end");
            let piece = available.min(left);
            let end = read
                .checked_add(piece)
                .verified("a piece ends within its chunk");
            buffer
                .try_extend_from_slice(&chunk[read..end])
                .map_err(|error| {
                    RequestError::stream_with_cause(error, self.node.clone(), self.request)
                })?;
            left = left
                .checked_sub(piece)
                .verified("a piece is no longer than what is left");
            if end == chunk.len() {
                self.release(chunk.len())?;
                self.lease.state.observations.bulk_transferred(
                    self.class,
                    TransferDirection::Received,
                    u64::try_from(chunk.len())
                        .verified("the chunk's length was measured when it was received"),
                );
            } else {
                self.pending = Some((chunk, end));
            }
        }
        Ok(())
    }

    /// Whether the stream ends where its reader is, with no byte left unread; a stream that
    /// carries more is not consumed further.
    pub async fn ends(&mut self) -> Result<bool, Report<RequestError>> {
        if self.pending.is_some() || self.pending_chunk.is_some() {
            return Ok(false);
        }
        match self.next_data().await? {
            None => Ok(true),
            Some(chunk) => {
                self.pending = Some((chunk, 0));
                Ok(false)
            }
        }
    }

    /// Closes the connection the stream arrives over, as a link that breaks while the stream is on
    /// its way does, and returns once it has closed. What the receive window already holds is
    /// still read, so only a stream longer than that is cut.
    #[cfg(feature = "testing")]
    pub async fn break_link_for_test(&self) {
        self.lease.break_link_for_test().await;
    }

    /// Gives `bytes` of the stream's receive window back once they are consumed.
    fn release(&mut self, bytes: usize) -> Result<(), Report<RequestError>> {
        self.body
            .flow_control()
            .release_capacity(bytes)
            .map_err(|error| {
                RequestError::stream_with_cause(Report::new(error), self.node.clone(), self.request)
            })
    }

    /// The next chunk the stream received, checked against its bounds and counted, with its
    /// receive-window capacity not yet given back; `None` once the stream ended. A chunk handed out
    /// before it gives its part of the window back.
    async fn next_data(&mut self) -> Result<Option<Bytes>, Report<RequestError>> {
        if let Some((length, returned)) = &mut self.handed_out {
            let window = returned
                .await
                .assured("the received chunk returns its window");
            let length = *length;
            self.handed_out = None;
            self.lease._receive_window = Some(window);
            self.release(length)?;
        }
        if self.finished {
            return Ok(None);
        }
        // The stream waits for its producer for as long as the connection under it lives: a
        // producer that is slow costs latency, and a connection that dies fails the stream.
        let Some(next) = self.body.data().await else {
            self.finished = true;
            if self.received != self.content_length {
                return Err(Report::new(RequestError::StreamLengthMismatch {
                    node: self.node.clone(),
                    request: self.request,
                    declared: self.content_length,
                    received: self.received,
                }));
            }
            return Ok(None);
        };
        let chunk = match next {
            Ok(chunk) => chunk,
            Err(error) => {
                self.finished = true;
                return Err(RequestError::one_way_stream_with_cause(
                    Report::new(TransportError::from(error)),
                    self.node.clone(),
                    self.request,
                ));
            }
        };
        if chunk.is_empty() {
            self.finished = true;
            if !self.body.is_end_stream() {
                return Err(Report::new(RequestError::Stream {
                    node: self.node.clone(),
                    request: self.request,
                    reason: "received an empty non-terminal response chunk".to_string(),
                }));
            }
            if self.received != self.content_length {
                return Err(Report::new(RequestError::StreamLengthMismatch {
                    node: self.node.clone(),
                    request: self.request,
                    declared: self.content_length,
                    received: self.received,
                }));
            }
            return Ok(None);
        }
        let chunk_bytes = u64::try_from(chunk.len()).map_err(|error| {
            RequestError::stream_with_cause(Report::new(error), self.node.clone(), self.request)
        })?;
        let limit = self
            .lease
            .state
            .local_receive_bounds()
            .bulk_chunk_bytes
            .get();
        if chunk_bytes > limit {
            self.finished = true;
            return Err(Report::new(RequestError::StreamChunkBound {
                node: self.node.clone(),
                request: self.request,
                received: chunk_bytes,
                limit,
            }));
        }
        let received = self.received.checked_add(chunk_bytes).ok_or_else(|| {
            Report::new(RequestError::Stream {
                node: self.node.clone(),
                request: self.request,
                reason: "received byte count overflowed".to_string(),
            })
        })?;
        if received > self.content_length {
            self.finished = true;
            return Err(Report::new(RequestError::StreamLengthMismatch {
                node: self.node.clone(),
                request: self.request,
                declared: self.content_length,
                received,
            }));
        }
        self.received = received;
        Ok(Some(chunk))
    }
}

impl TransportState {
    pub(super) async fn handle_stream_request(
        &self,
        peer_node_id: ClusterNodeName,
        peer_advertised_host: String,
        peer_process_epoch: u64,
        class: PoolClass,
        request: Request<RecvStream>,
        mut respond: server::SendResponse<Bytes>,
    ) -> Result<(), Report<TransportError>> {
        // The time its sender gives the request runs from here, so a request that waits for room to
        // be read uses it up as one that waits in its handler does.
        let wait = named_wait(&request)?;
        let declared =
            declared_length(request.headers(), class.control_body_limit(&self.executor))?;
        let reading = self.read_stream_request(class, declared, request.into_body());
        let reading = within(wait.map(StreamRequestWait::deadline), reading);
        let read = nervix_primitives::select! {
            read = reading => read,
            reset = exchange_reset(&mut respond) => return reset,
        };
        let decoded = match read {
            Ok(Ok(decoded)) => decoded,
            Ok(Err(error)) => {
                send_decode_refusal(&mut respond, class, error).await?;
                return Ok(());
            }
            // The rest of the request is dropped unread, which its sender expects of an answer
            // that comes before all of it is sent.
            Err(_) => return send_response(respond, WAIT_OVER_STATUS, None).await,
        };
        // The handler owns the request from here, and its own work takes charges of this class, so
        // the request's charge is given back before it runs: no handler waits for room behind the
        // request it serves. The connection's stream places bound the request meanwhile.
        let (request, reservation) = decoded.into_parts();
        drop(reservation);
        let receive = match self.targets.load().get(&peer_node_id) {
            Some(target) => match target.pool.capabilities.receive_bounds() {
                Some(committed) => committed.intersection(request.receive),
                None => request.receive,
            },
            None => request.receive,
        };
        let request = request.request;
        if request.class != class {
            send_static_error(&mut respond, StatusCode::FORBIDDEN, "wrong pool class").await?;
            return Ok(());
        }
        let handled = nervix_primitives::select! {
            handled = self.requests.handle_stream(
                &self.executor,
                peer_node_id,
                peer_advertised_host,
                peer_process_epoch,
                wait,
                request,
            ) => handled,
            reset = poll_fn(|context| respond.poll_reset(context)) => {
                reset.map_err(TransportError::from)?;
                return Ok(());
            }
        };
        let handled = match handled {
            Ok(handled) => handled,
            Err(StreamOpeningFailure::Operation { kind, report }) => {
                super::body::send_operation_error(&mut respond, kind, &format!("{report:#}"))
                    .await?;
                return Ok(());
            }
            Err(StreamOpeningFailure::Request(error)) => {
                send_static_error(&mut respond, error.status(), &error.to_string()).await?;
                return Ok(());
            }
            Err(StreamOpeningFailure::WaitOver) => {
                return send_response(respond, WAIT_OVER_STATUS, None).await;
            }
        };
        let (response, _admission) = handled.into_parts();
        self.send_streaming_response(class, respond, response, receive.bulk_chunk_bytes)
            .await
    }

    /// Read one stream request of `declared` bytes and decode it, under one charge of `class`.
    async fn read_stream_request(
        &self,
        class: PoolClass,
        declared: u64,
        body: RecvStream,
    ) -> Result<wire::Decoded<StreamRequestEnvelope>, Report<TransportError>> {
        let received = read_body_to_decode(&self.executor, class.charge(), declared, body).await?;
        wire::decode_rkyv_within(&self.executor, received.bytes, received.decoding).await
    }

    pub(crate) async fn open_byte_stream(
        &self,
        node_id: &ClusterNodeName,
        request: OutboundByteStreamRequest,
    ) -> Result<IncomingByteStream, Report<TransportError>> {
        let OutboundByteStreamRequest {
            class,
            name,
            body,
            admission,
            lease,
            chunk_room,
            waits_until,
        } = request;
        let (body, content_length) = lease
            .connection
            .request_stream_raw(
                self,
                RawRequest {
                    path: STREAM_PATH,
                    body: Some(body),
                    response_class: class,
                    response_limit: class.control_body_limit(&self.executor),
                    // Only the liveness of the peer and its connection ends an opening that has
                    // been sent. A receiver that has nothing to answer with when the request's time
                    // to wait is over says so itself.
                    deadline: None,
                    headers: &[],
                },
                waits_until,
            )
            .await
            .map_err(StreamPreconditionRefusal::attach)?;
        Ok(IncomingByteStream {
            body,
            lease,
            _request_admission: admission,
            executor: self.executor.clone(),
            class,
            node: node_id.clone(),
            request: name,
            content_length,
            received: 0,
            finished: false,
            pending: None,
            pending_chunk: None,
            chunk_room: chunk_room.map(ChunkRoom::Available),
            handed_out: None,
        })
    }
}

/// How long the sender of `request` lets it wait for others here, counted from now, when it names a
/// time.
fn named_wait(
    request: &Request<RecvStream>,
) -> Result<Option<StreamRequestWait>, Report<TransportError>> {
    let Some(value) = request.headers().get(STREAM_WAIT_HEADER) else {
        return Ok(None);
    };
    let nanos = value
        .to_str()
        .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Decode))?
        .parse::<u64>()
        .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Decode))?;
    let wait = StreamRequestWait::beginning(Duration::from_nanos(nanos)).ok_or_else(|| {
        Report::new(TransportError::Decode(
            "the request may wait longer than the clock can tell".to_string(),
        ))
    })?;
    Ok(Some(wait))
}

/// What is left until `waits_until`, as [`STREAM_WAIT_HEADER`] names it.
pub(super) fn named_wait_nanos(
    waits_until: ExchangeDeadline,
) -> Result<u64, Report<TransportError>> {
    u64::try_from(waits_until.remaining().as_nanos())
        .map_err(|error| TransportError::with_cause(Report::new(error), TransportError::Encode))
}

/// Writes one streamed chunk as the reader's flow-control window admits it.
///
/// A reader that grants no capacity is applying backpressure: the chunk waits for it for as long
/// as the connection under the stream lives, and a connection that dies fails the stream.
async fn send_stream_chunk(
    stream: &mut SendStream<Bytes>,
    body: ChargedBytes,
    chunk_limit: std::num::NonZeroU64,
) -> Result<(), Report<TransportError>> {
    let mut offset = 0;
    while offset < body.len() {
        nervix_primitives::task::consume_budget().await;
        let remaining = body
            .len()
            .checked_sub(offset)
            .verified("the send offset never advances beyond the streamed chunk");
        let chunk_limit = usize::try_from(chunk_limit.get()).unwrap_or(usize::MAX);
        let wanted = remaining.min(BODY_CHUNK_BYTES).min(chunk_limit);
        stream.reserve_capacity(wanted);
        let assigned = granted_send_capacity(stream).await?;
        let ready = assigned.min(wanted);
        let end = offset
            .checked_add(ready)
            .verified("assigned capacity is bounded by the remaining streamed chunk");
        let chunk = body
            .slice(offset, end)
            .verified("the streamed chunk bounds were checked against its body");
        offset = end;
        stream
            .send_data(Bytes::from_owner(chunk), false)
            .map_err(TransportError::from)?;
    }
    stream.reserve_capacity(0);
    Ok(())
}

/// The next nonzero send capacity the reader grants `stream`. A notification of zero capacity is
/// no progress, so the wait continues through it.
async fn granted_send_capacity(
    stream: &mut SendStream<Bytes>,
) -> Result<usize, Report<TransportError>> {
    loop {
        let assigned = poll_fn(|context| stream.poll_capacity(context))
            .await
            .ok_or_else(|| {
                TransportError::Decode(
                    "HTTP/2 stream closed while assigning send capacity".to_string(),
                )
            })?
            .map_err(TransportError::from)?;
        if assigned > 0 {
            return Ok(assigned);
        }
        nervix_primitives::task::consume_budget().await;
    }
}

impl TransportState {
    /// Write one streamed response body, counting each chunk as it leaves so a long transfer is
    /// observable while it is running rather than only once it completes.
    async fn send_streaming_response(
        &self,
        class: PoolClass,
        mut respond: server::SendResponse<Bytes>,
        mut response: StreamingResponse,
        chunk_limit: std::num::NonZeroU64,
    ) -> Result<(), Report<TransportError>> {
        let headers = Response::builder()
            .status(StatusCode::OK)
            .version(Version::HTTP_2)
            .header(http::header::CONTENT_LENGTH, response.content_length)
            .body(())
            .map_err(|error| {
                TransportError::with_cause(Report::new(error), TransportError::Http)
            })?;
        let mut stream = respond
            .send_response(headers, false)
            .map_err(TransportError::from)?;
        let mut sent = 0_u64;
        loop {
            nervix_primitives::task::consume_budget().await;
            // The producer is this node's own handler: one that is slow costs its reader latency.
            let Some(chunk) = response.chunks.next().await else {
                break;
            };
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    stream.send_reset(Reason::INTERNAL_ERROR);
                    return Err(TransportError::with_cause(error, TransportError::Decode));
                }
            };
            if chunk.is_empty() {
                stream.send_reset(Reason::INTERNAL_ERROR);
                return Err(Report::new(TransportError::Decode(
                    "stream producer yielded an empty chunk".to_string(),
                )));
            }
            let chunk_bytes = u64::try_from(chunk.len()).map_err(|error| {
                TransportError::with_cause(Report::new(error), TransportError::Decode)
            })?;
            sent = sent.checked_add(chunk_bytes).ok_or_else(|| {
                TransportError::Decode("streamed response byte count overflowed".to_string())
            })?;
            if sent > response.content_length {
                stream.send_reset(Reason::INTERNAL_ERROR);
                return Err(Report::new(TransportError::Decode(
                    "stream producer exceeded its declared content length".to_string(),
                )));
            }
            send_stream_chunk(&mut stream, chunk, chunk_limit).await?;
            self.observations
                .bulk_transferred(class, TransferDirection::Sent, chunk_bytes);
        }
        if sent != response.content_length {
            stream.send_reset(Reason::INTERNAL_ERROR);
            return Err(Report::new(TransportError::Decode(format!(
                "stream producer declared {} bytes but produced {sent}",
                response.content_length
            ))));
        }
        stream
            .send_data(Bytes::new(), true)
            .map_err(TransportError::from)?;
        Ok(())
    }
}
