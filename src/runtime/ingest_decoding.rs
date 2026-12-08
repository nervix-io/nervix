//! Decoding the payloads of one batch into an ingest group, piece by piece.
//!
//! Layer: data plane.
//!
//! - **Owns.** The order in which a batch's payloads are decoded, the room each job of a payload's
//!   decoding has in the open ingest group, what the batch's payloads read so far, from which their
//!   pieces are sized, and the events its caller turns into acceptance, group execution and decode
//!   rejections; the testing hold before a payload's value.
//! - **Depends on.** The codec layer's payload decoding, the ingest group's record builder and the
//!   bounded executor.
//! - **Must not know.** Transports, acknowledgement trees or quiesce decisions, which its callers
//!   own.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data-plane boundary declared above")
)]

use std::collections::VecDeque;

use bytes::Bytes;
use error_stack::Report;
use nervix_execution::{ExecutionError, Executor};

use super::*;
use crate::runtime_schema::{
    ChargedSet, DecodingStopped, PayloadDecoding, PayloadSource, PieceHistory, SetEnd, SetLimit,
    SourcedStop,
};

/// The bytes of one payload of a batch, which stay in place for as long as the payload is decoded.
pub(in crate::runtime) enum BatchPayload<'p> {
    /// Bytes the transport lends for as long as the batch is decoded.
    Lent(&'p [u8]),
    /// Bytes the host keeps itself, such as a payload a quiesce buffer retained, shared rather than
    /// copied.
    Kept(Bytes),
}

impl BatchPayload<'_> {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Lent(bytes) => bytes,
            Self::Kept(bytes) => bytes,
        }
    }

    /// The bytes of this payload, which its codec refused, when `kept` keeps them: a lent payload
    /// is copied and a kept one shared.
    fn refused(&self, kept: RefusedPayloadBytes) -> Option<Bytes> {
        match kept {
            RefusedPayloadBytes::Discard => None,
            RefusedPayloadBytes::Keep => match self {
                Self::Lent(bytes) => Some(Bytes::copy_from_slice(bytes)),
                Self::Kept(bytes) => Some(bytes.clone()),
            },
        }
    }
}

/// What decoding a batch's payloads did next, in payload order. Every payload is named by its
/// zero-based position in the batch.
#[derive(Debug)]
pub(in crate::runtime) enum DecodeEvent {
    /// `messages` messages of the payload at `payload` were appended to the open group's builder.
    /// The caller accepts them with the payload's metadata row and a share of its acknowledgement.
    Run { payload: usize, messages: usize },
    /// The payload at `payload` was read to its end.
    Ended { payload: usize },
    /// The payload at `payload` failed after the messages accepted before the failure, if any. The
    /// caller consumes it as a decode rejection, with the payload's `bytes` when the batch keeps
    /// them for its ingestor's own arms.
    Failed {
        payload: usize,
        ran: bool,
        report: Report<CodecError>,
        bytes: Option<Bytes>,
    },
    /// The open group reached its row bound. The caller accepts what it decoded and executes the
    /// group before it asks for the next event.
    GroupFull,
    /// Every payload of the batch was decoded.
    Finished,
}

/// The node's bounded execution stopped a payload's decoding before it judged the payload.
#[derive(Debug, Error)]
#[error("the node's bounded execution did not unfold the payload")]
pub(in crate::runtime) struct UnfoldingNotAdmitted;

/// The payload of a batch being decoded.
struct PayloadInProgress<'p> {
    payload: usize,
    bytes: BatchPayload<'p>,
    /// The payload's decoding, in place between its jobs. A job that panicked takes it.
    decoding: Option<PayloadDecoding>,
    /// Whether any of the payload's messages was accepted.
    ran: bool,
}

/// The payloads of one batch, decoded into an ingest group piece by piece.
///
/// Each job of a payload's decoding reads the piece of the payload its room in the open group
/// needs, and every message it produced is appended, and its charge given back, before the next
/// event: between events the batch holds no memory of its own, so its caller may wait for anything
/// meanwhile. A group that reaches its row bound is executed before decoding goes on, so a
/// payload's messages move on in groups of the normal size while the rest of the payload is still
/// to be read, and one payload's messages may span several groups.
pub(in crate::runtime) struct BatchDecoding<'p> {
    codec: Arc<CompiledCodec>,
    waiting: VecDeque<(usize, BatchPayload<'p>)>,
    current: Option<PayloadInProgress<'p>>,
    events: VecDeque<DecodeEvent>,
    /// Whether the codec reads a payload in pieces, so the batch's messages move on as they are
    /// decoded.
    in_pieces: bool,
    /// The rows at which the open group is executed while the batch is decoded: the normal bound
    /// for a codec that reads a payload in pieces, and none for one that reads it whole.
    row_bound: usize,
    /// What the batch's payloads read so far, from which each piece is sized.
    history: PieceHistory,
    /// Whether a payload the codec refuses keeps its bytes for its ingestor's own arms.
    refused_bytes: RefusedPayloadBytes,
}

impl<'p> BatchDecoding<'p> {
    /// Decodes `payloads` through `codec` into groups that close at `row_bound` rows when `codec`
    /// reads a payload in pieces. A codec that reads a payload whole keeps the batch's messages in
    /// their group, as it always did, and its caller closes the group after the batch. A payload the
    /// codec refuses keeps its bytes as `refused_bytes` says.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies an iterator over the batch's lent or kept payload bytes"
        )
    )]
    pub(in crate::runtime) fn new(
        codec: &Arc<CompiledCodec>,
        payloads: impl IntoIterator<Item = BatchPayload<'p>>,
        row_bound: usize,
        refused_bytes: RefusedPayloadBytes,
    ) -> Self {
        let in_pieces = codec.decodes_in_pieces();
        Self {
            codec: codec.clone(),
            waiting: payloads.into_iter().enumerate().collect(),
            current: None,
            events: VecDeque::new(),
            in_pieces,
            row_bound: if in_pieces {
                row_bound.max(1)
            } else {
                usize::MAX
            },
            history: PieceHistory::default(),
            refused_bytes,
        }
    }

    /// Whether the batch is work in motion once `event` happened, so its caller accepts what it
    /// decoded and no newer quiesce decision decides it again: a batch read in pieces from its
    /// first run of messages, whose messages move on as they are decoded, and a batch read whole
    /// once every payload of it is decoded, as such a batch always was.
    pub(in crate::runtime) fn in_motion_after(&self, event: &DecodeEvent) -> bool {
        match event {
            DecodeEvent::Finished => true,
            DecodeEvent::Run { .. } | DecodeEvent::GroupFull => self.in_pieces,
            DecodeEvent::Ended { .. } | DecodeEvent::Failed { .. } => false,
        }
    }

    /// The next event of the batch.
    ///
    /// Every job of a payload waits behind the node's data-path semaphore, holding nothing while it
    /// waits for memory. The wait ends with a refusal only once the node's bounded execution admits
    /// no more work, which judged nothing of the payload in progress.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host decodes admitted payloads into their ingest group"
        )
    )]
    pub(in crate::runtime) async fn next(
        &mut self,
        runtime: &Runtime,
        collector: &mut IngestRouteCollector,
    ) -> Result<DecodeEvent, Report<UnfoldingNotAdmitted>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(event) = self.events.pop_front() {
                return Ok(event);
            }
            let held = collector.decoded_rows();
            if held >= self.row_bound {
                return Ok(DecodeEvent::GroupFull);
            }
            let room = self
                .row_bound
                .checked_sub(held)
                .verified("the open group holds fewer rows than its bound, as checked above");
            if self.current.is_some() {
                self.advance(runtime, collector, room).await?;
                continue;
            }
            let Some((payload, next)) = self.waiting.pop_front() else {
                return Ok(DecodeEvent::Finished);
            };
            self.start(collector, payload, next);
        }
    }

    /// Starts decoding the payload at `payload`. A schemaful codec decodes it here, as the one
    /// message it holds.
    fn start(
        &mut self,
        collector: &mut IngestRouteCollector,
        payload: usize,
        bytes: BatchPayload<'p>,
    ) {
        if !self.codec.transforms_on_ingestion() {
            let decoded = collector.decode_schemaful(&self.codec, bytes.bytes());
            match decoded {
                Ok(()) => {
                    self.events.push_back(DecodeEvent::Run {
                        payload,
                        messages: 1,
                    });
                    self.events.push_back(DecodeEvent::Ended { payload });
                }
                Err(report) => {
                    let bytes = bytes.refused(self.refused_bytes);
                    self.events.push_back(DecodeEvent::Failed {
                        payload,
                        ran: false,
                        report,
                        bytes,
                    });
                }
            }
            return;
        }
        match PayloadDecoding::new(&self.codec, bytes.bytes().len(), self.history) {
            Ok(decoding) => {
                self.current = Some(PayloadInProgress {
                    payload,
                    bytes,
                    decoding: Some(decoding),
                    ran: false,
                });
            }
            Err(report) => {
                let bytes = bytes.refused(self.refused_bytes);
                self.events.push_back(DecodeEvent::Failed {
                    payload,
                    ran: false,
                    report,
                    bytes,
                });
            }
        }
    }

    /// Runs the next job of the payload in progress, appends every message it produced to the open
    /// group with `room` rows left, and gives the job's charge back.
    async fn advance(
        &mut self,
        runtime: &Runtime,
        collector: &mut IngestRouteCollector,
        room: usize,
    ) -> Result<(), Report<UnfoldingNotAdmitted>> {
        let limit = self.limit(runtime, room).await;
        let current = self
            .current
            .as_mut()
            .verified("the caller advances only a payload in progress");
        let next = PayloadDecoding::next_set(
            runtime.executor(),
            &mut current.decoding,
            current.bytes.bytes(),
            limit,
        )
        .await;
        let ChargedSet { mut set, charge } = match next {
            Ok(charged) => charged,
            Err(stopped) => {
                let report = stopped_decoding(&self.codec, stopped)?;
                let payload = current.payload;
                let ran = current.ran;
                let bytes = current.bytes.refused(self.refused_bytes);
                self.finish_payload();
                self.events.push_back(DecodeEvent::Failed {
                    payload,
                    ran,
                    report,
                    bytes,
                });
                return Ok(());
            }
        };
        let (messages, failed) = if set.is_whole() {
            match collector.append_whole_set(&self.codec, &mut set) {
                Ok(messages) => (messages, None),
                Err(report) => (0, Some(report)),
            }
        } else {
            let appended = collector.append_set(&self.codec, &mut set);
            (appended.messages, appended.failed)
        };
        // Every message of the job is appended, so the charge that held them goes back.
        drop(charge);
        let payload = current.payload;
        if messages > 0 {
            self.events
                .push_back(DecodeEvent::Run { payload, messages });
            current.ran = true;
        }
        let ran = current.ran;
        let failure = match failed {
            Some(report) => Some(report),
            None => match set.into_end() {
                SetEnd::More => return Ok(()),
                SetEnd::Ended => None,
                SetEnd::Failed(report) => Some(report),
            },
        };
        let event = match failure {
            Some(report) => DecodeEvent::Failed {
                payload,
                ran,
                report,
                bytes: current.bytes.refused(self.refused_bytes),
            },
            None => DecodeEvent::Ended { payload },
        };
        self.finish_payload();
        self.events.push_back(event);
        Ok(())
    }

    /// Ends the payload in progress, keeping what its pieces read for the batch's next payload.
    fn finish_payload(&mut self) {
        let Some(current) = self.current.take() else {
            return;
        };
        if let Some(decoding) = current.decoding {
            self.history = decoding.history();
        }
    }

    /// How far the next job of the payload in progress goes: as many messages as the open group
    /// has room for, and, in a test that holds the decoding through this batch's codec before a
    /// value, not past that value, which waits for the test once every value before it was
    /// decoded.
    async fn limit(&self, runtime: &Runtime, room: usize) -> SetLimit {
        let fault_injection = &runtime.inner.fault_injection;
        let Some(position) = fault_injection.payload_decoding_hold(&self.codec.name) else {
            return SetLimit {
                messages: room,
                before_position: None,
            };
        };
        let next_position = match self.current.as_ref() {
            Some(PayloadInProgress {
                decoding: Some(decoding),
                ..
            }) => Some(decoding.next_position()),
            _ => None,
        };
        if next_position == Some(position) {
            fault_injection
                .hold_payload_decoding_if_armed(&self.codec.name)
                .await;
            return SetLimit {
                messages: room,
                before_position: None,
            };
        }
        SetLimit {
            messages: room,
            before_position: Some(position),
        }
    }
}

/// What a payload's decoding that produced no set means: a job that panicked judged the payload,
/// which fails at the codec, and anything else is the node's bounded execution admitting no more
/// work, which judged nothing.
pub(in crate::runtime) fn stopped_decoding(
    codec: &CompiledCodec,
    stopped: DecodingStopped,
) -> Result<Report<CodecError>, Report<UnfoldingNotAdmitted>> {
    match stopped {
        DecodingStopped::Execution(report) => {
            if let ExecutionError::JobPanicked { .. } = report.current_context() {
                return Ok(codec.unfolding_panicked(report));
            }
            Err(report.change_context(UnfoldingNotAdmitted))
        }
        DecodingStopped::Admission(report) => Err(report.change_context(UnfoldingNotAdmitted)),
        DecodingStopped::Cancelled => Err(Report::new(UnfoldingNotAdmitted)),
    }
}

/// Why a payload decoded whole was not decoded.
#[derive(Debug)]
pub(in crate::runtime) enum PayloadDecodeFailure {
    /// The codec refused the payload, at the place its report names.
    Codec(Report<CodecError>),
    /// The node's bounded execution stopped the decoding before it judged the payload.
    NotAdmitted(Report<UnfoldingNotAdmitted>),
}

/// Why a payload unfolded whole from a [`PayloadSource`] was not decoded.
#[derive(Debug)]
pub(in crate::runtime) enum SourcedDecodeFailure<E> {
    /// The payload was not decoded, as [`PayloadDecodeFailure`] says.
    Decode(PayloadDecodeFailure),
    /// The source could not read a piece of the payload.
    Source(E),
}

impl<E> SourcedDecodeFailure<E> {
    fn codec(report: Report<CodecError>) -> Self {
        Self::Decode(PayloadDecodeFailure::Codec(report))
    }
}

/// Decodes all of `payload` into `builder`, every message of it, and answers how many messages it
/// decoded into, for a reader that keeps a payload's messages only with all of its others, such as
/// a lookup reading its file line by line. Each job of an unfolding waits behind the node's
/// data-path semaphore, holding nothing while it waits for memory.
pub(in crate::runtime) async fn decode_whole_payload(
    executor: &Executor,
    codec: &Arc<CompiledCodec>,
    payload: &[u8],
    decoder: &mut JsonDecoder,
    builder: &mut RuntimeRecordBatchBuilder,
) -> Result<usize, PayloadDecodeFailure> {
    if !codec.transforms_on_ingestion() {
        decode_with_codec(codec, payload, decoder, builder).map_err(PayloadDecodeFailure::Codec)?;
        return Ok(1);
    }
    let mut source = payload;
    let unfolded = unfold_whole_payload(executor, codec, &mut source, payload.len(), builder).await;
    match unfolded {
        Ok(messages) => Ok(messages),
        Err(SourcedDecodeFailure::Decode(failure)) => Err(failure),
        Err(SourcedDecodeFailure::Source(never)) => match never {},
    }
}

/// Unfolds all of a payload of `payload_bytes` bytes, read from `source`, through the ON INGESTION
/// program of `codec` into `builder`, every message of it, and answers how many messages it
/// unfolded into. Each job waits behind the node's data-path semaphore, holding nothing while it
/// waits for memory, and reads its piece of the payload only once its charge covers it.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the caller supplies the source the payload's pieces are read from")
)]
pub(in crate::runtime) async fn unfold_whole_payload<S: PayloadSource>(
    executor: &Executor,
    codec: &Arc<CompiledCodec>,
    source: &mut S,
    payload_bytes: usize,
    builder: &mut RuntimeRecordBatchBuilder,
) -> Result<usize, SourcedDecodeFailure<S::Error>> {
    let decoding = PayloadDecoding::new(codec, payload_bytes, PieceHistory::default())
        .map_err(SourcedDecodeFailure::codec)?;
    let mut decoding = Some(decoding);
    let mut messages = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        let limit = SetLimit {
            messages: usize::MAX,
            before_position: None,
        };
        let next = PayloadDecoding::next_set_from(executor, &mut decoding, source, limit).await;
        let ChargedSet { mut set, charge } = match next {
            Ok(charged) => charged,
            Err(SourcedStop::Source(error)) => return Err(SourcedDecodeFailure::Source(error)),
            Err(SourcedStop::Decoding(stopped)) => {
                return match stopped_decoding(codec, stopped) {
                    Ok(report) => Err(SourcedDecodeFailure::codec(report)),
                    Err(refusal) => Err(SourcedDecodeFailure::Decode(
                        PayloadDecodeFailure::NotAdmitted(refusal),
                    )),
                };
            }
        };
        let appended = if set.is_whole() {
            set.append_whole_to(codec, builder)
                .map_err(SourcedDecodeFailure::codec)?
        } else {
            let appended = set.append_to(codec, builder);
            if let Some(failed) = appended.failed {
                return Err(SourcedDecodeFailure::codec(failed));
            }
            appended.messages
        };
        drop(charge);
        messages = messages
            .checked_add(appended)
            .assured("a payload unfolds into fewer messages than memory has bytes");
        match set.into_end() {
            SetEnd::More => {}
            SetEnd::Ended => return Ok(messages),
            SetEnd::Failed(failed) => return Err(SourcedDecodeFailure::codec(failed)),
        }
    }
}
