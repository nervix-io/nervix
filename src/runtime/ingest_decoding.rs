//! Decoding the payloads of one batch into an ingest group, piece by piece.
//!
//! Layer: data plane.
//!
//! - **Owns.** The order in which a batch's payloads are decoded, the room each job of a payload's
//!   decoding has in the open ingest group, what the batch's payloads read so far, from which their
//!   pieces are sized, and the events its caller turns into acceptance, group execution and decode
//!   rejections; the testing hold before a payload's value; and the bytes of a payload decoded as
//!   it arrives that arrived and were not read yet.
//! - **Depends on.** The codec layer's payload decoding, the ingest group's record builder and the
//!   bounded executor.
//! - **Must not know.** Transports, acknowledgement trees or quiesce decisions, which its callers
//!   own.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data-plane boundary declared above")
)]

use std::collections::VecDeque;

use bytes::{Buf as _, Bytes, BytesMut};
use error_stack::Report;
use nervix_execution::{AdmissionError, DataKind, ExecutionError, Executor};

use super::*;
use crate::runtime_schema::{
    ChargedSet, DecodingStopped, FailedValue, PayloadDecoding, PayloadSource, PieceHistory, SetEnd,
    SetLimit, SourcedStop, ValueBytes, ValueLimit,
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

    /// The bytes of the `value` of this payload its codec refused, when `kept` keeps them: a lent
    /// payload's are copied and a kept one's shared.
    fn refused(&self, kept: RefusedPayloadBytes, value: ValueBytes) -> Option<Bytes> {
        match kept {
            RefusedPayloadBytes::Discard => None,
            RefusedPayloadBytes::Keep => match self {
                Self::Lent(bytes) => Some(Bytes::copy_from_slice(value.of(bytes))),
                Self::Kept(bytes) => Some(bytes.slice_ref(value.of(bytes))),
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
    /// caller consumes it as a decode rejection, with the `bytes` of the value that failed when the
    /// batch keeps them for its ingestor's own arms: the whole payload of a codec that needs its
    /// whole text.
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
    /// The most bytes one value of a payload read value by value may take, when the statement
    /// that reads the payloads bounds it.
    value_limit: Option<ValueLimit>,
    /// The kind of work the decoding reserves in the node's total: new work from a source, unless
    /// its caller already holds the payloads' room.
    kind: DataKind,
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
            value_limit: None,
            kind: DataKind::Source,
        }
    }

    /// Reserves the decoding of every payload as `kind`. A source's read decodes as new work from
    /// a source, which holds the source back while Data has no room. A payload the node already
    /// admitted, whose room its caller holds, such as an endpoint request's body, decodes as
    /// accepted work, so it never waits behind sources while it holds that room.
    pub(in crate::runtime) fn reserving_as(mut self, kind: DataKind) -> Self {
        self.kind = kind;
        self
    }

    /// Bounds every value of each payload a codec reads value by value by `limit`: a larger value
    /// fails its payload at that value.
    pub(in crate::runtime) fn with_value_limit(mut self, limit: Option<ValueLimit>) -> Self {
        self.value_limit = limit;
        self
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
            if self.codec.transforms_on_ingestion() {
                self.start(collector, payload, next);
                continue;
            }
            // A schemaful payload is decoded at once, as the one message it holds. Its decoding
            // first reserves the payload's bytes in the node's total, holding nothing while it
            // waits, as an unfolding does for each piece it reads: a source's read waits here while
            // Data has no room, which holds the source back.
            let payload_bytes: u64 = next.bytes().len().arch_into();
            let charge = match runtime.executor().reserve(self.kind, payload_bytes).await {
                Ok(charge) => charge,
                Err(report) => {
                    let AdmissionError::ExceedsBudget { .. } = report.current_context() else {
                        return Err(report.change_context(UnfoldingNotAdmitted));
                    };
                    // A payload larger than all of Data could never be decoded, as a value of an
                    // unfolding larger than its whole budget could not.
                    let report = report.change_context(CodecError::ValueExceedsMemory {
                        codec: self.codec.name.as_str().to_string(),
                    });
                    let bytes = next.refused(self.refused_bytes, ValueBytes::WHOLE);
                    self.events.push_back(DecodeEvent::Failed {
                        payload,
                        ran: false,
                        report,
                        bytes,
                    });
                    continue;
                }
            };
            self.start(collector, payload, next);
            drop(charge);
        }
    }

    /// Starts decoding the payload at `payload`. A schemaful codec decodes it here, as the one
    /// message it holds, under the charge the caller reserved for its bytes.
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
                    let bytes = bytes.refused(self.refused_bytes, ValueBytes::WHOLE);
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
                    decoding: Some(
                        decoding
                            .with_value_limit(self.value_limit)
                            .reserving_as(self.kind),
                    ),
                    ran: false,
                });
            }
            Err(report) => {
                let bytes = bytes.refused(self.refused_bytes, ValueBytes::WHOLE);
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
        // A job that stops judged the value it started at, whose end nothing tells.
        let job_value = match current.decoding.as_ref() {
            Some(decoding) => decoding.next_value(),
            None => ValueBytes::WHOLE,
        };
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
                let bytes = current.bytes.refused(self.refused_bytes, job_value);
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
                Err(report) => (0, Some(FailedValue::whole(report))),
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
            Some(failed) => Some(failed),
            None => match set.into_end() {
                SetEnd::More => return Ok(()),
                SetEnd::Ended => None,
                SetEnd::Failed(failed) => Some(failed),
            },
        };
        let event = match failure {
            Some(FailedValue { report, value }) => DecodeEvent::Failed {
                payload,
                ran,
                report,
                bytes: current.bytes.refused(self.refused_bytes, value),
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

/// What decoding a payload as it arrives did next.
#[derive(Debug)]
pub(in crate::runtime) enum ArrivingEvent {
    /// `messages` messages of the payload were appended to the open group's builder. The caller
    /// accepts them with the payload's metadata row.
    Run { messages: usize },
    /// The open group reached its row bound. The caller accepts what it decoded and executes the
    /// group before it asks for the next event.
    GroupFull,
    /// The next job needs bytes that have not arrived. The caller hands over the bytes its
    /// transport delivers next, or tells that the payload ended, before it asks for the next event.
    NeedsInput,
    /// The payload was read to its end.
    Ended,
    /// The payload failed after the messages accepted before the failure, if any. The caller
    /// consumes it as a decode rejection, with the `bytes` of the value that failed, as far as
    /// they arrived, when the decoding keeps them for its ingestor's own arms.
    Failed {
        report: Report<CodecError>,
        bytes: Option<Bytes>,
    },
}

/// One payload decoded value by value as it arrives, into ingest groups.
///
/// It holds the bytes that arrived and were not read yet, and asks for more only once its next
/// job needs them: a value that has not ended and the bytes that arrived with its last part, which
/// the value limit bounds, and never space that only separates values. Each job reads the piece
/// its room in the open group needs, and every message it produced is appended, and its charge
/// given back, before the next event, so its caller may wait for its transport meanwhile. A group
/// that reaches its row bound is executed before decoding goes on.
pub(in crate::runtime) struct ArrivingDecoding {
    codec: Arc<CompiledCodec>,
    /// The payload's decoding, in place between its jobs; gone once the payload ended or failed,
    /// or a job that panicked took it.
    decoding: Option<PayloadDecoding>,
    /// The bytes that arrived and were not read yet, from where the next job starts reading.
    held: BytesMut,
    /// What `held` counts in the node's held memory: payload bytes held before decoding.
    counted: nervix_execution::HeldBytes,
    /// The rows at which the open group is executed while the payload arrives.
    row_bound: usize,
    events: VecDeque<ArrivingEvent>,
    /// The bytes of the payload that arrived, in all.
    arrived: usize,
    /// Whether a value the codec refuses keeps its bytes for its ingestor's own arms.
    refused_bytes: RefusedPayloadBytes,
}

impl ArrivingDecoding {
    /// Starts decoding a payload that arrives as it is read through `codec`, which reads it value
    /// by value, with each value bounded by `limit`, into groups that close at `row_bound` rows. A
    /// value the codec refuses keeps its bytes as `refused_bytes` says. The bytes it holds unread
    /// count in `line`, the node's line for ingest.
    pub(in crate::runtime) fn new(
        codec: &Arc<CompiledCodec>,
        limit: ValueLimit,
        row_bound: usize,
        refused_bytes: RefusedPayloadBytes,
        line: &nervix_execution::HeldLine,
    ) -> Result<Self, Report<CodecError>> {
        let decoding = PayloadDecoding::arriving(codec, PieceHistory::default(), limit)?;
        Ok(Self {
            codec: codec.clone(),
            decoding: Some(decoding),
            held: BytesMut::new(),
            counted: line.hold(0),
            row_bound: row_bound.max(1),
            events: VecDeque::new(),
            arrived: 0,
            refused_bytes,
        })
    }

    /// Hands over `bytes`, which the transport delivered after the bytes before them.
    pub(in crate::runtime) fn received(&mut self, bytes: &[u8]) {
        self.held.extend_from_slice(bytes);
        self.count_held();
        self.arrived = self
            .arrived
            .checked_add(bytes.len())
            .assured("a payload's arrived bytes are counted as they are held, within memory");
        if let Some(decoding) = self.decoding.as_mut() {
            decoding.received(bytes.len());
        }
    }

    /// Tells that the payload ended: no byte follows the ones handed over.
    pub(in crate::runtime) fn input_ended(&mut self) {
        if let Some(decoding) = self.decoding.as_mut() {
            decoding.input_ended();
        }
    }

    /// Tells that the transport has delivered nothing further for now, and answers whether the
    /// next job can read what arrived instead of waiting for further bytes.
    pub(in crate::runtime) fn sender_paused(&mut self) -> bool {
        match self.decoding.as_mut() {
            Some(decoding) => decoding.sender_paused(),
            None => false,
        }
    }

    /// The bytes of the payload that arrived, in all.
    pub(in crate::runtime) fn arrived(&self) -> usize {
        self.arrived
    }

    /// The next event of the payload.
    ///
    /// Every job waits behind the node's data-path semaphore, holding nothing while it waits for
    /// memory. The wait ends with a refusal only once the node's bounded execution admits no more
    /// work, which judged nothing of the payload.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host decodes an arriving answer into its ingest group"
        )
    )]
    pub(in crate::runtime) async fn next(
        &mut self,
        runtime: &Runtime,
        collector: &mut IngestRouteCollector,
    ) -> Result<ArrivingEvent, Report<UnfoldingNotAdmitted>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(event) = self.events.pop_front() {
                return Ok(event);
            }
            let decoding = self
                .decoding
                .as_ref()
                .verified("a caller asks for events only until the payload ended or failed");
            let held_rows = collector.decoded_rows();
            if held_rows >= self.row_bound {
                return Ok(ArrivingEvent::GroupFull);
            }
            if decoding.awaits_input() {
                return Ok(ArrivingEvent::NeedsInput);
            }
            let room = self
                .row_bound
                .checked_sub(held_rows)
                .verified("the open group holds fewer rows than its bound, as checked above");
            let limit = SetLimit {
                messages: room,
                before_position: None,
            };
            // A job that stops judged the value it started at, whose end nothing tells.
            let job_value = decoding.next_value();
            let next = PayloadDecoding::next_set(
                runtime.executor(),
                &mut self.decoding,
                &self.held,
                limit,
            )
            .await;
            let ChargedSet { mut set, charge } = match next {
                Ok(charged) => charged,
                Err(stopped) => {
                    let report = stopped_decoding(&self.codec, stopped)?;
                    self.decoding = None;
                    let bytes = self.refused(job_value);
                    self.events
                        .push_back(ArrivingEvent::Failed { report, bytes });
                    continue;
                }
            };
            let (messages, failed) = if set.is_whole() {
                match collector.append_whole_set(&self.codec, &mut set) {
                    Ok(messages) => (messages, None),
                    Err(report) => (0, Some(FailedValue::whole(report))),
                }
            } else {
                let appended = collector.append_set(&self.codec, &mut set);
                (appended.messages, appended.failed)
            };
            // Every message of the job is appended, so the charge that held them goes back.
            drop(charge);
            if messages > 0 {
                self.events.push_back(ArrivingEvent::Run { messages });
            }
            let failure = match failed {
                Some(failed) => Some(failed),
                None => match set.into_end() {
                    SetEnd::More => {
                        self.forget_read();
                        continue;
                    }
                    SetEnd::Ended => None,
                    SetEnd::Failed(failed) => Some(failed),
                },
            };
            self.decoding = None;
            let event = match failure {
                Some(FailedValue { report, value }) => ArrivingEvent::Failed {
                    report,
                    bytes: self.refused(value),
                },
                None => ArrivingEvent::Ended,
            };
            self.events.push_back(event);
        }
    }

    /// The bytes of the `value` the codec refused, as far as they arrived, when the decoding keeps
    /// them: a copy of what it holds of them.
    fn refused(&self, value: ValueBytes) -> Option<Bytes> {
        match self.refused_bytes {
            RefusedPayloadBytes::Discard => None,
            RefusedPayloadBytes::Keep => Some(Bytes::copy_from_slice(value.of(&self.held))),
        }
    }

    /// Drops the bytes the decoding read, which no later job reads again.
    fn forget_read(&mut self) {
        let Some(decoding) = self.decoding.as_mut() else {
            return;
        };
        let read = decoding.discard_read();
        self.held.advance(read);
        self.count_held();
    }

    /// Counts the bytes that arrived and were not read yet as what this payload holds now.
    fn count_held(&mut self) {
        self.counted.resize(self.held.len().arch_into());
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
                return Err(SourcedDecodeFailure::codec(failed.report));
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
            SetEnd::Failed(failed) => return Err(SourcedDecodeFailure::codec(failed.report)),
        }
    }
}
