//! Decoding one payload through a JAQ-backed or protobuf ON INGESTION codec, piece by piece.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading a payload's values (in pieces for the streaming formats, JSON and CBOR, and
//!   whole for the formats that need their whole text), the size of each piece, running the ON
//!   INGESTION program on each value, growing the charge of what that holds, appending the
//!   resulting messages to a batch builder, and the zero-based position of every value and output.
//! - **Depends on.** The jaq programs and piece readers, the bounded executor's reservations, the
//!   codec's JSON decoding and the batch builder.
//! - **Must not know.** Sources, ingest groups, acknowledgements or branches. The caller decides
//!   what a failed payload means for its source.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::VecDeque, convert::Infallible, fmt, mem::size_of};

use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{
    AdmissionError, Cancellation, Charge, CpuSemaphore, DataKind, ExecutionError, Executor,
    Reservation,
};
use nervix_jaq::{
    CompiledJaqProgram, JaqFormatError, JaqInput, JaqProgramError, JaqStreamingFormat, PieceReach,
    PieceValue,
};
use nervix_models::PayloadSizeLimit;
use nervix_primitives::sync::Arc;
use serde_json::Value as JsonValue;
use tracing::trace;

use super::{
    CodecContractError, CodecError, CompiledCodec, CompiledWireSchema, RuntimeRecordBatchBuilder,
    decode_json_value, decode_protobuf_payload, exact_json, finish_decoded_row, protobuf_decimal,
    transformation::TransformedValue,
};

/// Where in a payload a decoding failure occurred. Both ordinals are zero-based.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnfoldPosition {
    /// An input value failed as a whole: it did not parse, or did not fit in memory.
    Input { input: usize },
    /// One output the program produced, or failed to produce, for an input value failed.
    Output { input: usize, output: usize },
}

impl fmt::Display for UnfoldPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input { input } => write!(f, "input value {input}"),
            Self::Output { input, output } => write!(f, "input value {input}, output {output}"),
        }
    }
}

/// The most bytes one value of a payload read value by value may take, as the clause of the
/// statement that reads the payload declares it. A value's bytes start at its first byte: the
/// space before it is no part of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValueLimit {
    /// The clause that declares the limit, as its statement writes it, such as `MAX BODY SIZE`.
    pub clause: &'static str,
    pub size: PayloadSizeLimit,
}

impl ValueLimit {
    /// Whether a value of `bytes` bytes, or one that already took `bytes` bytes and goes on, is
    /// larger than the limit.
    fn exceeded_by(self, bytes: usize) -> bool {
        let bytes: u64 = bytes.arch_into();
        bytes > self.size.bytes().get()
    }

    /// The bytes a piece that starts `space` bytes before a value needs at most to show whether
    /// the value fits: the space, the most bytes the value may take, and the byte after them,
    /// which ends a number. A piece that large holding no complete value holds more of the value
    /// than the limit allows. A size past the address space caps nothing, so it saturates.
    fn judging_piece(self, space: usize) -> usize {
        let limit: usize = self.size.bytes().get().arch_into();
        let value_end = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a value's end past the address space caps nothing, since no payload is that large",
            space.saturating_add(limit)
        );
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a piece size past the address space caps nothing, since no payload is that large",
            value_end.saturating_add(1)
        )
    }
}

impl fmt::Display for ValueLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.clause, self.size)
    }
}

/// An overflow of a sum of in-memory sizes, which the memory the sizes describe rules out.
const BYTES_IN_MEMORY: &str = "sizes of values held in memory sum to less than the address space";

/// One payload being decoded through its codec's ON INGESTION program.
///
/// A JSON or CBOR payload is read in pieces. Each job copies the piece of the payload it reads,
/// reads values until the messages it produced fill the room its caller has, and gives everything
/// back when its messages are appended, so between jobs the decoding holds nothing but where the
/// payload's next value starts. A payload of another format needs its whole text, so one job
/// unfolds all of it, and its messages are kept all or none.
pub(crate) struct PayloadDecoding {
    codec: Arc<CompiledCodec>,
    program: Arc<CompiledJaqProgram>,
    input: DecodingInput,
    /// The kind of work its charges are in the node's total: new work from a source, unless its
    /// caller already holds the payload's room, as an endpoint holds an admitted request's body.
    kind: DataKind,
    /// The held-memory line the decoding shows its granted charge in, when the caller wants the
    /// admitted bytes reported on a line such as `HeldMemoryHolder::Ingest`.
    held_in: Option<nervix_execution::HeldLine>,
    /// Whether the raw payload bytes are already counted in the node's total by the caller (for
    /// example, a pause buffer replaying a retained payload), so the decoding reserves only
    /// additional working-set bytes beyond the raw piece and checks the Source ceiling once.
    already_held: bool,
}

enum DecodingInput {
    /// A JSON or CBOR payload, read in pieces.
    Streaming(StreamingInput),
    /// A payload of a format that needs its whole text, unfolded in one job.
    Whole { payload_bytes: usize },
    /// The payload was read to its end, or failed.
    Ended,
}

/// Where a JSON or CBOR payload stands between the jobs that read it.
///
/// A payload held whole has all its bytes from the start. A payload that arrives as it is read
/// has the bytes that arrived and were not read yet, which its caller holds and lets the decoding
/// read: the caller adds what arrives, drops what was read, and tells when the payload ended.
struct StreamingInput {
    format: JaqStreamingFormat,
    /// The bytes of the payload the decoding may read: every byte of a payload held whole, and
    /// the bytes of an arriving payload that arrived and were not dropped yet.
    payload_bytes: usize,
    /// Whether `payload_bytes` reaches the payload's end. A payload held whole always does.
    ended: bool,
    /// The most bytes one value may take, when the statement that reads the payload bounds it.
    value_limit: Option<ValueLimit>,
    /// Where the payload's next value starts: every byte before it was read.
    next_offset: usize,
    /// The zero-based position of the value that starts at `next_offset`.
    next_position: usize,
    /// The piece the next job reads, when the job before it showed what that job needs.
    next_piece: Option<NextPiece>,
    /// What the payload's batch read so far, from which a piece is sized.
    history: PieceHistory,
}

/// The piece a job needs, as the job before it showed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextPiece {
    /// A piece of `than` bytes held no complete value, so the next one takes `wanted` bytes, twice
    /// as many.
    Larger { than: usize, wanted: usize },
    /// The class could not hold a value with the rest of its piece, so the next piece is the least
    /// that reads that value: the value and the byte after it.
    Exactly(usize),
}

/// The bytes a batch's pieces read, and the messages those bytes unfolded into. A piece takes the
/// bytes the messages its job has room for took on average.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PieceHistory {
    read_bytes: u64,
    messages: u64,
}

impl PieceHistory {
    /// The bytes one message took on average, once any message was produced.
    fn bytes_per_message(self) -> Option<u64> {
        if self.messages == 0 {
            return None;
        }
        Some(self.read_bytes.div_ceil(self.messages).max(1))
    }

    fn read(&mut self, bytes: usize, messages: usize) {
        let bytes: u64 = bytes.arch_into();
        let messages: u64 = messages.arch_into();
        self.read_bytes = self
            .read_bytes
            .checked_add(bytes)
            .assured("a batch's payloads hold fewer bytes than u64 counts");
        self.messages = self
            .messages
            .checked_add(messages)
            .assured("a batch's payloads unfold into fewer messages than u64 counts");
    }
}

impl StreamingInput {
    /// Where the value that starts `start` bytes into the job's piece lies in the bytes the
    /// decoding reads, after the space before it: up to `end` bytes into the piece when the reader
    /// found where the value ends, and to the end of those bytes when it did not.
    fn value_bytes(&self, piece: &[u8], start: usize, end: Option<usize>) -> ValueBytes {
        let text = match end {
            Some(end) => piece.get(start..end),
            None => piece.get(start..),
        };
        let text = text.verified("a value a job read lies within its piece");
        let space = self.format.leading_space(text);
        let value_start = start
            .checked_add(space)
            .assured("the space before a value lies within its piece");
        ValueBytes {
            start: self.offset_of(value_start),
            end: end.map(|end| self.offset_of(end)),
        }
    }

    /// Where the byte `in_piece` bytes into the job's piece lies in the bytes the decoding reads.
    fn offset_of(&self, in_piece: usize) -> usize {
        self.next_offset
            .checked_add(in_piece)
            .assured("a piece lies within the bytes its decoding reads")
    }

    /// The bytes of the payload not read yet.
    fn rest(&self) -> usize {
        self.payload_bytes
            .checked_sub(self.next_offset)
            .assured("the bytes read lie within the payload")
    }

    /// Whether a piece that ends `piece_end` bytes in holds the payload's last byte.
    fn reach(&self, piece_end: usize) -> PieceReach {
        if self.ended && piece_end == self.payload_bytes {
            return PieceReach::PayloadEnd;
        }
        PieceReach::More
    }

    /// Whether the next job needs bytes that have not arrived: more than the arrived bytes not
    /// read yet hold, while the payload goes on.
    fn awaits_input(&self) -> bool {
        if self.ended {
            return false;
        }
        let rest = self.rest();
        match self.next_piece {
            Some(NextPiece::Larger { wanted, .. }) => rest < wanted,
            Some(NextPiece::Exactly(bytes)) => rest < bytes,
            None => rest == 0,
        }
    }

    /// Lets the next job read every byte that arrived when the payload's sender paused before
    /// sending the bytes a piece that held no complete value waits for, and answers whether a
    /// job can run now. A value that is complete then moves on without waiting for bytes that
    /// may be long in coming, and a value still cut off waits for twice the bytes it now has.
    fn sender_paused(&mut self) -> bool {
        if self.ended {
            return false;
        }
        let rest = self.rest();
        let Some(NextPiece::Larger { than, wanted }) = self.next_piece else {
            return false;
        };
        if rest <= than || rest >= wanted {
            return false;
        }
        self.next_piece = Some(NextPiece::Larger { than, wanted: rest });
        true
    }

    /// Forgets the bytes read so far, which the caller drops, and answers how many.
    fn discard_read(&mut self) -> usize {
        let read = self.next_offset;
        self.payload_bytes = self.rest();
        self.next_offset = 0;
        read
    }

    /// The bytes a piece takes for a job that has room for `room` messages: the bytes that many
    /// messages took on average, or, before any message was produced, the rest of the payload.
    fn sized_piece(&self, room: usize) -> usize {
        let rest = self.rest();
        let Some(per_message) = self.history.bytes_per_message() else {
            return rest;
        };
        let room: u64 = room.max(1).arch_into();
        let Some(wanted) = per_message.checked_mul(room) else {
            return rest;
        };
        let Ok(wanted) = usize::try_from(wanted) else {
            return rest;
        };
        wanted.max(1).min(rest)
    }

    /// Records that a job read `read` bytes of its piece, up to the value at `position`, and
    /// produced `messages` messages. What the job showed it needs no longer applies once it read
    /// anything.
    fn advance(&mut self, read: usize, position: usize, messages: usize) {
        self.next_offset = self
            .next_offset
            .checked_add(read)
            .assured("a job reads only bytes of its piece, which lies within the payload");
        self.next_position = position;
        self.history.read(read, messages);
        if read > 0 {
            self.next_piece = None;
        }
    }

    /// Ends a job that read `read` bytes of its piece, up to the value at `position`, with
    /// `messages` and how the payload stands after them.
    fn stop(
        &mut self,
        read: usize,
        position: usize,
        messages: VecDeque<UnfoldedMessage>,
        end: SetEnd,
    ) -> UnfoldStep {
        self.advance(read, position, messages.len());
        unfolded(messages, end)
    }
}

impl fmt::Debug for PayloadDecoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PayloadDecoding")
            .field("codec", &self.codec.name)
            .field("next_position", &self.next_position())
            .finish_non_exhaustive()
    }
}

/// How far one job of a payload's decoding goes before it hands its messages back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SetLimit {
    /// The job ends at the first value boundary once it produced this many messages. A value's
    /// outputs stay in one job, because the program produces them in one run.
    pub(crate) messages: usize,
    /// A value the job does not read: it ends the set before it, even with no message produced.
    pub(crate) before_position: Option<usize>,
}

/// The bytes of a payload a decoding reads, piece by piece.
///
/// The decoding chooses each piece, from where its next value starts, and its source copies that
/// piece's bytes once the job's charge covers them: a payload held in memory is copied, a payload
/// kept in a file is read from it. A source answers with exactly the bytes asked for, which always
/// lie within the payload whose length the decoding was started with.
pub(crate) trait PayloadSource {
    /// Why the bytes of a piece could not be read.
    type Error;

    /// The `bytes` bytes of the payload from `start` on, as a piece of their own.
    async fn piece(&mut self, start: usize, bytes: usize) -> Result<Bytes, Self::Error>;
}

/// A payload held in memory, of which each piece is copied.
impl PayloadSource for &[u8] {
    type Error = Infallible;

    async fn piece(&mut self, start: usize, bytes: usize) -> Result<Bytes, Infallible> {
        let end = start
            .checked_add(bytes)
            .assured("a piece lies within its payload");
        let piece = self
            .get(start..end)
            .verified("a piece is chosen within the payload the decoding was started for");
        Ok(Bytes::copy_from_slice(piece))
    }
}

/// What one job of a payload's decoding produced.
#[derive(Debug)]
enum UnfoldStep {
    /// Messages in payload order, and how the payload stands after them.
    Unfolded(UnfoldedSet),
    /// Nothing is kept but the values read before it that produced no message, and the job runs
    /// again with the piece the decoding now names: a larger one, when its piece held no complete
    /// value, the least that reads the value its class could not hold with the rest of its piece,
    /// or one sized from what was read.
    Again,
    /// The job's first value needs more memory than its charge holds and its class could back at
    /// once. The value is put back and nothing is kept, so the job runs again under a charge of
    /// `needed` bytes, which its owner waits for while holding nothing.
    Short { needed: u64 },
    /// The executor cancelled the job before it read a value.
    Cancelled,
}

/// The messages one job produced, in payload order.
#[derive(Debug)]
pub(crate) struct UnfoldedSet {
    messages: VecDeque<UnfoldedMessage>,
    end: SetEnd,
    /// Whether the messages are a whole payload's, kept all or none in one batch.
    whole: bool,
}

/// One object the program produced, with the position it came from.
#[derive(Debug)]
struct UnfoldedMessage {
    input: usize,
    output: usize,
    value: TransformedValue,
    /// Where the value the message came from lies, which a message that does not fit the schema
    /// fails the payload at.
    bytes: ValueBytes,
}

/// Where a value lies in the bytes its payload's decoding reads: every byte of a payload held
/// whole, and the bytes of an arriving payload that arrived and were not dropped yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ValueBytes {
    /// Where the value starts, after the space before it.
    pub(crate) start: usize,
    /// Where the value ends, or `None` when nothing tells: a value the reader could not read,
    /// which runs to the end of those bytes, or a payload read whole.
    pub(crate) end: Option<usize>,
}

impl ValueBytes {
    /// Every byte of a payload, the value of a format that needs its whole text.
    pub(crate) const WHOLE: Self = Self {
        start: 0,
        end: None,
    };

    /// The value's bytes in `bytes`, the bytes its decoding read it from.
    pub(crate) fn of(self, bytes: &[u8]) -> &[u8] {
        let value = match self.end {
            Some(end) => bytes.get(self.start..end),
            None => bytes.get(self.start..),
        };
        value.verified("a value lies within the bytes its decoding read")
    }
}

/// A payload's failure at one value, and where that value's bytes lie.
#[derive(Debug)]
pub(crate) struct FailedValue {
    pub(crate) report: Report<CodecError>,
    pub(crate) value: ValueBytes,
}

impl FailedValue {
    /// The failure `report` of a payload read whole, whose value is the whole payload.
    pub(crate) fn whole(report: Report<CodecError>) -> Self {
        Self {
            report,
            value: ValueBytes::WHOLE,
        }
    }
}

/// How a payload stands after one job's messages.
#[derive(Debug)]
pub(crate) enum SetEnd {
    /// The payload holds further values.
    More,
    /// The payload was read to its end.
    Ended,
    /// The payload failed after these messages: nothing after the failure is read.
    Failed(FailedValue),
}

/// What appending a set did.
#[derive(Debug)]
pub(crate) struct Appended {
    /// The messages appended to the builder.
    pub(crate) messages: usize,
    /// The message that does not fit the schema, which fails the payload at its position and at
    /// the value it came from. Nothing after it is appended.
    pub(crate) failed: Option<FailedValue>,
}

impl PayloadDecoding {
    /// Starts decoding a payload of `payload_bytes` bytes through the ON INGESTION program of
    /// `codec` that [`CompiledCodec::transforms_on_ingestion`] selects, sizing its pieces from
    /// `history`, what the payloads of its batch before it read. Nothing is held before its first
    /// job.
    pub(crate) fn new(
        codec: &Arc<CompiledCodec>,
        payload_bytes: usize,
        history: PieceHistory,
    ) -> error_stack::Result<Self, CodecError> {
        let (program, input) =
            match &codec.wire_schema {
                CompiledWireSchema::JaqNative(native) => {
                    let Some(program) = native.transformations.on_ingestion.clone() else {
                        return Err(codec
                            .contract_violation(CodecContractError::JaqNativeOnIngestionRequired));
                    };
                    let input = match native.format.streaming() {
                        Some(format) => DecodingInput::Streaming(StreamingInput {
                            format,
                            payload_bytes,
                            ended: true,
                            value_limit: None,
                            next_offset: 0,
                            next_position: 0,
                            next_piece: None,
                            history,
                        }),
                        None => DecodingInput::Whole { payload_bytes },
                    };
                    (program, input)
                }
                CompiledWireSchema::Protobuf(protobuf) => {
                    let Some(program) = protobuf.transformations.on_ingestion.clone() else {
                        return Err(codec
                            .contract_violation(CodecContractError::ProtobufOnIngestionRequired));
                    };
                    (program, DecodingInput::Whole { payload_bytes })
                }
                CompiledWireSchema::Json(_)
                | CompiledWireSchema::Cbor(_)
                | CompiledWireSchema::Avro(_)
                | CompiledWireSchema::Syslog(_) => {
                    return Err(codec.contract_violation(CodecContractError::OnIngestionMissing));
                }
            };
        Ok(Self {
            codec: codec.clone(),
            program,
            input,
            kind: DataKind::Source,
            held_in: None,
            already_held: false,
        })
    }

    /// Starts decoding a payload that arrives as it is read, none of which arrived yet, through
    /// the ON INGESTION program of `codec`, which reads its payloads value by value. `limit`
    /// bounds every value, and so what the caller holds of the payload: a value and the bytes
    /// that arrived after it.
    pub(crate) fn arriving(
        codec: &Arc<CompiledCodec>,
        history: PieceHistory,
        limit: ValueLimit,
    ) -> error_stack::Result<Self, CodecError> {
        let mut decoding = Self::new(codec, 0, history)?.with_value_limit(Some(limit));
        let DecodingInput::Streaming(input) = &mut decoding.input else {
            return Err(codec.contract_violation(CodecContractError::ArrivingReadWhole));
        };
        input.ended = false;
        Ok(decoding)
    }

    /// Bounds every value of the payload by `limit`. A payload read whole, in a format that
    /// needs its whole text, has no value of its own to bound.
    pub(crate) fn with_value_limit(mut self, limit: Option<ValueLimit>) -> Self {
        if let DecodingInput::Streaming(input) = &mut self.input {
            input.value_limit = limit;
        }
        self
    }

    /// Charges the decoding's work in the node's total as `kind`. A payload whose room its caller
    /// already holds decodes as accepted work, so it never waits behind sources for room while it
    /// holds its own.
    pub(crate) fn reserving_as(mut self, kind: DataKind) -> Self {
        self.kind = kind;
        self
    }

    /// Reports the decoding's admitted charge on `line` while a job runs or waits for a CPU
    /// permit.
    pub(crate) fn held_in(mut self, line: Option<nervix_execution::HeldLine>) -> Self {
        self.held_in = line;
        self
    }

    /// Marks the payload's raw bytes as already counted in the node's total by the caller (such as
    /// a pause buffer keeping a retained payload). The decoding still refuses a piece larger than
    /// Data, and reserves only additional working-set memory beyond the already-counted piece.
    pub(crate) fn already_held(mut self, already_held: bool) -> Self {
        self.already_held = already_held;
        self
    }

    /// Records that `bytes` more bytes of an arriving payload arrived, after the ones before.
    pub(crate) fn received(&mut self, bytes: usize) {
        if let DecodingInput::Streaming(input) = &mut self.input {
            input.payload_bytes = input
                .payload_bytes
                .checked_add(bytes)
                .assured("the bytes a caller holds of a payload fit in memory");
        }
    }

    /// Records that an arriving payload ended: no byte follows the ones that arrived.
    pub(crate) fn input_ended(&mut self) {
        if let DecodingInput::Streaming(input) = &mut self.input {
            input.ended = true;
        }
    }

    /// Whether the next job needs bytes of an arriving payload that have not arrived yet.
    pub(crate) fn awaits_input(&self) -> bool {
        match &self.input {
            DecodingInput::Streaming(input) => input.awaits_input(),
            DecodingInput::Whole { .. } | DecodingInput::Ended => false,
        }
    }

    /// Records that an arriving payload's sender has sent nothing further for now, so the next
    /// job reads what arrived rather than waiting for the bytes a cut-off value waits for, and
    /// answers whether a job can run now.
    pub(crate) fn sender_paused(&mut self) -> bool {
        match &mut self.input {
            DecodingInput::Streaming(input) => input.sender_paused(),
            DecodingInput::Whole { .. } | DecodingInput::Ended => false,
        }
    }

    /// Forgets the bytes of an arriving payload read so far, which the caller drops from the
    /// front of what it holds, and answers how many. Every later piece starts that much earlier.
    pub(crate) fn discard_read(&mut self) -> usize {
        match &mut self.input {
            DecodingInput::Streaming(input) => input.discard_read(),
            DecodingInput::Whole { .. } | DecodingInput::Ended => 0,
        }
    }
}

/// The charge a job grows while it holds what it produced: its piece, then each value and the
/// messages kept so far.
struct JobCharge<'r> {
    charge: &'r mut Reservation,
    /// The piece the job reads, which it holds from its start.
    piece: u64,
    held: u64,
}

/// Why a job's charge could not grow to what it holds.
enum Growth {
    /// The class has no room for it now.
    NoRoomNow { needed: u64 },
    /// The class could never hold it.
    ExceedsClass { report: Report<AdmissionError> },
}

impl JobCharge<'_> {
    /// Charges `bytes` more, without waiting for room.
    ///
    /// A growth takes as much again as the job produced beyond its piece, when the class has room
    /// for that now, so a job that keeps a thousand small messages takes the class a logarithmic
    /// number of times rather than once for each message, as a budgeted buffer grows. The job gives
    /// the whole charge back once its messages are appended. A class without room for the extra
    /// grows the charge to exactly what the job holds, and only that growth runs short or is
    /// refused.
    fn hold(&mut self, bytes: u64) -> Result<(), Growth> {
        let held = self.held.checked_add(bytes).assured(BYTES_IN_MEMORY);
        if held > self.charge.bytes() {
            let produced = held
                .checked_sub(self.piece)
                .assured("a job holds its piece while it runs");
            let ahead = held.checked_add(produced).assured(BYTES_IN_MEMORY);
            if self.charge.try_grow_to(ahead).is_err()
                && let Err(report) = self.charge.grow_to(held)
            {
                if let AdmissionError::ExceedsBudget { .. } = report.current_context() {
                    return Err(Growth::ExceedsClass { report });
                }
                return Err(Growth::NoRoomNow { needed: held });
            }
        }
        self.held = held;
        Ok(())
    }

    /// Stops holding `bytes` it held. The charge itself stays as it grew until the job ends.
    fn release(&mut self, bytes: u64) {
        self.held = self
            .held
            .checked_sub(bytes)
            .assured("a job releases only what it held, such as a value whose outputs it produced");
    }
}

/// The part of a payload one job reads: `bytes` bytes from `start` on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PieceSpan {
    start: usize,
    bytes: usize,
}

/// What a decoding reads next.
enum PieceChoice {
    /// The piece the next job reads.
    Read(PieceSpan),
    /// No job runs: the set says how the payload ended, refused for its size included.
    Done(UnfoldedSet),
}

/// Where in a job's piece a value its piece ends before starts to be read, any space before it
/// included, and its position in the payload.
#[derive(Debug, Clone, Copy)]
struct CutOffValue {
    start: usize,
    position: usize,
}

/// Where in a job's piece the value it was reading lies, and the piece's size.
#[derive(Debug, Clone, Copy)]
struct ValueInPiece {
    start: usize,
    end: usize,
    position: usize,
    piece_bytes: usize,
    /// Where the value lies in the bytes the payload's decoding reads.
    bytes: ValueBytes,
}

impl PayloadDecoding {
    /// The zero-based position of the value the next job reads first.
    pub(crate) fn next_position(&self) -> usize {
        match &self.input {
            DecodingInput::Streaming(input) => input.next_position,
            DecodingInput::Whole { .. } | DecodingInput::Ended => 0,
        }
    }

    /// Where the value the next job reads first lies, as far as anything read tells: from where
    /// reading it starts, any space before it included, to the end of the bytes the decoding
    /// reads; every byte of a payload that needs its whole text.
    pub(crate) fn next_value(&self) -> ValueBytes {
        match &self.input {
            DecodingInput::Streaming(input) => ValueBytes {
                start: input.next_offset,
                end: None,
            },
            DecodingInput::Whole { .. } | DecodingInput::Ended => ValueBytes::WHOLE,
        }
    }

    /// The bytes of the payload before the value the next job reads first, where reading that value
    /// starts (any space before it included), while the payload has values left to read.
    pub(crate) fn next_offset(&self) -> Option<usize> {
        match &self.input {
            DecodingInput::Streaming(input) => Some(input.next_offset),
            DecodingInput::Whole { .. } => Some(0),
            DecodingInput::Ended => None,
        }
    }

    /// Whether the payload is read in pieces, so a job can take a smaller piece than it wanted.
    fn reads_in_pieces(&self) -> bool {
        matches!(self.input, DecodingInput::Streaming(_))
    }

    /// What the payload's batch read so far, its own pieces included, for the batch's next
    /// payload.
    pub(crate) fn history(&self) -> PieceHistory {
        match &self.input {
            DecodingInput::Streaming(input) => input.history,
            DecodingInput::Whole { .. } | DecodingInput::Ended => PieceHistory::default(),
        }
    }

    /// The piece the next job reads, for a job that has room for `room` messages.
    ///
    /// A piece sized from the batch's history, or the rest of the payload before there is any, is
    /// at most one relay operation's encoded bytes (`--execution-relay-encoded-bytes`). The relay
    /// class holds two complete relay operations, so such a piece always leaves the job room for
    /// the values it reads. A piece that must hold one larger value grows past that, up to
    /// `ceiling`, the most the class can hold once a charge found it, and a value that needs a
    /// larger piece than that is refused.
    fn choose_piece(
        &mut self,
        executor: &Executor,
        room: usize,
        ceiling: Option<u64>,
    ) -> PieceChoice {
        let (start, bytes) = match &self.input {
            DecodingInput::Ended => return PieceChoice::Done(UnfoldedSet::ended()),
            DecodingInput::Whole { payload_bytes } => (0, *payload_bytes),
            DecodingInput::Streaming(input) => {
                if input.awaits_input() {
                    return PieceChoice::Done(UnfoldedSet::awaiting());
                }
                let wanted = match input.next_piece {
                    Some(NextPiece::Exactly(bytes)) => bytes,
                    Some(NextPiece::Larger { wanted, .. }) => wanted.min(input.rest()),
                    None => at_most(
                        input.sized_piece(room),
                        executor.limits().relay_encoded_bytes.as_u64(),
                    ),
                };
                let Some(ceiling) = ceiling else {
                    return PieceChoice::Read(PieceSpan {
                        start: input.next_offset,
                        bytes: wanted,
                    });
                };
                let held = at_most(wanted, ceiling);
                if held < wanted {
                    // The least piece that reads the value, or a piece no larger than the one that
                    // held no complete value, means a value larger than the whole class.
                    let refused = match input.next_piece {
                        Some(NextPiece::Exactly(_)) => true,
                        Some(NextPiece::Larger { than, .. }) => held <= than,
                        None => false,
                    };
                    if refused {
                        let requested: u64 = wanted.arch_into();
                        return PieceChoice::Done(self.refused(requested, ceiling));
                    }
                }
                (input.next_offset, held)
            }
        };
        PieceChoice::Read(PieceSpan { start, bytes })
    }

    /// Refuses the payload at the value it reached, which needs `requested` bytes of a class that
    /// could never hold more than `capacity`.
    fn refused(&mut self, requested: u64, capacity: u64) -> UnfoldedSet {
        let position = self.next_position();
        let whole = matches!(self.input, DecodingInput::Whole { .. });
        let value = self.next_value();
        self.input = DecodingInput::Ended;
        let cause = Report::new(AdmissionError::ExceedsBudget {
            class: Charge::from(self.kind).as_str(),
            requested,
            capacity,
        })
        .change_context(CodecError::ValueExceedsMemory {
            codec: self.codec.name.as_str().to_string(),
        });
        UnfoldedSet {
            messages: VecDeque::new(),
            end: SetEnd::Failed(FailedValue {
                report: CodecError::at(cause, UnfoldPosition::Input { input: position }),
                value,
            }),
            whole,
        }
    }

    /// Runs the ON INGESTION program over the values of `piece` as one job, until the job produced
    /// the messages `limit` lets it, the piece or the payload ends, or a value fails.
    ///
    /// `charge` already covers the piece. The job grows it as it reads each value and produces
    /// each message, without ever waiting: a growth the class cannot back now ends the job with
    /// the messages it has, the value it was reading put back, or, when it has none, makes it run
    /// again under a larger charge. A value the class could never hold with the rest of its piece
    /// runs again in a piece of its own, and only a value that alone is larger than its whole class
    /// is refused, as a failure of the payload at that value.
    fn unfold_piece(
        &mut self,
        piece: &Bytes,
        limit: SetLimit,
        charge: &mut Reservation,
        cancellation: Option<&Cancellation>,
    ) -> UnfoldStep {
        let piece_bytes: u64 = if self.already_held {
            0
        } else {
            piece.len().arch_into()
        };
        let mut charge = JobCharge {
            piece: piece_bytes,
            held: piece_bytes,
            charge,
        };
        let input = std::mem::replace(&mut self.input, DecodingInput::Ended);
        match input {
            DecodingInput::Streaming(mut streaming) => {
                let step =
                    self.unfold_streaming(&mut streaming, piece, limit, &mut charge, cancellation);
                let continues = match &step {
                    UnfoldStep::Unfolded(set) => matches!(set.end, SetEnd::More),
                    UnfoldStep::Again | UnfoldStep::Short { .. } | UnfoldStep::Cancelled => true,
                };
                if continues {
                    self.input = DecodingInput::Streaming(streaming);
                }
                step
            }
            DecodingInput::Whole { payload_bytes } => {
                if cancellation.is_some_and(|cancellation| cancellation.check().is_err()) {
                    self.input = DecodingInput::Whole { payload_bytes };
                    return UnfoldStep::Cancelled;
                }
                let step = self.unfold_whole(piece, &mut charge);
                if let UnfoldStep::Short { .. } = step {
                    self.input = DecodingInput::Whole { payload_bytes };
                }
                step
            }
            DecodingInput::Ended => UnfoldStep::Unfolded(UnfoldedSet::ended()),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted external JAQ extension owns its transformation effects"
        )
    )]
    fn unfold_streaming(
        &self,
        input: &mut StreamingInput,
        piece: &[u8],
        limit: SetLimit,
        charge: &mut JobCharge<'_>,
        cancellation: Option<&Cancellation>,
    ) -> UnfoldStep {
        let piece_end = input
            .next_offset
            .checked_add(piece.len())
            .assured("a piece lies within its payload");
        let reach = input.reach(piece_end);
        let mut values = input.format.piece_values(piece, reach);
        let mut messages = VecDeque::new();
        let mut position = input.next_position;
        loop {
            let produced = !messages.is_empty();
            if produced && messages.len() >= limit.messages {
                return input.stop(values.read_bytes(), position, messages, SetEnd::More);
            }
            if limit.before_position == Some(position) {
                return input.stop(values.read_bytes(), position, messages, SetEnd::More);
            }
            if cancellation.is_some_and(|cancellation| cancellation.check().is_err()) {
                if produced {
                    return input.stop(values.read_bytes(), position, messages, SetEnd::More);
                }
                return UnfoldStep::Cancelled;
            }
            let value_start = values.read_bytes();
            let value = match values.next_value() {
                PieceValue::Value(value) => value,
                PieceValue::NeedMore => {
                    let cut_off = CutOffValue {
                        start: value_start,
                        position,
                    };
                    return self.cut_off(input, piece, cut_off, messages);
                }
                PieceValue::End => {
                    return input.stop(value_start, position, messages, SetEnd::Ended);
                }
                PieceValue::Malformed(error) => {
                    let failure = self.read_failure(error);
                    // The reader cannot tell where the value it could not read ends.
                    let failed = FailedValue {
                        report: CodecError::at(failure, UnfoldPosition::Input { input: position }),
                        value: input.value_bytes(piece, value_start, None),
                    };
                    return input.stop(value_start, position, messages, SetEnd::Failed(failed));
                }
            };
            let value_end = values.read_bytes();
            let at = ValueInPiece {
                start: value_start,
                end: value_end,
                position,
                piece_bytes: piece.len(),
                bytes: input.value_bytes(piece, value_start, Some(value_end)),
            };
            if let Some(report) = self.over_limit(input, piece, at) {
                let failed = FailedValue {
                    report,
                    value: at.bytes,
                };
                return input.stop(at.start, position, messages, SetEnd::Failed(failed));
            }
            let value_bytes = value.held_bytes();
            if let Err(growth) = charge.hold(value_bytes) {
                return self.ran_short(input, messages, growth, at);
            }
            // The value's messages join the set as the program produces them; a value put back
            // takes its own messages out again.
            let value_first = messages.len();
            let mut value_message_bytes = 0_u64;
            for (output_index, output) in self.program.outputs(value).enumerate() {
                let output_at = UnfoldPosition::Output {
                    input: position,
                    output: output_index,
                };
                let output = match output {
                    Ok(output) => output,
                    Err(error) => {
                        let failed = FailedValue {
                            report: self.evaluation_failure(position, error),
                            value: at.bytes,
                        };
                        return input.stop(at.end, position, messages, SetEnd::Failed(failed));
                    }
                };
                let message =
                    match TransformedValue::from_output(output, self.codec.schema.has_decimals) {
                        Ok(message) => message,
                        Err(error) => {
                            let cause = error.change_context(CodecError::JaqTransform {
                                codec: self.codec.name.as_str().to_string(),
                            });
                            let failed = FailedValue {
                                report: CodecError::at(cause, output_at),
                                value: at.bytes,
                            };
                            return input.stop(at.end, position, messages, SetEnd::Failed(failed));
                        }
                    };
                let message_bytes = transformed_held_bytes(&message);
                if let Err(growth) = charge.hold(message_bytes) {
                    charge.release(value_message_bytes);
                    charge.release(value_bytes);
                    messages.truncate(value_first);
                    return self.ran_short(input, messages, growth, at);
                }
                value_message_bytes = value_message_bytes
                    .checked_add(message_bytes)
                    .assured(BYTES_IN_MEMORY);
                messages.push_back(UnfoldedMessage {
                    input: position,
                    output: output_index,
                    value: message,
                    bytes: at.bytes,
                });
            }
            // The program consumed the value, so only its messages stay held.
            charge.release(value_bytes);
            position = position
                .checked_add(1)
                .assured("a payload holds fewer values than it has bytes");
        }
    }

    /// The failure of the complete value `at` describes, when it is larger than the payload's value
    /// limit allows: its bytes, without the space before it, count.
    fn over_limit(
        &self,
        input: &StreamingInput,
        piece: &[u8],
        at: ValueInPiece,
    ) -> Option<Report<CodecError>> {
        let limit = input.value_limit?;
        let text = piece
            .get(at.start..at.end)
            .verified("a value read from a piece lies within it");
        let space = input.format.leading_space(text);
        let taken = text
            .len()
            .checked_sub(space)
            .assured("the space before a value lies within its text");
        if !limit.exceeded_by(taken) {
            return None;
        }
        Some(self.value_over_limit(limit, at.position))
    }

    /// What a job does when its piece ends before the value `cut_off` describes does, after the
    /// `messages` the job produced before it.
    ///
    /// A value that already took more bytes than the payload's value limit allows fails the
    /// payload there. Otherwise the job ends with its messages, and the next one starts at the value;
    /// with none, it runs again after the values and the space it read, or, when its piece held no
    /// complete value, in a piece twice as large, and no larger than shows whether a bounded value
    /// fits. Space before a value of an arriving payload is read, so it never gathers in what the
    /// caller holds; a payload held whole reads it with the value.
    fn cut_off(
        &self,
        input: &mut StreamingInput,
        piece: &[u8],
        cut_off: CutOffValue,
        messages: VecDeque<UnfoldedMessage>,
    ) -> UnfoldStep {
        let CutOffValue { start, position } = cut_off;
        let rest = piece
            .get(start..)
            .verified("a reader stops within its piece");
        let space = input.format.leading_space(rest);
        let value_text = start
            .checked_add(space)
            .assured("the space before a value lies within its piece");
        if let Some(limit) = input.value_limit {
            let taken = piece
                .len()
                .checked_sub(value_text)
                .assured("a value starts within its piece");
            if limit.exceeded_by(taken) {
                // The value goes on past the piece, which is all of it the payload holds now.
                let failed = FailedValue {
                    report: self.value_over_limit(limit, position),
                    value: input.value_bytes(piece, start, None),
                };
                return input.stop(value_text, position, messages, SetEnd::Failed(failed));
            }
        }
        let resume = if input.ended { start } else { value_text };
        if !messages.is_empty() {
            return input.stop(resume, position, messages, SetEnd::More);
        }
        if resume > 0 {
            // Values that produced no message, or space, were read: the next piece starts after
            // them, sized from what was read.
            input.advance(resume, position, 0);
            return UnfoldStep::Again;
        }
        let than = piece.len();
        let doubled = than
            .checked_mul(2)
            .assured("a piece is smaller than half the address space")
            .max(
                than.checked_add(1)
                    .assured("a piece is smaller than usize::MAX"),
            );
        let wanted = match input.value_limit {
            Some(limit) => doubled.min(limit.judging_piece(space)),
            None => doubled,
        };
        input.next_piece = Some(NextPiece::Larger { than, wanted });
        UnfoldStep::Again
    }

    /// What a job does when its charge cannot grow to hold the value `at` describes: the value is
    /// put back, and the job keeps what it read before it. With messages produced, the job hands
    /// them back and the next job starts at that value. With none, it runs again under the charge
    /// it needs; or, when no charge of its class could hold the value with the rest of its piece,
    /// in the least piece that reads the value; or, when the piece was already that least piece,
    /// the payload fails at the value.
    fn ran_short(
        &self,
        input: &mut StreamingInput,
        messages: VecDeque<UnfoldedMessage>,
        growth: Growth,
        at: ValueInPiece,
    ) -> UnfoldStep {
        if !messages.is_empty() {
            return input.stop(at.start, at.position, messages, SetEnd::More);
        }
        input.advance(at.start, at.position, 0);
        match growth {
            Growth::NoRoomNow { needed } => UnfoldStep::Short { needed },
            Growth::ExceedsClass { report } => {
                let value_bytes = at
                    .end
                    .checked_sub(at.start)
                    .assured("a value ends after it starts");
                // The least piece that reads the value: the value and the byte after it, which
                // shows where a number ends, unless the payload ends with the value.
                let least = value_bytes
                    .checked_add(1)
                    .assured("a value is smaller than usize::MAX")
                    .min(input.rest());
                let from_value = at
                    .piece_bytes
                    .checked_sub(at.start)
                    .assured("a value starts within its piece");
                if from_value > least {
                    input.next_piece = Some(NextPiece::Exactly(least));
                    return UnfoldStep::Again;
                }
                let cause = report.change_context(CodecError::ValueExceedsMemory {
                    codec: self.codec.name.as_str().to_string(),
                });
                let failed = FailedValue {
                    report: CodecError::at(cause, UnfoldPosition::Input { input: at.position }),
                    value: at.bytes,
                };
                input.stop(0, at.position, messages, SetEnd::Failed(failed))
            }
        }
    }

    /// Unfolds a payload of a format that needs its whole text: every message of the payload, or
    /// none of them with the failure.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the admitted external JAQ extension owns its transformation effects"
        )
    )]
    fn unfold_whole(&self, payload: &Bytes, charge: &mut JobCharge<'_>) -> UnfoldStep {
        let mut messages = VecDeque::new();
        let inputs: Box<dyn Iterator<Item = error_stack::Result<JaqInput, CodecError>> + '_> =
            match &self.codec.wire_schema {
                CompiledWireSchema::JaqNative(native) => {
                    let values = native.format.read_values(payload);
                    Box::new(values.map(|value| value.map_err(|error| self.read_failure(error))))
                }
                CompiledWireSchema::Protobuf(protobuf) => Box::new(std::iter::once(
                    self.codec.protobuf_input(&protobuf.message, payload),
                )),
                CompiledWireSchema::Json(_)
                | CompiledWireSchema::Cbor(_)
                | CompiledWireSchema::Avro(_)
                | CompiledWireSchema::Syslog(_) => Box::new(std::iter::once(Err(self
                    .codec
                    .contract_violation(CodecContractError::OnIngestionMissing)))),
            };
        for (position, input) in inputs.enumerate() {
            let input = match input {
                Ok(input) => input,
                Err(cause) => {
                    let failed = CodecError::at(cause, UnfoldPosition::Input { input: position });
                    return whole_failed(failed);
                }
            };
            let value_bytes = input.held_bytes();
            if let Err(growth) = charge.hold(value_bytes) {
                return whole_short(growth, &self.codec, position);
            }
            for (output_index, output) in self.program.outputs(input).enumerate() {
                let at = UnfoldPosition::Output {
                    input: position,
                    output: output_index,
                };
                let output = match output {
                    Ok(output) => output,
                    Err(error) => return whole_failed(self.evaluation_failure(position, error)),
                };
                let value =
                    match TransformedValue::from_output(output, self.codec.schema.has_decimals) {
                        Ok(value) => value,
                        Err(error) => {
                            let cause = error.change_context(CodecError::JaqTransform {
                                codec: self.codec.name.as_str().to_string(),
                            });
                            return whole_failed(CodecError::at(cause, at));
                        }
                    };
                if let Err(growth) = charge.hold(transformed_held_bytes(&value)) {
                    return whole_short(growth, &self.codec, position);
                }
                messages.push_back(UnfoldedMessage {
                    input: position,
                    output: output_index,
                    value,
                    bytes: ValueBytes::WHOLE,
                });
            }
            charge.release(value_bytes);
        }
        UnfoldStep::Unfolded(UnfoldedSet {
            messages,
            end: SetEnd::Ended,
            whole: true,
        })
    }

    /// The failure of the value at `position`, which is larger than `limit` allows.
    fn value_over_limit(&self, limit: ValueLimit, position: usize) -> Report<CodecError> {
        let cause = Report::new(CodecError::ValueExceedsLimit {
            codec: self.codec.name.as_str().to_string(),
            limit,
        });
        CodecError::at(cause, UnfoldPosition::Input { input: position })
    }

    /// The failure to read one value of the payload, with the reader's failure beneath.
    fn read_failure(&self, error: Report<JaqFormatError>) -> Report<CodecError> {
        error.change_context(CodecError::JaqNativeDecode {
            codec: self.codec.name.as_str().to_string(),
        })
    }

    /// The failure of the ON INGESTION program on the value at `position`.
    ///
    /// The evaluator's own message quotes the values it failed on, so the diagnostic names only the
    /// codec and the position, and the message is recorded at trace level with the rest of the
    /// payload-bearing detail.
    fn evaluation_failure(
        &self,
        position: usize,
        error: Report<JaqProgramError>,
    ) -> Report<CodecError> {
        trace!(
            codec = self.codec.name.as_str(),
            input = position,
            error = %format_args!("{error:#}"),
            "ON INGESTION program evaluation failed"
        );
        let cause = Report::new(CodecError::JaqIngestionEvaluation {
            codec: self.codec.name.as_str().to_string(),
            report: error,
        });
        CodecError::at(cause, UnfoldPosition::Input { input: position })
    }
}

/// The smaller of `bytes` and `bound`.
fn at_most(bytes: usize, bound: u64) -> usize {
    let wide: u64 = bytes.arch_into();
    if wide <= bound {
        return bytes;
    }
    usize::try_from(bound).verified("a bound below a usize value fits usize")
}

fn unfolded(messages: VecDeque<UnfoldedMessage>, end: SetEnd) -> UnfoldStep {
    UnfoldStep::Unfolded(UnfoldedSet {
        messages,
        end,
        whole: false,
    })
}

fn whole_failed(failed: Report<CodecError>) -> UnfoldStep {
    UnfoldStep::Unfolded(UnfoldedSet {
        messages: VecDeque::new(),
        end: SetEnd::Failed(FailedValue::whole(failed)),
        whole: true,
    })
}

fn whole_short(growth: Growth, codec: &CompiledCodec, position: usize) -> UnfoldStep {
    match growth {
        Growth::NoRoomNow { needed } => UnfoldStep::Short { needed },
        Growth::ExceedsClass { report } => {
            let cause = report.change_context(CodecError::ValueExceedsMemory {
                codec: codec.name.as_str().to_string(),
            });
            whole_failed(CodecError::at(
                cause,
                UnfoldPosition::Input { input: position },
            ))
        }
    }
}

/// The messages one job produced, with the charge that holds them until they are appended.
#[derive(Debug)]
pub(crate) struct ChargedSet {
    pub(crate) set: UnfoldedSet,
    /// The piece the messages came from and the messages, held until the messages are appended.
    /// Dropping it gives the class back what they held.
    pub(crate) charge: Reservation,
}

/// Why a payload's decoding produced no further set.
#[derive(Debug)]
pub(crate) enum DecodingStopped {
    /// A charge was refused for another reason than its size: the node's bounded execution admits
    /// no more work.
    Admission(Report<AdmissionError>),
    /// The node's bounded execution did not complete the job: it admits no more work, or the job
    /// panicked.
    Execution(Report<ExecutionError>),
    /// The executor cancelled the job before it read a value.
    Cancelled,
    /// The node's total has no room right now while the caller already holds decoded rows in the
    /// open group, so the caller should flush those rows before waiting for room.
    NeedsRoom,
}

/// What reserving room in Data for one unfolding piece decided.
enum PieceReservation {
    /// Room was granted for the job.
    Granted(Reservation),
    /// A streaming piece exceeded the class ceiling; try again with this ceiling.
    TrySmaller(u64),
    /// The payload or value exceeds the whole budget and is refused.
    Refused(UnfoldedSet),
    /// The decoding stopped before reserving (either because the open group must flush first or
    /// because admission closed).
    Stopped(DecodingStopped),
}

/// Why a payload read through a [`PayloadSource`] produced no further set.
#[derive(Debug)]
pub(crate) enum SourcedStop<E> {
    /// The decoding produced no set, as [`DecodingStopped`] says.
    Decoding(DecodingStopped),
    /// The source could not read the piece the decoding chose. The decoding is back in place.
    Source(E),
}

impl PayloadDecoding {
    /// Runs the next job of the payload in `decoding`, the payload `payload` holds in memory, as
    /// [`Self::next_set_from`] does.
    #[cfg(test)]
    pub(crate) async fn next_set(
        executor: &Executor,
        decoding: &mut Option<Self>,
        payload: &[u8],
        limit: SetLimit,
    ) -> Result<ChargedSet, DecodingStopped> {
        Self::next_set_yielding(executor, decoding, payload, limit, false).await
    }

    /// Runs the next job of the payload in `decoding`, the payload `payload` holds in memory. When
    /// `yield_if_full` is true and Data has no room immediately, returns
    /// [`DecodingStopped::NeedsRoom`] without waiting so the caller can flush decoded rows it
    /// already holds before waiting for room.
    pub(crate) async fn next_set_yielding(
        executor: &Executor,
        decoding: &mut Option<Self>,
        payload: &[u8],
        limit: SetLimit,
        yield_if_full: bool,
    ) -> Result<ChargedSet, DecodingStopped> {
        let mut source = payload;
        match Self::next_set_from_inner(executor, decoding, &mut source, limit, yield_if_full).await
        {
            Ok(charged) => Ok(charged),
            Err(SourcedStop::Decoding(stopped)) => Err(stopped),
            Err(SourcedStop::Source(never)) => match never {},
        }
    }

    /// Runs the next job of the payload in `decoding` behind the node's data-path semaphore, and
    /// hands back the messages it produced with the charge that holds them.
    ///
    /// Each attempt reserves the piece it reads in the node's total, waiting for room while it
    /// holds nothing, takes that piece from `source`, the payload the decoding was started for, and
    /// grows the charge as the job holds values and messages, never waiting for room. An attempt
    /// that keeps nothing gives everything back and runs again: under a larger charge, which this
    /// waits for while holding nothing, or with the piece the decoding names. `decoding` travels
    /// with each job and is back in place whenever this returns, and whenever the caller stops
    /// waiting.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the source the payload's pieces are read from"
        )
    )]
    pub(crate) async fn next_set_from<S: PayloadSource>(
        executor: &Executor,
        decoding: &mut Option<Self>,
        source: &mut S,
        limit: SetLimit,
    ) -> Result<ChargedSet, SourcedStop<S::Error>> {
        Self::next_set_from_inner(executor, decoding, source, limit, false).await
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the source the payload's pieces are read from"
        )
    )]
    async fn next_set_from_inner<S: PayloadSource>(
        executor: &Executor,
        decoding: &mut Option<Self>,
        source: &mut S,
        limit: SetLimit,
        yield_if_full: bool,
    ) -> Result<ChargedSet, SourcedStop<S::Error>> {
        // The charge an attempt that ran short needed, which every later attempt starts from.
        let mut share = 0_u64;
        // The most the class can hold, once a charge found it.
        let mut ceiling = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let state = decoding
                .as_mut()
                .verified("a caller asks for a set only of a payload it decodes");
            let kind = state.kind;
            let span = match state.choose_piece(executor, limit.messages, ceiling) {
                PieceChoice::Read(span) => span,
                PieceChoice::Done(set) => {
                    return Ok(ChargedSet {
                        set,
                        charge: executor.charge_nothing(kind),
                    });
                }
            };
            let piece_bytes: u64 = span.bytes.arch_into();
            let reservation = match state
                .reserve_for_piece(executor, piece_bytes, share, ceiling, yield_if_full)
                .await
            {
                PieceReservation::Granted(reservation) => reservation,
                PieceReservation::TrySmaller(capacity) => {
                    ceiling = Some(capacity);
                    continue;
                }
                PieceReservation::Refused(set) => {
                    return Ok(ChargedSet {
                        set,
                        charge: executor.charge_nothing(kind),
                    });
                }
                PieceReservation::Stopped(stopped) => {
                    return Err(SourcedStop::Decoding(stopped));
                }
            };
            let piece = match source.piece(span.start, span.bytes).await {
                Ok(piece) => piece,
                Err(error) => return Err(SourcedStop::Source(error)),
            };
            let state = decoding
                .take()
                .verified("the decoding is in place between jobs");
            let ran = executor
                .run_behind_carrying(
                    CpuSemaphore::DataPath,
                    reservation,
                    state,
                    decoding,
                    move |mut state, mut reservation, cancellation| {
                        let step =
                            state.unfold_piece(&piece, limit, &mut reservation, Some(cancellation));
                        (state, (reservation, step))
                    },
                )
                .await;
            let (reservation, step) = match ran {
                Ok(ran) => ran,
                Err(report) => {
                    return Err(SourcedStop::Decoding(DecodingStopped::Execution(report)));
                }
            };
            match step {
                UnfoldStep::Unfolded(set) => {
                    return Ok(ChargedSet {
                        set,
                        charge: reservation,
                    });
                }
                UnfoldStep::Again => {}
                UnfoldStep::Short { needed } => {
                    share = executor.next_share(kind, reservation.bytes(), needed);
                }
                UnfoldStep::Cancelled => {
                    return Err(SourcedStop::Decoding(DecodingStopped::Cancelled));
                }
            }
        }
    }

    /// Reserves room in Data for one unfolding job of `piece_bytes`, or reports that the caller
    /// should try a smaller piece, refuse an oversized payload, or flush its open group first.
    async fn reserve_for_piece(
        &mut self,
        executor: &Executor,
        piece_bytes: u64,
        share: u64,
        ceiling: Option<u64>,
        yield_if_full: bool,
    ) -> PieceReservation {
        let kind = self.kind;
        if self.already_held {
            if let Some(source_ceiling) = executor.data_memory().limits.ceiling(DataKind::Source)
                && piece_bytes > source_ceiling
            {
                if self.reads_in_pieces() && ceiling != Some(source_ceiling) {
                    return PieceReservation::TrySmaller(source_ceiling);
                }
                return match executor.try_reserve(DataKind::Source, piece_bytes) {
                    Err(report) => match *report.current_context() {
                        AdmissionError::ExceedsBudget {
                            requested,
                            capacity,
                            ..
                        } => PieceReservation::Refused(self.refused(requested, capacity)),
                        _ => PieceReservation::Stopped(DecodingStopped::Admission(report)),
                    },
                    Ok(reservation) => {
                        drop(reservation);
                        PieceReservation::Refused(self.refused(piece_bytes, source_ceiling))
                    }
                };
            }
            if yield_if_full
                && executor.data_memory().total_bytes >= executor.data_memory().limits.data.as_u64()
            {
                return PieceReservation::Stopped(DecodingStopped::NeedsRoom);
            }
        }
        let needed = if self.already_held {
            share
        } else {
            share.max(piece_bytes)
        };
        let reserved = if yield_if_full {
            executor.try_reserve(kind, needed)
        } else {
            executor.reserve(kind, needed).await
        };
        let reservation = match reserved {
            Ok(reservation) => reservation,
            Err(report) => match *report.current_context() {
                AdmissionError::BudgetExhausted { .. } if yield_if_full => {
                    return PieceReservation::Stopped(DecodingStopped::NeedsRoom);
                }
                AdmissionError::ExceedsBudget {
                    requested,
                    capacity,
                    ..
                } => {
                    if self.reads_in_pieces() && ceiling != Some(capacity) {
                        return PieceReservation::TrySmaller(capacity);
                    }
                    return PieceReservation::Refused(self.refused(requested, capacity));
                }
                _ => return PieceReservation::Stopped(DecodingStopped::Admission(report)),
            },
        };
        let reservation = match &self.held_in {
            Some(line) if !self.already_held => reservation.held_as(line),
            _ => reservation,
        };
        PieceReservation::Granted(reservation)
    }
}

#[cfg(test)]
impl PayloadDecoding {
    /// Decodes all of `payload` in this thread, every job's messages appended to `builder` in turn,
    /// for tests that compare what a payload decodes into. Each job starts from no charge and grows
    /// it, as a job behind the semaphore would.
    pub(crate) fn decode_all_for_tests(
        codec: &Arc<CompiledCodec>,
        payload: &[u8],
        builder: &mut RuntimeRecordBatchBuilder,
    ) -> error_stack::Result<usize, CodecError> {
        let executor = Executor::default();
        let mut decoding = PayloadDecoding::new(codec, payload.len(), PieceHistory::default())?;
        let mut appended = 0_usize;
        loop {
            let mut set = match decoding.choose_piece(&executor, usize::MAX, None) {
                PieceChoice::Read(span) => {
                    let piece =
                        Bytes::copy_from_slice(&payload[span.start..span.start + span.bytes]);
                    let mut charge = executor.charge_nothing(decoding.kind);
                    let limit = SetLimit {
                        messages: usize::MAX,
                        before_position: None,
                    };
                    match decoding.unfold_piece(&piece, limit, &mut charge, None) {
                        UnfoldStep::Unfolded(set) => set,
                        UnfoldStep::Again => continue,
                        step => {
                            panic!("the test executor's Data holds every test payload: {step:?}")
                        }
                    }
                }
                PieceChoice::Done(set) => set,
            };
            if set.is_whole() {
                appended += set.append_whole_to(codec, builder)?;
            } else {
                let outcome = set.append_to(codec, builder);
                appended += outcome.messages;
                if let Some(failed) = outcome.failed {
                    return Err(failed.report);
                }
            }
            match set.into_end() {
                SetEnd::More => {}
                SetEnd::Ended => return Ok(appended),
                SetEnd::Failed(failed) => return Err(failed.report),
            }
        }
    }
}

impl UnfoldedSet {
    /// The set of a payload that has nothing further to read.
    fn ended() -> Self {
        Self {
            messages: VecDeque::new(),
            end: SetEnd::Ended,
            whole: false,
        }
    }

    /// The empty set of an arriving payload whose next job needs bytes that have not arrived.
    fn awaiting() -> Self {
        Self {
            messages: VecDeque::new(),
            end: SetEnd::More,
            whole: false,
        }
    }

    /// The messages not appended yet.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.messages.len()
    }

    /// The zero-based position of the input value each message not appended yet came from, in
    /// order.
    pub(crate) fn message_inputs(&self) -> impl Iterator<Item = usize> + '_ {
        self.messages.iter().map(|message| message.input)
    }

    /// Whether the messages are a whole payload's, kept all or none in one batch.
    pub(crate) fn is_whole(&self) -> bool {
        self.whole
    }

    /// How the payload stands after these messages.
    #[cfg(test)]
    pub(crate) fn end(&self) -> &SetEnd {
        &self.end
    }

    /// The end of the payload after these messages, for a caller that appended them.
    pub(crate) fn into_end(self) -> SetEnd {
        self.end
    }

    /// Appends the messages not appended yet to `builder`, in order.
    ///
    /// A message that does not fit the schema closes the row it started and fails the payload at
    /// its position: the messages before it stay appended, and none after it is.
    pub(crate) fn append_to(
        &mut self,
        codec: &CompiledCodec,
        builder: &mut RuntimeRecordBatchBuilder,
    ) -> Appended {
        let mut appended = 0_usize;
        while let Some(UnfoldedMessage {
            input,
            output,
            value,
            bytes,
        }) = self.messages.pop_front()
        {
            let decoded = match &value {
                TransformedValue::Json(value) => decode_json_value(codec, value, builder),
                TransformedValue::Exact(value) => {
                    exact_json::decode_transformed(codec, value, builder)
                }
            };
            if let Err(cause) = finish_decoded_row(codec, builder, decoded) {
                self.messages.clear();
                return Appended {
                    messages: appended,
                    failed: Some(FailedValue {
                        report: CodecError::at(cause, UnfoldPosition::Output { input, output }),
                        value: bytes,
                    }),
                };
            }
            appended = appended
                .checked_add(1)
                .assured("a set holds fewer messages than memory has bytes");
        }
        Appended {
            messages: appended,
            failed: None,
        }
    }

    /// Appends every message of a whole payload to `builder`, or none of them.
    ///
    /// A message that does not fit the schema closes the row it started and drops the rows of the
    /// payload's earlier messages, so the builder keeps exactly the rows it held before.
    pub(crate) fn append_whole_to(
        &mut self,
        codec: &CompiledCodec,
        builder: &mut RuntimeRecordBatchBuilder,
    ) -> error_stack::Result<usize, CodecError> {
        let rows_before = builder.rows();
        let appended = self.append_to(codec, builder);
        if let Some(failed) = appended.failed {
            builder.abandon_rows_after(rows_before);
            return Err(failed.report);
        }
        Ok(appended.messages)
    }
}

impl CodecError {
    /// The failure `cause` reports, placed at `position` in the payload that was decoding.
    pub(crate) fn at(cause: Report<Self>, position: UnfoldPosition) -> Report<Self> {
        Report::new(Self::Unfold { position, cause })
    }
}

impl CompiledCodec {
    /// The one input value a protobuf payload holds, decoded as `message`.
    fn protobuf_input(
        &self,
        message: &prost_reflect::MessageDescriptor,
        payload: &[u8],
    ) -> error_stack::Result<JaqInput, CodecError> {
        let value = if self.schema.has_decimals {
            protobuf_decimal::decode(message, payload)
        } else {
            decode_protobuf_payload(message, payload)
        }
        .change_context_lazy(|| CodecError::ProtobufDecode {
            codec: self.name.as_str().to_string(),
        })?;
        JaqInput::try_from(value).change_context_lazy(|| CodecError::ProtobufJaqInput {
            codec: self.name.as_str().to_string(),
        })
    }
}

fn transformed_held_bytes(value: &TransformedValue) -> u64 {
    let heap = match value {
        TransformedValue::Json(value) => json_heap_bytes(value),
        TransformedValue::Exact(value) => value.get().len().arch_into(),
    };
    let wrapper: u64 = size_of::<TransformedValue>().arch_into();
    wrapper.checked_add(heap).assured(BYTES_IN_MEMORY)
}

/// The bytes `value` keeps outside its own node.
fn json_heap_bytes(value: &JsonValue) -> u64 {
    let node: u64 = size_of::<JsonValue>().arch_into();
    match value {
        JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_) => 0,
        JsonValue::String(text) => text.capacity().arch_into(),
        JsonValue::Array(items) => {
            let capacity: u64 = items.capacity().arch_into();
            let mut bytes = capacity.checked_mul(node).assured(BYTES_IN_MEMORY);
            for item in items {
                bytes = bytes
                    .checked_add(json_heap_bytes(item))
                    .assured(BYTES_IN_MEMORY);
            }
            bytes
        }
        JsonValue::Object(members) => {
            // Each member keeps its key, its value and its hash, and the index keeps one slot and
            // one control byte for it.
            let member: u64 =
                (size_of::<String>() + size_of::<JsonValue>() + 2 * size_of::<usize>() + 1)
                    .arch_into();
            let count: u64 = members.len().arch_into();
            let mut bytes = count.checked_mul(member).assured(BYTES_IN_MEMORY);
            for (key, value) in members {
                let key_bytes: u64 = key.capacity().arch_into();
                bytes = bytes
                    .checked_add(key_bytes)
                    .and_then(|bytes| bytes.checked_add(json_heap_bytes(value)))
                    .assured(BYTES_IN_MEMORY);
            }
            bytes
        }
    }
}

#[cfg(test)]
#[path = "payload_decoding_tests.rs"]
mod tests;
