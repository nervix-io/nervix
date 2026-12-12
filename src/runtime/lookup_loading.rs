//! Loading a hash map lookup from its resource file.
//!
//! Layer: data plane.
//! - **Owns.** Reading a lookup's resource file through its codec: value by value through the
//!   shared payload decoding for a codec that reads payloads in pieces, and line by line, one
//!   payload per line, for every other codec, a line longer than the read buffer counted in the
//!   relay memory class while it is held; the lookup's record batch and key index; and naming where
//!   in the file each entry came from.
//! - **Depends on.** The resource store's content paths, the shared payload decoding, the compiled
//!   codec, the bounded executor and the byte-class kernels.
//! - **Must not know.** Plexus parsing, registry validation, placement, or the graph nodes that
//!   call the lookup.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a lookup reads its resource file while its domain's execution is built"
    )
)]

use std::{
    fmt,
    io::{self, SeekFrom},
    ops::RangeInclusive,
    path::Path,
};

use bytes::Bytes;
use error_stack::ResultExt as _;
use nervix_execution::{AdmissionError, Executor, MemoryClass, Reservation};
use nervix_jaq::JaqStreamingFormat;
use nervix_simd_kernels::ByteClass;
use tokio::{
    fs::File,
    io::{AsyncReadExt as _, AsyncSeekExt as _},
};

use super::{
    ingest_decoding::{SourcedDecodeFailure, stopped_decoding, unfold_whole_payload},
    *,
};
use crate::runtime_schema::{
    ChargedSet, CodecError, CompiledCodec, JsonDecoder, PayloadDecoding, PayloadSource,
    PieceHistory, RuntimeRecordBatch, RuntimeRecordBatchBuilder, SetEnd, SetLimit, SourcedStop,
    UnfoldPosition,
};

pub(in crate::runtime) type LookupRuntimeResult<T> = Result<T, Report<LookupRuntimeError>>;

/// Where in a lookup's resource file an entry came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum LookupFilePlace {
    /// A line of a file read line by line, numbered from one.
    Line(usize),
    /// A value of a file read value by value, numbered from zero, with the line, numbered from one,
    /// its text starts on when the file is text.
    Value {
        position: usize,
        line: Option<usize>,
    },
}

impl fmt::Display for LookupFilePlace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Line(line) => write!(f, "line {line}"),
            Self::Value {
                position,
                line: Some(line),
            } => write!(f, "value {position} starting on line {line}"),
            Self::Value {
                position,
                line: None,
            } => write!(f, "value {position}"),
        }
    }
}

#[derive(Debug, Error)]
pub(in crate::runtime) enum LookupRuntimeError {
    #[error("resource store is not attached")]
    ResourceStoreUnavailable,
    #[error(
        "failed to resolve path '{path}' in resource '{resource}' for lookup '{lookup}' in domain \
         '{domain}'"
    )]
    ResolveContentPath {
        domain: DomainName,
        lookup: LookupName,
        resource: ResourceName,
        path: String,
    },
    #[error("failed to open lookup file '{path}' for lookup '{lookup}' in domain '{domain}'")]
    OpenFile {
        domain: DomainName,
        lookup: LookupName,
        path: PathBuf,
    },
    #[error("failed to read lookup file '{path}' for lookup '{lookup}'")]
    ReadFile { lookup: LookupName, path: PathBuf },
    /// A line of a file read line by line is not UTF-8. The validation failure beneath names where.
    #[error("lookup '{lookup}' line {line} is not UTF-8 text")]
    LineNotText { lookup: LookupName, line: usize },
    /// A line needs more memory than its whole memory class holds, which no wait could grant. The
    /// admission refusal beneath names the class and both sizes.
    #[error("lookup '{lookup}' line {line} is larger than its memory class can ever hold")]
    LineExceedsMemory { lookup: LookupName, line: usize },
    #[error("failed to decode lookup '{lookup}' {place}")]
    Decode {
        lookup: LookupName,
        place: LookupFilePlace,
    },
    /// The node's bounded execution admits no more work, which judged nothing of the file.
    #[error("the node's bounded execution did not admit lookup '{lookup}' {place}")]
    NotAdmitted {
        lookup: LookupName,
        place: LookupFilePlace,
    },
    #[error("failed to build lookup '{lookup}' record batch")]
    BuildBatch { lookup: LookupName },
    #[error("failed to read lookup '{lookup}' key field '{key}' at {place}")]
    ReadKey {
        lookup: LookupName,
        place: LookupFilePlace,
        key: FieldName,
    },
    #[error("lookup '{lookup}' {place} is missing key field '{key}'")]
    MissingKey {
        lookup: LookupName,
        place: LookupFilePlace,
        key: FieldName,
    },
}

impl Runtime {
    pub(in crate::runtime) async fn load_lookup_runtime(
        &self,
        lookup: LookupResourcePlan,
        codec: Arc<CompiledCodec>,
    ) -> LookupRuntimeResult<LookupRuntime> {
        let domain = &lookup.resource.domain;
        let Some(resource_store) = self.inner.resource_store.load_full() else {
            return Err(Report::new(LookupRuntimeError::ResourceStoreUnavailable));
        };
        let path = resource_store
            .resolve_content_path(&lookup.resource, &lookup.path)
            .change_context(LookupRuntimeError::ResolveContentPath {
                domain: domain.clone(),
                lookup: lookup.name.clone(),
                resource: lookup.resource.identifier.clone(),
                path: lookup.path.clone(),
            })?;
        let file = File::open(&path).await.map_err(|source| {
            Report::new(source).change_context(LookupRuntimeError::OpenFile {
                domain: domain.clone(),
                lookup: lookup.name.clone(),
                path: path.clone(),
            })
        })?;
        let executor = self.executor();
        let reading = LookupFileReading {
            executor,
            lookup: &lookup.name,
            path: &path,
            codec: &codec,
            set_messages: self.inner.data_plane.ingest_group_max_rows().arch_into(),
            chunk_bytes: executor.limits().bulk_chunk_bytes.as_u64().arch_into(),
        };
        let entries = match codec.piece_format() {
            Some(format) => reading.read_values(file, format).await?,
            None => reading.read_lines(file).await?,
        };
        let index = reading.index_keys(&entries, &lookup.key_field).await?;

        let dispatcher = self.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let metrics = self.inner.metrics.resolve_global_node_message_metrics(
            domain,
            ModelKind::Lookup,
            &ModelName::from(&lookup.name),
            physical_node_id,
            "received",
        );
        Ok(LookupRuntime::new(
            executor,
            lookup,
            codec.schema(),
            entries.batch,
            index,
            metrics,
        ))
    }
}

/// One read of a lookup's resource file into its entries.
struct LookupFileReading<'r> {
    executor: &'r Executor,
    lookup: &'r LookupName,
    path: &'r Path,
    codec: &'r Arc<CompiledCodec>,
    /// The most messages one job of a value-by-value read produces before they join the batch, the
    /// bound an ingest group closes at.
    set_messages: usize,
    /// The bytes a read buffer holds: one bulk chunk.
    chunk_bytes: usize,
}

/// The entries of a lookup's file in one batch, with where in the file each came from.
struct DecodedEntries {
    batch: RuntimeRecordBatch,
    origins: EntryOrigins,
}

/// Where in a lookup's file each row of its batch came from, in row order.
enum EntryOrigins {
    /// The line, numbered from one, of a file read line by line.
    Lines(Vec<usize>),
    /// The value, numbered from zero, of a file read value by value, and what finds where a value
    /// starts.
    Values {
        positions: Vec<usize>,
        values: ReadValues,
    },
}

/// What a value-by-value read of a file kept to find, afterwards, where one of its values starts.
struct ReadValues {
    format: JaqStreamingFormat,
    file_bytes: u64,
    /// Where each job of the read started, in file order.
    starts: Vec<ValueStart>,
}

/// Where the reading of one value of a file starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ValueStart {
    /// The value's position, numbered from zero.
    position: usize,
    /// The file's bytes before it, any space before the value included.
    offset: u64,
}

/// A lookup file read piece by piece from `base` on, as one payload for the shared decoding.
struct FilePieces {
    file: File,
    base: u64,
}

impl FilePieces {
    async fn open(path: &Path, base: u64) -> io::Result<Self> {
        let file = File::open(path).await?;
        Ok(Self { file, base })
    }
}

impl PayloadSource for FilePieces {
    type Error = io::Error;

    /// Reads the piece from the file. Its bytes are covered by the job's charge, which the decoding
    /// takes before it asks for them.
    async fn piece(&mut self, start: usize, bytes: usize) -> Result<Bytes, io::Error> {
        let start: u64 = start.arch_into();
        let at = self
            .base
            .checked_add(start)
            .assured("a piece lies within the file it is read from");
        self.file.seek(SeekFrom::Start(at)).await?;
        let mut piece = vec![0_u8; bytes];
        self.file.read_exact(&mut piece).await?;
        Ok(Bytes::from(piece))
    }
}

/// The byte that ends a line of a file read line by line.
struct LineEnd;

impl ByteClass for LineEnd {
    const ORDINARY: RangeInclusive<u8> = u8::MIN..=u8::MAX;
    const LISTED: &'static [u8] = b"\n";
}

/// The next line of a file read line by line.
enum NextLine<'b> {
    /// A line the read buffer holds whole, without its line end.
    Held { number: usize, bytes: &'b [u8] },
    /// A line longer than the read buffer, which starts `start` bytes into the file.
    Long { number: usize, start: u64 },
}

/// A lookup file read line by line through one read buffer of a fixed size.
///
/// A line ends at `\n`, and a `\r` before it is not the line's. The last line needs no line end.
/// The buffer is the one memory this reader holds outside its class, and its size is fixed: a
/// line longer than it is handed back by where it starts, for its caller to read counted.
struct LookupLines {
    file: File,
    buffer: Vec<u8>,
    capacity: usize,
    /// Where the next line starts in the buffer.
    start: usize,
    /// The file's bytes before the buffer's first one.
    offset: u64,
    /// Whether the file has no bytes after the buffer's.
    ended: bool,
    /// The lines read so far.
    lines: usize,
}

impl LookupLines {
    fn new(file: File, capacity: usize) -> Self {
        Self {
            file,
            buffer: Vec::with_capacity(capacity),
            capacity,
            start: 0,
            offset: 0,
            ended: false,
            lines: 0,
        }
    }

    /// The next line, or none at the end of the file.
    async fn next(&mut self) -> io::Result<Option<NextLine<'_>>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let rest = self
                .buffer
                .get(self.start..)
                .verified("the next line starts within the buffer");
            if let Some(length) = LineEnd::first_in(rest) {
                let line_start = self.start;
                let line_end = line_start
                    .checked_add(length)
                    .assured("a line ends within the buffer it was found in");
                self.start = line_end
                    .checked_add(1)
                    .assured("the line end is a byte of the buffer");
                let number = self.count_line();
                let line = self
                    .buffer
                    .get(line_start..line_end)
                    .verified("the line lies within the buffer");
                return Ok(Some(NextLine::Held {
                    number,
                    bytes: without_carriage_return(line),
                }));
            }
            if self.ended {
                if self.start == self.buffer.len() {
                    return Ok(None);
                }
                let line_start = self.start;
                self.start = self.buffer.len();
                let number = self.count_line();
                let line = self
                    .buffer
                    .get(line_start..)
                    .verified("the last line lies within the buffer");
                return Ok(Some(NextLine::Held {
                    number,
                    bytes: line,
                }));
            }
            // The rest holds no line end: move it to the front of the buffer and read on.
            if self.start > 0 {
                let moved: u64 = self.start.arch_into();
                self.offset = self
                    .offset
                    .checked_add(moved)
                    .assured("the buffer's offset stays within the file");
                self.buffer.drain(..self.start);
                self.start = 0;
            }
            let filled = self.buffer.len();
            if filled == self.capacity {
                let number = self.count_line();
                return Ok(Some(NextLine::Long {
                    number,
                    start: self.offset,
                }));
            }
            self.buffer.resize(self.capacity, 0);
            let read = self.file.read(&mut self.buffer[filled..]).await;
            let read = match read {
                Ok(read) => read,
                Err(error) => {
                    self.buffer.truncate(filled);
                    return Err(error);
                }
            };
            let end = filled
                .checked_add(read)
                .assured("a read fills at most the buffer's free bytes");
            self.buffer.truncate(end);
            if read == 0 {
                self.ended = true;
            }
        }
    }

    /// Goes on reading lines `at` bytes into the file, after a long line its caller read.
    async fn resume(&mut self, at: u64) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(at)).await?;
        self.buffer.clear();
        self.start = 0;
        self.offset = at;
        self.ended = false;
        Ok(())
    }

    fn count_line(&mut self) -> usize {
        self.lines = self
            .lines
            .checked_add(1)
            .assured("a file holds fewer lines than it has bytes");
        self.lines
    }
}

/// `line` without the `\r` its line end began with.
fn without_carriage_return(line: &[u8]) -> &[u8] {
    match line.split_last() {
        Some((b'\r', before)) => before,
        Some(_) | None => line,
    }
}

/// A line longer than the read buffer, read whole and counted in the relay class.
struct LongLine {
    /// The line, without its line end.
    bytes: Vec<u8>,
    /// The file's bytes the line takes, its line end included.
    consumed: u64,
    /// The relay class's charge for the line's bytes.
    charge: Reservation,
}

/// Why a long line was not read.
enum LongLineFailure {
    Read(io::Error),
    Admission(Report<AdmissionError>),
}

impl LookupFileReading<'_> {
    /// Reads every value of a file whose codec reads its payload in pieces, as one payload decoded
    /// in sets through the shared decoding.
    async fn read_values(
        &self,
        file: File,
        format: JaqStreamingFormat,
    ) -> LookupRuntimeResult<DecodedEntries> {
        let metadata = file
            .metadata()
            .await
            .map_err(|error| self.read_failed(error))?;
        let file_bytes = metadata.len();
        let decoding =
            PayloadDecoding::new(self.codec, file_bytes.arch_into(), PieceHistory::default())
                .change_context_lazy(|| LookupRuntimeError::Decode {
                    lookup: self.lookup.clone(),
                    place: LookupFilePlace::Value {
                        position: 0,
                        line: None,
                    },
                })?;
        let mut decoding = Some(decoding);
        let mut source = FilePieces { file, base: 0 };
        let schema = self.codec.schema();
        let mut builder = schema.batch_builder(0);
        let mut positions = Vec::new();
        let mut values = ReadValues {
            format,
            file_bytes,
            starts: Vec::new(),
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let state = decoding
                .as_ref()
                .verified("the decoding is in place between its sets");
            let start = ValueStart {
                position: state.next_position(),
                offset: state
                    .next_offset()
                    .verified("a decoding with values left knows where the next one starts")
                    .arch_into(),
            };
            values.starts.push(start);
            let limit = SetLimit {
                messages: self.set_messages,
                before_position: None,
            };
            let next =
                PayloadDecoding::next_set_from(self.executor, &mut decoding, &mut source, limit)
                    .await;
            let ChargedSet { mut set, charge } = match next {
                Ok(charged) => charged,
                Err(SourcedStop::Source(error)) => return Err(self.read_failed(error)),
                Err(SourcedStop::Decoding(stopped)) => {
                    let report = match stopped_decoding(self.codec, stopped) {
                        Ok(report) => report,
                        Err(refusal) => {
                            return Err(refusal.change_context(LookupRuntimeError::NotAdmitted {
                                lookup: self.lookup.clone(),
                                place: LookupFilePlace::Value {
                                    position: start.position,
                                    line: None,
                                },
                            }));
                        }
                    };
                    return Err(self.value_failed(&values, report, start.position).await);
                }
            };
            // Each row remembers the value it came from; the rows of messages that were not
            // appended are forgotten again below.
            let held = positions.len();
            positions.extend(set.message_inputs());
            // A streaming format's set is never a whole payload's, so its messages are appended
            // one by one, up to the first that does not fit the schema.
            let appended = set.append_to(self.codec, &mut builder);
            // Every message of the job is appended, so the charge that held them goes back.
            drop(charge);
            let rows = held
                .checked_add(appended.messages)
                .assured("the batch holds fewer rows than memory has bytes");
            positions.truncate(rows);
            if let Some(failed) = appended.failed {
                return Err(self
                    .value_failed(&values, failed.report, start.position)
                    .await);
            }
            match set.into_end() {
                SetEnd::More => {}
                SetEnd::Ended => break,
                SetEnd::Failed(failed) => {
                    return Err(self
                        .value_failed(&values, failed.report, start.position)
                        .await);
                }
            }
        }
        let batch = builder
            .finish()
            .change_context_lazy(|| LookupRuntimeError::BuildBatch {
                lookup: self.lookup.clone(),
            })?;
        Ok(DecodedEntries {
            batch,
            origins: EntryOrigins::Values { positions, values },
        })
    }

    /// Reads every line of a file whose codec reads a payload whole, each non-blank line one
    /// payload.
    async fn read_lines(&self, file: File) -> LookupRuntimeResult<DecodedEntries> {
        let schema = self.codec.schema();
        // The whole file is one batch, so it is decoded into one set of Arrow columns rather than
        // one batch per line. Blank lines are skipped and a JAQ-backed codec may unfold one line
        // into any number of rows, so each row remembers the line it came from for the diagnostics
        // below.
        let mut builder = schema.batch_builder(0);
        let mut decoder = JsonDecoder::default();
        let mut row_lines = Vec::new();
        let mut lines = LookupLines::new(file, self.chunk_bytes);
        loop {
            nervix_primitives::task::consume_budget().await;
            let next = lines
                .next()
                .await
                .map_err(|error| self.read_failed(error))?;
            let (number, messages) = match next {
                None => break,
                Some(NextLine::Held { number, bytes }) => {
                    let Some(text) = self.line_text(bytes, number)? else {
                        continue;
                    };
                    let messages = self
                        .decode_held_line(text.as_bytes(), number, &mut decoder, &mut builder)
                        .await?;
                    (number, messages)
                }
                Some(NextLine::Long { number, start }) => {
                    let long = self.read_long_line(start, number).await?;
                    let after = start
                        .checked_add(long.consumed)
                        .assured("a line lies within its file");
                    lines
                        .resume(after)
                        .await
                        .map_err(|error| self.read_failed(error))?;
                    let messages = self
                        .decode_long_line(long, start, number, &mut decoder, &mut builder)
                        .await?;
                    (number, messages)
                }
            };
            row_lines.extend(std::iter::repeat_n(number, messages));
        }
        let batch = builder
            .finish()
            .change_context_lazy(|| LookupRuntimeError::BuildBatch {
                lookup: self.lookup.clone(),
            })?;
        Ok(DecodedEntries {
            batch,
            origins: EntryOrigins::Lines(row_lines),
        })
    }

    /// The text of line `number`, or none when it is blank, which no entry comes from.
    fn line_text<'b>(
        &self,
        bytes: &'b [u8],
        number: usize,
    ) -> LookupRuntimeResult<Option<&'b str>> {
        let text = std::str::from_utf8(bytes).map_err(|error| {
            Report::new(error).change_context(LookupRuntimeError::LineNotText {
                lookup: self.lookup.clone(),
                line: number,
            })
        })?;
        if text.trim().is_empty() {
            return Ok(None);
        }
        Ok(Some(text))
    }

    /// Decodes line `number`, which the read buffer holds, into `builder`, answering how many
    /// entries it holds.
    async fn decode_held_line(
        &self,
        line: &[u8],
        number: usize,
        decoder: &mut JsonDecoder,
        builder: &mut RuntimeRecordBatchBuilder,
    ) -> LookupRuntimeResult<usize> {
        let decoded = decode_whole_payload(self.executor, self.codec, line, decoder, builder).await;
        match decoded {
            Ok(messages) => Ok(messages),
            Err(PayloadDecodeFailure::Codec(report)) => {
                Err(report.change_context(self.line_decode_failed(number)))
            }
            Err(PayloadDecodeFailure::NotAdmitted(report)) => {
                Err(report.change_context(self.line_not_admitted(number)))
            }
        }
    }

    /// Decodes line `number`, longer than the read buffer and read whole, into `builder`,
    /// answering how many entries it holds. A codec that unfolds the line reads it again from the
    /// file under a charge of its own, once this one is given back, so nothing waits for room while
    /// it holds the line.
    async fn decode_long_line(
        &self,
        long: LongLine,
        start: u64,
        number: usize,
        decoder: &mut JsonDecoder,
        builder: &mut RuntimeRecordBatchBuilder,
    ) -> LookupRuntimeResult<usize> {
        let LongLine { bytes, charge, .. } = long;
        let Some(text) = self.line_text(&bytes, number)? else {
            return Ok(0);
        };
        if !self.codec.transforms_on_ingestion() {
            let decoded =
                decode_whole_payload(self.executor, self.codec, text.as_bytes(), decoder, builder)
                    .await;
            // The line is decoded, so it goes, and its charge with it.
            drop(bytes);
            drop(charge);
            return match decoded {
                Ok(messages) => Ok(messages),
                Err(PayloadDecodeFailure::Codec(report)) => {
                    Err(report.change_context(self.line_decode_failed(number)))
                }
                Err(PayloadDecodeFailure::NotAdmitted(report)) => {
                    Err(report.change_context(self.line_not_admitted(number)))
                }
            };
        }
        let length = text.len();
        // The codec reads the line again from the file under a charge of its own, so the line and
        // its charge go first: nothing waits for room while it holds part of the class.
        drop(bytes);
        drop(charge);
        let mut source = FilePieces::open(self.path, start)
            .await
            .map_err(|error| self.read_failed(error))?;
        let unfolded =
            unfold_whole_payload(self.executor, self.codec, &mut source, length, builder).await;
        match unfolded {
            Ok(messages) => Ok(messages),
            Err(SourcedDecodeFailure::Source(error)) => Err(self.read_failed(error)),
            Err(SourcedDecodeFailure::Decode(PayloadDecodeFailure::Codec(report))) => {
                Err(report.change_context(self.line_decode_failed(number)))
            }
            Err(SourcedDecodeFailure::Decode(PayloadDecodeFailure::NotAdmitted(report))) => {
                Err(report.change_context(self.line_not_admitted(number)))
            }
        }
    }

    /// Reads line `number`, which starts `start` bytes into the file and is longer than the read
    /// buffer, counting it in the relay class as it grows. A growth the class has no room for now
    /// gives the line and its charge back, waits for room for what the line has reached, and reads
    /// it again; only a line larger than the whole class is refused.
    async fn read_long_line(&self, start: u64, number: usize) -> LookupRuntimeResult<LongLine> {
        match self.read_long_line_counted(start).await {
            Ok(long) => Ok(long),
            Err(LongLineFailure::Read(error)) => Err(self.read_failed(error)),
            Err(LongLineFailure::Admission(report)) => {
                if let AdmissionError::ExceedsBudget { .. } = report.current_context() {
                    return Err(
                        report.change_context(LookupRuntimeError::LineExceedsMemory {
                            lookup: self.lookup.clone(),
                            line: number,
                        }),
                    );
                }
                Err(report.change_context(self.line_not_admitted(number)))
            }
        }
    }

    async fn read_long_line_counted(&self, start: u64) -> Result<LongLine, LongLineFailure> {
        let chunk: u64 = self.chunk_bytes.arch_into();
        let mut file = File::open(self.path).await.map_err(LongLineFailure::Read)?;
        let held = super::state_memory::line(self.executor);
        let mut needed = chunk;
        'admission: loop {
            let mut charge = self
                .executor
                .reserve(MemoryClass::Relay, needed)
                .await
                .map_err(LongLineFailure::Admission)?
                .held_as(&held);
            file.seek(SeekFrom::Start(start))
                .await
                .map_err(LongLineFailure::Read)?;
            let mut bytes: Vec<u8> = Vec::new();
            loop {
                nervix_primitives::task::consume_budget().await;
                let held = bytes.len();
                let wanted = held
                    .checked_add(self.chunk_bytes)
                    .assured("a line is smaller than the address space");
                let target: u64 = wanted.arch_into();
                if let Err(report) = charge.grow_to(target) {
                    if let AdmissionError::BudgetExhausted { .. } = report.current_context() {
                        // Give the line and its charge back, then wait for room for all of it.
                        needed = target;
                        continue 'admission;
                    }
                    return Err(LongLineFailure::Admission(report));
                }
                bytes.reserve_exact(self.chunk_bytes);
                bytes.resize(wanted, 0);
                let read = file.read(&mut bytes[held..]).await;
                let read = match read {
                    Ok(read) => read,
                    Err(error) => return Err(LongLineFailure::Read(error)),
                };
                let end = held
                    .checked_add(read)
                    .assured("a read fills at most the bytes it was given");
                bytes.truncate(end);
                if read == 0 {
                    let consumed: u64 = bytes.len().arch_into();
                    return Ok(LongLine {
                        bytes,
                        consumed,
                        charge,
                    });
                }
                let arrived = bytes
                    .get(held..)
                    .verified("the bytes just read follow the ones held");
                if let Some(length) = LineEnd::first_in(arrived) {
                    let line_end = held
                        .checked_add(length)
                        .assured("the line end lies within the bytes read");
                    bytes.truncate(line_end);
                    let content = without_carriage_return(&bytes).len();
                    bytes.truncate(content);
                    let consumed: u64 = line_end
                        .checked_add(1)
                        .assured("the line end is a byte of the file")
                        .arch_into();
                    return Ok(LongLine {
                        bytes,
                        consumed,
                        charge,
                    });
                }
            }
        }
    }

    /// The index of `entries` by their key field, the later entry of a key replacing the earlier.
    async fn index_keys(
        &self,
        entries: &DecodedEntries,
        key: &FieldName,
    ) -> LookupRuntimeResult<HashMap<String, usize>> {
        let mut index = HashMap::new();
        let rows = entries.origins.rows();
        for row in 0..rows {
            nervix_primitives::task::consume_budget().await;
            let value = match entries.batch.value(row, key.as_str()) {
                Ok(value) => value,
                Err(report) => {
                    let place = self.row_place(&entries.origins, row).await;
                    return Err(report.change_context(LookupRuntimeError::ReadKey {
                        lookup: self.lookup.clone(),
                        place,
                        key: key.clone(),
                    }));
                }
            };
            let Some(value) = value else {
                let place = self.row_place(&entries.origins, row).await;
                return Err(Report::new(LookupRuntimeError::MissingKey {
                    lookup: self.lookup.clone(),
                    place,
                    key: key.clone(),
                }));
            };
            index.insert(value.to_key_fragment(), row);
        }
        Ok(index)
    }

    /// Where in the file `row` came from.
    async fn row_place(&self, origins: &EntryOrigins, row: usize) -> LookupFilePlace {
        match origins {
            EntryOrigins::Lines(lines) => {
                let line = lines
                    .get(row)
                    .verified("every row of the batch remembers its line");
                LookupFilePlace::Line(*line)
            }
            EntryOrigins::Values { positions, values } => {
                let position = positions
                    .get(row)
                    .verified("every row of the batch remembers its value");
                self.value_place(values, *position).await
            }
        }
    }

    /// The value at `position`, with the line it starts on in a text file.
    async fn value_place(&self, values: &ReadValues, position: usize) -> LookupFilePlace {
        let text = match values.format {
            JaqStreamingFormat::Json => true,
            JaqStreamingFormat::Cbor => false,
        };
        if !text {
            return LookupFilePlace::Value {
                position,
                line: None,
            };
        }
        let located = self.value_line(values, position).await;
        let line = match located {
            Ok(line) => line,
            Err(report) => {
                // The value's position still names it; only its line is left out.
                tracing::debug!(
                    lookup = %self.lookup,
                    position,
                    error = %format_args!("{report:#}"),
                    "could not find the line a lookup value starts on"
                );
                None
            }
        };
        LookupFilePlace::Value { position, line }
    }

    /// The line the value at `position` starts on: the line of the first byte, from where reading
    /// the value starts, that is not blank.
    async fn value_line(
        &self,
        values: &ReadValues,
        position: usize,
    ) -> LookupRuntimeResult<Option<usize>> {
        let Some(offset) = self.value_offset(values, position).await? else {
            return Ok(None);
        };
        self.line_at_first_text(offset)
            .await
            .map_err(|error| self.read_failed(error))
    }

    /// The line, numbered from one, of the first byte of the file at or after `offset` that is not
    /// blank, or none when only blank bytes follow it.
    async fn line_at_first_text(&self, offset: u64) -> io::Result<Option<usize>> {
        let mut file = File::open(self.path).await?;
        let mut buffer = vec![0_u8; self.chunk_bytes];
        let mut buffer_offset = 0_u64;
        let mut line_ends = 0_usize;
        loop {
            nervix_primitives::task::consume_budget().await;
            let read = file.read(&mut buffer).await?;
            if read == 0 {
                return Ok(None);
            }
            let bytes = buffer
                .get(..read)
                .verified("a read fills at most the buffer");
            let read_bytes: u64 = read.arch_into();
            let before_offset = match offset.checked_sub(buffer_offset) {
                Some(before) => usize::try_from(before.min(read_bytes))
                    .assured("a count no larger than one read fits usize"),
                None => 0,
            };
            let (before, after) = bytes.split_at(before_offset);
            line_ends = line_ends
                .checked_add(count_line_ends(before))
                .assured("a file holds fewer lines than it has bytes");
            if let Some(text) = after.iter().position(|byte| !byte.is_ascii_whitespace()) {
                let blank = after
                    .get(..text)
                    .verified("the first text byte lies within the bytes searched");
                line_ends = line_ends
                    .checked_add(count_line_ends(blank))
                    .assured("a file holds fewer lines than it has bytes");
                return Ok(Some(
                    line_ends
                        .checked_add(1)
                        .assured("a file holds fewer lines than it has bytes"),
                ));
            }
            line_ends = line_ends
                .checked_add(count_line_ends(after))
                .assured("a file holds fewer lines than it has bytes");
            buffer_offset = buffer_offset
                .checked_add(read_bytes)
                .assured("the bytes read lie within the file");
        }
    }

    /// Where reading the value at `position` starts: the start of the job that read it, or, for a
    /// later value of that job, where the decoding stands once it read the values before it again.
    async fn value_offset(
        &self,
        values: &ReadValues,
        position: usize,
    ) -> LookupRuntimeResult<Option<u64>> {
        let following = values
            .starts
            .partition_point(|start| start.position <= position);
        let Some(index) = following.checked_sub(1) else {
            return Ok(None);
        };
        let job = values
            .starts
            .get(index)
            .verified("the index lies before a partition point of the same list");
        if job.position == position {
            return Ok(Some(job.offset));
        }
        let target = position
            .checked_sub(job.position)
            .assured("the job started at or before the value");
        let rest = values
            .file_bytes
            .checked_sub(job.offset)
            .assured("a job starts within its file");
        let decoding = PayloadDecoding::new(self.codec, rest.arch_into(), PieceHistory::default())
            .change_context_lazy(|| self.value_decode_failed(job.position))?;
        let mut decoding = Some(decoding);
        let mut source = FilePieces::open(self.path, job.offset)
            .await
            .map_err(|error| self.read_failed(error))?;
        loop {
            nervix_primitives::task::consume_budget().await;
            let state = decoding
                .as_ref()
                .verified("the decoding is in place between its sets");
            if state.next_position() >= target {
                break;
            }
            let limit = SetLimit {
                messages: self.set_messages,
                before_position: Some(target),
            };
            let next =
                PayloadDecoding::next_set_from(self.executor, &mut decoding, &mut source, limit)
                    .await;
            let ChargedSet { set, charge } = match next {
                Ok(charged) => charged,
                Err(SourcedStop::Source(error)) => return Err(self.read_failed(error)),
                Err(SourcedStop::Decoding(stopped)) => {
                    return match stopped_decoding(self.codec, stopped) {
                        Ok(report) => {
                            Err(report.change_context(self.value_decode_failed(position)))
                        }
                        Err(refusal) => {
                            Err(refusal.change_context(LookupRuntimeError::NotAdmitted {
                                lookup: self.lookup.clone(),
                                place: LookupFilePlace::Value {
                                    position,
                                    line: None,
                                },
                            }))
                        }
                    };
                }
            };
            // The values before the one sought are read only to find where it starts.
            drop(charge);
            match set.into_end() {
                SetEnd::More => {}
                SetEnd::Ended => return Ok(None),
                SetEnd::Failed(failed) => {
                    return Err(failed
                        .report
                        .change_context(self.value_decode_failed(position)));
                }
            }
        }
        let state = decoding
            .as_ref()
            .verified("the decoding is in place between its sets");
        if state.next_position() != target {
            return Ok(None);
        }
        let Some(read) = state.next_offset() else {
            return Ok(None);
        };
        let read: u64 = read.arch_into();
        Ok(Some(
            job.offset
                .checked_add(read)
                .assured("a value starts within its file"),
        ))
    }

    /// The failure of the value-by-value read at the value `report` names, or at `started`, where
    /// the failed job began, when it names none.
    async fn value_failed(
        &self,
        values: &ReadValues,
        report: Report<CodecError>,
        started: usize,
    ) -> Report<LookupRuntimeError> {
        let position = match report.current_context() {
            CodecError::Unfold { position, .. } => match position {
                UnfoldPosition::Input { input } | UnfoldPosition::Output { input, .. } => *input,
            },
            _ => started,
        };
        let place = self.value_place(values, position).await;
        report.change_context(LookupRuntimeError::Decode {
            lookup: self.lookup.clone(),
            place,
        })
    }

    fn value_decode_failed(&self, position: usize) -> LookupRuntimeError {
        LookupRuntimeError::Decode {
            lookup: self.lookup.clone(),
            place: LookupFilePlace::Value {
                position,
                line: None,
            },
        }
    }

    fn line_decode_failed(&self, number: usize) -> LookupRuntimeError {
        LookupRuntimeError::Decode {
            lookup: self.lookup.clone(),
            place: LookupFilePlace::Line(number),
        }
    }

    fn line_not_admitted(&self, number: usize) -> LookupRuntimeError {
        LookupRuntimeError::NotAdmitted {
            lookup: self.lookup.clone(),
            place: LookupFilePlace::Line(number),
        }
    }

    fn read_failed(&self, error: io::Error) -> Report<LookupRuntimeError> {
        Report::new(error).change_context(LookupRuntimeError::ReadFile {
            lookup: self.lookup.clone(),
            path: self.path.to_path_buf(),
        })
    }
}

impl EntryOrigins {
    /// The rows of the batch the origins describe.
    fn rows(&self) -> usize {
        match self {
            Self::Lines(lines) => lines.len(),
            Self::Values { positions, .. } => positions.len(),
        }
    }
}

/// The line ends `bytes` holds.
fn count_line_ends(bytes: &[u8]) -> usize {
    let mut count = 0_usize;
    let mut from = 0_usize;
    while let Some(rest) = bytes.get(from..)
        && let Some(found) = LineEnd::first_in(rest)
    {
        count = count
            .checked_add(1)
            .assured("a buffer holds fewer line ends than bytes");
        let line_end = from
            .checked_add(found)
            .assured("a line end lies within the buffer");
        from = line_end
            .checked_add(1)
            .assured("the line end is a byte of the buffer");
    }
    count
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "lookup_loading_tests.rs"]
mod tests;
