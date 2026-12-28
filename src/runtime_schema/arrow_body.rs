//! The Arrow IPC body a batch travels as, and the only way to produce or consume one.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Encoding a batch into one shared immutable body and decoding a body back into a
//!   batch, both off the async workers and both charged to the budget of the carriage they travel
//!   under before they allocate.
//! - **Depends on.** The executor that admits and charges the work, the IPC stream scan that checks
//!   a body and opens Arrow's reader over it, and Arrow's IPC writer.
//! - **Must not know.** Who sends the body, how many destinations it has, or what happens to the
//!   batch afterwards.
//!
//! There is deliberately no synchronous alternative beside these entry points. A body is encoded
//! once and shared: every destination and every retry sends the same allocation, charged once, and
//! reserves its own outstanding-delivery bytes separately.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroUsize;

use arch_into::ArchInto as _;
use arrow_array::{Int64Array, RecordBatch, RecordBatchOptions, new_empty_array};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{
    ArrowError, DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{
    Attempt, BudgetedBuffer, BufferLimitExceeded, Charge, ChargeReturn, ChargedBytes, CpuForm,
    CpuSemaphore, DataKind, ExecutionError, ExecutionFailure, Executor, Reservation,
};
use nervix_primitives::sync::StdArc;
use thiserror::Error;

use super::{
    ARROW_BUFFER_ALIGNMENT, CompiledSchema, RowsLayout, RuntimeRecordBatch, batch_payload_bytes,
    ipc_stream::{IpcFramingDefect, IpcMessages, IpcStreamError},
};
use crate::std_collection_memory::{grown_vector_peak, std_shared_allocation_bytes};

/// Why a relay body could not be produced or consumed.
#[derive(Debug, Error)]
pub enum ArrowBodyError {
    #[error("the node has no relay capacity for this body")]
    Admission,
    #[error("the relay body could not be admitted for execution")]
    Execution,
    #[error("the relay body was cancelled before it finished")]
    Cancelled,
    /// The rows hold a type no Arrow body of Nervix carries, so what they encode to is unknown.
    #[error("the size of the relay body could not be counted from its rows")]
    Uncounted,
    #[error("a relay body of {size} bytes exceeds the {limit} byte limit")]
    BodyTooLarge { size: u64, limit: u64 },
    /// The writer's output outgrew the carriage's encoded limit before the body was complete.
    #[error("the encoded body reached {reached} bytes, past the {limit} byte limit")]
    EncodedPastLimit { reached: u64, limit: u64 },
    #[error("a decoded relay batch of {size} bytes exceeds the {limit} byte limit")]
    DecodedTooLarge { size: u64, limit: u64 },
    #[error("a relay body of {sections} Arrow sections exceeds the {limit} this operation accepts")]
    TooManySections { sections: usize, limit: usize },
    #[error("the relay body carried no Arrow section")]
    NoSection,
    #[error("failed to encode the relay body: {reason}")]
    Encode { reason: String },
    #[error("failed to decode the relay body: {reason}")]
    Decode { reason: String },
    #[error("the relay body's Arrow stream is misframed: {defect}")]
    Framing { defect: IpcFramingDefect },
    /// A decimal column holds a value with more digits than its type's precision, which Arrow does
    /// not check when it decodes the column.
    #[error(
        "field '{field}' of the relay body holds a DECIMAL value with more digits than its type"
    )]
    DecimalOutsideDigits { field: String },
}

impl ArrowBodyError {
    /// A growing encoding that produced no body: its charge was not granted, or its job did not
    /// run to its end.
    fn from_growing(failure: Report<ExecutionFailure>) -> Report<Self> {
        let context = match failure.current_context() {
            ExecutionFailure::Admission => Self::Admission,
            ExecutionFailure::Execution => Self::Execution,
        };
        failure.change_context(context)
    }

    /// A failure of the Arrow writer. It is past the carriage's limit exactly when the budgeted
    /// buffer it writes into refused to grow beyond that limit; anything else fails the encoding.
    fn writing(error: ArrowError) -> Report<Self> {
        if let ArrowError::IoError(_, source) = &error
            && let Some(cause) = source.get_ref()
            && let Some(exceeded) = cause.downcast_ref::<BufferLimitExceeded>()
        {
            let context = Self::EncodedPastLimit {
                reached: exceeded.required,
                limit: exceeded.limit,
            };
            return Report::new(error).change_context(context);
        }
        Self::encoding(error)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the typed Arrow encoding failure conversion"
        )
    )]
    fn encoding(error: impl ToString) -> Report<Self> {
        Report::new(Self::Encode {
            reason: error.to_string(),
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the typed Arrow decoding failure conversion"
        )
    )]
    fn decoding(error: impl ToString) -> Report<Self> {
        Report::new(Self::Decode {
            reason: error.to_string(),
        })
    }

    /// A body the scan refused, with what the scan found beneath: misframed, naming what its
    /// framing gets wrong, or one that does not decode for what its stream declares.
    fn refused(refusal: Report<IpcStreamError>) -> Report<Self> {
        let context = match refusal.current_context() {
            IpcStreamError::Framing { defect } => Self::Framing {
                defect: defect.clone(),
            },
            declared => Self::Decode {
                reason: declared.to_string(),
            },
        };
        refusal.change_context(context)
    }
}

/// What projecting the rows of one snapshot section and writing it take, by the steps that spend
/// them, at most: the projected columns while they exist, what Arrow's IPC writer holds beside them
/// while it writes the section, and the section's own bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SectionEncoding {
    /// The projected columns and the gather that builds them.
    pub(crate) projection: u64,
    /// The writer's copy of the section's body, which grows as a vector does, and the message
    /// builders it frames the body with.
    pub(crate) writer: u64,
    /// The section: its framing and its body.
    pub(crate) encoded: u64,
}

impl SectionEncoding {
    /// The section's padded body, the measured empty section, and one extra alignment for the
    /// lengths a non-empty batch adds to its message.
    pub(crate) fn encoded_bound(body: u64, empty_section: u64) -> Option<u64> {
        empty_section
            .checked_add(ARROW_BUFFER_ALIGNMENT)?
            .checked_add(body)
    }

    /// The charge for sized columns beside their output section and the writer's temporary IPC
    /// buffers. The writer can hold both allocations while growing its copy of the body.
    pub(crate) fn with_growing_writer(projection: u64, encoded: u64) -> Option<Self> {
        let written = usize::try_from(encoded).ok()?;
        let writer = grown_vector_peak(written)?.arch_into();
        Some(Self {
            projection,
            writer,
            encoded,
        })
    }

    /// What the projection and the writer hold beside the section, which comes back once the
    /// section is written. Nothing when that does not fit a `u64`.
    pub(crate) fn working(&self) -> Option<u64> {
        self.projection.checked_add(self.writer)
    }
}

/// What a snapshot section takes beside the values of its rows, at most.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SectionFraming {
    /// The section itself takes this, however many rows it holds.
    pub(crate) section: u64,
    /// Each row takes this, because a section says of every row whether its values are null once
    /// one of them is. A row without a null does not show that in its own length.
    pub(crate) row: u64,
}

/// What decoding one snapshot section into a batch takes, by the steps of Arrow's IPC reader, at
/// most: what the decoded batch keeps, and what the decoding borrows beside it until it ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SectionDecoding {
    /// The section's body, which the reader copies whole and reads every column from in place,
    /// with the messages it reads beside the body, both within the section's own bytes; and the
    /// decoded schema, arrays and the shared handle of their body.
    pub(crate) kept: u64,
    /// The array data each array is built from, and the batches the decoding collects.
    pub(crate) scratch: u64,
}

impl SectionDecoding {
    /// Everything the decoding takes at once. Nothing when that does not fit a `u64`.
    pub(crate) fn total(&self) -> Option<u64> {
        self.kept.checked_add(self.scratch)
    }
}

/// What Arrow's buffer shares its bytes through, at most: one counted allocation of their pointer,
/// their length and how they are freed.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an Arrow buffer shares its bytes through one counted allocation of their \
                  pointer, length and deallocation"
    )
)]
pub(crate) const SHARED_BUFFER_BYTES: u64 = 64;

/// What a decoded snapshot section keeps of each byte it was encoded in: the reader copies the
/// section's body whole into one allocation and builds every column over that copy in place.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Arrow's IPC reader copies a section's body into one buffer and builds every \
                  column over it zero-copy"
    )
)]
pub(crate) const SNAPSHOT_SECTION_KEPT_BYTES_PER_ENCODED_BYTE: u64 = 1;

/// Which budget and which limits one Arrow body is produced and consumed under. A body's carriage
/// is a property of the path it travels, so a relay batch and a sealed snapshot section never
/// share a ceiling or a memory class by accident.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrowBodyCarriage {
    /// One relay batch on the data plane, reserved in the node's total as work of its kind: a batch
    /// encoded to send to another node is transfer work, and one decoded from what the node
    /// received finishes work it accepted.
    Relay(DataKind),
    /// One Arrow section of a sealed runtime snapshot on the bulk path.
    SnapshotSection,
}

impl ArrowBodyCarriage {
    fn charge(self, executor: &Executor) -> Charge {
        match self {
            Self::Relay(kind) => Charge::Data(kind),
            Self::SnapshotSection => Charge::Data(executor.working_data_kind(DataKind::Quiesce)),
        }
    }

    /// The semaphore encoding or decoding a body of this carriage waits behind once the body is
    /// larger than an inline job, since one Arrow write or read over the whole body cannot yield.
    /// Both carriages are data-plane work. A snapshot section that serves other work, such as a
    /// page of state another node inspects, names that work's semaphore through the `_within`
    /// codecs.
    const fn semaphore(self) -> CpuSemaphore {
        match self {
            Self::Relay(_) | Self::SnapshotSection => CpuSemaphore::DataPath,
        }
    }

    /// How encoding or decoding a body of this carriage runs: inline while the body is small, and
    /// behind [`Self::semaphore`] once it is larger.
    const fn form(self) -> CpuForm {
        CpuForm::BySize(self.semaphore())
    }

    fn encoded_limit(self, executor: &Executor) -> u64 {
        match self {
            Self::Relay(_) => executor.limits().relay_encoded_bytes.as_u64(),
            Self::SnapshotSection => executor.limits().snapshot_section_bytes.as_u64(),
        }
    }

    fn decoded_limit(self, executor: &Executor) -> u64 {
        match self {
            Self::Relay(_) => executor.limits().relay_decoded_bytes.as_u64(),
            Self::SnapshotSection => executor.limits().snapshot_section_bytes.as_u64(),
        }
    }
}

/// What one caller accepts from an untrusted body, checked before the bytes it describes are
/// turned into columns.
struct BodyContract {
    decoded_limit: u64,
    /// The exact schema the body must declare, when the caller already knows it.
    schema: Option<StdArc<ArrowSchema>>,
    /// How many Arrow sections the body may carry.
    max_sections: NonZeroUsize,
    /// The budget and ceilings this body travels under.
    carriage: ArrowBodyCarriage,
}

impl BodyContract {
    /// The most the body may decode into: what its caller accepts, within its carriage's ceiling.
    fn decoded_limit(&self, executor: &Executor) -> u64 {
        self.decoded_limit
            .min(self.carriage.decoded_limit(executor))
    }
}

impl RuntimeRecordBatch {
    /// Encode this batch into one shared Arrow IPC body.
    ///
    /// The work runs inline while it is small and behind the data-path semaphore once it grows, and
    /// it writes into a buffer that fails at the configured relay body limit rather than growing
    /// past it. The returned handle carries the single charge that backs the allocation: cloning it
    /// for another destination costs one refcount and no second copy of the bytes. A full memory
    /// class or a held permit holds the encoding back until it has room; dropping this future ends
    /// the wait and the job.
    ///
    /// The encoding is transfer work, for a batch sent to another node.
    pub async fn encode_arrow_ipc(
        &self,
        executor: &Executor,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        self.encode_arrow_ipc_as(executor, DataKind::Transfer).await
    }

    /// Encode this batch into one Arrow IPC body as [`Self::encode_arrow_ipc`] does, reserving it
    /// in the node's total as work of `kind`: finishing work the node accepted, such as a guest's
    /// input or a window's emitted row, rather than a transfer.
    pub async fn encode_arrow_ipc_as(
        &self,
        executor: &Executor,
        kind: DataKind,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        self.encode_body(executor, ArrowBodyCarriage::Relay(kind))
            .await
    }

    /// The relay memory encoding this batch as one relay body starts from: what its columns
    /// already occupy, bounded by the body limit, as [`Self::encode_arrow_ipc`] charges first. A
    /// delivery takes this much for its body in its one charge.
    pub fn arrow_ipc_estimate(&self, executor: &Executor) -> u64 {
        let estimate: u64 = self.batch.get_array_memory_size().arch_into();
        estimate.min(ArrowBodyCarriage::Relay(DataKind::Transfer).encoded_limit(executor))
    }

    /// The most relay memory encoding this batch as one relay body takes, counted from its rows:
    /// room of so many bytes always holds the whole body, unless the body is longer than the body
    /// limit, which bounds this too. [`Self::arrow_ipc_estimate`] counts the buffers behind the rows
    /// instead, which a slice shares with the batch it was cut from, and which hold nothing of the
    /// body's framing. The count takes one step for each array, whatever the number of rows.
    pub fn arrow_ipc_bound(&self, executor: &Executor) -> Result<u64, Report<ArrowBodyError>> {
        let layout = RowsLayout::of_batch(&self.batch).change_context(ArrowBodyError::Uncounted)?;
        // One writer writes both carriages, so a relay body frames its rows as a section does.
        let framing = Self::empty_snapshot_section_length(self.schema_ref())?;
        let limit = ArrowBodyCarriage::Relay(DataKind::Transfer).encoded_limit(executor);
        let Some(body) = layout.body_bytes() else {
            return Ok(limit);
        };
        match SectionEncoding::encoded_bound(body, framing) {
            Some(bound) => Ok(bound.min(limit)),
            None => Ok(limit),
        }
    }

    /// Encode this batch into one relay body in `room`, relay memory its delivery already holds
    /// for it, instead of waiting for room in the relay class. The body grows past `room` only
    /// while the class can back the growth at once. Otherwise the encoding gives `room` back and
    /// reports the charge it needs, so that its delivery gives back everything it holds before it
    /// waits for that charge. A body that fits is `keep`: [`RelayRoom::Exact`] gives back the room it
    /// did not use, and [`RelayRoom::Whole`] keeps all of it, for a delivery that writes each part
    /// of its batch into the room of the whole one.
    pub async fn encode_arrow_ipc_within(
        &self,
        executor: &Executor,
        room: Reservation,
        keep: RelayRoom,
    ) -> Result<RelayBodyWrite, Report<ArrowBodyError>> {
        let carriage = ArrowBodyCarriage::Relay(DataKind::Transfer);
        let limit = carriage.encoded_limit(executor);
        let batch = self.batch.clone();
        executor
            .run(carriage.form(), room, move |room, cancellation| {
                cancellation
                    .check()
                    .change_context(ArrowBodyError::Cancelled)?;
                let mut buffer = BudgetedBuffer::with_limit(room, limit);
                let written = write_ipc_stream(&mut buffer, &batch);
                let Err(failure) = written else {
                    let (bytes, room) = match keep {
                        RelayRoom::Exact => buffer.into_parts(),
                        RelayRoom::Whole => buffer.into_parts_keeping_charge(),
                    };
                    let (body, room) = ChargedBytes::from_owned_returning(bytes, room);
                    return Ok(RelayBodyWrite::Written { body, room });
                };
                match buffer.shortfall() {
                    Some(needed) => Ok(RelayBodyWrite::Short { needed }),
                    None => Err(failure),
                }
            })
            .await
            .change_context(ArrowBodyError::Execution)?
    }

    /// Encode this batch as one Arrow section of a sealed runtime snapshot, charged to the bulk
    /// budget and bounded by the section limit rather than by the relay body limit. A full bulk
    /// class or queue holds the encoding back until it has room.
    pub async fn encode_arrow_snapshot_section(
        &self,
        executor: &Executor,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        self.encode_body(executor, ArrowBodyCarriage::SnapshotSection)
            .await
    }

    /// Encode this batch as one Arrow section of a sealed runtime snapshot, as
    /// [`Self::encode_arrow_snapshot_section`] does, into `charge`, bulk memory its caller already
    /// holds for it, instead of waiting for room in the bulk class. The body grows past `charge`
    /// only while the class can back it at once; otherwise the encoding ends with
    /// [`ArrowBodyError::Admission`] rather than waiting for room while its caller holds memory.
    /// An encoding whose `charge` is larger than an inline job waits for a permit of `semaphore`,
    /// the semaphore of the work the section serves.
    pub(crate) async fn encode_arrow_snapshot_section_within(
        &self,
        executor: &Executor,
        semaphore: CpuSemaphore,
        charge: Reservation,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        let carriage = ArrowBodyCarriage::SnapshotSection;
        let limit = carriage.encoded_limit(executor);
        let batch = self.batch.clone();
        executor
            .run(
                CpuForm::BySize(semaphore),
                charge,
                move |charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(ArrowBodyError::Cancelled)?;
                    match write_admitted_body(&batch, charge, limit) {
                        BodyWrite::Written(body) => body,
                        BodyWrite::Short { .. } => Err(Report::new(ArrowBodyError::Admission)),
                    }
                },
            )
            .await
            .change_context(ArrowBodyError::Execution)?
    }

    /// Projects and encodes one Arrow snapshot section under `charge`: what the projected columns,
    /// the IPC writer and the section's bytes take, admitted together so no step waits for a second
    /// grant while it holds the first. The projection and the writer run as one bounded CPU job,
    /// and only the section survives it. A section that outgrows its charge while the bulk class
    /// has no room for more drops its projection and runs again, projecting anew, once the whole
    /// larger charge is free.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the admitted bounded row projection")
    )]
    pub(crate) async fn encode_arrow_snapshot_projection<E: error_stack::Context>(
        executor: &Executor,
        charge: SectionEncoding,
        project: impl FnMut() -> error_stack::Result<Self, E> + Send + 'static,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        let limit = executor.limits().snapshot_section_bytes.as_u64();
        let working = charge
            .working()
            .ok_or_else(|| Report::new(ArrowBodyError::Admission))?;
        let bytes = working
            .checked_add(charge.encoded.min(limit))
            .ok_or_else(|| Report::new(ArrowBodyError::Admission))?;
        executor
            .run_growing(
                CpuForm::BySize(CpuSemaphore::DataPath),
                executor.working_data_kind(DataKind::Quiesce),
                bytes.max(1),
                project,
                move |mut project, reservation, cancellation| {
                    let projected =
                        project_and_write(&mut project, charge, reservation, limit, cancellation);
                    match projected {
                        BodyWrite::Written(body) => Attempt::Finished(body),
                        BodyWrite::Short { needed } => Attempt::Short {
                            input: project,
                            needed,
                        },
                    }
                },
            )
            .await
            .map_err(ArrowBodyError::from_growing)?
    }

    /// The length of the IPC stream an empty batch of `schema` encodes to: its schema message, its
    /// record batch message and its end, beside the one offset every empty list and text array
    /// still writes. Measured by Arrow's own writer into a writer that only counts, so nothing is
    /// held but the writer's own message builders.
    pub(crate) fn empty_snapshot_section_length(
        schema: &StdArc<ArrowSchema>,
    ) -> Result<u64, Report<ArrowBodyError>> {
        let empty = RecordBatch::new_empty(StdArc::clone(schema));
        let mut counted = CountedBytes::default();
        let mut writer =
            StreamWriter::try_new(&mut counted, schema).map_err(ArrowBodyError::writing)?;
        writer.write(&empty).map_err(ArrowBodyError::writing)?;
        writer.finish().map_err(ArrowBodyError::writing)?;
        drop(writer);
        Ok(counted.0)
    }

    /// What one snapshot section of `schema` takes beside the values of its rows, at most: the
    /// section of an empty batch, which names every column, what a batch with rows adds to that for
    /// its lengths and to align its buffers, and which values of its rows are null. All of it grows
    /// with the columns of the schema, whose number nothing bounds.
    pub(crate) fn snapshot_section_framing(
        schema: &StdArc<ArrowSchema>,
    ) -> Result<SectionFraming, Report<ArrowBodyError>> {
        let empty = Self::empty_snapshot_section_length(schema)?;
        let layout = RowsLayout::new(schema).change_context(ArrowBodyError::Encode {
            reason: "a column has a type no section carries".to_owned(),
        })?;
        let section = match layout.body_padding() {
            Some(padding) => SectionEncoding::encoded_bound(padding, empty),
            None => None,
        };
        Ok(SectionFraming {
            section: section.assured("the framing of a schema in memory fits u64"),
            row: layout
                .row_validity_bytes()
                .assured("a row of a schema's types has fewer elements than u64 counts"),
        })
    }

    async fn encode_body(
        &self,
        executor: &Executor,
        carriage: ArrowBodyCarriage,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        let limit = carriage.encoded_limit(executor);
        // Charge what the columns already occupy, bounded by the body limit, before the writer
        // allocates anything. It grows from there while the carriage's class can back it, and
        // otherwise runs again under the charge it needs once the class has room for it.
        let estimate: u64 = self.batch.get_array_memory_size().arch_into();
        executor
            .run_growing(
                carriage.form(),
                carriage.charge(executor),
                estimate.min(limit),
                self.batch.clone(),
                move |batch, charge, cancellation| {
                    if let Err(cancelled) = cancellation.check() {
                        return Attempt::Finished(Err(
                            Report::new(cancelled).change_context(ArrowBodyError::Cancelled)
                        ));
                    }
                    match write_admitted_body(&batch, charge, limit) {
                        BodyWrite::Written(body) => Attempt::Finished(body),
                        BodyWrite::Short { needed } => Attempt::Short {
                            input: batch,
                            needed,
                        },
                    }
                },
            )
            .await
            .map_err(ArrowBodyError::from_growing)?
    }

    /// Decode a body whose schema the caller does not know in advance, concatenating the sections
    /// it carries within the configured decoded limit. The decoding waits for room in the relay
    /// class, so `body` must be charged to another one: a caller that held relay memory through
    /// that wait could keep the class from the room it waits for.
    pub async fn decode_arrow_ipc(
        executor: &Executor,
        body: ChargedBytes,
    ) -> Result<Self, Report<ArrowBodyError>> {
        decode_body(
            executor,
            body,
            BodyContract {
                schema: None,
                decoded_limit: executor.limits().relay_decoded_bytes.as_u64(),
                max_sections: NonZeroUsize::MAX,
                carriage: ArrowBodyCarriage::Relay(DataKind::Completion),
            },
        )
        .await
    }

    /// Decode one Arrow section of a sealed runtime snapshot, which must carry exactly one section
    /// of `expected_schema`. Charged to the bulk budget and bounded by the section limit rather
    /// than by the relay body limit; `admission` says what a full bulk queue does with the job.
    pub async fn decode_arrow_snapshot_section(
        executor: &Executor,
        expected_schema: StdArc<ArrowSchema>,
        body: ChargedBytes,
    ) -> Result<Self, Report<ArrowBodyError>> {
        decode_body(
            executor,
            body,
            BodyContract {
                schema: Some(expected_schema),
                decoded_limit: executor.limits().snapshot_section_bytes.as_u64(),
                max_sections: NonZeroUsize::MIN,
                carriage: ArrowBodyCarriage::SnapshotSection,
            },
        )
        .await
    }

    /// Decode one Arrow section of a sealed runtime snapshot under `scratch`, a bulk charge of at
    /// least the scratch [`Self::snapshot_section_decoding`] names that its caller took together
    /// with the section's own bytes, while it held nothing else of the class, beside the charge of
    /// what the batch keeps. The charge comes back with the batch, so the caller can reuse it for
    /// its next section. A decoding whose `scratch` is larger than an inline job waits for a permit
    /// of `semaphore`, the semaphore of the work the section serves.
    pub async fn decode_arrow_snapshot_section_within(
        executor: &Executor,
        semaphore: CpuSemaphore,
        expected_schema: StdArc<ArrowSchema>,
        body: ChargedBytes,
        scratch: Reservation,
    ) -> Result<(Self, Reservation), Report<ArrowBodyError>> {
        decode_body_within(
            executor,
            semaphore,
            body,
            BodyContract {
                schema: Some(expected_schema),
                decoded_limit: executor.limits().snapshot_section_bytes.as_u64(),
                max_sections: NonZeroUsize::MIN,
                carriage: ArrowBodyCarriage::SnapshotSection,
            },
            scratch,
        )
        .await
    }

    /// What decoding a snapshot section of `encoded` bytes into a batch of `schema` takes, by the
    /// reader's own steps. It copies the section's body whole into one allocation and builds every
    /// column over it in place, reading the messages beside the body, and the body and the messages
    /// are both parts of the section: so the decoded batch keeps the section's bytes at most, beside
    /// its decoded schema, one array for every array of the schema and the shared handle of the
    /// body. Building each array borrows the array data it is built from, and the decoding collects
    /// its batch in vectors of its own. Nothing when that does not fit a `u64`.
    pub(crate) fn snapshot_section_decoding(
        schema: &ArrowSchema,
        encoded: u64,
    ) -> Option<SectionDecoding> {
        let census = SchemaCensus::of(schema)?;
        let kept = encoded
            .checked_mul(SNAPSHOT_SECTION_KEPT_BYTES_PER_ENCODED_BYTE)?
            .checked_add(census.decoded_structures()?)?
            .checked_add(SHARED_BUFFER_BYTES)?;
        Some(SectionDecoding {
            kept,
            scratch: census.decoding_scratch()?,
        })
    }

    /// Rebuild one batch from the sections an IPC stream carried. An empty stream still declares a
    /// schema, so it becomes an empty batch of that shape rather than an error.
    fn from_decoded_sections(
        schema: StdArc<ArrowSchema>,
        batches: Vec<RecordBatch>,
    ) -> Result<Self, Report<ArrowBodyError>> {
        if batches.is_empty() {
            let columns = schema
                .fields()
                .iter()
                .map(|field| new_empty_array(field.data_type()))
                .collect::<Vec<_>>();
            let batch = RecordBatch::try_new_with_options(
                schema,
                columns,
                &RecordBatchOptions::new().with_row_count(Some(0)),
            )
            .map_err(ArrowBodyError::decoding)?;
            return Ok(Self::of(batch));
        }
        let sections = batches.into_iter().map(Self::of).collect::<Vec<_>>();
        let refs = sections.iter().collect::<Vec<_>>();
        Self::concat(&refs).map_err(ArrowBodyError::decoding)
    }
}

/// The capacity a vector of small elements takes on its first push.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's vector of elements up to a kibibyte grows to at least four of them"
    )
)]
const FIRST_GROWN_ELEMENTS: usize = 4;

/// The buffers one array's data lists at most beside its validity, which it holds apart: its
/// offsets and its values.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an Arrow array of Nervix's types lists at most two buffers, offsets and values, \
                  and holds its validity apart"
    )
)]
pub(crate) const ARRAY_DATA_BUFFERS: usize = 2;

/// What one schema numbers, counted once for what decoding a section of it takes.
#[derive(Debug, Clone, Copy)]
struct SchemaCensus {
    /// The schema's top-level fields, one column each.
    columns: usize,
    /// Every field, a list's item field included, one array each.
    nodes: usize,
    /// The bytes of every field's name.
    names: usize,
}

impl SchemaCensus {
    /// Counts `schema`'s fields, nested ones included. Nothing when the counts do not fit an
    /// address.
    fn of(schema: &ArrowSchema) -> Option<Self> {
        let mut census = Self {
            columns: schema.fields().len(),
            nodes: 0,
            names: 0,
        };
        for field in schema.fields() {
            census.count(field)?;
        }
        Some(census)
    }

    /// Counts `field` and the item field a list nests, one inside the other.
    fn count(&mut self, field: &ArrowField) -> Option<()> {
        self.nodes = self.nodes.checked_add(1)?;
        self.names = self.names.checked_add(field.name().len())?;
        match field.data_type() {
            ArrowDataType::List(item)
            | ArrowDataType::LargeList(item)
            | ArrowDataType::FixedSizeList(item, _) => self.count(item),
            _ => Some(()),
        }
    }

    /// What a decoded batch of this schema keeps beside its body: the decoded schema's shared
    /// allocation, its shared list of fields and every field's shared allocation and name; every
    /// array's shared allocation, which holds its typed buffers over the body; and the batch's list
    /// of columns. Nothing when that does not fit a `u64`.
    fn decoded_structures(&self) -> Option<u64> {
        let schema = std_shared_allocation_bytes::<ArrowSchema>()?;
        let fields = shared_slice::<arrow_schema::FieldRef>(self.columns)?;
        let per_node =
            std_shared_allocation_bytes::<ArrowField>()?.checked_add(decoded_array_bytes()?)?;
        let nodes = self.nodes.checked_mul(per_node)?;
        let columns = self
            .columns
            .checked_mul(std::mem::size_of::<arrow_array::ArrayRef>())?;
        let bytes = schema
            .checked_add(fields)?
            .checked_add(nodes)?
            .checked_add(self.names)?
            .checked_add(columns)?;
        u64::try_from(bytes).ok()
    }

    /// What decoding a section of this schema borrows beside what its batch keeps: the array data
    /// each array is built from, with its list of buffers and the array data of the list it nests,
    /// and the vectors the decoding collects its one batch in. Nothing when that does not fit a
    /// `u64`.
    fn decoding_scratch(&self) -> Option<u64> {
        let data = std::mem::size_of::<arrow_data::ArrayData>();
        let per_node = data
            .checked_add(
                ARRAY_DATA_BUFFERS.checked_mul(std::mem::size_of::<arrow_buffer::Buffer>())?,
            )?
            .checked_add(data)?;
        let nodes = self.nodes.checked_mul(per_node)?;
        let batches = FIRST_GROWN_ELEMENTS
            .checked_mul(std::mem::size_of::<RecordBatch>())?
            .checked_add(std::mem::size_of::<&RuntimeRecordBatch>())?;
        u64::try_from(nodes.checked_add(batches)?).ok()
    }
}

/// What one shared slice of `len` values of `T` occupies: its counts beside the values.
fn shared_slice<T>(len: usize) -> Option<usize> {
    std::mem::size_of::<usize>()
        .checked_mul(2)?
        .checked_add(len.checked_mul(std::mem::size_of::<T>())?)
}

/// What one decoded array's shared allocation occupies, at most over the arrays of Nervix's types.
pub(crate) fn decoded_array_bytes() -> Option<usize> {
    let largest = std::mem::size_of::<Int64Array>()
        .max(std::mem::size_of::<arrow_array::BooleanArray>())
        .max(std::mem::size_of::<arrow_array::StringArray>())
        .max(std::mem::size_of::<arrow_array::BinaryArray>())
        .max(std::mem::size_of::<arrow_array::ListArray>())
        .max(std::mem::size_of::<arrow_array::FixedSizeListArray>())
        .max(std::mem::size_of::<arrow_array::TimestampNanosecondArray>())
        .max(std::mem::size_of::<arrow_array::DurationNanosecondArray>());
    std::mem::size_of::<usize>()
        .checked_mul(2)?
        .checked_add(largest)
}

/// How much of the room a relay body was written into the body keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayRoom {
    /// The body's own bytes: the room it did not use goes back to its class.
    Exact,
    /// All of the room, for a delivery that writes the next part of its batch into it.
    Whole,
}

/// How encoding a relay body into room its delivery holds ended.
#[derive(Debug)]
pub enum RelayBodyWrite {
    /// The body, charged to the room it was written into, and the way that room comes back to the
    /// delivery, rather than to its class, once nothing holds the body any more.
    Written {
        body: ChargedBytes,
        room: ChargeReturn,
    },
    /// The body needs at least `needed` bytes of relay memory, more than its room and what the
    /// class could add at once. The room went back to the class.
    Short { needed: u64 },
}

/// How one attempt at writing an Arrow IPC body ended: with the body or its failure, or short of
/// the charge it needs because its class had no room for the growth.
enum BodyWrite {
    Written(Result<ChargedBytes, Report<ArrowBodyError>>),
    Short { needed: u64 },
}

/// The IPC writer shared by ordinary bodies and admitted snapshot projections. Its callers have
/// already entered a charged CPU job and checked cancellation.
fn write_admitted_body(batch: &RecordBatch, charge: Reservation, limit: u64) -> BodyWrite {
    let mut buffer = BudgetedBuffer::with_limit(charge, limit);
    let written = write_ipc_stream(&mut buffer, batch);
    let Err(failure) = written else {
        return BodyWrite::Written(Ok(ChargedBytes::from_buffer(buffer)));
    };
    match buffer.shortfall() {
        Some(needed) => BodyWrite::Short { needed },
        None => BodyWrite::Written(Err(failure)),
    }
}

/// Write `batch` as one complete IPC stream into `buffer`.
pub(crate) fn write_ipc_stream(
    buffer: &mut BudgetedBuffer,
    batch: &RecordBatch,
) -> Result<(), Report<ArrowBodyError>> {
    let mut writer =
        StreamWriter::try_new(buffer, batch.schema_ref()).map_err(ArrowBodyError::writing)?;
    writer.write(batch).map_err(ArrowBodyError::writing)?;
    writer.finish().map_err(ArrowBodyError::writing)?;
    Ok(())
}

/// One attempt of an admitted snapshot projection: project the rows under the working share of
/// `reservation`, which `charge` names, then write the section under the rest. An attempt short of
/// room asks for the working share and the section's need together, and leaves no projection
/// behind.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the caller supplies the projection of the rows the section encodes")
)]
fn project_and_write<E: error_stack::Context>(
    project: &mut impl FnMut() -> error_stack::Result<RuntimeRecordBatch, E>,
    charge: SectionEncoding,
    reservation: Reservation,
    limit: u64,
    cancellation: &nervix_execution::Cancellation,
) -> BodyWrite {
    let Some(working_bytes) = charge.working() else {
        return BodyWrite::Written(Err(Report::new(ArrowBodyError::Admission)));
    };
    let split = reservation
        .split(working_bytes)
        .change_context(ArrowBodyError::Admission);
    let (working, encoded) = match split {
        Ok(parts) => parts,
        Err(failure) => return BodyWrite::Written(Err(failure)),
    };
    if let Err(cancelled) = cancellation.check() {
        return BodyWrite::Written(Err(
            Report::new(cancelled).change_context(ArrowBodyError::Cancelled)
        ));
    }
    let batch = match project() {
        Ok(batch) => batch,
        Err(failure) => return BodyWrite::Written(Err(ArrowBodyError::encoding(failure))),
    };
    if let Err(cancelled) = cancellation.check() {
        return BodyWrite::Written(Err(
            Report::new(cancelled).change_context(ArrowBodyError::Cancelled)
        ));
    }
    let written = write_admitted_body(&batch.batch, encoded, limit);
    // The projection's columns and their charge end together, before any wait for more room.
    drop(batch);
    drop(working);
    match written {
        BodyWrite::Short { needed } => {
            let Some(needed) = working_bytes.checked_add(needed) else {
                return BodyWrite::Written(Err(Report::new(ArrowBodyError::Admission)));
            };
            BodyWrite::Short { needed }
        }
        written @ BodyWrite::Written(_) => written,
    }
}

/// A writer that keeps nothing of what is written to it and counts its bytes.
#[derive(Debug, Default)]
struct CountedBytes(u64);

impl std::io::Write for CountedBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written: u64 = bytes.len().arch_into();
        self.0 = self
            .0
            .checked_add(written)
            .ok_or_else(|| std::io::Error::other("a counted stream past u64 bytes"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl CompiledSchema {
    /// Decode one relay body that must carry exactly one Arrow section of this schema. A body that
    /// declares another schema, no section, or more than one is refused before its columns reach a
    /// relay.
    ///
    /// The body pays for its decoding: its charge is the one its grant took for the whole
    /// delivery, decoding included, so the decoding never asks the relay class for room while the
    /// delivery holds some of it. It waits only for a data-path permit, and the charge is whole
    /// again once the body is decoded.
    ///
    /// # Errors
    ///
    /// Besides what is wrong with the body itself, fails with [`ArrowBodyError::Admission`] when
    /// the body's charge holds no room for its decoding, or another handle shares the body.
    pub async fn decode_arrow_body(
        &self,
        executor: &Executor,
        body: &mut ChargedBytes,
        decoded_limit: u64,
    ) -> Result<RuntimeRecordBatch, Report<ArrowBodyError>> {
        let contract = BodyContract {
            schema: Some(StdArc::clone(&self.arrow_schema)),
            decoded_limit,
            max_sections: NonZeroUsize::MIN,
            carriage: ArrowBodyCarriage::Relay(DataKind::Completion),
        };
        let scratch = decode_scratch(body.len().arch_into(), contract.decoded_limit(executor));
        let scratch = body
            .lend(scratch)
            .change_context(ArrowBodyError::Admission)?;
        let semaphore = contract.carriage.semaphore();
        let (decoded, scratch) =
            decode_body_within(executor, semaphore, body.clone(), contract, scratch).await?;
        body.take_back(scratch).assured(
            "the scratch is part of this body's own charge, and the body's only other handle \
             ended with the job that decoded it",
        );
        if decoded.batch.num_columns() != self.fields.len() {
            return Err(ArrowBodyError::decoding(format!(
                "arrow batch column count {} does not match schema field count {}",
                decoded.batch.num_columns(),
                self.fields.len()
            )));
        }
        Ok(decoded)
    }
}

async fn decode_body(
    executor: &Executor,
    body: ChargedBytes,
    contract: BodyContract,
) -> Result<RuntimeRecordBatch, Report<ArrowBodyError>> {
    let encoded: u64 = body.len().arch_into();
    let decoded_limit = contract.decoded_limit(executor);
    // A snapshot section of a known schema is decoded under what its reader takes for it; any
    // other body under its encoded size again for what it decodes into.
    let charge = match (contract.carriage, &contract.schema) {
        (ArrowBodyCarriage::SnapshotSection, Some(schema)) => {
            let Some(decoding) = RuntimeRecordBatch::snapshot_section_decoding(schema, encoded)
            else {
                return Err(Report::new(ArrowBodyError::Admission));
            };
            let Some(charge) = decoding.total() else {
                return Err(Report::new(ArrowBodyError::Admission));
            };
            charge
        }
        _ => decode_scratch(encoded, decoded_limit),
    };
    // A body of the relay carriage that comes this way was charged to another budget, so it waits
    // for its scratch while it holds nothing of Data. A snapshot section draws its scratch from the
    // bulk share its operation holds, so a section its share cannot cover reports the shortfall its
    // operation waits for while holding nothing.
    let reservation = match contract.carriage {
        ArrowBodyCarriage::Relay(_) => {
            executor
                .reserve(contract.carriage.charge(executor), charge)
                .await
        }
        ArrowBodyCarriage::SnapshotSection => {
            executor.try_reserve(contract.carriage.charge(executor), charge)
        }
    }
    .change_context(ArrowBodyError::Admission)?;
    let semaphore = contract.carriage.semaphore();
    let (batch, reservation) =
        decode_body_within(executor, semaphore, body, contract, reservation).await?;
    drop(reservation);
    Ok(batch)
}

/// Charge the data a decoder of `encoded` bytes will produce and the scratch its conversion
/// overlaps with. Uncompressed Arrow decodes to about the size it was encoded at, so one encoded
/// size covers the decoded columns and a second covers the overlap. The charge scales with the
/// body rather than with the largest one the class would accept: a kilobyte of relay traffic must
/// not hold the whole scratch allowance.
fn decode_scratch(encoded: u64, decoded_limit: u64) -> u64 {
    match encoded.checked_mul(2) {
        Some(doubled) => doubled.min(decoded_limit),
        None => decoded_limit,
    }
}

/// Decode `body` under `reservation`, which comes back with the batch: inline while `reservation` is
/// no larger than an inline job, and behind `semaphore` above it.
async fn decode_body_within(
    executor: &Executor,
    semaphore: CpuSemaphore,
    body: ChargedBytes,
    contract: BodyContract,
    reservation: Reservation,
) -> Result<(RuntimeRecordBatch, Reservation), Report<ArrowBodyError>> {
    let encoded_limit = contract.carriage.encoded_limit(executor);
    let encoded: u64 = body.len().arch_into();
    // The encoded length is known before anything is decoded, so an oversized body is refused here
    // rather than after its buffers have been allocated.
    if encoded > encoded_limit {
        return Err(Report::new(ArrowBodyError::BodyTooLarge {
            size: encoded,
            limit: encoded_limit,
        }));
    }
    let decoded_limit = contract.decoded_limit(executor);
    let decoded = executor
        .run(
            CpuForm::BySize(semaphore),
            reservation,
            move |charge, cancellation| {
                let decoded =
                    decode_sections(body.as_ref(), &contract, decoded_limit, cancellation);
                (decoded, charge)
            },
        )
        .await;
    match decoded {
        Ok((decoded, charge)) => decoded.map(|batch| (batch, charge)),
        Err(error) => {
            let failure = match error.current_context() {
                ExecutionError::PoolClosed { .. } => ArrowBodyError::Execution,
            };
            Err(error.change_context(failure))
        }
    }
}

/// Decodes the stream `body` into one batch under `contract`, every section's columns within
/// `decoded_limit`, on the worker its caller's job runs on.
fn decode_sections(
    body: &[u8],
    contract: &BodyContract,
    decoded_limit: u64,
    cancellation: &nervix_execution::Cancellation,
) -> Result<RuntimeRecordBatch, Report<ArrowBodyError>> {
    cancellation
        .check()
        .change_context(ArrowBodyError::Cancelled)?;
    // Arrow's reader sizes what it allocates from the lengths a stream declares, and
    // panics on a stream that declares what it does not expect. The stream is
    // therefore scanned first, and its sections counted, before any column is read.
    let scanned = IpcMessages::new(body)
        .scan(None)
        .map_err(ArrowBodyError::refused)?;
    if scanned.record_batches > contract.max_sections.get() {
        return Err(Report::new(ArrowBodyError::TooManySections {
            sections: scanned.record_batches,
            limit: contract.max_sections.get(),
        }));
    }
    if scanned.record_batches == 0 && contract.schema.is_some() {
        return Err(Report::new(ArrowBodyError::NoSection));
    }
    let mut reader = scanned.reader().map_err(ArrowBodyError::decoding)?;
    let schema = reader.schema();
    if let Some(expected) = &contract.schema
        && schema.as_ref() != expected.as_ref()
    {
        return Err(ArrowBodyError::decoding(
            "arrow ipc schema does not match the compiled schema",
        ));
    }
    let mut batches = Vec::new();
    let mut decoded = 0_u64;
    for next in reader.by_ref() {
        cancellation
            .check()
            .change_context(ArrowBodyError::Cancelled)?;
        let batch = next.map_err(ArrowBodyError::decoding)?;
        if let Some(field) = super::decimal_digits::field_beyond_decimal_digits(&batch) {
            return Err(Report::new(ArrowBodyError::DecimalOutsideDigits { field }));
        }
        let section = batch_payload_bytes(&batch);
        decoded = decoded.checked_add(section).ok_or_else(|| {
            Report::new(ArrowBodyError::DecodedTooLarge {
                size: u64::MAX,
                limit: decoded_limit,
            })
        })?;
        // Each section is measured as it lands, so a body whose declared buffers expand
        // past the limit stops at the section that crossed it.
        if decoded > decoded_limit {
            return Err(Report::new(ArrowBodyError::DecodedTooLarge {
                size: decoded,
                limit: decoded_limit,
            }));
        }
        batches.push(batch);
    }
    RuntimeRecordBatch::from_decoded_sections(schema, batches)
}

/// `body` under the charge a receiver's grant takes for it: its own bytes, the largest batch
/// `executor`'s node decodes and the room to decode it.
#[cfg(test)]
pub(crate) fn granted_relay_body(executor: &Executor, body: Vec<u8>) -> ChargedBytes {
    use meticulous::OptionExt as _;

    let limits = executor.limits();
    let bytes: u64 = body.len().arch_into();
    let operation = bytes
        .checked_add(limits.relay_decoded_bytes.as_u64())
        .assured("a test body and its decoded limit fit in u64")
        .checked_add(limits.relay_scratch_bytes.as_u64())
        .assured("a test body and its decode room fit in u64");
    let grant = executor
        .try_reserve(DataKind::Arriving, operation)
        .assured("Data has room for one more granted test body");
    ChargedBytes::from_owned(body, grant)
}

#[cfg(test)]
mod projection_tests {
    use super::*;

    /// A snapshot projection the bulk class has no room for waits for room before it converts a
    /// row, and projects and encodes once the class frees.
    #[nervix_primitives::test]
    async fn snapshot_projection_waits_for_bulk_room_before_converting() {
        use arrow_schema::{DataType, Field};
        use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

        let config = nervix_execution::ExecutionConfig::default();
        let bulk_bytes = config
            .data
            .ceiling(DataKind::Quiesce)
            .assured("the fixture limits fit u64");
        let executor = Executor::new(config).assured("the default executor is valid");
        let busy = executor
            .try_reserve(DataKind::Quiesce, bulk_bytes)
            .assured("the test holds the bulk budget");
        let projections = StdArc::new(AtomicUsize::new(0));
        let counted = StdArc::clone(&projections);
        let schema = StdArc::new(ArrowSchema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let charge = SectionEncoding {
            projection: 1024,
            writer: 0,
            encoded: 1024,
        };
        let mut projecting = Box::pin(RuntimeRecordBatch::encode_arrow_snapshot_projection::<
            super::super::RuntimeSchemaError,
        >(&executor, charge, move || {
            counted.fetch_add(1, Ordering::AcqRel);
            RuntimeRecordBatch::from_record_batch(
                StdArc::clone(&schema),
                RecordBatch::new_empty(StdArc::clone(&schema)),
            )
        }));
        let first_poll = std::future::poll_fn(|context| {
            std::task::Poll::Ready(std::future::Future::poll(projecting.as_mut(), context))
        })
        .await;
        assert!(
            first_poll.is_pending(),
            "an occupied bulk class holds the projection back instead of refusing it"
        );
        assert_eq!(
            projections.load(Ordering::Acquire),
            0,
            "a waiting projection converts no rows"
        );
        drop(busy);
        let body = projecting
            .await
            .assured("the projection encodes once the bulk class has room");
        assert!(!body.is_empty());
        assert_eq!(projections.load(Ordering::Acquire), 1);
        drop(body);
        assert_eq!(executor.reserved(DataKind::Quiesce), 0);
    }
}

#[cfg(test)]
mod framing_tests {
    use std::ops::Range;

    use arrow_array::{
        Array as _, ArrayRef, Int32Array, Int64Array,
        builder::{FixedSizeListBuilder, Float32Builder},
    };
    use arrow_schema::{DataType, Field};
    use futures_util::FutureExt as _;
    use nervix_execution::MemoryClass;

    use super::{super::ipc_stream::CONTINUATION_MARKER, *};

    /// The relay schema whose body [`SealedSection::sealed`] writes.
    fn sealed_section_schema() -> CompiledSchema {
        super::super::compile_schema(&nervix_models::CreateSchema {
            labels: Default::default(),
            name: "relay_event"
                .try_into()
                .assured("the test schema name is valid"),
            fields: [
                ("wide", nervix_models::ParseAsType::I64),
                ("narrow", nervix_models::ParseAsType::I32),
            ]
            .into_iter()
            .map(|(name, ty)| nervix_models::SchemaField {
                name: name.try_into().assured("the test field name is valid"),
                ty,
                optional: false,
                sensitive: false,
            })
            .collect(),
        })
    }

    /// A granted body pays for its decoding, so it decodes while other deliveries hold everything
    /// else of Data and the Completion Extra, and its charge is whole again afterwards.
    #[nervix_primitives::test]
    async fn a_granted_body_decodes_while_the_relay_class_is_full() {
        let executor = crate::runtime::single_worker_executor();
        let section = SealedSection::sealed(&executor).await;
        let mut body = granted_relay_body(&executor, section.bytes);
        let granted = executor.data_memory().total_bytes;
        let others = crate::runtime::fill_room_for(&executor, DataKind::Completion);
        let decoded = sealed_section_schema()
            .decode_arrow_body(
                &executor,
                &mut body,
                executor.limits().relay_decoded_bytes.as_u64(),
            )
            .now_or_never()
            .assured("nothing holds the decoding back")
            .assured("the body's own charge has room for its decoding");
        assert_eq!(decoded.batch().num_rows(), 3);
        drop(others);
        assert_eq!(
            executor.data_memory().total_bytes,
            granted,
            "the body's charge covers its delivery again"
        );
        drop(body);
        assert_eq!(executor.data_memory().total_bytes, 0);
    }

    /// A body whose charge covers only its own bytes has nothing to decode with. It is refused at
    /// once, because a body that waited for more of its budget would hold what others wait for.
    #[nervix_primitives::test]
    async fn a_body_without_room_for_its_decoding_is_refused_and_never_waits() {
        let executor = crate::runtime::single_worker_executor();
        let section = SealedSection::sealed(&executor).await;
        let mut body = executor
            .try_charge_owned(DataKind::Arriving, section.bytes)
            .assured("Data holds a three-row body");
        let refused = sealed_section_schema()
            .decode_arrow_body(
                &executor,
                &mut body,
                executor.limits().relay_decoded_bytes.as_u64(),
            )
            .now_or_never()
            .assured("the refusal waits for nothing")
            .expect_err("the body's charge covers only its own bytes");
        assert!(matches!(
            refused.current_context(),
            ArrowBodyError::Admission
        ));
    }

    /// A body charged to another class holds nothing of Data, so its decoding waits for room there
    /// instead of failing.
    #[nervix_primitives::test]
    async fn a_body_of_another_class_waits_for_relay_room_to_decode() {
        let executor = crate::runtime::single_worker_executor();
        let section = SealedSection::sealed(&executor).await;
        let body = executor
            .try_charge_owned(MemoryClass::Commands, section.bytes)
            .assured("the commands budget holds a three-row body");
        let held = crate::runtime::fill_room_for(&executor, DataKind::Completion);
        let mut decoding = Box::pin(RuntimeRecordBatch::decode_arrow_ipc(&executor, body));
        let first = futures_util::poll!(decoding.as_mut());
        drop(held);
        assert!(
            first.is_pending(),
            "an accepted body waits without becoming a failure"
        );
        let decoded = decoding.await.assured("the body opens once room frees");
        assert_eq!(decoded.batch().num_rows(), 3);
        assert_eq!(executor.snapshot().data.total_bytes, 0);
    }

    /// The length prefix of a message in the current stream format: the continuation marker and
    /// the metadata length.
    const PREFIX_BYTES: usize = 8;

    /// One sealed section of three rows, and the batch it was sealed from.
    struct SealedSection {
        schema: StdArc<ArrowSchema>,
        batch: RuntimeRecordBatch,
        bytes: Vec<u8>,
    }

    impl SealedSection {
        /// A wide and a narrow column. Nothing else in the record batch message is twelve bytes
        /// long, so a test finds the narrow column's buffer length by its value.
        async fn sealed(executor: &Executor) -> Self {
            let fields = vec![
                Field::new("wide", DataType::Int64, false),
                Field::new("narrow", DataType::Int32, false),
            ];
            let wide: ArrayRef = StdArc::new(Int64Array::from(vec![1, 2, 3]));
            let narrow: ArrayRef = StdArc::new(Int32Array::from(vec![4, 5, 6]));
            Self::of(executor, fields, vec![wide, narrow]).await
        }

        async fn of(executor: &Executor, fields: Vec<Field>, columns: Vec<ArrayRef>) -> Self {
            let schema = StdArc::new(ArrowSchema::new(fields));
            let batch = RecordBatch::try_new(StdArc::clone(&schema), columns)
                .assured("every column has its field's type and three rows");
            let batch = RuntimeRecordBatch::from_record_batch(StdArc::clone(&schema), batch)
                .assured("the batch has the schema it was built with");
            let section = batch
                .encode_arrow_snapshot_section(executor)
                .await
                .assured("a three-row section seals");
            Self {
                schema,
                bytes: section.as_ref().to_vec(),
                batch,
            }
        }

        /// Opens `bytes` as a section of this schema.
        async fn open(
            &self,
            executor: &Executor,
            bytes: Vec<u8>,
        ) -> Result<RuntimeRecordBatch, Report<ArrowBodyError>> {
            let section = executor
                .charge_owned(DataKind::Quiesce, bytes)
                .await
                .assured("the bulk budget holds one small section");
            RuntimeRecordBatch::decode_arrow_snapshot_section(
                executor,
                StdArc::clone(&self.schema),
                section,
            )
            .await
        }

        /// Where the metadata of the record batch message lies, and where in it the message
        /// declares its body length.
        fn record_batch(&self) -> RecordBatchMessage {
            let mut offset = 0_usize;
            loop {
                let prefix_end = offset
                    .checked_add(PREFIX_BYTES)
                    .assured("a sealed test section is far below the address width");
                let prefix = &self.bytes[offset..prefix_end];
                assert_eq!(prefix[..4], CONTINUATION_MARKER);
                let length: [u8; 4] = prefix[4..]
                    .try_into()
                    .assured("the prefix holds four length bytes behind its marker");
                let length = usize::try_from(i32::from_le_bytes(length))
                    .assured("a sealed message declares a positive metadata length");
                let metadata_end = prefix_end
                    .checked_add(length)
                    .assured("a sealed test section is far below the address width");
                let metadata = prefix_end..metadata_end;
                let message = arrow_ipc::root_as_message(&self.bytes[metadata.clone()])
                    .assured("a sealed message is an Arrow message");
                let body_length = message.bodyLength();
                if message.header_type() == arrow_ipc::MessageHeader::RecordBatch {
                    // A table's vtable holds each field's offset from the table.
                    let field = message._tab.vtable().get(arrow_ipc::Message::VT_BODYLENGTH);
                    let table = prefix_end
                        .checked_add(message._tab.loc())
                        .assured("a position inside the section is far below the address width");
                    let body_length_field = table
                        .checked_add(usize::from(field))
                        .assured("a position inside the section is far below the address width");
                    return RecordBatchMessage {
                        metadata,
                        body_length_field,
                    };
                }
                let body_bytes = usize::try_from(body_length)
                    .assured("a sealed message declares a body length within the section");
                offset = metadata_end
                    .checked_add(body_bytes)
                    .assured("a sealed test section is far below the address width");
            }
        }

        /// The position of the one little-endian 64-bit field of `metadata` that holds `value`.
        fn field_holding(&self, metadata: &Range<usize>, value: i64) -> usize {
            let pattern = value.to_le_bytes();
            let mut found = Vec::new();
            for (index, window) in self.bytes[metadata.clone()].windows(8).enumerate() {
                if window == pattern {
                    found.push(index);
                }
            }
            assert_eq!(
                found.len(),
                1,
                "exactly one field of the message holds {value}"
            );
            metadata
                .start
                .checked_add(found[0])
                .assured("a position inside the section is far below the address width")
        }
    }

    /// A page counts its rows one by one. As soon as one of them has no vector, the section says of
    /// every element of every row whether it is there, and the count covers that too.
    #[nervix_primitives::test]
    async fn rows_counted_one_by_one_cover_a_section_in_which_one_has_no_vector() {
        const ROWS: usize = 100;
        const ELEMENTS: i32 = 768;
        let element = Field::new("item", DataType::Float32, false);
        let mut vectors =
            FixedSizeListBuilder::new(Float32Builder::new(), ELEMENTS).with_field(element);
        for row in 0..ROWS {
            let held = row != ROWS / 2;
            for _ in 0..ELEMENTS {
                vectors.values().append_option(held.then_some(1.0));
            }
            vectors.append(held);
        }
        let vectors: ArrayRef = StdArc::new(vectors.finish());
        let column = Field::new("vector", vectors.data_type().clone(), true);
        let schema = StdArc::new(ArrowSchema::new(vec![column]));
        let rows = RecordBatch::try_new(schema.clone(), vec![vectors])
            .assured("the column is the declared one");
        let framing = RuntimeRecordBatch::snapshot_section_framing(&schema)
            .assured("a section carries vectors");
        let mut counted = framing.section;
        for row in 0..ROWS {
            counted = batch_payload_bytes(&rows.slice(row, 1))
                .checked_add(framing.row)
                .and_then(|row| counted.checked_add(row))
                .assured("a hundred vectors are far below 64 bits");
        }
        let section = RuntimeRecordBatch::from_record_batch(schema, rows)
            .assured("the batch has its own schema")
            .encode_arrow_snapshot_section(&Executor::default())
            .await
            .assured("a hundred vectors fit one section");
        let length: u64 = section.len().arch_into();
        assert!(
            length <= counted,
            "a section of {length} bytes is longer than the {counted} its rows count"
        );
    }

    #[nervix_primitives::test]
    async fn snapshot_decoder_refuses_bulk_wait_while_retaining_its_arrow_input() {
        let config = nervix_execution::ExecutionConfig::default();
        let bulk_bytes = config
            .data
            .ceiling(DataKind::Quiesce)
            .assured("the fixture limits fit u64");
        let executor = Executor::new(config).assured("the default executor is valid");
        let section = SealedSection::sealed(&executor).await;
        let input = executor
            .charge_owned(DataKind::Quiesce, section.bytes.clone())
            .await
            .assured("the valid section fits the bulk budget");
        let input_bytes: u64 = input.len().arch_into();
        let occupied_bytes = bulk_bytes
            .checked_sub(input_bytes)
            .assured("the section is smaller than the bulk budget");
        let occupied = executor
            .try_reserve(DataKind::Quiesce, occupied_bytes)
            .assured("the test occupies the memory outside the decoder's input");

        let result = RuntimeRecordBatch::decode_arrow_snapshot_section(
            &executor,
            section.schema.clone(),
            input,
        )
        .now_or_never();
        assert!(
            result.is_some(),
            "a snapshot decoder must refuse rather than wait while its input holds bulk memory"
        );
        let error = result
            .verified("the decoder returned without waiting for its own input to be released")
            .expect_err("the full bulk budget cannot admit decoding scratch");
        assert_eq!(
            error.downcast_ref::<nervix_execution::AdmissionError>(),
            Some(&nervix_execution::AdmissionError::BudgetExhausted {
                class: "bulk",
                requested: RuntimeRecordBatch::snapshot_section_decoding(
                    &section.schema,
                    input_bytes,
                )
                .assured("a three-row section's decoding is counted")
                .total()
                .assured("a three-row section's decoding fits u64"),
            })
        );
        assert_eq!(
            executor.reserved(DataKind::Quiesce),
            occupied.bytes(),
            "refusal releases the complete input charge"
        );
        drop(occupied);

        let decoded = section
            .open(&executor, section.bytes.clone())
            .await
            .assured("the complete section remains readable once bulk room is available");
        assert_eq!(decoded.batch, section.batch.batch);
        assert_eq!(executor.reserved(DataKind::Quiesce), 0);
    }

    struct RecordBatchMessage {
        metadata: Range<usize>,
        /// The position of the little-endian 64-bit body length the message declares.
        body_length_field: usize,
    }

    /// The framing defect `result` was refused for.
    fn framing_defect(
        result: Result<RuntimeRecordBatch, Report<ArrowBodyError>>,
    ) -> IpcFramingDefect {
        let report = result.expect_err("a misframed section does not open");
        match report.current_context() {
            ArrowBodyError::Framing { defect } => defect.clone(),
            other => panic!("the section is refused as misframed: {other:?}"),
        }
    }

    #[nervix_primitives::test]
    async fn a_sealed_section_opens_with_every_row() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let opened = section
            .open(&executor, section.bytes.clone())
            .await
            .assured("an undamaged section opens");
        assert_eq!(opened.batch(), section.batch.batch());
    }

    /// The reader would otherwise allocate the declared body, 256 TiB here, before it found the
    /// stream too short to fill it.
    #[nervix_primitives::test]
    async fn a_message_body_longer_than_the_stream_is_refused_before_it_is_allocated() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let message = section.record_batch();
        let mut damaged = section.bytes.clone();
        // Bit 48 of the little-endian body length.
        let high_byte = message
            .body_length_field
            .checked_add(6)
            .assured("a position inside the section is far below the address width");
        damaged[high_byte] ^= 1;
        let declared = arrow_ipc::root_as_message(&damaged[message.metadata.clone()])
            .assured("the damaged metadata is still an Arrow message")
            .bodyLength();
        assert!(
            declared > 1 << 48,
            "the message declares {declared} body bytes"
        );

        let result = section.open(&executor, damaged).await;

        assert_eq!(framing_defect(result), IpcFramingDefect::Truncated);
    }

    /// The reader would otherwise zero the declared metadata, 2 GiB here, before it found the
    /// stream too short to fill it.
    #[nervix_primitives::test]
    async fn message_metadata_longer_than_the_stream_is_refused_before_it_is_allocated() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let mut damaged = section.bytes.clone();
        damaged[4..PREFIX_BYTES].copy_from_slice(&i32::MAX.to_le_bytes());

        let result = section.open(&executor, damaged).await;

        assert_eq!(framing_defect(result), IpcFramingDefect::Truncated);
    }

    #[nervix_primitives::test]
    async fn a_negative_metadata_length_is_refused() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let mut damaged = section.bytes.clone();
        damaged[4..PREFIX_BYTES].copy_from_slice(&i32::MIN.to_le_bytes());

        let result = section.open(&executor, damaged).await;

        assert_eq!(framing_defect(result), IpcFramingDefect::MetadataLength);
    }

    #[nervix_primitives::test]
    async fn a_stream_cut_inside_a_length_prefix_is_refused() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let mut damaged = section.bytes.clone();
        damaged.truncate(6);

        let result = section.open(&executor, damaged).await;

        assert_eq!(framing_defect(result), IpcFramingDefect::Truncated);
    }

    #[nervix_primitives::test]
    async fn a_message_with_a_damaged_continuation_marker_is_refused() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let mut damaged = section.bytes.clone();
        damaged[0] = 0xfe;

        let result = section.open(&executor, damaged).await;

        assert_eq!(framing_defect(result), IpcFramingDefect::Continuation);
    }

    #[nervix_primitives::test]
    async fn a_stream_without_its_end_of_stream_marker_is_refused() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let mut damaged = section.bytes.clone();
        let marker = damaged
            .len()
            .checked_sub(PREFIX_BYTES)
            .assured("a sealed section ends with its end-of-stream marker");
        assert_eq!(damaged[marker..][..4], CONTINUATION_MARKER);
        damaged.truncate(marker);

        let result = section.open(&executor, damaged).await;

        assert_eq!(framing_defect(result), IpcFramingDefect::Truncated);
    }

    #[nervix_primitives::test]
    async fn bytes_behind_the_end_of_stream_marker_are_refused() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let mut damaged = section.bytes.clone();
        damaged.push(0);

        let result = section.open(&executor, damaged).await;

        assert_eq!(framing_defect(result), IpcFramingDefect::TrailingBytes);
    }

    /// The reader would otherwise panic on a worker when it sliced the buffer out of the body.
    #[nervix_primitives::test]
    async fn a_column_buffer_outside_its_message_body_is_refused_without_a_worker_panic() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        let message = section.record_batch();
        // The narrow column's three 32-bit values are the only 12 bytes the message declares.
        let field = section.field_holding(&message.metadata, 12);
        let mut damaged = section.bytes.clone();
        // Bit 40 of the little-endian buffer length.
        let high_byte = field
            .checked_add(5)
            .assured("a position inside the section is far below the address width");
        damaged[high_byte] ^= 1;
        let longest = arrow_ipc::root_as_message(&damaged[message.metadata.clone()])
            .assured("the damaged metadata is still an Arrow message")
            .header_as_record_batch()
            .assured("the damaged message is still a record batch")
            .buffers()
            .assured("a record batch of two columns declares buffers")
            .iter()
            .map(|buffer| buffer.length())
            .max()
            .assured("a record batch of two columns declares buffers");
        assert!(longest > 1 << 40, "a buffer declares {longest} bytes");

        let result = section.open(&executor, damaged).await;

        assert_eq!(framing_defect(result), IpcFramingDefect::Buffer);
    }

    /// Whatever single bit of a sealed section is damaged, the section either opens or is refused
    /// for what it holds. No such damage reaches the reader as a length it would allocate, which
    /// aborts the process when the node cannot make the allocation, or as a declaration it would
    /// panic on, as its schema conversion does on a field type the verifier admits: the scan
    /// refuses both before the reader reads the stream.
    #[nervix_primitives::test]
    async fn every_single_damaged_bit_opens_or_is_refused_typed() {
        let executor = Executor::default();
        let section = SealedSection::sealed(&executor).await;
        for position in 0..section.bytes.len() {
            nervix_primitives::task::consume_budget().await;
            for bit in 0..8_u8 {
                let mut damaged = section.bytes.clone();
                damaged[position] ^= 1_u8 << bit;

                let result = section.open(&executor, damaged).await;

                let Err(report) = result else {
                    continue;
                };
                // What the scan or the reader rejects for what the stream declares is a decode
                // failure, and what the framing rejects names its defect.
                assert!(
                    matches!(
                        report.current_context(),
                        ArrowBodyError::Decode { .. }
                            | ArrowBodyError::Framing { .. }
                            | ArrowBodyError::NoSection
                            | ArrowBodyError::TooManySections { .. }
                    ),
                    "bit {bit} of byte {position}: {report:?}"
                );
            }
        }
    }
}

#[cfg(test)]
mod decoding_charge_tests {
    use arrow_array::{ArrayRef, BooleanArray, Int64Array, ListArray, StringArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field};

    use super::*;

    /// Schemas of every kind of column a snapshot section carries, with rows that fill them.
    fn batches() -> Vec<RecordBatch> {
        let mut batches = Vec::new();
        for rows in [0_usize, 1, 7, 1000] {
            let item = StdArc::new(Field::new("item", DataType::Utf8, true));
            let schema = StdArc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("flag", DataType::Boolean, false),
                Field::new("text", DataType::Utf8, true),
                Field::new("tags", DataType::List(StdArc::clone(&item)), true),
            ]));
            let ids = (0..rows)
                .map(|row| (row % 3 != 0).then(|| i64::try_from(row).assured("a small row")))
                .collect::<Int64Array>();
            let flags = (0..rows)
                .map(|row| Some(row % 2 == 0))
                .collect::<BooleanArray>();
            let texts = (0..rows)
                .map(|row| (row % 4 != 1).then(|| "t".repeat(row % 50)))
                .collect::<StringArray>();
            let mut lengths = Vec::with_capacity(rows);
            let mut values = Vec::new();
            for row in 0..rows {
                lengths.push(row % 4);
                for index in 0..row % 4 {
                    values.push((index % 2 == 0).then(|| format!("tag-{row}-{index}")));
                }
            }
            let tag_values: ArrayRef = StdArc::new(values.into_iter().collect::<StringArray>());
            let tags = ListArray::new(item, OffsetBuffer::from_lengths(lengths), tag_values, None);
            let columns: Vec<ArrayRef> = vec![
                StdArc::new(ids),
                StdArc::new(flags),
                StdArc::new(texts),
                StdArc::new(tags),
            ];
            let batch =
                RecordBatch::try_new(schema, columns).assured("the test batch is well formed");
            batches.push(batch);
        }
        batches
    }

    /// Decoding a snapshot section holds at most what its decoding charge names: what the decoded
    /// batch keeps beside what the decoding borrows. The decoding runs inline on the test's thread,
    /// which measures the most it holds at once.
    #[nervix_primitives::test]
    async fn decoding_a_section_holds_at_most_its_charge() {
        let executor = Executor::default();
        for batch in batches() {
            let mut buffer = BudgetedBuffer::new(executor.charge_nothing(DataKind::Quiesce));
            write_ipc_stream(&mut buffer, &batch).assured("a test section writes");
            let (body, _charge) = buffer.into_parts();
            let encoded = u64::try_from(body.len()).assured("a section's length fits u64");
            let schema = batch.schema();
            let decoding = RuntimeRecordBatch::snapshot_section_decoding(&schema, encoded)
                .assured("a test section's decoding is counted");
            let contract = BodyContract {
                schema: Some(StdArc::clone(&schema)),
                decoded_limit: u64::MAX,
                max_sections: NonZeroUsize::MIN,
                carriage: ArrowBodyCarriage::SnapshotSection,
            };
            let (held, decoded) = executor
                .run(
                    CpuForm::Inline,
                    executor.charge_nothing(DataKind::Quiesce),
                    move |_charge, cancellation| {
                        crate::test_allocator::peak_of(|| {
                            decode_sections(&body, &contract, u64::MAX, cancellation)
                        })
                    },
                )
                .await
                .assured("an idle executor runs the decoding");
            let decoded = decoded.assured("a test section decodes");
            assert_eq!(decoded.batch, batch, "the section decodes to its batch");
            let charge = decoding
                .total()
                .assured("a test decoding's charge fits u64");
            assert!(
                held <= charge,
                "decoding {} rows from {encoded} bytes holds {held} bytes at once, past its \
                 charge of {charge}",
                batch.num_rows()
            );
        }
    }
}
