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
use arrow_array::{RecordBatch, RecordBatchOptions, new_empty_array};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, Schema as ArrowSchema};
use error_stack::{Report, ResultExt as _};
use nervix_execution::{
    Attempt, BudgetedBuffer, BufferLimitExceeded, ChargedBytes, CpuClass, ExecutionError,
    ExecutionFailure, Executor, MemoryClass, Reservation,
};
use nervix_primitives::sync::StdArc;
use thiserror::Error;

use super::{
    CompiledSchema, RuntimeRecordBatch, batch_payload_bytes,
    ipc_stream::{IpcFramingDefect, IpcMessages, IpcStreamError},
};

/// Why a relay body could not be produced or consumed.
#[derive(Debug, Error)]
pub enum ArrowBodyError {
    #[error("the node has no relay capacity for this body")]
    Admission,
    #[error("the relay body could not be admitted for execution")]
    Execution,
    #[error("the relay body was cancelled before it finished")]
    Cancelled,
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

/// Which budget and which limits one Arrow body is produced and consumed under. A body's carriage
/// is a property of the path it travels, so a relay batch and a sealed snapshot section never
/// share a ceiling or a memory class by accident.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrowBodyCarriage {
    /// One relay batch on the data plane.
    Relay,
    /// One Arrow section of a sealed runtime snapshot on the bulk path.
    SnapshotSection,
}

impl ArrowBodyCarriage {
    const fn memory_class(self) -> MemoryClass {
        match self {
            Self::Relay => MemoryClass::Relay,
            Self::SnapshotSection => MemoryClass::Bulk,
        }
    }

    const fn cpu_class(self) -> CpuClass {
        match self {
            Self::Relay => CpuClass::Data,
            Self::SnapshotSection => CpuClass::Bulk,
        }
    }

    fn encoded_limit(self, executor: &Executor) -> u64 {
        match self {
            Self::Relay => executor.limits().relay_encoded_bytes.as_u64(),
            Self::SnapshotSection => executor.limits().snapshot_section_bytes.as_u64(),
        }
    }

    fn decoded_limit(self, executor: &Executor) -> u64 {
        match self {
            Self::Relay => executor.limits().relay_decoded_bytes.as_u64(),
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
    /// The line of the node's held memory that shows the scratch the decoding takes, when the body
    /// is a delivery between nodes the node holds while it decodes it.
    held: Option<nervix_execution::HeldLine>,
}

impl RuntimeRecordBatch {
    /// Encode this batch into one shared Arrow IPC body.
    ///
    /// The work runs on the executor's data workers, never on an async worker, and it writes into
    /// a buffer that fails at the configured relay body limit rather than growing past it. The
    /// returned handle carries the single charge that backs the allocation: cloning it for another
    /// destination costs one refcount and no second copy of the bytes. A full class or queue holds
    /// the encoding back until it has room; dropping this future ends the wait and the job.
    pub async fn encode_arrow_ipc(
        &self,
        executor: &Executor,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        self.encode_body(executor, ArrowBodyCarriage::Relay).await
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
    pub(crate) async fn encode_arrow_snapshot_section_within(
        &self,
        executor: &Executor,
        charge: Reservation,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        let carriage = ArrowBodyCarriage::SnapshotSection;
        let limit = carriage.encoded_limit(executor);
        let batch = self.batch.clone();
        executor
            .run_cpu(carriage.cpu_class(), charge, move |charge, cancellation| {
                cancellation
                    .check()
                    .change_context(ArrowBodyError::Cancelled)?;
                match write_admitted_body(&batch, charge, limit) {
                    BodyWrite::Written(body) => body,
                    BodyWrite::Short { .. } => Err(Report::new(ArrowBodyError::Admission)),
                }
            })
            .await
            .change_context(ArrowBodyError::Execution)?
    }

    /// Admit projection and its encoded result together, so neither allocation waits for a
    /// second grant while retaining the first. The projection and IPC writer run as one bounded
    /// CPU job; only the encoded allocation survives that job. When the encoded section outgrows
    /// its estimate while the bulk class has no room for more, the job drops its projection and
    /// runs again, projecting anew, once the whole larger charge is free.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the admitted bounded row projection")
    )]
    pub(crate) async fn encode_arrow_snapshot_projection<E: error_stack::Context>(
        executor: &Executor,
        projection_bytes: u64,
        encoded_estimate: u64,
        project: impl FnMut() -> error_stack::Result<Self, E> + Send + 'static,
    ) -> Result<ChargedBytes, Report<ArrowBodyError>> {
        let limit = executor.limits().snapshot_section_bytes.as_u64();
        let encoded_bytes = encoded_estimate.min(limit);
        let bytes = projection_bytes
            .checked_add(encoded_bytes)
            .ok_or_else(|| Report::new(ArrowBodyError::Admission))?;
        executor
            .run_cpu_growing(
                CpuClass::Bulk,
                MemoryClass::Bulk,
                bytes.max(1),
                project,
                move |mut project, charge, cancellation| {
                    let projected = project_and_write(
                        &mut project,
                        projection_bytes,
                        charge,
                        limit,
                        cancellation,
                    );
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

    /// Projects and encodes one Arrow snapshot section as
    /// [`Self::encode_arrow_snapshot_projection`] does, on memory its caller already holds:
    /// `projection` for the projected columns while they exist, which comes back with the section,
    /// and `encoded` for the section's bytes, which the section keeps. The section grows past
    /// `encoded` only while the bulk class can back it at once; otherwise the encoding ends with
    /// [`ArrowBodyError::Admission`] rather than waiting for room while its caller holds memory.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the admitted bounded row projection")
    )]
    pub(crate) async fn encode_arrow_snapshot_projection_within<E: error_stack::Context>(
        executor: &Executor,
        projection: Reservation,
        encoded: Reservation,
        project: impl FnOnce() -> error_stack::Result<Self, E> + Send + 'static,
    ) -> Result<(ChargedBytes, Reservation), Report<ArrowBodyError>> {
        let limit = executor.limits().snapshot_section_bytes.as_u64();
        let projection_bytes = projection.bytes();
        let charge = projection
            .merge(encoded)
            .change_context(ArrowBodyError::Admission)?;
        executor
            .run_cpu(CpuClass::Bulk, charge, move |charge, cancellation| {
                let (projection, encoded) = charge
                    .split(projection_bytes)
                    .change_context(ArrowBodyError::Admission)?;
                cancellation
                    .check()
                    .change_context(ArrowBodyError::Cancelled)?;
                let batch = project().map_err(ArrowBodyError::encoding)?;
                cancellation
                    .check()
                    .change_context(ArrowBodyError::Cancelled)?;
                let written = write_admitted_body(&batch.batch, encoded, limit);
                // The projection's columns end before their charge goes back with the section.
                drop(batch);
                match written {
                    BodyWrite::Written(body) => Ok((body?, projection)),
                    BodyWrite::Short { .. } => Err(Report::new(ArrowBodyError::Admission)),
                }
            })
            .await
            .change_context(ArrowBodyError::Execution)?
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
            .run_cpu_growing(
                carriage.cpu_class(),
                carriage.memory_class(),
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
    /// it carries within the configured decoded limit.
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
                carriage: ArrowBodyCarriage::Relay,
                held: None,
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
                held: None,
            },
        )
        .await
    }

    /// Decode one Arrow section of a sealed runtime snapshot under `scratch`, a bulk charge of at
    /// least [`Self::snapshot_section_scratch`] that its caller took together with the section's
    /// own bytes, while it held nothing else of the class. The charge comes back with the batch,
    /// so the caller can reuse it for its next section.
    pub async fn decode_arrow_snapshot_section_within(
        executor: &Executor,
        expected_schema: StdArc<ArrowSchema>,
        body: ChargedBytes,
        scratch: Reservation,
    ) -> Result<(Self, Reservation), Report<ArrowBodyError>> {
        decode_body_within(
            executor,
            body,
            BodyContract {
                schema: Some(expected_schema),
                decoded_limit: executor.limits().snapshot_section_bytes.as_u64(),
                max_sections: NonZeroUsize::MIN,
                carriage: ArrowBodyCarriage::SnapshotSection,
                held: None,
            },
            scratch,
        )
        .await
    }

    /// The bulk scratch decoding a snapshot section of `encoded` bytes takes: the decoded columns
    /// and the overlap of their conversion, bounded by the section limit.
    pub fn snapshot_section_scratch(executor: &Executor, encoded: u64) -> u64 {
        let decoded_limit = ArrowBodyCarriage::SnapshotSection.decoded_limit(executor);
        decode_scratch(encoded, decoded_limit)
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
fn write_ipc_stream(
    buffer: &mut BudgetedBuffer,
    batch: &RecordBatch,
) -> Result<(), Report<ArrowBodyError>> {
    let mut writer =
        StreamWriter::try_new(buffer, batch.schema_ref()).map_err(ArrowBodyError::writing)?;
    writer.write(batch).map_err(ArrowBodyError::writing)?;
    writer.finish().map_err(ArrowBodyError::writing)?;
    Ok(())
}

/// One attempt of an admitted snapshot projection: project the rows under the projection's share
/// of `charge`, then write the section under the rest. An attempt short of room asks for the
/// projection's share and the section's need together, and leaves no projection behind.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the caller supplies the projection of the rows the section encodes")
)]
fn project_and_write<E: error_stack::Context>(
    project: &mut impl FnMut() -> error_stack::Result<RuntimeRecordBatch, E>,
    projection_bytes: u64,
    charge: Reservation,
    limit: u64,
    cancellation: &nervix_execution::Cancellation,
) -> BodyWrite {
    let split = charge
        .split(projection_bytes)
        .change_context(ArrowBodyError::Admission);
    let (projection_charge, encoded_charge) = match split {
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
    let written = write_admitted_body(&batch.batch, encoded_charge, limit);
    // The projection's columns and their charge end together, before any wait for more room.
    drop(batch);
    drop(projection_charge);
    match written {
        BodyWrite::Short { needed } => {
            let Some(needed) = projection_bytes.checked_add(needed) else {
                return BodyWrite::Written(Err(Report::new(ArrowBodyError::Admission)));
            };
            BodyWrite::Short { needed }
        }
        written @ BodyWrite::Written(_) => written,
    }
}

impl CompiledSchema {
    /// Decode one relay body that must carry exactly one Arrow section of this schema. A body that
    /// declares another schema, no section, or more than one is refused before its columns reach a
    /// relay. Accepted carriage waits for a Data worker place while retaining its body and charge.
    pub async fn decode_arrow_body(
        &self,
        executor: &Executor,
        body: ChargedBytes,
        decoded_limit: u64,
    ) -> Result<RuntimeRecordBatch, Report<ArrowBodyError>> {
        self.decode_held_arrow_body(executor, body, decoded_limit, None)
            .await
    }

    /// As [`Self::decode_arrow_body`], for a body the node holds as a delivery between nodes: the
    /// scratch the decoding takes shows in `held`, the node's line for deliveries, while it lasts.
    pub async fn decode_held_arrow_body(
        &self,
        executor: &Executor,
        body: ChargedBytes,
        decoded_limit: u64,
        held: Option<&nervix_execution::HeldLine>,
    ) -> Result<RuntimeRecordBatch, Report<ArrowBodyError>> {
        let decoded = decode_body(
            executor,
            body,
            BodyContract {
                schema: Some(StdArc::clone(&self.arrow_schema)),
                decoded_limit,
                max_sections: NonZeroUsize::MIN,
                carriage: ArrowBodyCarriage::Relay,
                held: held.cloned(),
            },
        )
        .await?;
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
    let decoded_limit = contract
        .decoded_limit
        .min(contract.carriage.decoded_limit(executor));
    let charge = decode_scratch(encoded, decoded_limit);
    // A relay body waits for its scratch while it holds nothing else of the relay class. A
    // snapshot section draws its scratch from the bulk share its operation holds, so a section
    // its share cannot cover reports the shortfall its operation waits for while holding nothing.
    let reservation = match contract.carriage {
        ArrowBodyCarriage::Relay => {
            executor
                .reserve(contract.carriage.memory_class(), charge)
                .await
        }
        ArrowBodyCarriage::SnapshotSection => {
            executor.try_reserve(contract.carriage.memory_class(), charge)
        }
    }
    .change_context(ArrowBodyError::Admission)?;
    let reservation = match &contract.held {
        Some(line) => reservation.held_as(line),
        None => reservation,
    };
    let (batch, reservation) = decode_body_within(executor, body, contract, reservation).await?;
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

/// Decode `body` on the class's workers under `reservation`, which comes back with the batch.
async fn decode_body_within(
    executor: &Executor,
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
    let decoded_limit = contract
        .decoded_limit
        .min(contract.carriage.decoded_limit(executor));
    let decoded = executor
        .run_cpu(
            contract.carriage.cpu_class(),
            reservation,
            move |charge, cancellation| {
                let decoded = (|| {
                    cancellation
                        .check()
                        .change_context(ArrowBodyError::Cancelled)?;
                    // Arrow's reader sizes what it allocates from the lengths a stream declares, and
                    // panics on a stream that declares what it does not expect. The stream is
                    // therefore scanned first, and its sections counted, before any column is read.
                    let scanned = IpcMessages::new(body.as_ref())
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
                })();
                (decoded, charge)
            },
        )
        .await;
    match decoded {
        Ok((decoded, charge)) => decoded.map(|batch| (batch, charge)),
        Err(error) => {
            let failure = match error.current_context() {
                ExecutionError::PoolClosed { .. } => ArrowBodyError::Execution,
                // Arrow's reader panics only on a stream it failed to reject, so the body is
                // what is wrong, and decoding it again would panic again.
                ExecutionError::JobPanicked { .. } => ArrowBodyError::Decode {
                    reason: "the stream could not be decoded".to_string(),
                },
            };
            Err(error.change_context(failure))
        }
    }
}

#[cfg(test)]
mod projection_tests {
    use meticulous::ResultExt as _;

    use super::*;

    /// A snapshot projection the bulk class has no room for waits for room before it converts a
    /// row, and projects and encodes once the class frees.
    #[nervix_primitives::test]
    async fn snapshot_projection_waits_for_bulk_room_before_converting() {
        use arrow_schema::{DataType, Field};
        use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

        let config = nervix_execution::ExecutionConfig::default();
        let bulk_bytes = config.budgets.bulk.as_u64();
        let executor = Executor::new(config).assured("the default executor is valid");
        let busy = executor
            .try_reserve(MemoryClass::Bulk, bulk_bytes)
            .assured("the test holds the bulk budget");
        let projections = StdArc::new(AtomicUsize::new(0));
        let counted = StdArc::clone(&projections);
        let schema = StdArc::new(ArrowSchema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let mut projecting = Box::pin(RuntimeRecordBatch::encode_arrow_snapshot_projection::<
            super::super::RuntimeSchemaError,
        >(&executor, 1024, 1024, move || {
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
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    }
}

#[cfg(test)]
mod framing_tests {
    use std::ops::Range;

    use arrow_array::{ArrayRef, Int32Array, Int64Array};
    use arrow_schema::{DataType, Field};
    use futures_util::FutureExt as _;
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::{super::ipc_stream::CONTINUATION_MARKER, *};

    #[nervix_primitives::test]
    async fn accepted_work_relay_decoding_waits_for_data_room() {
        let executor = crate::runtime::single_worker_executor();
        let section = SealedSection::sealed(&executor).await;
        let schema = super::super::compile_schema(&nervix_models::CreateSchema {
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
        });
        let input = executor
            .charge_owned(MemoryClass::Relay, section.bytes)
            .await
            .assured("the relay budget holds a three-row body");
        let filled = crate::runtime::FilledCpuPlace::fill(&executor, CpuClass::Data).await;
        let mut decoding = Box::pin(schema.decode_arrow_body(
            &executor,
            input,
            executor.limits().relay_decoded_bytes.as_u64(),
        ));
        let first = futures_util::poll!(decoding.as_mut());
        filled.release().await;
        assert!(
            first.is_pending(),
            "an accepted relay body waits without becoming a delivery failure"
        );
        let decoded = decoding
            .await
            .assured("the body opens after the worker place frees");
        assert_eq!(decoded.batch().num_rows(), 3);
        assert_eq!(executor.snapshot().relay_memory.reserved_bytes, 0);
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
                .charge_owned(MemoryClass::Bulk, bytes)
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

    #[nervix_primitives::test]
    async fn snapshot_decoder_refuses_bulk_wait_while_retaining_its_arrow_input() {
        let config = nervix_execution::ExecutionConfig::default();
        let bulk_bytes = config.budgets.bulk.as_u64();
        let executor = Executor::new(config).assured("the default executor is valid");
        let section = SealedSection::sealed(&executor).await;
        let input = executor
            .charge_owned(MemoryClass::Bulk, section.bytes.clone())
            .await
            .assured("the valid section fits the bulk budget");
        let input_bytes: u64 = input.len().arch_into();
        let occupied_bytes = bulk_bytes
            .checked_sub(input_bytes)
            .assured("the section is smaller than the bulk budget");
        let occupied = executor
            .try_reserve(MemoryClass::Bulk, occupied_bytes)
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
                requested: input_bytes
                    .checked_mul(2)
                    .assured("the three-row input is far below the section limit"),
            })
        );
        assert_eq!(
            executor.memory(MemoryClass::Bulk).reserved_bytes,
            occupied.bytes(),
            "refusal releases the complete input charge"
        );
        drop(occupied);

        let decoded = section
            .open(&executor, section.bytes.clone())
            .await
            .assured("the complete section remains readable once bulk room is available");
        assert_eq!(decoded.batch, section.batch.batch);
        assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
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
