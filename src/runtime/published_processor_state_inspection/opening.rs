//! What reading a published state takes before its first row: the installed plan, and an opened
//! window.
//!
//! Layer: data plane.
//! - **Owns.** Projecting what a read needs of an installed plan, and opening a sealed window within
//!   the memory its reader has for it.
//! - **Depends on.** Typed execution plans, the native window layout and memory admission.
//! - **Must not know.** Which branches are read, positions, conditions or presentation formats.

use super::*;

impl ReadPlan {
    pub(super) fn prepare(
        operation: &RelayProcessorOperationTemplate,
        memory: &mut Reservation,
        cancellation: &Cancellation,
    ) -> ReadResult<Self> {
        let plan = match operation {
            RelayProcessorOperationTemplate::Deduplicator {
                compiled_key_program: Some(program),
                max_time,
                ..
            } => {
                let end = program
                    .key_column_offset
                    .checked_add(program.key_count)
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
                reserve_bytes(memory, page_memory::slots::<FieldRef>(program.key_count)?)?;
                reserve_bytes(memory, page_memory::slots::<u64>(program.key_count)?)?;
                let fields = program
                    .program
                    .output_schema
                    .fields()
                    .get(program.key_column_offset..end)
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?
                    .to_vec();
                let masked_widths = fields
                    .iter()
                    .map(|field| {
                        masked_key_bytes(field.data_type())
                            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))
                    })
                    .collect::<ReadResult<Vec<_>>>()?;
                ReadPlan::Keys {
                    fields,
                    masked_widths,
                    max_time: *max_time,
                }
            }
            RelayProcessorOperationTemplate::WindowProcessor {
                input_schema,
                plan,
                width_duration,
                ..
            } => {
                let input = input_schema.arrow_schema();
                let columns =
                    u64::try_from(input.fields().len()).assured("a compiled field count fits u64");
                let bytes = columns
                    .checked_mul(256)
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
                reserve_bytes(memory, bytes)?;
                for demand in plan.demands() {
                    cancellation
                        .check()
                        .change_context(ProcessorStatePageError::Admission)?;
                    reserve_bytes(
                        memory,
                        u64::try_from(
                            std::mem::size_of::<nervix_vm::window::CompiledWindowDemand>(),
                        )
                        .assured("a compiled demand size fits u64"),
                    )?;
                    for argument in demand.arguments.iter() {
                        let bytes = argument
                            .data_type
                            .size()
                            .checked_add(argument.field.len())
                            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
                        let bytes = bytes
                            .checked_add(256)
                            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
                        reserve_bytes(
                            memory,
                            u64::try_from(bytes)
                                .map_err(|_| Report::new(ProcessorStatePageError::Admission))?,
                        )?;
                    }
                }
                ReadPlan::Window {
                    input,
                    arguments: WindowArgumentColumns::snapshot_schema(plan),
                    plan: plan.clone(),
                    width: *width_duration,
                }
            }
            _ => return Err(Report::new(ProcessorStatePageError::Unrestored)),
        };
        Ok(plan)
    }
}

/// Opens the sealed window of `generation`, whose metadata and rows stay charged for as long as
/// anything reads them.
pub(super) async fn open_sealed_window(
    executor: &Executor,
    generation: StdArc<Generation<Option<WindowPublishedSnapshot>>>,
    schemas: WindowSnapshotSchemas<'_>,
) -> ReadResult<AdmittedWindowSnapshot> {
    let (generation, admitted) =
        WindowCheckpointLayout::open_owned(executor, generation, sealed_publication)
            .await
            .map_err(unopened_window)?;
    let admitted = admitted.ok_or_else(|| Report::new(ProcessorStatePageError::Unrestored))?;
    let payload = sealed_publication(&generation)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
    let mut decoded = decode_window_processor_layout(payload, executor, schemas, admitted.layout)
        .await
        .map_err(unopened_window)?;
    decoded.metadata = Some(admitted._memory);
    Ok(decoded)
}

/// Opens the sealed window of `generation` within what `node` has free at this moment, or answers
/// nothing when that is too little. It waits for no memory, so a page asks for a window this way
/// that it can go without.
pub(super) async fn try_open_sealed_window(
    node: &Executor,
    generation: StdArc<Generation<Option<WindowPublishedSnapshot>>>,
    schemas: WindowSnapshotSchemas<'_>,
) -> ReadResult<Option<AdmittedWindowSnapshot>> {
    let sealed = sealed_publication(&generation)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
    let length = u64::try_from(sealed.len()).assured("a resident window's length fits u64");
    let metadata = WindowCheckpointLayout::metadata_share(length).map_err(unopened_window)?;
    let Ok(metadata) = node.try_reserve(MemoryClass::RestoreMetadata, metadata) else {
        return Ok(None);
    };
    let metadata_allowance = node
        .allowance_of(metadata)
        .change_context(ProcessorStatePageError::Admission)?;
    let (generation, admitted) =
        WindowCheckpointLayout::open_owned(&metadata_allowance, generation, sealed_publication)
            .await
            .map_err(unopened_window)?;
    let admitted = admitted.ok_or_else(|| Report::new(ProcessorStatePageError::Unrestored))?;
    let payload = sealed_publication(&generation)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
    let need = WindowOpeningNeed::of(payload, node, &schemas, &admitted.layout)
        .map_err(unopened_window)?;
    let Ok(kept) = node.try_reserve(MemoryClass::StateRead, need.kept) else {
        return Ok(None);
    };
    let Ok(working) = node.try_reserve(MemoryClass::Bulk, need.working) else {
        return Ok(None);
    };
    let within = node
        .allowance_of(kept)
        .change_context(ProcessorStatePageError::Admission)?
        .allowance_of(working)
        .change_context(ProcessorStatePageError::Admission)?;
    let mut decoded = decode_window_processor_layout(payload, &within, schemas, admitted.layout)
        .await
        .map_err(unopened_window)?;
    decoded.metadata = Some(admitted._memory);
    Ok(Some(decoded))
}

/// Why a page could not open a sealed window. A window larger than a whole memory class is one this
/// node could never read, whatever the page waits for. A window the page's own share lacks room for
/// is no answer: the page gives everything back and runs again within a larger share.
fn unopened_window(refusal: Report<WindowSnapshotError>) -> Report<ProcessorStatePageError> {
    let failure = match refusal.downcast_ref::<AdmissionError>() {
        Some(AdmissionError::ExceedsBudget { .. }) => ProcessorStatePageError::TooLarge,
        _ => ProcessorStatePageError::Columns,
    };
    refusal.change_context(failure)
}

fn sealed_publication(
    generation: &StdArc<Generation<Option<WindowPublishedSnapshot>>>,
) -> Option<&[u8]> {
    match &generation.value {
        Some(WindowPublishedSnapshot::Sealed(sealed)) => Some(sealed.bytes()),
        Some(WindowPublishedSnapshot::Live(_)) | None => None,
    }
}
