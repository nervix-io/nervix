//! Capturing and opening one immutable generation per selected processor branch.
//!
//! Layer: data plane.
//! - **Owns.** Capturing and opening one immutable generation per selected processor branch.
//! - **Depends on.** Published processor snapshots, typed execution plans and bulk admission.
//! - **Must not know.** Models, Plexus, sessions or presentation formats.

use super::*;

impl ReadPlan {
    fn prepare(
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

struct CaptureSelection {
    expected: crate::runtime::RuntimeStatePlacement,
    selection: StateInspectionBranchSelection,
}

struct CapturedPage {
    branches: Vec<CapturedBranch>,
    plan: ReadPlan,
    memory: Reservation,
}

impl CapturedPage {
    fn new(mut branches: Vec<CapturedBranch>, plan: ReadPlan, memory: Reservation) -> Self {
        // The selected unit registers at most one publication per typed branch key.
        branches.sort_unstable_by(|left, right| BranchKey::canonical_order(&left.key, &right.key));
        Self {
            branches,
            plan,
            memory,
        }
    }
}

impl CaptureSelection {
    fn includes(&self, placement: &crate::runtime::RuntimeStatePlacement) -> bool {
        placement.domain == self.expected.domain
            && placement.kind == self.expected.kind
            && placement.identifier == self.expected.identifier
            && placement.unit == self.expected.unit
            && placement.state == self.expected.state
            && selected(self.selection, &placement.branch_key)
    }
}

impl Runtime {
    /// Reads one page of a deduplicator's or window processor's published state, drawing every
    /// charge through `executor`, the allowance its caller runs the read within: the page holds
    /// what it captured while it opens window layouts and builds its rows.
    pub(crate) async fn local_published_processor_state_page(
        &self,
        executor: &Executor,
        read: ProcessorStatePageRead<'_>,
    ) -> ReadResult<ProcessorStatePage> {
        let ProcessorStatePageRead {
            domain,
            processor,
            unit,
            selection,
            table,
            where_filter,
            after,
            bounds,
        } = read;
        let routing = self
            .domain_routing(domain)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?
            .load_full();
        let state_kind = match processor.kind {
            nervix_models::ModelKind::Deduplicator => RuntimeStateKind::Deduplicator,
            nervix_models::ModelKind::WindowProcessor => RuntimeStateKind::WindowProcessor,
            _ => return Err(Report::new(ProcessorStatePageError::Columns)),
        };
        let expected = self
            .owner_state_placement_for_unit(
                domain,
                state_kind,
                processor.kind,
                &processor.identifier,
                unit,
                None,
            )
            .change_context(ProcessorStatePageError::Unavailable)?;
        let now = self
            .bind_domain_clock(domain)
            .change_context(ProcessorStatePageError::Unavailable)?
            .snapshot()
            .change_context(ProcessorStatePageError::Unavailable)?
            .now();
        let executor = executor.clone();
        let memory = executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .change_context(ProcessorStatePageError::Admission)?;
        let runtime = self.clone();
        let processor = processor.clone();
        let selection = CaptureSelection {
            expected,
            selection,
        };
        let captured = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                memory,
                move |mut memory, cancellation| {
                    let installed = routing
                        .processor_plans
                        .get(&NodeUnitRef::new(processor.clone(), unit))
                        .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
                    let template = installed
                        .template
                        .processors
                        .get(&processor.identifier)
                        .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
                    let plan = ReadPlan::prepare(&template.operation, &mut memory, cancellation)?;
                    let mut captured = Vec::new();
                    match state_kind {
                        RuntimeStateKind::Deduplicator => {
                            for entry in runtime.inner.replicated_deduplicator_states.iter() {
                                cancellation
                                    .check()
                                    .change_context(ProcessorStatePageError::Admission)?;
                                let placement = entry.key();
                                if !selection.includes(placement) {
                                    continue;
                                }
                                page_memory::VecGrowth::reserve(&mut memory, &mut captured)?;
                                let generation = entry.value().generations.load();
                                captured.push(CapturedBranch {
                                    key: placement.branch_key.clone(),
                                    registration: entry.value().inspection_identity().ok_or_else(
                                        || Report::new(ProcessorStatePageError::Unrestored),
                                    )?,
                                    revision: generation.revision,
                                    state: CapturedState::Keys(generation),
                                });
                            }
                        }
                        RuntimeStateKind::WindowProcessor => {
                            for entry in runtime.inner.replicated_window_processor_states.iter() {
                                cancellation
                                    .check()
                                    .change_context(ProcessorStatePageError::Admission)?;
                                let placement = entry.key();
                                if !selection.includes(placement) {
                                    continue;
                                }
                                page_memory::VecGrowth::reserve(&mut memory, &mut captured)?;
                                let generation = entry.value().generations.load();
                                captured.push(CapturedBranch {
                                    key: placement.branch_key.clone(),
                                    registration: entry.value().inspection_identity().ok_or_else(
                                        || Report::new(ProcessorStatePageError::Unrestored),
                                    )?,
                                    revision: generation.revision,
                                    state: CapturedState::Window(generation),
                                });
                            }
                        }
                        _ => return Err(Report::new(ProcessorStatePageError::Columns)),
                    }
                    Ok::<_, Report<ProcessorStatePageError>>(CapturedPage::new(
                        captured, plan, memory,
                    ))
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)??;
        let CapturedPage {
            branches: captured,
            plan,
            mut memory,
        } = captured;
        reserve_bytes(
            &mut memory,
            page_memory::slots::<OpenBranch>(captured.len())?,
        )?;
        let mut opened = Vec::with_capacity(captured.len());
        for branch in captured {
            nervix_primitives::task::consume_budget().await;
            let state = match branch.state {
                CapturedState::Keys(keys) => OpenState::Keys(keys),
                CapturedState::Window(generation) => match (&generation.value, &plan) {
                    (
                        Some(WindowPublishedSnapshot::Sealed(_)),
                        ReadPlan::Window {
                            input, arguments, ..
                        },
                    ) => {
                        let decoded = open_sealed_window(
                            &executor,
                            generation.clone(),
                            WindowSnapshotSchemas { input, arguments },
                        )
                        .await?;
                        reserve_bytes(
                            &mut memory,
                            page_memory::slots::<AdmittedWindowSnapshot>(1)?,
                        )?;
                        OpenState::Window(WindowRead::Decoded {
                            admitted: Box::new(decoded),
                            source: generation,
                        })
                    }
                    _ => OpenState::Window(WindowRead::Published(generation)),
                },
            };
            opened.push(OpenBranch {
                key: branch.key,
                registration: branch.registration,
                revision: branch.revision,
                state,
            });
        }
        if let Some(where_filter) = where_filter {
            let page = PublishedPage::build_filtered(
                &executor,
                page::PublishedPageRequest {
                    branches: opened,
                    plan,
                    table,
                    now,
                    after,
                    bounds,
                    memory,
                },
                where_filter,
            )
            .await?;
            return Ok(page);
        }
        executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                memory,
                move |memory, cancellation| {
                    let page = PublishedPage::build(
                        page::PublishedPageRequest {
                            branches: opened,
                            plan,
                            table,
                            now,
                            after,
                            bounds,
                            memory,
                        },
                        cancellation,
                    )?;
                    Ok::<_, Report<ProcessorStatePageError>>(page)
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)?
    }
}

/// Opens the sealed window of `generation`, whose metadata and rows stay charged for as long as the
/// page reads them.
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
