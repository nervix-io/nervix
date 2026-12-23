//! Layer: data plane.
//! Owns: admission and selection of registered inference publications from one installed route cut.
//! Depends on: typed placements, immutable routes, native generations and replication progress.
//! Must not know: Models, Plexus, tensor execution or external presentation.

use super::*;

impl Runtime {
    /// Reads one page of an inferencer unit's state, drawing its charges through `executor`, the
    /// allowance its caller runs the read within.
    pub(crate) async fn local_inferencer_state_page(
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
        let expected = self
            .state_placement_for_unit(
                domain,
                RuntimeStateKind::Inferencer,
                ModelKind::Inferencer,
                &processor.identifier,
                unit,
                None,
            )
            .change_context(ProcessorStatePageError::Unavailable)?;
        let slot = self
            .inner
            .state_replication_routing
            .assignment(&expected)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let assignment = slot
            .load_full()
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let memory = executor
            .reserve(MemoryClass::Bulk, 1)
            .await
            .change_context(ProcessorStatePageError::Admission)?;
        let runtime = self.clone();
        let processor = processor.clone();
        if let Some(where_filter) = where_filter {
            let captured_runtime = runtime.clone();
            let captured_expected = expected.clone();
            let captured_assignment = assignment.clone();
            let (captured, plan, memory) = executor
                .run(
                    CpuForm::Behind(CpuSemaphore::Control),
                    memory,
                    move |memory, cancellation| {
                        InferencerCaptureContext {
                            runtime: &captured_runtime,
                            routing: &routing,
                            processor: &processor,
                            unit,
                            expected: &captured_expected,
                            assignment: &captured_assignment,
                            selection: &selection,
                        }
                        .capture(memory, cancellation)
                    },
                )
                .await
                .change_context(ProcessorStatePageError::Admission)??;
            let owners = assignment
                .checkpoint_owners
                .as_ref()
                .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
            let retain = |branch: &CapturedBranch| -> ReadResult<Option<RetainedBranch>> {
                retain_inferencer_branch(&runtime, &expected, &owners.replicas, branch)
            };
            let table = table.ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
            return page::build_filtered_table(
                executor,
                page::InferencerTableRequest {
                    captured,
                    plan: &plan,
                    table,
                    after,
                    bounds,
                    memory,
                },
                retain,
                &where_filter,
            )
            .await;
        }
        executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                memory,
                move |memory, cancellation| {
                    let (captured, plan, memory) = InferencerCaptureContext {
                        runtime: &runtime,
                        routing: &routing,
                        processor: &processor,
                        unit,
                        expected: &expected,
                        assignment: &assignment,
                        selection: &selection,
                    }
                    .capture(memory, cancellation)?;
                    let owners = assignment
                        .checkpoint_owners
                        .as_ref()
                        .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
                    let retain = |branch: &CapturedBranch| -> ReadResult<Option<RetainedBranch>> {
                        retain_inferencer_branch(&runtime, &expected, &owners.replicas, branch)
                    };
                    match table {
                        Some(table) => page::build_table(
                            page::InferencerTableRequest {
                                captured,
                                plan: &plan,
                                table,
                                after,
                                bounds,
                                memory,
                            },
                            retain,
                            cancellation,
                        ),
                        None => page::build(
                            captured,
                            retain,
                            &plan,
                            after,
                            bounds,
                            memory,
                            cancellation,
                        ),
                    }
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)?
    }
}

fn retain_inferencer_branch(
    runtime: &Runtime,
    expected: &RuntimeStatePlacement,
    replicas: &BTreeSet<ClusterNodeName>,
    branch: &CapturedBranch,
) -> ReadResult<Option<RetainedBranch>> {
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        branch_key: branch.key.clone(),
        ..expected.clone()
    };
    let Some(state) = runtime
        .inner
        .state_replication_routing
        .inferencer(&placement)
    else {
        return Ok(None);
    };
    let generation = state.generations.load();
    if generation.value.is_none() {
        return Ok(None);
    }
    let retained = RetainedBranch::retain(&state, generation, replicas)?;
    Ok(Some(retained))
}

struct InferencerCaptureContext<'a> {
    runtime: &'a Runtime,
    routing: &'a crate::runtime::DomainRoutingSnapshot,
    processor: &'a nervix_models::NodeRef,
    unit: Unit,
    expected: &'a RuntimeStatePlacement,
    assignment: &'a crate::runtime::ScheduledStateAssignment,
    selection: &'a crate::runtime::ProcessorStateSelection,
}

impl InferencerCaptureContext<'_> {
    fn capture(
        &self,
        mut memory: Reservation,
        cancellation: &Cancellation,
    ) -> ReadResult<(page::CapturedBranches, InferencerStatePlan, Reservation)> {
        let installed = self
            .routing
            .processor_plans
            .get(&NodeUnitRef::new(self.processor.clone(), self.unit))
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let template = installed
            .template
            .processors
            .get(&self.processor.identifier)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let RelayProcessorOperationTemplate::Inferencer {
            state: Some(plan), ..
        } = &template.operation
        else {
            return Err(Report::new(ProcessorStatePageError::Unrestored));
        };
        let owners = self
            .assignment
            .checkpoint_owners
            .as_ref()
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let mut captured = Vec::new();
        let mut catalog = match &self.selection.partition_exclusions {
            Some(_) => nervix_models::StateInspectionKeyCatalog::requested(),
            None => nervix_models::StateInspectionKeyCatalog::Unrequested,
        };
        self.runtime
            .inner
            .state_replication_routing
            .visit_inferencers(|state| {
                cancellation
                    .check()
                    .change_context(ProcessorStatePageError::Admission)?;
                let Some(state) = state else {
                    return Ok(());
                };
                let placement = &state.placement;
                if !inspected(placement, self.expected, self.unit, self.selection.branch) {
                    return Ok(());
                }
                let generation = state.generations.load();
                if generation.value.is_none() {
                    return Ok(());
                }
                if let Some(key) = &placement.branch_key {
                    if catalog.is_requested() {
                        let bytes = u64::try_from(std::mem::size_of::<BranchKeyFingerprint>())
                            .assured("a fingerprint's size fits u64")
                            .checked_mul(16)
                            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
                        reserve(&mut memory, bytes)?;
                        catalog.insert(key.fingerprint(), key.inherited_origin());
                    }
                    if let Some(excluded) = &self.selection.partition_exclusions
                        && excluded.contains(&key.fingerprint())
                    {
                        return Ok(());
                    }
                }
                super::super::processor_state_inspection::memory::VecGrowth::reserve(
                    &mut memory,
                    &mut captured,
                )?;
                captured.push(CapturedBranch::capture(
                    state,
                    &generation,
                    &owners.replicas,
                )?);
                Ok(())
            })?;
        captured.sort_unstable_by(|left, right| BranchKey::canonical_order(&left.key, &right.key));
        Ok((
            page::CapturedBranches {
                branches: captured,
                catalog,
            },
            plan.clone(),
            memory,
        ))
    }
}

/// Whether `placement` is a branch of the inspected unit's state, `expected`, that `selection`
/// selects.
fn inspected(
    placement: &RuntimeStatePlacement,
    expected: &RuntimeStatePlacement,
    unit: Unit,
    selection: StateInspectionBranchSelection,
) -> bool {
    placement.domain == expected.domain
        && placement.kind == expected.kind
        && placement.identifier == expected.identifier
        && placement.unit == unit
        && placement.state == expected.state
        && selected(selection, &placement.branch_key)
}

fn selected(selection: StateInspectionBranchSelection, key: &Option<BranchKey>) -> bool {
    match selection {
        StateInspectionBranchSelection::All => true,
        StateInspectionBranchSelection::Unparametrized => key.is_none(),
        StateInspectionBranchSelection::Branch(wanted) => {
            key.as_ref().is_some_and(|key| key.fingerprint() == wanted)
        }
    }
}

impl CapturedBranch {
    /// `state`'s identity at `generation`, its current publication, without retaining it.
    fn capture(
        state: &ReplicatedInferencerState,
        generation: &Generation<Option<InferencerGeneration>>,
        replicas: &BTreeSet<ClusterNodeName>,
    ) -> ReadResult<Self> {
        let confirmed = state
            .replication()
            .with_progress(|progress| progress.holding(replicas, generation.revision));
        Ok(Self {
            key: state.placement.branch_key.clone(),
            registration: state
                .inspection_identity()
                .ok_or_else(|| Report::new(ProcessorStatePageError::Unrestored))?,
            revision: generation.revision,
            persisted: state
                .generations
                .last_persisted_lsm()
                .min(generation.revision),
            confirmed: u64::try_from(confirmed).assured("a resident replica count fits u64"),
            replicas: u64::try_from(replicas.len()).assured("a resident replica set fits u64"),
        })
    }
}

impl RetainedBranch {
    /// `state`'s identity at `generation`, with that publication retained.
    pub(super) fn retain(
        state: &ReplicatedInferencerState,
        generation: StdArc<Generation<Option<InferencerGeneration>>>,
        replicas: &BTreeSet<ClusterNodeName>,
    ) -> ReadResult<Self> {
        let branch = CapturedBranch::capture(state, &generation, replicas)?;
        Ok(Self { branch, generation })
    }
}
