//! The heavy lifecycle steps a processor unit runs on tasks of their own, beside the supervisor
//! loop that answers the unit's commands.
//!
//! Layer: data plane.
//!
//! - **Owns.** Running each heavy step a command or the unit's own schedule starts on a task of
//!   its own (a checkpoint's visit of every branch, a WASM reset's preparation, a claimant's
//!   release or forget of a key, the release of a key at rest, and the stops of branches the
//!   partition removed), what each step holds while it runs and what it reports once it ends; for a
//!   checkpoint and a removal, also marking the branches the step changes in the unit's branch list
//!   and applying its result.
//! - **Depends on.** Processor branch tasks and their stop, the unit's branch list, the WASM
//!   reset's fresh guests and partition-move checkpoint descriptors.
//! - **Must not know.** The unit's input or how its commands arrive: the supervisor starts each
//!   step, hands its result back here or to the step's owner, and answers the command that started
//!   it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "each step runs one lifecycle change a command or the unit's schedule started"
    )
)]

use std::future::Future;

use nervix_interconnect::{PartitionClaimOutcome, RemoteOperationFailure};
use nervix_primitives::task::{AbortOnDropHandle, Cancelled};

use super::{
    partition_holdings::HolderReply,
    processor_branch_task::*,
    processor_partition_moves::ReleasedProcessorBranch,
    processor_wasm_state_reset::{PreparedReset, RecordedReset},
    stored_revision::StoredRevision,
    *,
};

/// The heavy steps of one processor unit that run on tasks of their own: at most one that needs
/// the whole unit or a WASM reset's scope, at most one that changes single branches, and at most
/// one release of a key at rest.
///
/// A step of each kind runs beside the others as long as they hold different branches, so
/// a claimant's release of a key is answered while a reset of other branches prepares, and a
/// release that input waits for never waits for one that nothing waits for. A step that needs the
/// whole unit runs alone.
pub(super) struct UnitSteps {
    unit: Option<RunningStep>,
    branches: Option<RunningStep>,
    at_rest: Option<RunningStep>,
}

/// One step on its task, and what it holds while it runs.
struct RunningStep {
    reach: StepReach,
    task: AbortOnDropHandle<StepDone>,
}

/// What a running step holds of its unit.
#[derive(Debug, Clone, Copy)]
pub(super) enum StepReach {
    /// A checkpoint visits every branch, so nothing else changes which branches the unit has while
    /// it runs, and the unit looks after no batch that waits with it. A branch that reads for itself
    /// goes on reading.
    WholeUnit,
    /// A WASM reset's preparation owns the branches the reset's scope selects.
    Reset(WasmStateResetScope),
    /// The partition removed the branches the step stops, and the unit looks after no batch that
    /// waits with it until they have stopped.
    Removing,
    /// The unit instantiates its part of each branch the partition created. Every branch that has
    /// its part keeps its input, and the first batch of a created branch can make the unit open the
    /// branch before the step comes to it.
    Creating,
    /// A release or a forget changes the branches it marked; every other branch keeps
    /// its input.
    Branches,
}

impl StepReach {
    fn pauses_input(self) -> bool {
        match self {
            Self::WholeUnit | Self::Removing => true,
            Self::Reset(_) | Self::Creating | Self::Branches => false,
        }
    }
}

/// What a step reports once its work has ended. The supervisor applies it to the unit's branches
/// and answers the command that started it.
pub(super) enum StepDone {
    Checkpointed(Checkpointed),
    Prepared(PreparedReset),
    /// The partition owner recorded the generations a reset of one branch began, or failed to.
    Recorded(RecordedReset),
    Released(Released),
    Forgotten(Forgotten),
    Stopped(Stopped),
    /// The pass over the partition's decisions ended.
    Created(Followed),
}

/// A branch a step changes: its key, and its running slot, which the step stops.
pub(super) struct ChangingBranch {
    pub(super) key: Option<BranchKey>,
    pub(super) slot: Arc<ProcessorBranchSlot>,
}

/// A checkpoint's visit of every live branch.
pub(super) struct Checkpointed {
    pub(super) response: oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
    pub(super) visited: OwnershipHandoffResult<()>,
}

/// A claimant's release of one key.
pub(super) struct Released {
    pub(super) branch: ChangingBranch,
    /// The domain time the release was asked at, from which a released slot's expiry counts.
    pub(super) asked_at: Timestamp,
    pub(super) response: HolderReply<PartitionClaimOutcome>,
    pub(super) outcome: Result<ReleasedProcessorBranch, RemoteOperationFailure>,
}

/// A claimant's forget of one key whose branch ran here again.
pub(super) struct Forgotten {
    pub(super) branch: ChangingBranch,
    pub(super) confirmation: nervix_interconnect::PartitionForgetConfirmation,
    pub(super) response: HolderReply<StoredRevision>,
}

/// The stops of branches whose lifetime the parametrizer partition ended.
pub(super) struct Stopped {
    pub(super) branches: Vec<ChangingBranch>,
}

impl UnitSteps {
    pub(super) fn new() -> Self {
        Self {
            unit: None,
            branches: None,
            at_rest: None,
        }
    }

    /// Whether no step runs.
    pub(super) fn is_idle(&self) -> bool {
        self.unit.is_none() && !self.branch_step_runs()
    }

    /// Whether a step that needs the whole unit or a reset's scope runs.
    pub(super) fn unit_step_runs(&self) -> bool {
        self.unit.is_some()
    }

    /// Whether a step that changes single branches runs, the release of a key at rest included.
    pub(super) fn branch_step_runs(&self) -> bool {
        self.branches.is_some() || self.at_rest.is_some()
    }

    /// Whether a further step that changes single branches can start: a claimant's release or
    /// forget, an expiry or an eviction.
    pub(super) fn takes_branch_step(&self) -> bool {
        self.branches.is_none()
    }

    /// Whether the release of a further key at rest can start.
    pub(super) fn takes_release_at_rest(&self) -> bool {
        self.at_rest.is_none()
    }

    /// Whether a running step holds the unit's input back.
    pub(super) fn pauses_input(&self) -> bool {
        let unit = match &self.unit {
            Some(step) => step.reach.pauses_input(),
            None => false,
        };
        let branches = match &self.branches {
            Some(step) => step.reach.pauses_input(),
            None => false,
        };
        unit || branches
    }

    /// Whether a checkpoint visits every branch now.
    pub(super) fn visits_whole_unit(&self) -> bool {
        match &self.unit {
            Some(step) => matches!(step.reach, StepReach::WholeUnit),
            None => false,
        }
    }

    /// Whether a step instantiates the unit's part of the branches the partition created, so the
    /// unit may gain a branch before the step ends.
    pub(super) fn creates_branches(&self) -> bool {
        match &self.unit {
            Some(step) => matches!(step.reach, StepReach::Creating),
            None => false,
        }
    }

    /// The scope of the WASM reset whose step runs, if one does.
    pub(super) fn reset_scope(&self) -> Option<WasmStateResetScope> {
        match &self.unit {
            Some(RunningStep {
                reach: StepReach::Reset(scope),
                ..
            }) => Some(*scope),
            Some(_) | None => None,
        }
    }

    /// Runs a step that needs the whole unit or a reset's scope on a task of its own.
    pub(super) fn start_unit_step(
        &mut self,
        reach: StepReach,
        step: impl Future<Output = StepDone> + Send + 'static,
    ) {
        debug_assert!(self.unit.is_none(), "one unit step runs at a time");
        self.unit = Some(RunningStep::start(reach, step));
    }

    /// Runs a step that changes single branches on a task of its own.
    pub(super) fn start_branch_step(
        &mut self,
        reach: StepReach,
        step: impl Future<Output = StepDone> + Send + 'static,
    ) {
        debug_assert!(self.branches.is_none(), "one branch step runs at a time");
        self.branches = Some(RunningStep::start(reach, step));
    }

    /// Runs the release of a key at rest on a task of its own. It holds nothing but that key's
    /// branch.
    pub(super) fn start_release_at_rest(
        &mut self,
        step: impl Future<Output = StepDone> + Send + 'static,
    ) {
        debug_assert!(
            self.at_rest.is_none(),
            "one key at rest is released at a time"
        );
        self.at_rest = Some(RunningStep::start(StepReach::Branches, step));
    }

    /// What the next step to end reports, or nothing once the runtime ended the step's task as it
    /// shut down. Pending while no step runs.
    ///
    /// A panic in a step resumes here, as it would have in the supervisor had it run the step
    /// itself.
    pub(super) async fn next_done(&mut self) -> Option<StepDone> {
        let Self {
            unit,
            branches,
            at_rest,
        } = self;
        // Each lane reports its step once, so a fixed order starves none and draws no random
        // choice.
        let (lane, ended) = nervix_primitives::select! {
            biased;
            ended = RunningStep::ended(unit) => (Lane::Unit, ended),
            ended = RunningStep::ended(branches) => (Lane::Branches, ended),
            ended = RunningStep::ended(at_rest) => (Lane::AtRest, ended),
        };
        match lane {
            Lane::Unit => *unit = None,
            Lane::Branches => *branches = None,
            Lane::AtRest => *at_rest = None,
        }
        // A cancelled step has no outcome; a step's panic never arrives here, since its join
        // re-raises it.
        ended.ok()
    }
}

/// Which of a unit's step slots a step ran in.
enum Lane {
    Unit,
    Branches,
    AtRest,
}

impl RunningStep {
    fn start(reach: StepReach, step: impl Future<Output = StepDone> + Send + 'static) -> Self {
        Self {
            reach,
            task: AbortOnDropHandle::new(nervix_primitives::task::spawn(step)),
        }
    }

    /// The end of the step in `slot`, pending while the slot is empty.
    async fn ended(slot: &mut Option<Self>) -> Result<StepDone, Cancelled> {
        match slot {
            Some(step) => (&mut step.task).await,
            None => std::future::pending().await,
        }
    }
}

/// Asks every live branch in which `processor` holds a part to checkpoint for `purpose`, one after
/// another, and reports how the visit ended. It ends early once nobody can use the checkpoint any
/// more.
pub(super) async fn checkpoint_branches(
    processor: NodeRef,
    read: ProcessorBranchesRead,
    purpose: ProcessorCheckpointPurpose,
    response: oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
) -> StepDone {
    let visited = visit_for_checkpoint(&processor, &read, purpose).await;
    StepDone::Checkpointed(Checkpointed { response, visited })
}

async fn visit_for_checkpoint(
    processor: &NodeRef,
    read: &ProcessorBranchesRead,
    purpose: ProcessorCheckpointPurpose,
) -> OwnershipHandoffResult<()> {
    for HeldBranch { slot, .. } in read.held(processor) {
        nervix_primitives::task::consume_budget().await;
        // A released key's branch already stopped with its final state persisted.
        let Some(task) = slot.live() else {
            continue;
        };
        if !purpose.is_wanted() {
            return Err(Report::new(OwnershipHandoffError::MoveEnded {
                node: processor.clone(),
            }));
        }
        let (response, receiver) = oneshot::channel();
        task.commands
            .send(ProcessorBranchCommand::Checkpoint {
                purpose: purpose.clone(),
                response,
            })
            .await
            .map_err(|_| {
                OwnershipHandoffError::checkpoint(format!(
                    "processor '{}' branch task is unavailable for checkpoint",
                    processor.identifier.as_str()
                ))
            })?;
        receiver.await.map_err(|_| {
            OwnershipHandoffError::checkpoint(format!(
                "processor '{}' branch task dropped its checkpoint response",
                processor.identifier.as_str()
            ))
        })??;
    }
    Ok(())
}

/// Stops `branches` one after another, because the lifetime of each ended, and reports them.
///
/// A branch that owes a result sends it first, and waits for its relay to take it. Nothing waits for
/// that once `course` says that the whole unit is dropped: the deliveries of the branches this stops
/// then end where they wait.
pub(super) async fn stop_branches(
    domain: DomainName,
    processor: ModelName,
    branches: Vec<ChangingBranch>,
    mut course: watch::Receiver<UnitCourse>,
    wait: TaskStopWait,
) -> StepDone {
    for branch in &branches {
        nervix_primitives::task::consume_budget().await;
        let Some(task) = branch.slot.live() else {
            continue;
        };
        let stopping = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the eviction transition ends its exact retained branch task lifetime",
            stop_processor_branch_task(
                &domain,
                processor.clone(),
                &branch.key,
                task,
                task.stop_after_removal(),
                wait
            )
        );
        let mut stopping = std::pin::pin!(stopping);
        nervix_primitives::select! {
            biased;
            () = &mut stopping => {}
            () = UnitCourse::until_dropped(&mut course) => {
                task.delivery_lifetime.cancel();
                stopping.await;
            }
        }
    }
    StepDone::Stopped(Stopped { branches })
}

/// Starts a checkpoint's visit of every branch of the unit as a step. For a planned move, the unit
/// stays frozen until that visit ended. A move that is over by now is refused: the request may have
/// waited for other steps of the unit, and a unit that goes on hands nothing over.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "explicit checkpoint cadence captures the branch generation"
    )
)]
pub(super) fn start_checkpoint(
    processor: &NodeRef,
    parts: &ProcessorParts,
    steps: &mut UnitSteps,
    freeze: &OwnershipHandoffFreezeWatch,
    purpose: UnitCheckpointPurpose,
    response: oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
) {
    let purpose = match purpose {
        UnitCheckpointPurpose::BackupCut => ProcessorCheckpointPurpose::BackupCut,
        UnitCheckpointPurpose::OwnershipHandoff { coordination } => {
            let Some(hand_over) = freeze.begin_hand_over(&coordination) else {
                response
                    .send(Err(Report::new(OwnershipHandoffError::MoveEnded {
                        node: processor.clone(),
                    })))
                    .means_peer_left("processor lifecycle checkpoint requester");
                return;
            };
            ProcessorCheckpointPurpose::OwnershipHandoff(hand_over)
        }
    };
    let read = parts.read();
    steps.start_unit_step(
        StepReach::WholeUnit,
        checkpoint_branches(processor.clone(), read, purpose, response),
    );
}

/// Answers a checkpoint whose visit ended with the branch lifecycle it captured. Nothing changed
/// which branches the unit has while the visit ran.
pub(super) fn finish_checkpoint(
    template: &BranchTemplate,
    parts: &ProcessorParts,
    checkpointed: Checkpointed,
) {
    let Checkpointed { response, visited } = checkpointed;
    let result = match visited {
        Ok(()) => checkpointed_lifecycle(template, parts),
        Err(error) => Err(error),
    };
    response
        .send(result)
        .means_peer_left("processor lifecycle checkpoint requester");
}

fn checkpointed_lifecycle(
    template: &BranchTemplate,
    parts: &ProcessorParts,
) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
    // Branches read on beside this, so the revision is read before what it has to cover.
    let lsm = parts.version();
    let transition = template.stored_transition(parts);
    let payload = encode_branch_lru_snapshot(&parts.snapshot_entries(), transition)
        .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?;
    Ok(PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm,
        payload,
    })
}

/// Stop exactly the local handles whose lifetime the partition owner removed or replaced, except one
/// that a step or a reset is changing. Returns how many of those branches a restore had continued
/// from a copy, without any list of branches known to have named them since.
pub(super) fn begin_owner_removals(
    context: &ProcessorRuntimeContext,
    template: &Arc<BranchTemplate>,
    keys: impl IntoIterator<Item = Option<BranchKey>>,
    parts: &mut ProcessorParts,
    steps: &mut UnitSteps,
) -> usize {
    begin_branch_stops(context, template, keys, parts, steps)
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the bounded branch-stop step visits each selected key once and only invokes the \
                  already typed lifecycle callbacks"
    )
)]
fn begin_branch_stops(
    context: &ProcessorRuntimeContext,
    template: &Arc<BranchTemplate>,
    keys: impl IntoIterator<Item = Option<BranchKey>>,
    parts: &mut ProcessorParts,
    steps: &mut UnitSteps,
) -> usize {
    let mut stopping = Vec::new();
    for key in keys {
        let Some(slot) = parts.get(&key) else {
            continue;
        };
        // The step or the reset that changes a branch decides about its slot. The unit compares its
        // branches with their partition's table again afterwards.
        if slot.is_changing() {
            continue;
        }
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the branch ending or detach transition withdraws its exact metric identity",
            context.runtime_handle.observe_branch_removed(
                &context.domain,
                template.parametrizer.as_ref(),
                &key,
                Some(BranchEvictionReason::Lru),
            )
        );
        if slot.live().is_some() {
            parts.replace_slot(&key, Arc::new(slot.changing()));
            stopping.push(ChangingBranch { key, slot });
        } else {
            // A released slot holds no running branch, so it leaves at once, and no task of it ends
            // here to empty the state it kept for its claimant.
            parts.remove(&key);
            let wasm_generation = slot.wasm_generation();
            if let Some(placement) =
                retained_state_placement(context, template, &key, wasm_generation)
            {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a released branch leaving its unit withdraws the exact state kept for its \
                     claimant",
                    context
                        .runtime_handle
                        .withdraw_released_branch_state(&placement)
                );
            }
            leave_unit(context, template, &key, wasm_generation);
        }
    }
    if stopping.is_empty() {
        return 0;
    }
    let unlisted_copies = stopping
        .iter()
        .filter(|branch| {
            branch
                .slot
                .live()
                .is_some_and(ProcessorBranchTask::is_an_unlisted_copy)
        })
        .count();
    steps.start_branch_step(
        StepReach::Removing,
        stop_branches(
            context.domain.clone(),
            ModelName::from(&template.owner.node.identifier),
            stopping,
            context.course.clone(),
            context.runtime_handle.graceful_task_stop(),
        ),
    );
    unlisted_copies
}

/// Applies the stops of removed branches: each stopped branch leaves the unit.
pub(super) fn finish_branch_stops(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    parts: &mut ProcessorParts,
    stopped: Stopped,
) {
    let Stopped { branches } = stopped;
    for branch in branches {
        parts.remove(&branch.key);
        leave_unit(
            context,
            template,
            &branch.key,
            branch.slot.wasm_generation(),
        );
        // The key can already have a new lifetime, whose part had to wait for this one to end.
        parts.follow_again(&branch.key);
    }
}

/// Where this unit's branch of `key` keeps its published state on this node. Nothing for a processor
/// that keeps none a departed branch leaves behind, and for one whose state is no longer placed.
fn retained_state_placement(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: &Option<BranchKey>,
    wasm_generation: Option<WasmStateGeneration>,
) -> Option<RuntimeStatePlacement> {
    let owner = &template.owner;
    let state = match owner.node.kind {
        ModelKind::Deduplicator => RuntimeStateKind::Deduplicator,
        ModelKind::Inferencer => RuntimeStateKind::Inferencer,
        ModelKind::WasmProcessor => RuntimeStateKind::WasmProcessor,
        ModelKind::WindowProcessor => RuntimeStateKind::WindowProcessor,
        ModelKind::Reorderer => RuntimeStateKind::Reorderer,
        ModelKind::Correlator => RuntimeStateKind::Correlator,
        _ => return None,
    };
    // A partitioned processor keeps each branch under the unit that owns it.
    let processor = ModelName::from(&owner.node.identifier);
    let placement = if state == RuntimeStateKind::WasmProcessor {
        context
            .runtime_handle
            .owner_wasm_state_placement_for_branch(
                &context.domain,
                processor,
                owner.unit,
                key.clone(),
                wasm_generation,
            )
    } else {
        context.runtime_handle.owner_state_placement_for_unit(
            &context.domain,
            state,
            owner.node.kind,
            processor,
            owner.unit,
            key.clone(),
        )
    };
    match placement {
        Ok(placement) => Some(placement),
        Err(error) => {
            warn!(
                error = %format_args!("{error:#}"),
                "a departed branch's state is no longer placed"
            );
            None
        }
    }
}

/// What a branch leaving the unit leaves behind besides its entry.
pub(super) fn leave_unit(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: &Option<BranchKey>,
    wasm_generation: Option<WasmStateGeneration>,
) {
    let processor = ModelName::from(&template.owner.node.identifier);
    if let Some(placement) = retained_state_placement(context, template, key, wasm_generation) {
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a branch leaving its unit withdraws its exact retained state placement",
            context
                .runtime_handle
                .release_departed_branch_state(&placement)
        );
    }
    debug!(
        domain = context.domain.as_str(),
        processor = processor.as_str(),
        scope = %BranchScope::from(key),
        "removed processor branch after parametrizer partition decision"
    );
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_unit_steps_tests.rs"]
mod tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "deduplicator_branch_removal_tests.rs"]
pub(in crate::runtime) mod deduplicator_branch_removal_tests;
