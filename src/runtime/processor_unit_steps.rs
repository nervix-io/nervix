//! The heavy lifecycle steps a processor unit runs on tasks of their own, beside the supervisor
//! loop that answers the unit's commands.
//!
//! Layer: data plane.
//!
//! - **Owns.** Running each heavy step a command or the unit's own schedule starts on a task of
//!   its own (a checkpoint's visit of every branch, a WASM reset's preparation, a claimant's
//!   release or forget of a key, the release of a key at rest, and the branch stops of an expiry
//!   scan or of an eviction to the branch limit), what each step holds while it runs and what it
//!   reports once it ends; for a checkpoint, an expiry and an eviction, also marking the branches
//!   the step changes in the unit's branch list and applying its result.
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
    partition_holdings::HolderReply, processor_branch_task::*,
    processor_partition_moves::ReleasedProcessorBranch, processor_wasm_state_reset::PreparedReset,
    stored_revision::StoredRevision, *,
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
    /// A checkpoint visits every branch, so nothing else changes the branches while it runs and
    /// the unit takes no input.
    WholeUnit,
    /// A WASM reset's preparation owns the branches the reset's scope selects.
    Reset(WasmStateResetScope),
    /// An eviction to the branch limit stops the branches it marked, and the unit takes no input
    /// until they have stopped, as it held its input while it evicted them before.
    Evicting,
    /// A release, a forget or an expiry changes the branches it marked; every other branch keeps
    /// its input.
    Branches,
}

impl StepReach {
    fn pauses_input(self) -> bool {
        match self {
            Self::WholeUnit | Self::Evicting => true,
            Self::Reset(_) | Self::Branches => false,
        }
    }
}

/// What a step reports once its work has ended. The supervisor applies it to the unit's branches
/// and answers the command that started it.
pub(super) enum StepDone {
    Checkpointed(Checkpointed),
    Prepared(PreparedReset),
    Released(Released),
    Forgotten(Forgotten),
    Stopped(Stopped),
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
    pub(super) response: HolderReply<StoredRevision>,
}

/// The stops of an expiry scan or of an eviction to the branch limit.
pub(super) struct Stopped {
    pub(super) cause: LeaveCause,
    pub(super) branches: Vec<ChangingBranch>,
}

/// Why an expiry's or an eviction's branches leave their unit.
#[derive(Clone, Copy)]
pub(super) enum LeaveCause {
    /// An expiry scan found them idle for at least the branch's lifetime.
    Expired,
    /// The unit held more branches than its limit of `max_branches`.
    Evicted { max_branches: NonZeroUsize },
    /// The partition owner removed this lifetime from the published table.
    OwnerRemoved,
}

impl LeaveCause {
    /// The reason the branch metrics record for a branch that leaves by this cause.
    fn reason(self) -> BranchEvictionReason {
        match self {
            Self::Expired => BranchEvictionReason::Ttl,
            Self::Evicted { .. } | Self::OwnerRemoved => BranchEvictionReason::Lru,
        }
    }

    /// What the step stopping such branches holds: an eviction holds the unit's input until its
    /// branches have stopped, an expiry only the branches it stops.
    fn reach(self) -> StepReach {
        match self {
            Self::Expired => StepReach::Branches,
            Self::Evicted { .. } | Self::OwnerRemoved => StepReach::Evicting,
        }
    }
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

    /// Whether a running step holds back the input of `key`'s branch: a step that holds all of the
    /// unit's input, or a WASM reset whose scope reaches the key, in which no branch begins or
    /// takes input until the reset's preparation or commit has ended.
    pub(super) fn holds_back(&self, key: &Option<BranchKey>) -> bool {
        if self.pauses_input() {
            return true;
        }
        match self.reset_scope() {
            Some(scope) => scope.contains(key.as_ref().map(BranchKey::fingerprint).as_ref()),
            None => false,
        }
    }

    /// Whether a checkpoint visits every branch now.
    pub(super) fn visits_whole_unit(&self) -> bool {
        match &self.unit {
            Some(step) => matches!(step.reach, StepReach::WholeUnit),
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

/// Asks every live branch among `slots` to checkpoint for `purpose`, one after another, and
/// reports how the visit ended. It ends early once nobody can use the checkpoint any more.
async fn checkpoint_branches(
    processor: NodeRef,
    slots: Vec<Arc<ProcessorBranchSlot>>,
    purpose: ProcessorCheckpointPurpose,
    response: oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
) -> StepDone {
    let visited = visit_for_checkpoint(&processor, slots, purpose).await;
    StepDone::Checkpointed(Checkpointed { response, visited })
}

async fn visit_for_checkpoint(
    processor: &NodeRef,
    slots: Vec<Arc<ProcessorBranchSlot>>,
    purpose: ProcessorCheckpointPurpose,
) -> OwnershipHandoffResult<()> {
    for slot in slots {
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
    cause: LeaveCause,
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
    StepDone::Stopped(Stopped { cause, branches })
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
    instances: &ProcessorBranches,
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
    let slots = instances.states();
    steps.start_unit_step(
        StepReach::WholeUnit,
        checkpoint_branches(processor.clone(), slots, purpose, response),
    );
}

/// Answers a checkpoint whose visit ended with the branch lifecycle it captured. Nothing changed
/// the unit's branches while the visit ran.
pub(super) fn finish_checkpoint(instances: &ProcessorBranches, checkpointed: Checkpointed) {
    let Checkpointed { response, visited } = checkpointed;
    let result = match visited {
        Ok(()) => checkpointed_lifecycle(instances),
        Err(error) => Err(error),
    };
    response
        .send(result)
        .means_peer_left("processor lifecycle checkpoint requester");
}

fn checkpointed_lifecycle(
    instances: &ProcessorBranches,
) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
    let payload = encode_branch_lru_snapshot(&instances.snapshot_entries())
        .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?;
    Ok(PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: instances.version(),
        payload,
    })
}

/// Starts an expiry scan: every branch idle for at least `ttl` at `now` leaves the unit. A released
/// slot leaves at once; a running branch stops as a step and leaves once it has stopped. A branch
/// a step is changing, or one a running reset owns, is passed over.
pub(super) fn begin_expiry(
    context: &ProcessorRuntimeContext,
    template: &Arc<BranchTemplate>,
    now: Timestamp,
    ttl: Duration,
    instances: &mut ProcessorBranches,
    steps: &mut UnitSteps,
) {
    let reset = steps.reset_scope();
    let idle = instances.idle_keys(now, ttl, |key, slot| passed_over(reset, key, slot));
    begin_branch_stops(
        context,
        template,
        LeaveCause::Expired,
        idle,
        instances,
        steps,
    );
}

/// Starts an eviction to the branch limit when the unit holds more branches than `max_branches`:
/// its least recently active branches leave, as an expiry's do. Returns whether it changed any.
pub(super) fn begin_eviction(
    context: &ProcessorRuntimeContext,
    template: &Arc<BranchTemplate>,
    max_branches: NonZeroUsize,
    instances: &mut ProcessorBranches,
    steps: &mut UnitSteps,
) -> bool {
    let reset = steps.reset_scope();
    let over =
        instances.keys_over_capacity(max_branches, |key, slot| passed_over(reset, key, slot));
    if over.is_empty() {
        return false;
    }
    begin_branch_stops(
        context,
        template,
        LeaveCause::Evicted { max_branches },
        over,
        instances,
        steps,
    );
    true
}

/// Stop exactly the local handles whose lifetime the partition owner removed or replaced. Returns
/// how many of those branches a restore had continued from a copy, without any list of branches
/// known to have named them since.
pub(super) fn begin_owner_removals(
    context: &ProcessorRuntimeContext,
    template: &Arc<BranchTemplate>,
    keys: impl IntoIterator<Item = Option<BranchKey>>,
    instances: &mut ProcessorBranches,
    steps: &mut UnitSteps,
) -> usize {
    begin_branch_stops(
        context,
        template,
        LeaveCause::OwnerRemoved,
        keys,
        instances,
        steps,
    )
}

/// Whether the unit holds more branches than its limit, counting no branch a step is changing.
pub(super) fn over_branch_limit(template: &BranchTemplate, instances: &ProcessorBranches) -> bool {
    let Some(max_branches) = template.branch_max_branches else {
        return false;
    };
    let over = instances.keys_over_capacity(max_branches, |_, slot| slot.is_changing());
    !over.is_empty()
}

/// Whether a branch selection passes over the branch of `key`: a step is changing it, or the
/// running reset's scope reaches it.
fn passed_over(
    reset: Option<WasmStateResetScope>,
    key: &Option<BranchKey>,
    slot: &ProcessorBranchSlot,
) -> bool {
    if slot.is_changing() {
        return true;
    }
    match reset {
        Some(scope) => scope.contains(key.as_ref().map(BranchKey::fingerprint).as_ref()),
        None => false,
    }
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
    cause: LeaveCause,
    keys: impl IntoIterator<Item = Option<BranchKey>>,
    instances: &mut ProcessorBranches,
    steps: &mut UnitSteps,
) -> usize {
    let mut stopping = Vec::new();
    for key in keys {
        let Some(slot) = instances.get(&key) else {
            continue;
        };
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the branch ending or detach transition withdraws its exact metric identity",
            context.runtime_handle.observe_branch_removed(
                &context.domain,
                template.parametrizer.as_ref(),
                &key,
                Some(cause.reason()),
            )
        );
        if slot.live().is_some() {
            instances.replace_state(&key, ProcessorBranchSlot::Changing);
            stopping.push(ChangingBranch { key, slot });
        } else {
            // A released slot holds no running branch, so it leaves at once, and no task of it ends
            // here to empty the state it kept for its claimant.
            instances.remove(&key);
            if let Some(placement) = retained_state_placement(context, template, &key) {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a released branch leaving its unit withdraws the exact state kept for its \
                     claimant",
                    context
                        .runtime_handle
                        .withdraw_released_branch_state(&placement)
                );
            }
            leave_unit(context, template, cause, &key);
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
        cause.reach(),
        stop_branches(
            context.domain.clone(),
            ModelName::from(&template.owner.node.identifier),
            cause,
            stopping,
            context.course.clone(),
            context.runtime_handle.graceful_task_stop(),
        ),
    );
    unlisted_copies
}

/// Applies the stops of an expiry or an eviction: each stopped branch leaves the unit.
pub(super) fn finish_branch_stops(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    instances: &mut ProcessorBranches,
    stopped: Stopped,
) {
    let Stopped { cause, branches } = stopped;
    for branch in branches {
        instances.remove(&branch.key);
        leave_unit(context, template, cause, &branch.key);
    }
}

/// Where this unit's branch of `key` keeps its published state on this node. Nothing for a processor
/// that keeps none a departed branch leaves behind, and for one whose state is no longer placed.
fn retained_state_placement(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: &Option<BranchKey>,
) -> Option<RuntimeStatePlacement> {
    let owner = &template.owner;
    let state = match owner.node.kind {
        ModelKind::Deduplicator => RuntimeStateKind::Deduplicator,
        ModelKind::Inferencer => RuntimeStateKind::Inferencer,
        ModelKind::WasmProcessor => RuntimeStateKind::WasmProcessor,
        ModelKind::WindowProcessor => RuntimeStateKind::WindowProcessor,
        ModelKind::Reorderer => RuntimeStateKind::Reorderer,
        _ => return None,
    };
    // A partitioned processor keeps each branch under the unit that owns it.
    let placement = context.runtime_handle.owner_state_placement_for_unit(
        &context.domain,
        state,
        owner.node.kind,
        ModelName::from(&owner.node.identifier),
        owner.unit,
        key.clone(),
    );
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

/// What a branch leaving the unit by `cause` leaves behind besides its entry.
fn leave_unit(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    cause: LeaveCause,
    key: &Option<BranchKey>,
) {
    let processor = ModelName::from(&template.owner.node.identifier);
    if let Some(placement) = retained_state_placement(context, template, key) {
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a branch leaving its unit withdraws its exact retained state placement",
            context
                .runtime_handle
                .release_departed_branch_state(&placement)
        );
    }
    match cause {
        LeaveCause::Expired => debug!(
            domain = context.domain.as_str(),
            processor = processor.as_str(),
            scope = %BranchScope::from(key),
            "expired processor branch task"
        ),
        LeaveCause::Evicted { max_branches } => debug!(
            domain = context.domain.as_str(),
            processor = processor.as_str(),
            scope = %BranchScope::from(key),
            max_branches,
            "evicted processor branch task by lru"
        ),
        LeaveCause::OwnerRemoved => debug!(
            domain = context.domain.as_str(),
            processor = processor.as_str(),
            scope = %BranchScope::from(key),
            "removed processor branch after parametrizer partition decision"
        ),
    }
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
