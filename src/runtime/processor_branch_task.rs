//! Branch-local processor task lifecycle and persisted handoff state.
//!
//! Layer: data plane.
//!
//! - **Owns.** Processor branch task creation, FIFO input execution, ticking, checkpointing,
//!   handoff, and eviction.
//! - **Depends on.** Planned processor templates, branch runtimes, runtime persistence,
//!   and relay boundaries.
//! - **Must not know.** Plexus text, control-plane transactions, consensus, or connector protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "processor branch creation binds the retained plan and its branch-local \
                  execution task"
    )
)]

use error_stack::ResultExt as _;
use nervix_branches::ClaimOrigin;
use nervix_execution::CapacityWaits;
use nervix_interconnect::{PartitionReleaseTime, RemoteOperationFailure, RemoteOperationSubject};
use nervix_models::{DiscardedWorkKind, PartitionEpochNumber};

use super::{
    branch_listing::{BranchRestControl, BranchRestWait},
    capacity_attempt::{CapacityAttempt, DetachedAttempt},
    claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
    entity_drop,
    materialized_wait::MaterializedStateWait,
    parametrizer_partition::{BranchOwnershipError, PartitionMove, PartitionMoveWait},
    partition_holdings::ClaimStepTurn,
    processor_branch_events::{BranchCommands, beside_commands},
    processor_partition_moves::{
        ClaimProgress, ClaimProgressOutcome, HolderKeyRequest, HolderStepStart, OfferedKey,
        ProcessorBranchSlot, ProcessorBranches, ProcessorPartitionMoves, begin_holder_step,
        finish_forget, finish_release,
    },
    processor_unit_steps::{
        StepDone, UnitSteps, begin_eviction, begin_expiry, begin_owner_removals,
        finish_branch_stops, finish_checkpoint, over_branch_limit, start_checkpoint,
    },
    processor_wasm_state_reset::{
        AfterPreparation, CommitStart, PreparationAsked, ProcessorWasmStateResetContext,
        abort_processor_wasm_state_reset, complete_processor_wasm_state_reset,
    },
    relay_interaction::{
        RELAY_INTERACTION_COMMAND_CAPACITY, RelayCommandDrain, RelayInteractionFailure,
        RelayInteractionWork, wait_for_shutdown,
    },
    state_change::{
        ChangeTurn,
        branch::BranchStateChange,
        lookup::{BranchLookup, UnitBranches},
    },
    *,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "processor input and commands each admit one pending ownership handoff"
    )
)]
const PROCESSOR_HANDOFF_CAPACITY: usize = 1;

/// Every way starting or restoring a processor's branch tasks fails.
///
/// A variant that concerns one branch names it by its [`BranchScope`], never by its key's values.
#[derive(Debug, thiserror::Error)]
pub(super) enum ProcessorBranchTaskError {
    #[error("failed to instantiate the processor ({branch})")]
    Instantiate { branch: BranchScope },
    #[error("failed to initialize a new window ({branch})")]
    InitializeWindow { branch: BranchScope },
    #[error("failed to read the persisted processor branch LRU snapshot")]
    ReadLruSnapshot,
    #[error("failed to decode the persisted processor branch LRU snapshot")]
    DecodeLruSnapshot,
    #[error("could not read the domain time of accepted input ({branch})")]
    AcceptedInputClock { branch: BranchScope },
    #[error("could not follow the parametrizer partition's branch decision ({branch})")]
    OwnerDecision { branch: BranchScope },
    #[error(
        "the input's activity report ended before the parametrizer partition's owner answered \
         ({branch})"
    )]
    ActivityReportEnded { branch: BranchScope },
    #[error("the processor task is unavailable ({branch})")]
    Unavailable { branch: BranchScope },
    #[error(
        "another node has gone on from an earlier copy of the processor's state, so this node \
         takes no more rows into it ({branch})"
    )]
    StateLeftBehind { branch: BranchScope },
    #[error("the processor has not restored its branches")]
    RestorePending,
    #[error("the branch lifecycle the handed-over processor branches belong to is unavailable")]
    HandedOffLifecycleUnavailable,
    #[error(
        "the handed-over processor ({branch}) began at lifecycle revision {incarnation}, after \
         the lifecycle revision {lsm} it belongs to"
    )]
    HandedOffLifetimeAfterLifecycle {
        branch: BranchScope,
        incarnation: u64,
        lsm: u64,
    },
    #[error(
        "the owner of the unit's partition has yet to tell whether the unit can have claimed the \
         key ({branch})"
    )]
    ClaimUnanswered { branch: BranchScope },
}

#[derive(Debug)]
pub(super) enum ProcessorBranchStopMode {
    /// The branch's lifetime ended, so nobody goes on from its state. The branch first sends the
    /// results it left there for whoever would.
    Evict,
    /// The branch is left from before and sends nothing of its state: the unit of another partition
    /// goes on from that state, or the branch came back from a copy that is older than its end.
    Forget,
    Detach,
    Handoff(oneshot::Sender<ProcessorBranchHandoff>),
    /// A reset ends the lifetime of the branch's guest. The branch finishes the work it holds and
    /// hands over as for a handoff, but it leaves the last write of its state to the runtime, as a
    /// reset waits for no disk. A reset that is not published starts the branch again from the
    /// state in memory.
    Reset(oneshot::Sender<ProcessorBranchHandoff>),
    /// The drop that destroys the processor: the branch publishes nothing more, releases every
    /// message it holds as done and answers what it released.
    Discard(oneshot::Sender<entity_drop::DiscardedWorkCounts>),
}

/// Whether a branch resumes a known lifetime or appears after the lifecycle had no such key.
#[derive(Debug, Clone, Copy)]
pub(super) enum ProcessorBranchLifetime {
    Restored,
    Appeared,
}

/// What a processor's branches publish when they are asked to checkpoint, decided by who asks.
#[derive(Debug, Clone, Copy)]
pub(super) enum ProcessorCheckpointPurpose {
    /// A backup capture reads the branch's state next. A branch publishes the state its periodic
    /// snapshot may not hold yet. A WASM branch publishes nothing: its guest saved after its last
    /// callback, and the capture reads that save from memory while the disk does not hold it.
    BackupCut,
    /// An ownership handoff moves the processor next, so every branch checkpoints its live state,
    /// a WASM guest included.
    OwnershipHandoff,
}

pub(super) enum ProcessorBranchCommand {
    Checkpoint {
        purpose: ProcessorCheckpointPurpose,
        response: oneshot::Sender<OwnershipHandoffResult<()>>,
    },
    /// An operator inspection of the rows the branch holds, answered at once with what the branch
    /// held at the end of its last event, which the reader copies from.
    Inspect {
        response: oneshot::Sender<HeldRowsView>,
    },
    /// Hand the branch off, as [`ProcessorBranchStopMode::Handoff`] does, only if it is at rest: it
    /// runs no event, holds no input, no message and no row that a stop would cut or hurry, and its
    /// unit is not frozen. A branch that is not at rest declines by dropping the answer, and goes
    /// on running as if nobody had asked. Only the branch can tell, because its own timers give it
    /// work too.
    HandOffAtRest(oneshot::Sender<ProcessorBranchHandoff>),
    /// A statement's change of the branch's state, which the branch applies between two of its
    /// events.
    ChangeState(Box<BranchStateChange>),
    Stop(ProcessorBranchStopMode),
}

pub(super) struct ProcessorBranchTask {
    pub(super) input: mpsc::Sender<BranchTaskInput>,
    pub(super) commands: mpsc::Sender<ProcessorBranchCommand>,
    /// Ends the branch's deliveries, for a drop, which waits for none. A branch whose lifetime ended
    /// ends them itself as it takes its stop.
    pub(super) delivery_lifetime: CancellationToken,
    /// The branch's task. It is ended when this handle is dropped, so a branch never outlives the
    /// processor task that owns it: a processor task ended before it could stop its branches, as an
    /// enforced stop ends one, ends every branch with it rather than leaving them running without
    /// an owner.
    pub(super) task: nervix_primitives::sync::blocking::Mutex<Option<AbortOnDropHandle<()>>>,
    /// The copy a restore continued the branch from, when the partition's list of branches decides
    /// whether the branch keeps the rows of that copy.
    pub(super) continued_copy: Option<ContinuedCopy>,
    /// While a restored misplaced branch rests waiting for its claimant to confirm it did not
    /// take the key over.
    pub(super) claim_rest: Option<BranchRestControl>,
    /// Where the branch's unit claimed its state from, when the branch came here with one key's
    /// claim. A branch the unit restored or began itself has none.
    pub(super) claimed: Option<ClaimOrigin>,
}

impl ProcessorBranchTask {
    /// Whether a restore continued the branch from a copy, and no list of branches is known to have
    /// named the branch since.
    pub(super) fn is_an_unlisted_copy(&self) -> bool {
        self.continued_copy
            .as_ref()
            .is_some_and(ContinuedCopy::is_unlisted)
    }

    /// Whether this branch still rests waiting for confirmation that no claimant took its key.
    pub(super) fn is_resting_for_claim(&self) -> bool {
        self.claim_rest
            .as_ref()
            .is_some_and(BranchRestControl::is_resting)
    }

    /// Whether the unit still needs to ask this branch's claimant about takeover.
    pub(super) fn needs_claim_rest_check(&self) -> bool {
        self.claim_rest
            .as_ref()
            .is_some_and(BranchRestControl::needs_check)
    }

    /// Mark this resting branch as taken by its claimant, so it stays quiet until forgotten.
    pub(super) fn mark_claim_rest_taken(&self) {
        if let Some(rest) = &self.claim_rest {
            rest.mark_taken();
        }
    }

    /// Wake this resting branch so its timers run on this unit.
    pub(super) fn wake_claim_rest(&self) {
        if let Some(rest) = &self.claim_rest {
            rest.wake();
        }
    }

    /// How the branch stops once its lifetime ended.
    pub(super) fn stop_after_removal(&self) -> ProcessorBranchStopMode {
        if self.is_an_unlisted_copy() || self.is_resting_for_claim() {
            ProcessorBranchStopMode::Forget
        } else {
            ProcessorBranchStopMode::Evict
        }
    }
}

pub(super) struct ProcessorBranchInput {
    pub(super) relay: RelayName,
    pub(super) batch: RelayRecordBatch,
    pub(super) work: NodeQuiesceWorkGuard,
}

/// A batch the unit hands to its branch's task.
pub(super) struct BranchTaskInput {
    pub(super) input: ProcessorBranchInput,
    /// The batch's activity report, on its way to the branch's parametrizer partition owner on
    /// another node as the unit hands the batch over. The branch runs the batch once the owner has
    /// recorded it. `None` when the unit had the report recorded before it handed the batch over,
    /// or the processor is unparametrized.
    pub(super) report: Option<OwedActivityReport>,
}

/// The activity report a batch owes its branch's parametrizer partition owner before the branch
/// runs it, sent as the unit handed the batch over and running on a task of its own, so neither
/// the unit nor the branch's other batches wait for the owner while it travels. Dropping it ends
/// the report wherever it waits.
pub(super) struct OwedActivityReport(AbortOnDropHandle<BranchActivityRecord>);

/// What a branch's parametrizer partition owner made of an activity report.
pub(super) enum BranchActivityRecord {
    /// The owner recorded the input against the branch's incarnation, so the batch runs in it.
    Recorded,
    /// The unit was told to end, and the owner then rested for a planned move, was replaced or had
    /// left. This node may install the partition's next owner only once the unit has ended, or not
    /// at all, so the batch runs in the branch all the same, and the branch's idle time runs from
    /// the activity its owner recorded last.
    Unrecorded,
    /// The owner removed or replaced the branch, so the batch is refused with this failure, and
    /// its source sends it again.
    Refused(Report<ProcessorBranchTaskError>),
}

/// What tells a unit, and every question it asks about the branches of its batches, to end or to
/// stop.
#[derive(Clone)]
struct UnitEndSignals {
    /// What the unit knows of its own end, which a handover or the drop of the processor tells it.
    tenure: watch::Receiver<UnitTenure>,
    /// The domain's shutdown, which is what tells the unit to stop.
    stop: watch::Receiver<bool>,
}

impl UnitEndSignals {
    fn new(tenure: &watch::Receiver<UnitTenure>, stop: &watch::Receiver<bool>) -> Self {
        Self {
            tenure: tenure.clone(),
            stop: stop.clone(),
        }
    }

    /// Whether the unit was told that it ends.
    fn ends(&self) -> bool {
        UnitTenure::ends(&self.tenure)
    }

    /// Whether the unit was told to stop. A domain that is gone tells it as well.
    fn is_stopping(&self) -> bool {
        *self.stop.borrow() || self.stop.has_changed().is_err()
    }

    /// Waits until the unit is told to end or to stop.
    async fn ended(&self) {
        let mut stop = self.stop.clone();
        nervix_primitives::select! {
            () = UnitTenure::until_it_ends(&self.tenure) => {}
            () = wait_for_shutdown(&mut stop) => {}
        }
    }
}

/// Where a question about a batch's activity stands after one answer of the branch's
/// parametrizer partition owner.
enum ActivityStep {
    /// The question is settled.
    Settled(BranchActivityRecord),
    /// A planned move takes the partition to another node, the owner records nothing until the
    /// move ends, and the question watched everything that can end it.
    Resting(PartitionMoveWait),
    /// The question is asked again at once.
    Again,
    /// The question is asked again after the ownership-handoff poll interval.
    Later,
}

/// One question about a batch's activity: the report, and what it watches of a planned move of the
/// partition.
struct ActivityQuestion<'a> {
    activity: ProcessorInputActivity<'a>,
    ending: UnitEndSignals,
    watched: Option<PartitionMoveWait>,
}

impl<'a> ActivityQuestion<'a> {
    fn new(activity: ProcessorInputActivity<'a>, ending: UnitEndSignals) -> Self {
        Self {
            activity,
            ending,
            watched: None,
        }
    }

    /// Asks the owner once and says where the question stands.
    ///
    /// The owner records the input against the branch's incarnation, or refuses it once it removed
    /// or replaced the branch. A unit that was told to hand over, or to end with its processor,
    /// asks once more after a refusal. If the owner then rests for a move, was replaced or has
    /// left, the batch goes to its branch all the same: this node may install the partition's next
    /// owner only once the unit has ended, or not at all. A unit that ends or stops waits for no
    /// move. Any other refusal is asked again after the ownership-handoff poll interval, as long as
    /// this node's view of the partition still names the incarnation.
    async fn ask(&mut self, runtime: &Runtime) -> ActivityStep {
        let ProcessorInputActivity {
            domain,
            parametrizer,
            key,
            scope,
            incarnation,
            accepted_at,
        } = self.activity;
        // Read before the question, so a unit asks once more after it was told to end.
        let ends = self.ending.ends();
        let refusal = match runtime
            .report_branch_activity(
                domain,
                parametrizer,
                key,
                incarnation,
                nervix_interconnect::BranchActivitySource::ProcessorInput,
                accepted_at,
            )
            .await
        {
            Ok(()) => return ActivityStep::Settled(BranchActivityRecord::Recorded),
            Err(refusal) => refusal,
        };
        if !ends && self.ending.ends() {
            return ActivityStep::Again;
        }
        let error = if ends || self.ending.is_stopping() {
            refusal
        } else {
            let moving = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a batch asks about a move only when it meets a partition that is moving",
                runtime.partition_move(self.watched.take(), refusal)
            )
            .await;
            match moving {
                Ok(PartitionMove::Found(found)) => {
                    self.watched = found;
                    return ActivityStep::Again;
                }
                Ok(PartitionMove::Underway(partition_move)) => {
                    return ActivityStep::Resting(partition_move);
                }
                Err(error) => error,
            }
        };
        if runtime
            .refresh_branch_partition_view(domain, parametrizer, key)
            .await
            .is_ok()
            && let Ok(decision) = runtime.entrypoint_branch_incarnation(domain, parametrizer, key)
            && decision != Some(incarnation)
        {
            return ActivityStep::Settled(BranchActivityRecord::Refused(
                error.change_context(ProcessorBranchTaskError::OwnerDecision { branch: scope }),
            ));
        }
        if ends && !BranchOwnershipError::same_owner_may_answer(&error) {
            tracing::debug!(
                domain = domain.as_str(),
                branch = %scope,
                error = %format_args!("{error:#}"),
                "a processor unit that ends delivers its input without a recorded activity"
            );
            return ActivityStep::Settled(BranchActivityRecord::Unrecorded);
        }
        tracing::debug!(
            domain = domain.as_str(),
            branch = %scope,
            error = %format_args!("{error:#}"),
            "processor branch activity will retry after owner handoff"
        );
        ActivityStep::Later
    }
}

/// Waits the ownership-handoff poll interval before a question about a batch's activity is asked
/// again.
async fn wait_to_ask_again(runtime: &Runtime) {
    nervix_primitives::declare_timer!(
        retry,
        "Retry reporting processor branch activity after an owner or transport failure",
        setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
            runtime.branch_follow_retry_interval(),
        )
    )
    .await;
}

/// The scope of one processor input's activity report: which branch of which partition, the
/// lifetime the unit follows, and the domain time the unit accepted the input at.
struct ProcessorInputActivity<'a> {
    domain: &'a DomainName,
    parametrizer: &'a ParametrizerName,
    key: &'a BranchKey,
    scope: BranchScope,
    incarnation: u64,
    accepted_at: Timestamp,
}

impl OwedActivityReport {
    /// Sends `activity`'s report on a task of its own, which asks until the owner recorded it,
    /// refused it, or the unit's end settled it.
    ///
    /// The branch holds the batch while the report waits, so a planned move that keeps the owner
    /// from recording it is waited out here, beside the unit's other work, until the move ends or
    /// the unit is told to end or to stop. Asking again then finds out where the report stands.
    fn send(
        runtime: &Runtime,
        activity: &ProcessorInputActivity<'_>,
        ending: UnitEndSignals,
    ) -> Self {
        let runtime = runtime.clone();
        let domain = activity.domain.clone();
        let parametrizer = activity.parametrizer.clone();
        let key = activity.key.clone();
        let ProcessorInputActivity {
            scope,
            incarnation,
            accepted_at,
            ..
        } = *activity;
        Self(AbortOnDropHandle::new(nervix_primitives::task::spawn(
            async move {
                let activity = ProcessorInputActivity {
                    domain: &domain,
                    parametrizer: &parametrizer,
                    key: &key,
                    scope,
                    incarnation,
                    accepted_at,
                };
                let mut question = ActivityQuestion::new(activity, ending);
                loop {
                    nervix_primitives::task::consume_budget().await;
                    match question.ask(&runtime).await {
                        ActivityStep::Settled(record) => return record,
                        ActivityStep::Resting(mut partition_move) => {
                            nervix_primitives::select! {
                                biased;
                                () = question.ending.ended() => {}
                                () = nervix_primitives::expect_lint!(
                                    nervix::lifecycle_call,
                                    "a report waits here only when it meets a partition that is \
                                     moving to another node",
                                    partition_move.ended()
                                ) => {}
                            }
                            question.watched = Some(partition_move);
                        }
                        ActivityStep::Again => {}
                        ActivityStep::Later => wait_to_ask_again(&runtime).await,
                    }
                }
            },
        )))
    }

    /// The owner's answer, once it arrives. A report's panic ends the process, so its join ends
    /// otherwise only when the runtime shuts down and cancels it.
    async fn answer(&mut self, scope: BranchScope) -> BranchActivityRecord {
        match (&mut self.0).await {
            Ok(record) => record,
            Err(cancelled) => {
                BranchActivityRecord::Refused(Report::new(cancelled).change_context(
                    ProcessorBranchTaskError::ActivityReportEnded { branch: scope },
                ))
            }
        }
    }
}

/// A batch its branch took while the activity report it owes was still on its way. The branch
/// takes no further input until the owner answers it.
struct OwedInput {
    input: ProcessorBranchInput,
    report: OwedActivityReport,
}

impl OwedInput {
    /// The batch to run, once its owner recorded the report; a batch whose owner removed or
    /// replaced its branch is refused here and leaves nothing to run.
    fn settle(
        self,
        record: BranchActivityRecord,
        branch: &BranchRuntime,
    ) -> Option<ProcessorBranchInput> {
        match record {
            BranchActivityRecord::Recorded | BranchActivityRecord::Unrecorded => Some(self.input),
            BranchActivityRecord::Refused(failure) => {
                self.input.refuse(branch, &failure);
                None
            }
        }
    }
}

impl BranchTaskInput {
    /// The batch to run now, or nothing while the report it owes travels: `owed` then holds the
    /// batch until the owner answers.
    fn take_up(self, owed: &mut Option<OwedInput>) -> Option<ProcessorBranchInput> {
        let Self { input, report } = self;
        let Some(report) = report else {
            return Some(input);
        };
        *owed = Some(OwedInput { input, report });
        None
    }
}

impl ProcessorBranchInput {
    /// Refuses this batch with `failure`, which its source hears, and ends the work it counted.
    fn refuse(self, branch: &BranchRuntime, failure: &Report<ProcessorBranchTaskError>) {
        let Self { batch, work, .. } = self;
        branch.runtime.handle_internal_processor_error_for_acks(
            &branch.domain,
            branch.owner.node.kind,
            &branch.owner.node.identifier,
            batch.acks.iter(),
            failure,
        );
        drop(work);
    }
}

pub(super) struct ProcessorBranchRunIdentity {
    pub(super) processor: ModelName,
    pub(super) incarnation: u64,
}

/// A snapshot task asking the branch task to publish the live state it owns.
pub(super) type ProcessorSnapshotRequest =
    oneshot::Sender<error_stack::Result<(), ProcessorLiveStateError>>;

pub(super) struct ProcessorSnapshotTask {
    pub(super) shutdown_tx: watch::Sender<bool>,
    pub(super) task: Option<JoinHandle<()>>,
    pub(super) requests: Option<mpsc::Receiver<ProcessorSnapshotRequest>>,
}

/// What spawning a processor's snapshot task produced. Stateful inferencers, deduplicators, window
/// processors and reorderers answer snapshot requests; other processors still report their spawned
/// task.
pub(super) struct SpawnedSnapshotTask {
    pub(super) task: Option<JoinHandle<()>>,
    pub(super) requests: Option<mpsc::Receiver<ProcessorSnapshotRequest>>,
}

#[derive(Debug)]
pub(super) struct ProcessorBranchHandoff {
    pub(super) key: Option<BranchKey>,
    pub(super) restored_at: Timestamp,
    pub(super) incarnation: u64,
    pub(super) pending_materialized: VecDeque<PendingMaterializedBatch>,
}

pub(super) enum ProcessorNodeCommand {
    Checkpoint {
        purpose: ProcessorCheckpointPurpose,
        response: oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
    },
    Handoff {
        response: oneshot::Sender<Vec<ProcessorBranchHandoff>>,
    },
    /// The drop that destroys the processor: the unit takes no further input, every branch
    /// releases what it holds as done, and the unit answers what its branches and its own queues
    /// released.
    Discard {
        response: oneshot::Sender<entity_drop::DiscardedWorkCounts>,
    },
    PrepareWasmStateReset {
        preparation: WasmStateResetPreparation,
        response: oneshot::Sender<error_stack::Result<(), WasmStateResetRuntimeError>>,
    },
    AbortWasmStateReset {
        request: CommandExecutionReference,
        response: oneshot::Sender<error_stack::Result<(), WasmStateResetRuntimeError>>,
    },
    ApplyWasmStateReset {
        reset: nervix_models::WasmStateReset,
        response: oneshot::Sender<error_stack::Result<(), WasmStateResetRuntimeError>>,
    },
    /// A claimant asks this unit, which may hold a key outside its partition, to release or
    /// forget it.
    PartitionKey(HolderKeyRequest),
    /// A claim task this unit started reports its progress.
    PartitionClaim(ClaimProgress),
    /// The holder of a key that belongs to this unit now offers it, because the key is in use and
    /// no record of it reaches this unit.
    PartitionOffer(OfferedKey),
    /// The partition transition of the unit's parametrizer retired: every key lies in its
    /// partition, so the unit stops claiming keys and runs the input it parked.
    PartitionTransitionRetired,
}

/// A read of a processor unit, answered from the unit's own state at once, beside whatever its
/// lifecycle commands and its data work wait for.
pub(super) enum ProcessorUnitRead {
    /// Names the task of every branch the unit runs, without waiting for any of them.
    ListStateBranches {
        response:
            oneshot::Sender<error_stack::Result<Vec<SelectedStateBranch>, BranchStateReadError>>,
    },
    /// Names the branch task that runs for one key, without waiting for it.
    FindStateBranch {
        key: Option<BranchKey>,
        response:
            oneshot::Sender<error_stack::Result<Option<SelectedStateBranch>, BranchStateReadError>>,
    },
    /// Finds the running branches of a page a statement changes, once each has settled.
    LocateBranches(BranchLookup),
    /// Reports whether this claimant unit holds or is claiming each key fingerprint, answered at
    /// once without waiting for lifecycle steps or input.
    CheckTakenOver {
        epoch: PartitionEpochNumber,
        fingerprints: Vec<BranchKeyFingerprint>,
        response: oneshot::Sender<
            Result<Vec<nervix_interconnect::PartitionKeyTakeover>, RemoteOperationFailure>,
        >,
    },
}

/// How many reads a unit's read channel queues. A reader waits for room, and every read awaits
/// its answer, so one queued read keeps the unit answering without letting readers run ahead of
/// it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a single queued read is the unit's backpressure contract: every read awaits its \
                  answer, so one queued read keeps the unit answering without letting readers run \
                  ahead"
    )
)]
pub(super) const PROCESSOR_UNIT_READ_CAPACITY: usize = 1;

impl ProcessorNodeCommand {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "classifies the input a processor command can handle at admission"
        )
    )]
    pub(super) fn input_drain(&self, restoring: bool) -> RelayCommandDrain {
        match (restoring, self) {
            (true, Self::Handoff { .. }) => RelayCommandDrain::Deferred,
            (
                false,
                Self::Checkpoint { .. } | Self::Handoff { .. } | Self::PrepareWasmStateReset { .. },
            ) => RelayCommandDrain::Ready,
            _ => RelayCommandDrain::Skip,
        }
    }
}

impl RelayInteractionCommand for ProcessorNodeCommand {
    fn drain_inputs_before_handling(&self) -> bool {
        self.input_drain(false) == RelayCommandDrain::Ready
    }

    fn cancels_external_waits_while_draining(&self) -> bool {
        self.drain_inputs_before_handling()
    }
}

/// The command channels of one processor unit's supervisor.
pub(super) struct ProcessorNodeChannels {
    pub(super) commands: mpsc::Receiver<ProcessorNodeCommand>,
    /// The unit's reads, which it answers beside its lifecycle commands and its data work.
    pub(super) reads: mpsc::Receiver<ProcessorUnitRead>,
    /// A sender into `commands` the supervisor hands its claim tasks, present while its
    /// parametrizer's keys move between units.
    pub(super) claim_reports: Option<mpsc::Sender<ProcessorNodeCommand>>,
    /// Where the supervisor tells that it runs every branch it restores. It drops the sender as it
    /// ends.
    pub(super) restore: watch::Sender<UnitRestore>,
}

/// The domain-scoped execution context a processor task runs inside.
#[derive(Clone)]
pub(in crate::runtime) struct ProcessorRuntimeContext {
    pub(super) runtime_handle: Runtime,
    pub(super) domain: DomainName,
    /// What becomes of the unit, which its branches read as a timer falls due, as they flush and as
    /// they stop.
    pub(super) course: watch::Receiver<UnitCourse>,
    /// What the unit's handle told it of its end and of its state. The unit reads it where it
    /// cannot take a command, while a batch in its hands waits for the owner of its partition, and
    /// before each batch. A branch reads it before each save of its WASM guest.
    pub(super) tenure: watch::Receiver<UnitTenure>,
}

impl ProcessorRuntimeContext {
    /// The context of a unit that runs on for as long as it is there. Nothing can tell it anything
    /// else, so only a test or a benchmark that runs a unit or a branch by itself has such a unit.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(in crate::runtime) fn new(runtime_handle: Runtime, domain: DomainName) -> Self {
        Self::on_course(runtime_handle, domain, UnitCourse::RunsOn)
    }

    /// The context of a unit that starts on `course` and stays. The unit's spawn installs the
    /// publications its scheduled handle sets.
    pub(in crate::runtime) fn on_course(
        runtime_handle: Runtime,
        domain: DomainName,
        course: UnitCourse,
    ) -> Self {
        let (_unit, course) = watch::channel(course);
        let (_unit, tenure) = watch::channel(UnitTenure::Stays);
        Self {
            runtime_handle,
            domain,
            course,
            tenure,
        }
    }
}

pub(in crate::runtime) fn spawn_processor_node_runtime(
    context: ProcessorRuntimeContext,
    shutdown_tx: &watch::Sender<bool>,
    template: BranchTemplate,
    inputs: Vec<(RelayName, RelayRuntimeFanIn)>,
    expiration_scan_interval: Duration,
) -> ScheduledNodeTask {
    spawn_processor_node_runtime_with_handoffs(
        context,
        shutdown_tx,
        template,
        inputs,
        Vec::new(),
        expiration_scan_interval,
    )
}

pub(in crate::runtime) fn spawn_processor_node_runtime_with_handoffs(
    mut context: ProcessorRuntimeContext,
    shutdown_tx: &watch::Sender<bool>,
    template: BranchTemplate,
    inputs: Vec<(RelayName, RelayRuntimeFanIn)>,
    handoffs: Vec<ProcessorBranchHandoff>,
    expiration_scan_interval: Duration,
) -> ScheduledNodeTask {
    let (course, course_rx) = watch::channel(UnitCourse::current(&context.course));
    context.course = course_rx;
    let (tenure, tenure_rx) = watch::channel(UnitTenure::Stays);
    context.tenure = tenure_rx;
    let shutdown_rx = shutdown_tx.subscribe();
    let (commands, command_rx) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
    let (reads, read_rx) = mpsc::channel(PROCESSOR_UNIT_READ_CAPACITY);
    // While its parametrizer's keys move between units, the supervisor's claim tasks report through
    // its own command channel. It stops on shutdown or handoff, never on its commands closing.
    let claim_reports = if template.partition_transition.is_some() {
        Some(commands.clone())
    } else {
        None
    };
    let (restore_tx, restore) = watch::channel(UnitRestore::Pending);
    let channels = ProcessorNodeChannels {
        commands: command_rx,
        reads: read_rx,
        claim_reports,
        restore: restore_tx,
    };
    let metrics = if template.owner.node.kind == ModelKind::Inferencer {
        Some(context.runtime_handle.inferencer_state_metrics(
            &context.domain,
            &template.owner.node.identifier,
            template.owner.unit,
        ))
    } else {
        None
    };
    let change_turn = ChangeTurn::default();
    let running = change_turn.held_by_task();
    let task = nervix_primitives::task::spawn(async move {
        let _running = running;
        let _inferencer_state_metrics = metrics;
        run_processor_node_runtime(
            context,
            template,
            inputs,
            shutdown_rx,
            channels,
            handoffs,
            expiration_scan_interval,
        )
        .await;
    });
    ScheduledNodeTask {
        commands,
        reads,
        restore,
        change_turn,
        claim_turn: ClaimStepTurn::default(),
        course,
        tenure,
        task,
    }
}

mod branch_question;
mod lifecycle_offers;
mod node_runtime;
use branch_question::BatchBranch;
pub(super) use node_runtime::run_processor_node_runtime;

/// An event the unit took that waits for what came before it.
enum WaitingEvent {
    /// An event of the unit's relays or commands, with the quiesce work recorded for it.
    Relay {
        event: RelayInteractionEvent<ProcessorNodeCommand>,
        work: Option<NodeQuiesceWorkGuard>,
    },
    /// A batch for one branch, offered again from the unit's reset fence on.
    Input(ProcessorBranchInput),
    /// Input a claim or a retired transition released, in the order it was parked.
    Inputs(VecDeque<ProcessorBranchInput>),
    /// A command, offered again as it arrived.
    Command(ProcessorNodeCommand),
}

impl WaitingEvent {
    /// Whether the event goes on beside a key's first branch that waits to be built: a due
    /// maintenance wake, a force-flush the supervisor never takes part in, or an offered key.
    fn goes_beside_a_build(&self) -> bool {
        match self {
            Self::Relay {
                event: RelayInteractionEvent::Wake | RelayInteractionEvent::ForceFlush(_),
                ..
            }
            // An offer that comes during a build is declined, which changes nothing.
            | Self::Relay {
                event:
                    RelayInteractionEvent::Command(ProcessorNodeCommand::PartitionOffer(_)),
                ..
            } => true,
            Self::Relay { .. } | Self::Input(_) | Self::Inputs(_) | Self::Command(_) => false,
        }
    }
}

/// The event that waits, and how many steps and builds had ended when it began to wait.
struct ParkedEvent {
    at: u64,
    event: WaitingEvent,
}

/// What a processor unit's supervisor woke for.
enum UnitEvent {
    /// A read of the unit, or nothing once every reader handle has gone.
    Read(Option<ProcessorUnitRead>),
    /// A step ended, or the runtime ended its task as it shut down.
    Step(Option<StepDone>),
    /// A key's first branch build ended, or the runtime ended it as it shut down. Boxed, since a
    /// prepared branch is far larger than an event.
    Built(Option<Box<NewBranchBuild>>),
    /// The unit's relays or commands delivered an event.
    Relay(Result<RelayInteractionWork<ProcessorNodeCommand>, RelayInteractionFailure>),
    /// The event that waited, offered again once the unit has made progress since.
    Resumed(WaitingEvent),
    /// A restore attempt no longer waits for capacity, or a maintenance deadline passed while the
    /// unit took no events.
    Progressed,
    /// The parametrizer partition published a new branch lifetime table.
    BranchTable,
    /// The waiting input asks its partition's owner again: the move that kept the owner from
    /// recording it may have ended, or the unit was told to end or to stop.
    AskAgain,
    /// The save of the unit's lifecycle that its installed claims wait for ended, or the runtime
    /// ended its task as it shut down.
    LifecycleSaved(Option<LifecycleSaveEnd>),
}

async fn until_branch_table_change(receiver: &mut Option<watch::Receiver<u64>>) {
    match receiver {
        Some(receiver) => {
            if receiver.changed().await.is_err() {
                // A replaced schedule also replaces this view; the unit's stop owns teardown.
                std::future::pending::<()>().await;
            }
        }
        None => std::future::pending::<()>().await,
    }
}

/// How a processor unit ends once no step runs and no event waits.
enum UnitEnding {
    /// Its relays stopped, or its domain's clock did: its branches stop with it.
    Stopped,
    /// An ownership handoff moves its branches to its successor.
    Handoff(oneshot::Sender<Vec<ProcessorBranchHandoff>>),
    /// The drop that destroys the processor releases what the unit holds as done.
    Discard(oneshot::Sender<entity_drop::DiscardedWorkCounts>),
}

/// What the supervisor handles once an event no longer follows a build.
enum UnitItem {
    Input(ProcessorBranchInput),
    Inputs(VecDeque<ProcessorBranchInput>),
    Command(ProcessorNodeCommand),
}

/// What one turn of a branch task's loop does with the messages its processor parked.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ParkedTurn {
    /// Nothing is parked, or the unit is frozen and leaves what it parked parked.
    Idle,
    /// The registration was made after the reads that parked the messages, so they read again at
    /// once.
    ReadNow,
    /// The registration preceded the reads that parked the messages, so they wait for one of its
    /// inputs to change.
    Wait,
}

impl ParkedTurn {
    /// Whether the turn has parked messages to read again.
    fn has_parked(self) -> bool {
        self != Self::Idle
    }
}

/// What a branch task's parked messages wait on: one registration on every input their reads
/// consulted, made once a message parks and dropped once none waits.
#[derive(Default)]
struct ParkedRows {
    wait: Option<MaterializedStateWait>,
}

impl ParkedRows {
    /// Keeps the registration on what the reads of `processor`'s parked messages in `branch`
    /// consulted while they wait, and drops it once none does, which withdraws its units from the
    /// questions to their owners. A `frozen` unit leaves its parked messages parked: they are no
    /// part of what its move copies, so their source sends them to the unit's next owner.
    fn follow(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        branch: &mut BranchRuntime,
        processor: &ModelName,
        frozen: bool,
    ) -> ParkedTurn {
        if frozen || !branch.processor_has_pending_materialized(processor) {
            self.wait = None;
            return ParkedTurn::Idle;
        }
        let scope = branch.parked_materialized_scope(processor);
        match MaterializedStateWait::covering(&mut self.wait, runtime, domain, scope) {
            Some(_) => ParkedTurn::Wait,
            None => ParkedTurn::ReadNow,
        }
    }

    /// Resolves once the parked messages of `turn` read again: at once unless they wait, and
    /// otherwise once an input their reads consulted changed.
    async fn until_ready(&mut self, turn: ParkedTurn) {
        if turn != ParkedTurn::Wait {
            return;
        }
        if let Some(registered) = self.wait.as_mut() {
            registered.changed().await;
        }
    }

    /// Marks every change so far seen, before the parked messages read again.
    fn arm(&mut self) {
        if let Some(registered) = self.wait.as_mut() {
            registered.arm();
        }
    }
}

/// Resolves once what a pending restore's failed attempt waits for arrived, so its next attempt is
/// due; never while it has nothing to wait for.
async fn until_restore_due(restore: &mut Option<PendingProcessorBranchRestore>) {
    match restore {
        Some(restore) => restore.until_due().await,
        None => std::future::pending().await,
    }
}

/// Waits until the restore attempt in progress no longer waits for capacity; pending while no
/// attempt is in progress.
async fn until_restore_progresses(attempt: &mut Option<ProcessorBranchRestoreAttempt>) {
    match attempt {
        Some(attempt) => {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the processor task builds the branch lifetimes it restores while their opening \
                 waits for capacity",
                attempt.until_no_longer_waiting()
            )
            .await;
        }
        None => std::future::pending().await,
    }
}

/// When the waiting input asks its partition's owner again: the move that kept the owner from
/// recording it ended, or the unit was told to end or to stop. Pending while the input waits for no
/// move.
async fn until_input_asks_again(
    resting: &mut Option<PartitionMoveWait>,
    tenure: &watch::Receiver<UnitTenure>,
    stop: &watch::Receiver<bool>,
) {
    match resting {
        Some(partition_move) => {
            let mut stop = stop.clone();
            nervix_primitives::select! {
                biased;
                () = UnitTenure::until_it_ends(tenure) => {}
                () = wait_for_shutdown(&mut stop) => {}
                () = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "input waits here only when it meets a partition that is moving to another node",
                    partition_move.ended()
                ) => {}
            }
        }
        None => std::future::pending().await,
    }
}

/// The end of the build a key's first batch waits for; pending while no build waits.
async fn until_built(pending: &mut Option<PendingBranchBuild>) -> Option<NewBranchBuild> {
    match pending {
        Some(pending) => {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a key's first batch waits for the build of its branch once",
                pending.ended()
            )
            .await
        }
        None => std::future::pending().await,
    }
}

pub(super) struct ProcessorNodeDispatchContext<'a> {
    pub(super) runtime_handle: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) template: &'a Arc<BranchTemplate>,
    pub(super) domain_clock: &'a DomainClock,
    /// The unit's publication of its course, which every branch the unit builds for a key's first
    /// batch follows, as its restored branches do.
    pub(super) course: &'a watch::Receiver<UnitCourse>,
    /// The domain's shutdown, which is what tells the unit to stop.
    pub(super) stop: &'a watch::Receiver<bool>,
    /// What the unit's handle told it of its end and of its state.
    pub(super) tenure: &'a watch::Receiver<UnitTenure>,
}

impl ProcessorNodeDispatchContext<'_> {
    /// The domain time at which the unit accepts `batch` for `key`'s branch, which is the branch's
    /// activity. The supervisor reads it here, after the wait that delivered the batch, so an idle
    /// supervisor never records the activity of a live branch at the instant it started waiting.
    /// A batch the unit has no domain time for is refused, and nothing is returned.
    fn accept(&self, key: &Option<BranchKey>, batch: &RelayRecordBatch) -> Option<Timestamp> {
        match self.domain_clock.snapshot() {
            Ok(snapshot) => Some(snapshot.now()),
            Err(error) => {
                self.runtime_handle
                    .handle_internal_processor_error_for_acks(
                        self.domain,
                        self.template.owner.node.kind,
                        &self.template.owner.node.identifier,
                        batch.acks.iter(),
                        &error.change_context(ProcessorBranchTaskError::AcceptedInputClock {
                            branch: BranchScope::from(key),
                        }),
                    );
                None
            }
        }
    }

    /// Refuses `batch` for `key`'s branch and answers `true` when nobody goes on from the state
    /// the unit would confirm the batch's rows into. Their source sends them again, to the node
    /// that has the state now.
    ///
    /// The guest of a WASM processor passes on what it makes of its rows before the processor
    /// confirms them, and some sources never send a row again. So its branch takes the batch, and
    /// refuses the rows only as it would save the guest.
    fn refuses_for_lost_state(&self, key: &Option<BranchKey>, batch: &RelayRecordBatch) -> bool {
        let refuses = self.template.owner.node.kind != ModelKind::WasmProcessor
            && UnitTenure::loses_state(self.tenure);
        if refuses {
            self.runtime_handle
                .handle_internal_processor_error_for_acks(
                    self.domain,
                    self.template.owner.node.kind,
                    &self.template.owner.node.identifier,
                    batch.acks.iter(),
                    &Report::new(ProcessorBranchTaskError::StateLeftBehind {
                        branch: BranchScope::from(key),
                    }),
                );
        }
        refuses
    }

    /// The branch the unit holds for `key`, which takes input accepted at `accepted_at`. The branch
    /// goes on under `key` when the input names another external origin than the branch did.
    fn branch_for_input(
        &self,
        instances: &mut ProcessorBranches,
        key: &Option<BranchKey>,
        accepted_at: Timestamp,
    ) -> Option<Arc<ProcessorBranchSlot>> {
        if (key
            .as_ref()
            .is_some_and(|key| key.external_partition().is_some())
            || self
                .template
                .partition_transition
                .as_ref()
                .is_some_and(|transition| transition.needs_key_lookup()))
            && instances
                .stored_key(key)
                .is_some_and(|stored| !BranchKey::same_origin(stored, key))
        {
            instances.replace_key(key.clone());
        }
        instances.touch(key, accepted_at)
    }
}

/// What dispatching one batch left to do.
pub(super) enum DispatchedInput {
    /// The batch reached its branch, or was answered.
    Done,
    /// The batch's key had no branch, and the branch's build waits for capacity on a task of its
    /// own. The batch follows the build.
    Building(PendingBranchBuild),
    /// The batch waits for a step of the unit, or for the move of its key's partition.
    Held(HeldInput),
}

/// A batch that reaches no branch yet.
pub(super) enum HeldInput {
    /// A step is changing the batch's branch.
    Changing(ProcessorBranchInput),
    /// The unit still runs a branch of an earlier lifetime of the batch's key, which stops before
    /// the batch begins the branch of its own.
    Replacing(ProcessorBranchInput),
    /// A planned move takes the partition of the batch's key to another node, and its owner records
    /// nothing until the move ends, so the batch waits for that.
    Resting {
        input: ProcessorBranchInput,
        partition_move: PartitionMoveWait,
    },
}

/// A batch its unit dispatches again later.
pub(super) struct ParkedInput {
    pub(super) input: ProcessorBranchInput,
    /// The move the batch waits for. Without one it waits for a step of the unit.
    pub(super) partition_move: Option<PartitionMoveWait>,
}

impl HeldInput {
    /// Has the branch the batch replaces stop, if it replaces one, and gives the batch back with
    /// what it waits for, for its unit to dispatch again afterwards.
    ///
    /// The branch stops as a step, beside whatever else the unit answers, because it can have a
    /// result left to send and wait for its relay to take it. If a step that changes single branches
    /// runs already, the stop follows it: the batch is dispatched again then, and asks once more.
    pub(super) fn park(
        self,
        context: &ProcessorRuntimeContext,
        template: &Arc<BranchTemplate>,
        instances: &mut ProcessorBranches,
        steps: &mut UnitSteps,
    ) -> ParkedInput {
        let input = match self {
            Self::Changing(input) => {
                return ParkedInput {
                    input,
                    partition_move: None,
                };
            }
            Self::Resting {
                input,
                partition_move,
            } => {
                return ParkedInput {
                    input,
                    partition_move: Some(partition_move),
                };
            }
            Self::Replacing(input) => input,
        };
        if !steps.branch_step_runs() {
            let lost_copies = begin_owner_removals(
                context,
                template,
                [input.batch.key.clone()],
                instances,
                steps,
            );
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a batch of a key's next lifetime ends the branch of the earlier one once",
                report_lost_copies(context, template, lost_copies)
            );
        }
        ParkedInput {
            input,
            partition_move: None,
        }
    }
}

/// The first batch of a key the unit had not seen, waiting for the build of its branch.
pub(super) struct PendingBranchBuild {
    first: FirstBatch,
    build: DetachedAttempt<NewBranchBuild>,
}

/// The first batch of a key the unit had not seen, with the time it was accepted and the lifetime
/// its branch is built for.
struct FirstBatch {
    key: Option<BranchKey>,
    relay: RelayName,
    batch: RelayRecordBatch,
    work: NodeQuiesceWorkGuard,
    accepted_at: Timestamp,
    incarnation: u64,
}

/// A new key's branch, built and not started yet, or why it could not be built.
type NewBranchBuild = error_stack::Result<PreparedProcessorBranch, ProcessorBranchTaskError>;

impl PendingBranchBuild {
    /// Whether this in-flight fresh branch build is for the key with `fingerprint`.
    pub(super) fn matches_fingerprint(&self, fingerprint: BranchKeyFingerprint) -> bool {
        self.first
            .key
            .as_ref()
            .is_some_and(|key| key.fingerprint() == fingerprint)
    }
}

/// Wakes every resting misplaced branch in `instances` once its partition transition retires.
pub(super) fn wake_all_resting_branches(instances: &ProcessorBranches) {
    for (_, slot) in instances.branches() {
        if let Some(task) = slot.live() {
            task.wake_claim_rest();
        }
    }
}

/// The input, command, and misplaced-key rest channels owned by one running processor branch task.
struct BranchTaskChannels {
    input: mpsc::Receiver<BranchTaskInput>,
    commands: BranchCommands,
    claim_rest: Option<BranchRestWait>,
}

/// Dispatch one batch to its branch, building the branch when its key has none and waiting for
/// that build however long it waits for capacity, as input that other input follows in order does.
/// Returns the batch when it waits for a step of the unit or for the move of its key's partition.
pub(super) async fn dispatch_processor_node_input(
    context: ProcessorNodeDispatchContext<'_>,
    instances: &mut ProcessorBranches,
    relay: RelayName,
    batch: RelayRecordBatch,
    dequeued_work: NodeQuiesceWorkGuard,
) -> Option<HeldInput> {
    let dispatched = dispatch_processor_node_input_beside_builds(
        &context,
        instances,
        relay,
        batch,
        dequeued_work,
    )
    .await;
    match dispatched {
        DispatchedInput::Done => None,
        DispatchedInput::Building(pending) => {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a key's first batch waits for the build of its branch once",
                pending.complete(&context, instances)
            )
            .await;
            None
        }
        DispatchedInput::Held(held) => Some(held),
    }
}

/// Deliver one batch to its key's branch, which runs here, for a unit that ends. Returns the batch
/// when the branch no longer runs.
///
/// The unit asks its partition's owner nothing here, unlike for the input it dispatches while it
/// runs: its end waits for no owner that rests for a move, was replaced or has left.
pub(super) async fn deliver_processor_node_input_at_unit_end(
    context: ProcessorNodeDispatchContext<'_>,
    instances: &mut ProcessorBranches,
    input: ProcessorBranchInput,
) -> Option<ProcessorBranchInput> {
    let key = input.batch.key.clone();
    let accepted_at = context.accept(&key, &input.batch)?;
    let Some(state) = context.branch_for_input(instances, &key, accepted_at) else {
        return Some(input);
    };
    let input = BranchTaskInput {
        input,
        report: None,
    };
    deliver_processor_node_input(&context, instances, state, key, input).await;
    None
}

/// Dispatch one batch to its branch. When the batch's key has no branch, the dispatch builds one,
/// alone while the build makes progress; a build that waits for capacity goes on on a task of its
/// own and comes back with the batch, which follows it. The batch comes back alone while a step
/// changes its branch, when a branch of an earlier lifetime of its key has to stop first, or while
/// the partition of its key moves.
pub(super) async fn dispatch_processor_node_input_beside_builds(
    context: &ProcessorNodeDispatchContext<'_>,
    instances: &mut ProcessorBranches,
    relay: RelayName,
    batch: RelayRecordBatch,
    dequeued_work: NodeQuiesceWorkGuard,
) -> DispatchedInput {
    let ProcessorNodeDispatchContext {
        runtime_handle,
        domain,
        template,
        ..
    } = *context;
    let key = batch.key.clone();
    // Asked here too, so such a batch neither asks for its branch nor begins one.
    if context.refuses_for_lost_state(&key, &batch) {
        return DispatchedInput::Done;
    }
    // A step running beside the unit is stopping the key's branch or replacing it: the batch waits
    // for the step's outcome, and is dispatched once it has applied.
    if let Some(state) = instances.get(&key)
        && state.is_changing()
    {
        return DispatchedInput::Held(HeldInput::Changing(ProcessorBranchInput {
            relay,
            batch,
            work: dequeued_work,
        }));
    }
    let Some(accepted_at) = context.accept(&key, &batch) else {
        return DispatchedInput::Done;
    };
    let held_incarnation = instances.incarnation_of(&key);
    // The branch that runs here at the incarnation the unit follows takes its batch at once while
    // the batch's activity report travels to a partition owner on another node: the branch runs the
    // batch once the owner recorded the report, and the unit and its other branches wait for
    // nothing meanwhile. Every other batch waits here for the owner's answer, so a branch is built
    // or replaced only for an incarnation the owner still holds.
    let mut owed_report = None;
    let owned_incarnation = match (template.parametrizer.as_ref(), key.as_ref()) {
        (Some(parametrizer), Some(branch_key)) => {
            match context
                .learn_branch(parametrizer, branch_key, accepted_at, held_incarnation)
                .await
            {
                BatchBranch::Held(incarnation) => Some(incarnation),
                BatchBranch::Owed {
                    incarnation,
                    report,
                } => {
                    owed_report = Some(report);
                    Some(incarnation)
                }
                BatchBranch::Ended(error) => {
                    runtime_handle.handle_internal_processor_error_for_acks(
                        domain,
                        template.owner.node.kind,
                        &template.owner.node.identifier,
                        batch.acks.iter(),
                        &error,
                    );
                    return DispatchedInput::Done;
                }
                BatchBranch::Resting(partition_move) => {
                    return DispatchedInput::Held(HeldInput::Resting {
                        input: ProcessorBranchInput {
                            relay,
                            batch,
                            work: dequeued_work,
                        },
                        partition_move,
                    });
                }
                BatchBranch::UnnamedAtStop(error) => {
                    tracing::debug!(
                        domain = domain.as_str(),
                        processor = template.owner.node.identifier.as_str(),
                        branch = %BranchScope::from(&key),
                        error = %format_args!("{error:#}"),
                        "a stopping processor unit refused a batch of a branch it does not know"
                    );
                    for ack in batch.acks.iter() {
                        ack.no_ack("the processor unit stopped before it knew the batch's branch");
                    }
                    return DispatchedInput::Done;
                }
            }
        }
        _ => None,
    };
    // The partition's owner began a later lifetime of the key than the one the unit holds.
    if let Some(incarnation) = owned_incarnation
        && held_incarnation.is_some_and(|stored| stored != incarnation)
        && let Some(slot) = instances.get(&key)
    {
        if slot.live().is_some() {
            return DispatchedInput::Held(HeldInput::Replacing(ProcessorBranchInput {
                relay,
                batch,
                work: dequeued_work,
            }));
        }
        // A released slot runs no branch, so it leaves at once.
        instances.remove(&key);
    }
    let input = ProcessorBranchInput {
        relay,
        batch,
        work: dequeued_work,
    };
    if let Some(report) = owed_report {
        let state = context
            .branch_for_input(instances, &key, accepted_at)
            .verified(
                "a report is owed only to the branch the unit holds at the incarnation it \
                 follows, which neither the removal of a replaced lifetime above nor a new key \
                 origin takes from the unit",
            );
        let input = BranchTaskInput {
            input,
            report: Some(report),
        };
        deliver_processor_node_input(context, instances, state, key, input).await;
        return DispatchedInput::Done;
    }
    if let Some(state) = context.branch_for_input(instances, &key, accepted_at) {
        let input = BranchTaskInput {
            input,
            report: None,
        };
        deliver_processor_node_input(context, instances, state, key, input).await;
        return DispatchedInput::Done;
    }
    let ProcessorBranchInput {
        relay,
        batch,
        work: dequeued_work,
    } = input;
    let first = FirstBatch {
        key,
        relay,
        batch,
        work: dequeued_work,
        accepted_at,
        incarnation: owned_incarnation.unwrap_or_else(|| instances.next_incarnation()),
    };
    let mut attempt = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "the missing or replacement branch builds one retained task under its branch key and \
         incarnation",
        first.begin_build(context)
    );
    let progress = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "a key's first batch builds its branch once, and the unit answers nothing while the build \
         makes progress",
        attempt.run_until_waiting()
    )
    .await;
    match progress {
        AttemptProgress::Ended => {
            let built = attempt
                .into_outcome()
                .verified("the attempt whose build just ended holds its outcome");
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a key's first batch installs the branch built for it once",
                first.install(context, instances, built)
            )
            .await;
            DispatchedInput::Done
        }
        AttemptProgress::Waiting => DispatchedInput::Building(PendingBranchBuild {
            first,
            build: nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a key's first branch whose build waits for capacity continues it once, on a task \
                 of its own",
                attempt.detach()
            ),
        }),
    }
}

impl PendingBranchBuild {
    /// The build's outcome once it ends, or nothing when the runtime ended it as it shut down.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a key's first batch waits for the build of its branch once"
        )
    )]
    pub(super) async fn ended(&mut self) -> Option<NewBranchBuild> {
        self.build.ended().await
    }

    /// Install what the build produced and deliver the batch that waited for it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a key's first batch installs the branch built for it once"
        )
    )]
    pub(super) async fn finish(
        self,
        context: &ProcessorNodeDispatchContext<'_>,
        instances: &mut ProcessorBranches,
        built: Option<NewBranchBuild>,
    ) {
        let Self { first, build } = self;
        drop(build);
        match built {
            Some(built) => first.install(context, instances, built).await,
            // The unit is ending with its runtime: the batch's source sends it again.
            None => first.refuse("the processor unit stopped before its key's branch was built"),
        }
    }

    /// Ends the build with the unit a drop destroys, and hands back the batch that waited for it,
    /// which the drop releases as done.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the drop that destroys the processor ends its first batch's build once"
        )
    )]
    pub(super) fn discard(self) -> RelayRecordBatch {
        let Self { first, build } = self;
        drop(build);
        let FirstBatch { batch, work, .. } = first;
        drop(work);
        batch
    }

    /// Wait for the build to end, then install it and deliver the batch that waited for it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a key's first batch waits for and installs the branch built for it once"
        )
    )]
    pub(super) async fn complete(
        mut self,
        context: &ProcessorNodeDispatchContext<'_>,
        instances: &mut ProcessorBranches,
    ) {
        let built = self.ended().await;
        self.finish(context, instances, built).await;
    }
}

impl BranchTemplate {
    /// Whether a new branch of this processor offers the processor's lifecycle to its replicas as
    /// the branch is installed: an unparametrized processor's, whose one branch is all of its work.
    /// The unit of every other processor offers the branches that appeared from its loop.
    fn offers_lifecycle_as_branches_appear(&self) -> bool {
        self.parametrizer.is_none()
    }

    /// Offer the lifecycle that names the branches just installed among `instances`, when this
    /// processor offers them as they appear.
    ///
    /// An unparametrized processor's one branch is all of its work, and its replicas copy that
    /// branch's state before they hold any lifecycle. A forced recovery continues only the branches
    /// a surviving lifecycle names, so the branch is offered as it appears, and a promoted replica
    /// continues from the copy it holds. The unit's loop stores and offers the new branches of every
    /// other processor whose branches publish state, at most once every publication interval.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an unparametrized processor offers its one branch as the branch is installed"
        )
    )]
    pub(super) fn offer_appeared_lifecycle(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        instances: &ProcessorBranches,
    ) {
        if !self.offers_lifecycle_as_branches_appear() {
            return;
        }
        if let Err(error) = publish_branch_lru_snapshot(runtime, domain, self, instances) {
            warn!(
                domain = domain.as_str(),
                processor = self.owner.node.identifier.as_str(),
                error = %format_args!("{error:#}"),
                "failed to offer a new processor branch to its replicas"
            );
        }
    }
}

impl FirstBatch {
    /// Begin building the batch's branch as an attempt, opening its retained state through an
    /// executor handle that tells the attempt while the build waits for a place or for room.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a key's first batch builds its branch once")
    )]
    fn begin_build(
        &self,
        unit: &ProcessorNodeDispatchContext<'_>,
    ) -> CapacityAttempt<NewBranchBuild> {
        let waits = CapacityWaits::new();
        let opening = RetainedStateOpening::ReportingWaits(
            unit.runtime_handle.executor().reporting_waits_to(&waits),
        );
        // The branch follows what its unit is told, so a change reaches every branch of the unit,
        // whether a first batch or a restore built it.
        let context = ProcessorRuntimeContext {
            runtime_handle: unit.runtime_handle.clone(),
            domain: unit.domain.clone(),
            course: unit.course.clone(),
            tenure: unit.tenure.clone(),
        };
        let template = Arc::clone(unit.template);
        let key = self.key.clone();
        let incarnation = self.incarnation;
        CapacityAttempt::start(waits, async move {
            PreparedProcessorBranch::prepare(
                context,
                &template,
                key,
                ProcessorBranchLifetime::Appeared,
                incarnation,
                &opening,
            )
            .await
        })
    }

    /// Start the branch built for the batch, record it under the lifetime it was built for, and
    /// deliver the batch to it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a key's first batch installs the branch built for it once"
        )
    )]
    async fn install(
        self,
        context: &ProcessorNodeDispatchContext<'_>,
        instances: &mut ProcessorBranches,
        built: NewBranchBuild,
    ) {
        let ProcessorNodeDispatchContext {
            runtime_handle,
            domain,
            template,
            ..
        } = *context;
        let Self {
            key,
            relay,
            batch,
            work: dequeued_work,
            accepted_at,
            incarnation,
        } = self;
        let prepared = match built {
            Ok(prepared) => prepared,
            Err(error) => {
                runtime_handle.handle_internal_processor_error_for_acks(
                    domain,
                    template.owner.node.kind,
                    &template.owner.node.identifier,
                    batch.acks.iter(),
                    &error,
                );
                return;
            }
        };
        // Nothing changes the branch registry while a key's first branch is built, so the
        // registry records the branch under the lifetime it was built for.
        if template.parametrizer.is_none() {
            debug_assert_eq!(
                instances.next_incarnation(),
                incarnation,
                "the branch registry changed while a key's first branch was built"
            );
        }
        let task = prepared.start(VecDeque::new(), None);
        let state = if template.parametrizer.is_some() {
            instances.insert_external_changed(
                key.clone(),
                accepted_at,
                incarnation,
                ProcessorBranchSlot::Live(task),
            )
        } else {
            instances.insert_changed(key.clone(), accepted_at, ProcessorBranchSlot::Live(task))
        };
        // The branch creation transition registers its one metric identity.
        if template.parametrizer.is_none() {
            runtime_handle.observe_branch_created(domain, None, &key);
        }
        debug!(
            domain = domain.as_str(),
            processor = template.owner.node.identifier.as_str(),
            scope = %BranchScope::from(&key),
            "created processor branch task"
        );
        // A unit the new branch takes over its branch limit evicts its least recently active
        // branches as a step of its own, which its supervisor starts before it takes more input.
        template.offer_appeared_lifecycle(runtime_handle, domain, instances);
        // The unit settled the batch's activity report before it built the branch.
        let input = BranchTaskInput {
            input: ProcessorBranchInput {
                relay,
                batch,
                work: dequeued_work,
            },
            report: None,
        };
        deliver_processor_node_input(context, instances, state, key, input).await;
    }

    /// Refuse the batch, so that its source sends it again.
    fn refuse(self, reason: &'static str) {
        for ack in self.batch.acks.iter() {
            ack.no_ack(reason);
        }
        drop(self.work);
    }
}

/// Deliver one batch to its key's branch, `state`, which the registry holds.
async fn deliver_processor_node_input(
    context: &ProcessorNodeDispatchContext<'_>,
    instances: &mut ProcessorBranches,
    state: Arc<ProcessorBranchSlot>,
    key: Option<BranchKey>,
    input: BranchTaskInput,
) {
    if context.refuses_for_lost_state(&key, &input.input.batch) {
        return;
    }
    let ProcessorNodeDispatchContext {
        runtime_handle,
        domain,
        template,
        ..
    } = *context;
    let Some(task) = state.live() else {
        // The key was released to the unit its parametrizer's partition count places it in, which
        // receives its input from here on; input that still reaches this unit is refused, and
        // its source sends it again.
        let BranchTaskInput {
            input: ProcessorBranchInput { batch, work, .. },
            ..
        } = input;
        for ack in batch.acks.iter() {
            ack.no_ack("the key moved to the partition its parametrizer's count places it in");
        }
        drop(work);
        return;
    };
    if let Err(mpsc::error::SendError(BranchTaskInput { input, .. })) = task.input.send(input).await
    {
        runtime_handle.handle_internal_processor_error_for_acks(
            domain,
            template.owner.node.kind,
            &template.owner.node.identifier,
            input.batch.acks.iter(),
            &Report::new(ProcessorBranchTaskError::Unavailable {
                branch: BranchScope::from(&key),
            }),
        );
        if let Some(entry) = instances.remove(&key) {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the branch ending or detach transition withdraws its exact metric identity",
                runtime_handle.observe_branch_removed(
                    domain,
                    template.parametrizer.as_ref(),
                    &key,
                    None,
                )
            );
            if let Some(task) = entry.live() {
                // The task stopped taking its input, so it is ending rather than holding input it
                // accepted, and is waited for until it has ended.
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the eviction, reset or ownership transfer transition ends its exact retained \
                     branch task lifetime",
                    stop_processor_branch_task(
                        domain,
                        &template.owner.node.identifier,
                        &key,
                        task,
                        ProcessorBranchStopMode::Detach,
                        runtime_handle.graceful_task_stop()
                    )
                )
                .await;
            }
        }
        drop(input.work);
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one processor branch installs its clock, routing and task handles"
    )
)]
pub(super) async fn spawn_processor_branch_task(
    context: ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: Option<BranchKey>,
    pending_materialized: VecDeque<PendingMaterializedBatch>,
    lifetime: ProcessorBranchLifetime,
    incarnation: u64,
) -> error_stack::Result<ProcessorBranchTask, ProcessorBranchTaskError> {
    // A WASM reset's rebuilds build branches whose guest their task instantiates later, so a build
    // here waits for no capacity in the unit's loop; the record path and a partition move build
    // theirs as attempts instead.
    let branch = PreparedProcessorBranch::prepare(
        context,
        template,
        key,
        lifetime,
        incarnation,
        &RetainedStateOpening::OnNodeExecutor,
    )
    .await?;
    Ok(branch.start(pending_materialized, None))
}

/// A processor branch built from its plan and not started yet.
///
/// Building a branch opens its retained state and can fail; starting it cannot. A restore builds
/// every branch it installs before it starts any, so a failed attempt leaves nothing running.
pub(super) struct PreparedProcessorBranch {
    context: ProcessorRuntimeContext,
    branch: BranchRuntime,
    delivery_lifetime: CancellationToken,
    incarnation: u64,
    /// Where the unit claimed the state from that the branch was built for.
    claimed: Option<ClaimOrigin>,
}

impl PreparedProcessorBranch {
    /// The branch, built for the state its unit claimed from `origin`.
    pub(super) fn claimed_from(mut self, origin: ClaimOrigin) -> Self {
        self.claimed = Some(origin);
        self
    }

    /// When the window this branch was built for continued from a running copy, the domain time
    /// the copy was published at, taken once.
    pub(super) fn take_window_recovery(&mut self, template: &BranchTemplate) -> Option<Timestamp> {
        if template.owner.node.kind != ModelKind::WindowProcessor {
            return None;
        }
        let processor = ModelName::from(&template.owner.node.identifier);
        self.branch.take_window_recovery(&processor)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one processor branch opens its retained state and binds its clock"
        )
    )]
    pub(super) async fn prepare(
        context: ProcessorRuntimeContext,
        template: &BranchTemplate,
        key: Option<BranchKey>,
        lifetime: ProcessorBranchLifetime,
        incarnation: u64,
        opening: &RetainedStateOpening,
    ) -> error_stack::Result<Self, ProcessorBranchTaskError> {
        let published_template = if matches!(lifetime, ProcessorBranchLifetime::Appeared) {
            context
                .runtime_handle
                .domain_routing_cache(&context.domain)
                .and_then(|mut routing| {
                    routing
                        .load()
                        .processor_plans
                        .get(&template.owner)
                        .map(|plan| plan.template.clone())
                })
        } else {
            None
        };
        let template = match &published_template {
            Some(published) => published.as_ref(),
            None => template,
        };
        let branch_key = key.clone();
        let instance = template
            .instantiate(
                &context.runtime_handle,
                &context.domain,
                key,
                incarnation,
                opening,
            )
            .await
            .change_context_lazy(|| ProcessorBranchTaskError::Instantiate {
                branch: BranchScope::from(&branch_key),
            })?;
        let delivery_lifetime = instance.delivery_lifetime.clone();
        let mut branch = instance.into_inner();
        let processor = ModelName::from(&template.owner.node.identifier);
        if let ProcessorBranchLifetime::Appeared = lifetime
            && let Some(node) = branch.processors.get_mut(&processor)
        {
            node.begin_branch_state(context.runtime_handle.executor())
                .change_context_lazy(|| ProcessorBranchTaskError::InitializeWindow {
                    branch: BranchScope::from(&branch_key),
                })?;
        }
        if template.owner.node.kind == ModelKind::WindowProcessor
            && let ProcessorBranchLifetime::Appeared = lifetime
        {
            branch
                .snapshot_processor_live_state(&processor)
                .change_context_lazy(|| ProcessorBranchTaskError::InitializeWindow {
                    branch: BranchScope::from(&branch_key),
                })?;
        }
        Ok(Self {
            context,
            branch,
            delivery_lifetime,
            incarnation,
            claimed: None,
        })
    }

    /// Start the branch's task with the input still pending for it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "one processor branch installs its task handles")
    )]
    pub(super) fn start(
        self,
        pending_materialized: VecDeque<PendingMaterializedBatch>,
        claim_rest: Option<(BranchRestControl, BranchRestWait)>,
    ) -> ProcessorBranchTask {
        let Self {
            context,
            mut branch,
            delivery_lifetime,
            incarnation,
            claimed,
        } = self;
        let (claim_rest_control, claim_rest_wait) = match claim_rest {
            Some((control, wait)) => (Some(control), Some(wait)),
            None => (None, None),
        };
        let processor = branch.owner.node.identifier.clone();
        if let Some(node) = branch.processors.get_mut(&processor) {
            node.pending_materialized = pending_materialized;
        }
        let (input_tx, input_rx) = mpsc::channel(PROCESSOR_HANDOFF_CAPACITY);
        let (command_tx, command_rx) = mpsc::channel(PROCESSOR_HANDOFF_CAPACITY);
        let (snapshot_shutdown_tx, _) = watch::channel(false);
        let spawned = match branch.processors.get(&processor) {
            Some(node) => node.spawn_snapshot_task(&context.runtime_handle, &snapshot_shutdown_tx),
            None => SpawnedSnapshotTask {
                task: None,
                requests: None,
            },
        };
        let snapshot_task = ProcessorSnapshotTask {
            shutdown_tx: snapshot_shutdown_tx,
            task: spawned.task,
            requests: spawned.requests,
        };
        let quiesce_counters = context
            .runtime_handle
            .unit_quiesce_counters(&context.domain, branch.owner.clone());
        let awaited_listing = branch.awaited_listing(&processor);
        let identity = ProcessorBranchRunIdentity {
            processor,
            incarnation,
        };
        // Commands are answered beside every event the branch runs (`processor_branch_events`).
        let commands = BranchCommands::new(
            &context,
            &identity,
            &branch,
            command_rx,
            delivery_lifetime.clone(),
        );
        let task = nervix_primitives::task::spawn(run_processor_branch_task(
            context,
            identity,
            branch,
            BranchTaskChannels {
                input: input_rx,
                commands,
                claim_rest: claim_rest_wait,
            },
            quiesce_counters,
            snapshot_task,
        ));
        ProcessorBranchTask {
            input: input_tx,
            commands: command_tx,
            delivery_lifetime,
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            continued_copy: awaited_listing.map(ContinuedCopy::HeldRows),
            claim_rest: claim_rest_control,
            claimed,
        }
    }
}

pub(super) async fn stop_processor_snapshot_task(
    branch: &mut BranchRuntime,
    processor: &ModelName,
    snapshot: &mut ProcessorSnapshotTask,
    stop_mode: Option<&ProcessorBranchStopMode>,
) {
    if let Some(requests) = snapshot.requests.as_mut() {
        requests.close();
        while let Some(response) = requests.recv().await {
            nervix_primitives::task::consume_budget().await;
            let result = branch.snapshot_processor_live_state(processor);
            response
                .send(result)
                .means_peer_left("processor snapshot requester");
        }
    }
    // The branch publishes its live state as it stops, whether or not this node persists it: the
    // next task for this branch restores from what was published, and the snapshot task's final
    // flush persists it. It is the branch's final copy: a window's says it confirmed nothing after
    // it. A failed publication keeps the state it could not publish and reports the failure
    // through the processor's error policy, so the branch tries once more. If that attempt fails
    // too, the earlier publication stays the last state anyone can restore, and this is the only
    // place that fact exists.
    if branch.publish_final_processor_state(processor).is_err()
        && let Err(error) = branch.publish_final_processor_state(processor)
    {
        warn!(
            processor = processor.as_str(),
            error = %format_args!("{error:#}"),
            "processor state publication failed again as its branch stopped; the earlier \
             publication stays the state a restore reads"
        );
    }
    snapshot.shutdown_tx.send_replace(true);
    let Some(last_write) = snapshot.task.take() else {
        return;
    };
    if let Some(ProcessorBranchStopMode::Reset(_)) = stop_mode {
        // The snapshot tasks' owner keeps the write, and nothing here waits for it.
        drop(last_write);
        return;
    }
    if let Err(error) = last_write.await {
        warn!(
            processor = processor.as_str(),
            error = %error,
            "processor state snapshot task join failed"
        );
    }
}

/// The effective unit course while a restored misplaced branch rests awaiting confirmation that no
/// claimant took its key over.
fn course_with_claim_rest(course: UnitCourse, resting: bool) -> UnitCourse {
    if !resting {
        return course;
    }
    match course {
        UnitCourse::Dropped => UnitCourse::Dropped,
        UnitCourse::RunsOn
        | UnitCourse::Rests
        | UnitCourse::Replaced
        | UnitCourse::HandedOver
        | UnitCourse::Ends => UnitCourse::HandedOver,
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained processor branch handles every batch and terminal flush"
    )
)]
async fn run_processor_branch_task(
    context: ProcessorRuntimeContext,
    identity: ProcessorBranchRunIdentity,
    mut branch: BranchRuntime,
    channels: BranchTaskChannels,
    quiesce_counters: Arc<NodeQuiesceCounters>,
    mut snapshot: ProcessorSnapshotTask,
) {
    let BranchTaskChannels {
        input,
        mut commands,
        mut claim_rest,
    } = channels;
    let ProcessorBranchRunIdentity {
        processor,
        incarnation,
    } = identity;
    let ProcessorRuntimeContext {
        runtime_handle,
        domain,
        course,
        tenure,
    } = context;
    branch.unit_tenure = Some(tenure);
    let mut course = BranchCourse::follow(course, branch.owner.node.kind);
    let mut force_flush = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "branch task startup registers and retains its exact force-flush participant before \
         processing input",
        runtime_handle.force_flush_participant(&domain, quiesce_counters.clone())
    );
    let mut quiesce_gauges = BranchQuiesceGauges::new(quiesce_counters.clone());
    // What a restored branch waits for before it passes on the rows it continued with.
    let mut awaited_listing = branch.awaited_listing(&processor);
    let ownership_freeze = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "this task binds its exact ownership freeze publication before entering its recurring loop",
        OwnershipHandoffFreezeWatch::for_unit(
            &runtime_handle,
            DomainNodeUnitRef::new(branch.owner.node.in_domain(&domain), branch.owner.unit)
        )
    );
    let domain_clock = branch.domain_clock.clone();
    let mut parked_rows = ParkedRows::default();
    quiesce_gauges.observe(&branch, &processor, course.latest());
    let stop_mode;
    let mut handoff_execution_snapshot = None;
    let scope = BranchScope::from(&branch.key);
    let mut inputs = BranchInputs {
        channel: input,
        owed: None,
    };
    loop {
        nervix_primitives::task::consume_budget().await;
        // Commands kept for the end of the last event come before every other, in arrival order,
        // and a drop that threw the last event away ends the branch here.
        if commands.keeps_commands()
            && let Some(stop) = commands.answer_kept(&mut branch).await
        {
            handoff_execution_snapshot = stop.handoff_snapshot;
            stop_mode = Some(stop.mode);
            break;
        }
        let freeze = ownership_freeze.observe();
        let ownership_frozen = freeze.is_frozen();
        let execution_snapshot = match domain_clock.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                // A stopped domain's clock stops before its tasks end; the branch ends with it,
                // and its finalization reports what it could not publish. Any other loss of the
                // clock is a failure.
                if !error.current_context().is_stopped() {
                    runtime_handle.events().report_error(format!(
                        "processor branch '{}' in domain '{}' lost its clock: {error:#}",
                        processor.as_str(),
                        domain.as_str(),
                    ));
                }
                stop_mode = Some(ProcessorBranchStopMode::Detach);
                break;
            }
        };
        let now = execution_snapshot.now();
        let buffer_deadline_due = match branch.buffer_deadline_due(&execution_snapshot) {
            Ok(due) => due,
            Err(error) => {
                runtime_handle.events().report_error(format!(
                    "processor branch '{}' in domain '{}' could not inspect a buffer deadline: \
                     {error:#}",
                    processor.as_str(),
                    domain.as_str(),
                ));
                stop_mode = Some(ProcessorBranchStopMode::Detach);
                break;
            }
        };
        let resting_for_claim = claim_rest.as_ref().is_some_and(BranchRestWait::is_resting);
        let effective_course = course_with_claim_rest(course.latest(), resting_for_claim);
        if !ownership_frozen
            && !resting_for_claim
            && (buffer_deadline_due
                || branch
                    .next_deadline(effective_course)
                    .is_some_and(|deadline| deadline <= now))
        {
            // What a timer releases is the unit's work from here on, unless the unit froze since the
            // freeze was read above. Its next owner then runs the timer.
            let Some(work) = ownership_freeze.begin_own_work(&quiesce_counters) else {
                continue;
            };
            // Read once the work counts: the unit's course can have changed since the branch read it,
            // and whoever changed it reads the unit's work only afterwards.
            let on_course = commands.acts_on(course.read());
            beside_commands!(commands, branch, now, |node| {
                branch.tick_processor(node, on_course, &execution_snapshot)
            });
            quiesce_gauges.observe(&branch, &processor, course.latest());
            drop(work);
            continue;
        }
        commands.has_no_due_timer(effective_course, ownership_frozen || resting_for_claim);
        // Freeze rechecks are physical, so they stay a plain monotonic sleep. The branch's own
        // deadline is logical and is awaited on the domain clock below. An unfrozen branch with
        // no deadline waits only for its input and commands.
        let awaited_branch_deadline = if ownership_frozen || resting_for_claim {
            None
        } else {
            branch
                .next_deadline(effective_course)
                .map(|deadline| domain_clock.deadline_at(deadline))
        };
        let buffer_deadlines = if ownership_frozen {
            Vec::new()
        } else {
            branch.buffer_deadlines()
        };
        let has_buffer_deadlines = !buffer_deadlines.is_empty();
        // Parked messages wait only under a registration made before the reads that parked them,
        // on every input those reads consulted. Otherwise the task registers and reads them again
        // at once.
        let parked = parked_rows.follow(
            &runtime_handle,
            &domain,
            &mut branch,
            &processor,
            ownership_frozen,
        );
        // A planned move freezes a unit only once it holds nothing, and a frozen unit takes nothing
        // in, so a force flush finds nothing here to release: the branch answers it at once. A later
        // step of the same move can need the domain's next flush, which starts only once every
        // participant answered this one. A frozen branch that still holds output is about to thaw
        // and answers once it has.
        let takes_force_flush =
            branch.processor_takes_force_flush(&processor, ownership_frozen, course.latest());
        nervix_primitives::select! {
            biased;
            command = commands.recv() => {
                match command {
                    Some(ProcessorBranchCommand::Checkpoint { purpose, response }) => {
                        // The loop's next turn runs it, beside further commands.
                        commands.keep_checkpoint(purpose, response);
                    }
                    Some(ProcessorBranchCommand::ChangeState(change)) => {
                        // The loop's next turn applies it, beside further commands.
                        commands.keep_change(change);
                    }
                    Some(ProcessorBranchCommand::Inspect { response }) => {
                        let held = commands.held(&mut branch, now);
                        answer_branch_state(response, held);
                    }
                    Some(ProcessorBranchCommand::HandOffAtRest(response)) => {
                        let at_rest = inputs.is_empty()
                            && quiesce_gauges.holds_nothing()
                            && !ownership_freeze.observe().is_frozen();
                        // Dropping the answer declines, and the branch goes on.
                        if at_rest {
                            let handoff = ProcessorBranchStopMode::Handoff(response);
                            let stop = commands.stop(&branch, handoff);
                            handoff_execution_snapshot = stop.handoff_snapshot;
                            stop_mode = Some(stop.mode);
                            break;
                        }
                    }
                    Some(ProcessorBranchCommand::Stop(mode)) => {
                        let stop = commands.stop(&branch, mode);
                        handoff_execution_snapshot = stop.handoff_snapshot;
                        stop_mode = Some(stop.mode);
                        break;
                    }
                    None => {
                        stop_mode = Some(ProcessorBranchStopMode::Detach);
                        break;
                    }
                }
            }
            changed = course.changed(), if course.awaits_change() => {
                // A frozen branch takes no event; its handoff's finalizing flush releases what it
                // holds instead.
                if changed == Some(UnitCourse::Ends) && !ownership_frozen {
                    beside_commands!(commands, branch, now, |node| {
                        branch.release_processor_held_rows(node, &execution_snapshot)
                    });
                    quiesce_gauges.observe(&branch, &processor, course.latest());
                }
            }
            () = async {
                claim_rest
                    .as_mut()
                    .verified("this select branch only runs while the branch rests for a claim check")
                    .woken()
                    .await
            }, if claim_rest.is_some() => {
                claim_rest = None;
            }
            () = async {
                awaited_listing
                    .as_ref()
                    .verified("this select branch only runs while the branch awaits its listing")
                    .confirmed()
                    .await
            }, if awaited_listing.is_some() => {
                awaited_listing = None;
                branch.open_held_rows(&processor);
                // Under a key that ended meanwhile, the rows leave now. A frozen branch leaves them
                // to its handoff's finalizing flush, as for the end itself above.
                if course.latest() == UnitCourse::Ends && !ownership_frozen {
                    beside_commands!(commands, branch, now, |node| {
                        branch.release_processor_held_rows(node, &execution_snapshot)
                    });
                    quiesce_gauges.observe(&branch, &processor, course.latest());
                }
            }
            snapshot_request = async {
                snapshot.requests
                    .as_mut()
                    .verified("this select branch only runs while the snapshot receiver is present")
                    .recv()
                    .await
            }, if snapshot.requests.is_some() => {
                match snapshot_request {
                    Some(response) => {
                        if !ownership_frozen {
                            branch.take_back_held_rows(&processor);
                        }
                        let result = branch.snapshot_processor_live_state(&processor);
                        response
                            .send(result)
                            .means_peer_left("processor snapshot requester");
                    }
                    None => snapshot.requests = None,
                }
            }
            next = inputs.next(scope), if !ownership_frozen => {
                let arrived = match next {
                    NextBranchInput::Answered { owed, record } => owed.settle(record, &branch),
                    NextBranchInput::Received(received) => received.take_up(&mut inputs.owed),
                    NextBranchInput::Ended => {
                        stop_mode = Some(ProcessorBranchStopMode::Detach);
                        break;
                    }
                };
                if let Some(ProcessorBranchInput { relay, batch, work }) = arrived {
                    let accepting = branch.owner.node.in_domain(&domain);
                    beside_commands!(commands, branch, now, |node| {
                        runtime_handle.inner.fault_injection.run_accepted_processor_input(
                            &accepting,
                            branch.accept_processor_input(&processor, node, &relay, batch),
                        )
                    });
                    // Under an ended key nothing holds rows back for an order that no longer
                    // applies: the batch leaves while it still counts as work in motion.
                    if course.latest() == UnitCourse::Ends {
                        beside_commands!(commands, branch, now, |node| {
                            branch.release_processor_held_rows(node, &execution_snapshot)
                        });
                    }
                    quiesce_gauges.observe(&branch, &processor, course.latest());
                    drop(work);
                }
            }
            () = parked_rows.until_ready(parked), if parked.has_parked() => {
                // A frozen unit leaves its parked messages parked. They are no part of what the move
                // copies, so their source sends them to the unit's next owner.
                let Some(work) = ownership_freeze.begin_own_work(&quiesce_counters) else {
                    continue;
                };
                parked_rows.arm();
                beside_commands!(commands, branch, now, |node| {
                    branch.retry_processor_parked(node)
                });
                quiesce_gauges.observe(&branch, &processor, course.latest());
                drop(work);
            }
            completion = force_flush.changed(), if takes_force_flush => {
                let Ok(completion) = completion else {
                    stop_mode = Some(ProcessorBranchStopMode::Detach);
                    break;
                };
                // Its parked messages stay parked, as the retry arm above leaves them.
                if ownership_frozen {
                    completion.complete();
                    continue;
                }
                let flush_snapshot = match domain_clock.snapshot() {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        runtime_handle.events().report_error(format!(
                            "processor branch '{}' in domain '{}' lost its clock: {error:#}",
                            processor.as_str(),
                            domain.as_str(),
                        ));
                        completion.complete();
                        stop_mode = Some(ProcessorBranchStopMode::Detach);
                        break;
                    }
                };
                // A generation releases everything the branch can release now, including parked
                // messages whose materialized dependency arrived after they were parked, which the
                // flush retries first.
                if branch.processor_has_pending_materialized(&processor) {
                    parked_rows.arm();
                }
                let now = flush_snapshot.now();
                // The flush the branch owes counts as its work until it completes below.
                let on_course = commands.acts_on(course_with_claim_rest(
                    course.read(),
                    claim_rest.as_ref().is_some_and(BranchRestWait::is_resting),
                ));
                let flushed = beside_commands!(commands, branch, now, |node| {
                    branch.force_flush_processor(node, on_course, &flush_snapshot)
                });
                quiesce_gauges.observe(&branch, &processor, course.latest());
                // A dropped branch owes the flush nothing: dropping its completion gives the
                // generation's claim back, and the loop's next turn ends the branch.
                let Some(()) = flushed else {
                    continue;
                };
                #[cfg(feature = "testing")]
                runtime_handle.inner.fault_injection
                    .pause_processor_flush_completion_if_armed(branch.owner.node.in_domain(&domain))
                    .await;
                completion.complete();
            }
            _ = freeze.changed(), if ownership_frozen => {}
            result = wait_for_branch_buffer_deadlines(&domain_clock, buffer_deadlines),
                if has_buffer_deadlines =>
            {
                if let Err(error) = result {
                    runtime_handle.events().report_error(format!(
                        "processor branch '{}' in domain '{}' could not wait for a buffer \
                         deadline: {error:#}",
                        processor.as_str(),
                        domain.as_str(),
                    ));
                    stop_mode = Some(ProcessorBranchStopMode::Detach);
                    break;
                }
            }
            result = wait_for_branch_deadline(&domain_clock, awaited_branch_deadline.clone()),
                if awaited_branch_deadline.is_some() =>
            {
                if let Err(error) = result {
                    runtime_handle.events().report_error(format!(
                        "processor branch '{}' in domain '{}' could not wait for a branch \
                         deadline: {error:#}",
                        processor.as_str(),
                        domain.as_str(),
                    ));
                    stop_mode = Some(ProcessorBranchStopMode::Detach);
                    break;
                }
            }
        }
    }
    #[cfg(feature = "testing")]
    runtime_handle
        .inner
        .fault_injection
        .delay_processor_branch_finish_if_armed(&domain, &branch.owner.node)
        .await;
    send_owed_results(
        &mut branch,
        &stop_mode,
        &mut commands,
        &mut course,
        &ownership_freeze,
        &quiesce_counters,
    )
    .await;
    commands.end_deliveries(&stop_mode);
    let mut released = finish_queued_input(
        &mut branch,
        &processor,
        inputs,
        &stop_mode,
        course.latest(),
        &mut quiesce_gauges,
    )
    .await;
    // A detached and a handed-off branch both finish with nothing accepted left inside them, so both
    // publish through the one finalizing flush below: collected input, guest buffers and route
    // output. Only the end of the branch's lifetime drops branch-local work, which is its contract.
    let finalization_snapshot = match &stop_mode {
        Some(ProcessorBranchStopMode::Handoff(_) | ProcessorBranchStopMode::Reset(_)) => {
            Some(handoff_execution_snapshot.verified(
                "the handoff command arm captures the validated domain time for this stop mode",
            ))
        }
        Some(ProcessorBranchStopMode::Detach) | None => match domain_clock.snapshot() {
            Ok(snapshot) => Some(snapshot),
            Err(error) => {
                // Without a clock the processor produces no output. A branch whose stop drained
                // it holds none to lose; what it holds back for its time, its partner or further
                // input is what the stop cuts and reports.
                if branch.processor_holds_unpublished_output(&processor) {
                    runtime_handle.events().report_error(format!(
                        "processor branch '{}' in domain '{}' stopped without its clock and \
                         cannot publish its accepted output: {error:#}",
                        processor.as_str(),
                        domain.as_str(),
                    ));
                    // Running its collected input still reports each batch through the
                    // processor's error policy.
                    branch.flush_processor_collected_inputs(&processor).await;
                }
                None
            }
        },
        Some(
            ProcessorBranchStopMode::Evict
            | ProcessorBranchStopMode::Forget
            | ProcessorBranchStopMode::Discard(_),
        ) => None,
    };
    if let Some(snapshot) = &finalization_snapshot {
        // Read again: a change publishes what becomes of the unit before it stops the unit's
        // branches, and the stop can be taken before the loop saw the course.
        //
        // A frozen holder that releases a key (or a resting misplaced branch handed off before its
        // wake) leaves due results in its state for the claimant: the frozen holder must neither
        // emit on the old partition nor overwrite an unfetched handoff capture.
        let resting_for_claim = claim_rest.as_ref().is_some_and(BranchRestWait::is_resting);
        let final_course = if matches!(stop_mode, Some(ProcessorBranchStopMode::Handoff(_)))
            && (ownership_freeze.observe().is_frozen() || resting_for_claim)
        {
            UnitCourse::HandedOver
        } else {
            course_with_claim_rest(course.read(), resting_for_claim)
        };
        branch.force_flush(final_course, snapshot).await;
    }
    if let Some(ProcessorBranchStopMode::Evict | ProcessorBranchStopMode::Forget) = &stop_mode {
        branch.evict().await;
    }
    if let Some(ProcessorBranchStopMode::Discard(_)) = &stop_mode {
        branch.release_processor_held_work_as_done(&processor, &mut released);
    }
    stop_processor_snapshot_task(&mut branch, &processor, &mut snapshot, stop_mode.as_ref()).await;
    match stop_mode {
        Some(ProcessorBranchStopMode::Evict | ProcessorBranchStopMode::Forget) => {
            if let Some(node) = branch.processors.get(&processor) {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the evicted branch and its final writer have ended before exact route \
                     retirement",
                    node.retire_evicted_state(&branch.runtime)
                );
            }
        }
        Some(
            ProcessorBranchStopMode::Handoff(response) | ProcessorBranchStopMode::Reset(response),
        ) => {
            let restored_at = finalization_snapshot
                .verified("a handoff stop always finalizes with the snapshot its command captured")
                .now();
            let pending_materialized = match branch.processors.get_mut(&processor) {
                Some(processor) => std::mem::take(&mut processor.pending_materialized),
                None => VecDeque::new(),
            };
            let handoff = ProcessorBranchHandoff {
                key: branch.key.clone(),
                restored_at,
                incarnation,
                pending_materialized,
            };
            response
                .send(handoff)
                .means_peer_left("processor branch handoff requester");
        }
        Some(ProcessorBranchStopMode::Discard(response)) => {
            response
                .send(released)
                .means_peer_left("processor branch drop requester");
        }
        Some(ProcessorBranchStopMode::Detach) | None => {}
    }
}

/// A branch task's input: the batches its unit hands over, and the one it took while that batch's
/// activity report still travelled to the partition owner on another node. The branch takes no
/// further batch until the owner answers, so its batches run in the order the unit handed them
/// over, and its other events go on meanwhile, as they did while the unit held the batch for its
/// report.
struct BranchInputs {
    channel: mpsc::Receiver<BranchTaskInput>,
    owed: Option<OwedInput>,
}

/// What a branch task's input brings next.
enum NextBranchInput {
    /// The owner answered the report of the batch the branch holds.
    Answered {
        owed: OwedInput,
        record: BranchActivityRecord,
    },
    /// The unit handed the branch its next batch.
    Received(BranchTaskInput),
    /// The unit closed the branch's input.
    Ended,
}

impl BranchInputs {
    /// Waits for the owner's answer to the batch the branch holds, or for the unit's next batch
    /// while it holds none. Dropped while it waits, it keeps the held batch and loses no batch.
    async fn next(&mut self, scope: BranchScope) -> NextBranchInput {
        if let Some(held) = self.owed.as_mut() {
            let record = held.report.answer(scope).await;
            let owed = self
                .owed
                .take()
                .verified("the batch whose report the owner just answered is still held");
            return NextBranchInput::Answered { owed, record };
        }
        match self.channel.recv().await {
            Some(received) => NextBranchInput::Received(received),
            None => NextBranchInput::Ended,
        }
    }

    /// Whether the branch holds no input: none waits in its channel, and it holds no batch whose
    /// activity report is still on its way.
    fn is_empty(&self) -> bool {
        self.owed.is_none() && self.channel.is_empty()
    }

    /// The next batch the branch still holds as its loop ends, in the order the unit handed them
    /// over, with the report it still owes.
    fn next_queued(&mut self) -> Option<BranchTaskInput> {
        if let Some(OwedInput { input, report }) = self.owed.take() {
            return Some(BranchTaskInput {
                input,
                report: Some(report),
            });
        }
        self.channel.try_recv().ok()
    }
}

/// Sends what a branch that stops in `stop_mode` owes, if its partition removed it: the results it
/// left in its state for whoever goes on from it, which nobody does any more.
///
/// A copy of a frozen unit's state may be taken already, and the owner of the copy goes on from it.
/// So the branch of such a unit leaves them alone, like the branch of a unit that was handed over. A
/// drop discards them with everything else the unit holds.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained processor branch sends the results it left in its state at its end"
    )
)]
async fn send_owed_results(
    branch: &mut BranchRuntime,
    stop_mode: &Option<ProcessorBranchStopMode>,
    commands: &mut BranchCommands,
    course: &mut BranchCourse,
    ownership_freeze: &OwnershipHandoffFreezeWatch,
    quiesce_counters: &Arc<NodeQuiesceCounters>,
) {
    let Some(ProcessorBranchStopMode::Evict) = stop_mode else {
        return;
    };
    let Some(work) = ownership_freeze.begin_own_work(quiesce_counters) else {
        return;
    };
    // Read once the work counts, as before every other timer of the branch.
    let sends = match commands.acts_on(course.read()) {
        UnitCourse::HandedOver | UnitCourse::Dropped => false,
        UnitCourse::RunsOn | UnitCourse::Rests | UnitCourse::Replaced | UnitCourse::Ends => {
            commands.owed_results() == OwedResults::Possibly
        }
    };
    if !sends {
        return;
    }
    // The clock of a stopped domain gives no time to send anything at.
    let Ok(snapshot) = branch.domain_clock.snapshot() else {
        return;
    };
    branch.tick(UnitCourse::Ends, &snapshot).await;
    drop(work);
}

/// Takes up the input still queued for a branch whose loop ended in `stop_mode`. A drop releases
/// each batch as done and counts it in what the drop reports, and ends the activity report it still
/// owes. A handoff or an eviction runs each batch once its partition owner has recorded its report,
/// and refuses it when the owner removed or replaced the branch. A branch whose unit ends runs it
/// without waiting for the owner, as the unit's own end asks the owner nothing
/// ([`deliver_processor_node_input_at_unit_end`]): a domain's teardown takes the execution that
/// names the owner off the node first, so the report could never be answered. Either way the branch
/// finishes with nothing accepted left in its channel.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained processor branch runs or releases the input still queued at its end"
    )
)]
async fn finish_queued_input(
    branch: &mut BranchRuntime,
    processor: &ModelName,
    mut queued: BranchInputs,
    stop_mode: &Option<ProcessorBranchStopMode>,
    course: UnitCourse,
    quiesce_gauges: &mut BranchQuiesceGauges,
) -> entity_drop::DiscardedWorkCounts {
    let mut released = entity_drop::DiscardedWorkCounts::default();
    let scope = BranchScope::from(&branch.key);
    let unit_ends = matches!(stop_mode, Some(ProcessorBranchStopMode::Detach) | None);
    while let Some(BranchTaskInput { input, report }) = queued.next_queued() {
        if let Some(ProcessorBranchStopMode::Discard(_)) = stop_mode {
            let ProcessorBranchInput { batch, work, .. } = input;
            released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
            drop(work);
            continue;
        }
        if let Some(mut report) = report
            && !unit_ends
            && let BranchActivityRecord::Refused(failure) = report.answer(scope).await
        {
            input.refuse(branch, &failure);
            continue;
        }
        let ProcessorBranchInput { relay, batch, work } = input;
        branch
            .execute_processor_input(processor, &relay, batch)
            .await;
        quiesce_gauges.observe(branch, processor, course);
        drop(work);
    }
    released
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "branch teardown ends and joins the retained task lifetime"
    )
)]
pub(super) async fn stop_processor_branch_task(
    domain: &DomainName,
    processor: impl Into<ModelName>,
    key: &Option<BranchKey>,
    entry: &ProcessorBranchTask,
    mode: ProcessorBranchStopMode,
    wait: TaskStopWait,
) {
    let processor = processor.into();
    if let ProcessorBranchStopMode::Discard(_) = &mode {
        entry.delivery_lifetime.cancel();
    }
    let mut task = None;
    let stopping = async {
        entry
            .commands
            .send(ProcessorBranchCommand::Stop(mode))
            .await
            .means_shutdown("processor branch task");
        task = entry.task.lock().take();
        match task.as_mut() {
            Some(task) => Some(task.await),
            None => None,
        }
    };
    let stopped = wait
        .wait(stopping, |waited| {
            warn!(
                domain = domain.as_str(),
                processor = processor.as_str(),
                scope = %BranchScope::from(key),
                waited = %humantime::format_duration(waited),
                "processor branch task is still finishing the work it holds; waiting for it"
            );
        })
        .await;
    if let TaskStopOutcome::LimitPassed = &stopped {
        warn!(
            domain = domain.as_str(),
            processor = processor.as_str(),
            scope = %BranchScope::from(key),
            "processor branch task was still finishing the work it holds when the limit of its \
             stop passed; ending it"
        );
    }
    match stopped {
        TaskStopOutcome::Finished(Some(Ok(()))) | TaskStopOutcome::Finished(None) => {}
        TaskStopOutcome::Finished(Some(Err(error))) => {
            warn!(
                domain = domain.as_str(),
                processor = processor.as_str(),
                scope = %BranchScope::from(key),
                error = %error,
                "processor branch task join failed"
            );
        }
        // An enforced stop ends the branch at once, with what it holds, and so does the limit of
        // a graceful stop, as reported above.
        TaskStopOutcome::Enforced | TaskStopOutcome::LimitPassed => {
            let Some(task) = task.or_else(|| entry.task.lock().take()) else {
                return;
            };
            task.abort();
            // The abort asked for the cancellation; the task's panic would have ended the
            // process.
            match task.await {
                Ok(_) | Err(nervix_primitives::task::Cancelled) => {}
            }
        }
    }
}

/// Has the branch of `key` hand itself off at the time `when` names, and joins its task. Returns
/// nothing when the branch ended without a handoff, and when it was to hand itself off only at rest
/// and is at work: it declined then, and goes on running.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a branch that leaves its unit alone hands its lifetime off once"
    )
)]
pub(super) async fn hand_off_processor_branch(
    domain: &DomainName,
    processor: ModelName,
    key: &Option<BranchKey>,
    entry: &ProcessorBranchTask,
    when: PartitionReleaseTime,
    wait: TaskStopWait,
) -> Option<ProcessorBranchHandoff> {
    let (response, receiver) = oneshot::channel();
    match when {
        PartitionReleaseTime::WorkFinished => {
            let handoff = ProcessorBranchStopMode::Handoff(response);
            stop_processor_branch_task(domain, processor, key, entry, handoff, wait).await;
            receiver.await.ok()
        }
        PartitionReleaseTime::AtRest => {
            let answered = async {
                entry
                    .commands
                    .send(ProcessorBranchCommand::HandOffAtRest(response))
                    .await
                    .means_shutdown("processor branch task");
                receiver.await.ok()
            };
            let answered = wait
                .wait(answered, |waited| {
                    warn!(
                        domain = domain.as_str(),
                        processor = processor.as_str(),
                        scope = %BranchScope::from(key),
                        waited = %humantime::format_duration(waited),
                        "processor branch task is still handing itself off at rest; waiting for it"
                    );
                })
                .await;
            // The limit of the wait, or its end at once, leaves the branch to whatever ends it.
            let TaskStopOutcome::Finished(Some(handoff)) = answered else {
                return None;
            };
            // The branch answers a handoff as the last thing it does, so this only joins its task.
            let ended = ProcessorBranchStopMode::Detach;
            stop_processor_branch_task(domain, processor, key, entry, ended, wait).await;
            Some(handoff)
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "ownership transfer checkpoints and detaches branch lifetimes"
    )
)]
pub(super) async fn handoff_all_processor_branches(
    runtime: &Runtime,
    domain: &DomainName,
    processor: impl Into<ModelName>,
    parametrizer: Option<&ParametrizerName>,
    instances: &mut ProcessorBranches,
) -> Vec<ProcessorBranchHandoff> {
    let processor = processor.into();
    let mut handoffs = Vec::new();
    for (key, entry) in instances.drain() {
        runtime.observe_branch_removed(domain, parametrizer, &key, None);
        let task = match entry.as_ref() {
            ProcessorBranchSlot::Live(task) => task,
            ProcessorBranchSlot::Released(released) => {
                // A released key's state stays with this unit until its claimant asks to forget
                // it, so the successor restores it as a branch and releases it again.
                handoffs.push(ProcessorBranchHandoff {
                    key,
                    restored_at: released.last_activity,
                    incarnation: released.incarnation,
                    pending_materialized: VecDeque::new(),
                });
                continue;
            }
            // A unit hands its branches over once no step runs, so a changing slot remains only
            // when the runtime ended its step's task as it shut down, and the branch with it.
            ProcessorBranchSlot::Changing => continue,
        };
        let handoff = hand_off_processor_branch(
            domain,
            processor.clone(),
            &key,
            task,
            PartitionReleaseTime::WorkFinished,
            runtime.graceful_task_stop(),
        )
        .await;
        if let Some(handoff) = handoff {
            handoffs.push(handoff);
        }
    }
    handoffs
}

/// Destroys every branch of a processor the drop removes: each releases what it holds as done and
/// answers what it released, which `released` adds up.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the drop that destroys the processor ends its exact branch lifetimes"
    )
)]
pub(super) async fn discard_all_processor_branches(
    runtime: &Runtime,
    domain: &DomainName,
    processor: impl Into<ModelName>,
    parametrizer: Option<&ParametrizerName>,
    instances: &mut ProcessorBranches,
    released: &mut entity_drop::DiscardedWorkCounts,
) {
    let processor = processor.into();
    for (key, entry) in instances.drain() {
        runtime.observe_branch_removed(domain, parametrizer, &key, None);
        // A released key's branch already stopped and holds nothing in memory.
        let Some(task) = entry.live() else {
            continue;
        };
        let (response, receiver) = oneshot::channel();
        stop_processor_branch_task(
            domain,
            processor.clone(),
            &key,
            task,
            ProcessorBranchStopMode::Discard(response),
            runtime.graceful_task_stop(),
        )
        .await;
        match receiver.await {
            Ok(branch_released) => released.merge(branch_released),
            Err(_) => warn!(
                domain = domain.as_str(),
                processor = processor.as_str(),
                scope = %BranchScope::from(&key),
                "a dropped processor branch ended without reporting what it released"
            ),
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "terminal teardown ends every retained branch lifetime"
    )
)]
pub(super) async fn shutdown_all_processor_branches(
    runtime: &Runtime,
    domain: &DomainName,
    processor: impl Into<ModelName>,
    parametrizer: Option<&ParametrizerName>,
    instances: &mut ProcessorBranches,
) {
    let processor = processor.into();
    for (key, entry) in instances.drain() {
        runtime.observe_branch_removed(domain, parametrizer, &key, None);
        let Some(task) = entry.live() else {
            continue;
        };
        stop_processor_branch_task(
            domain,
            processor.clone(),
            &key,
            task,
            ProcessorBranchStopMode::Detach,
            runtime.graceful_task_stop(),
        )
        .await;
        debug!(
            domain = domain.as_str(),
            processor = processor.as_str(),
            scope = %BranchScope::from(&key),
            "stopped processor branch task"
        );
    }
}

#[cfg(test)]
#[path = "processor_branch_dispatch_tests.rs"]
mod dispatch_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "processor_branch_task_tests.rs"]
mod tests;
