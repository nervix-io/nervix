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
use nervix_models::{DiscardedWorkKind, PartitionEpochNumber, WasmStateGeneration};

use super::{
    branch_listing::{BranchRestControl, BranchRestWait},
    capacity_attempt::{CapacityAttempt, DetachedAttempt},
    claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
    entity_drop,
    lost_branches::LostBranches,
    materialized_wait::MaterializedStateWait,
    partition_holdings::ClaimStepTurn,
    partition_key_handover::DemandedKey,
    partition_key_offers::HeldBranchQuestion,
    processor_branch_events::{BranchCommands, beside_commands},
    processor_partition_moves::{
        ClaimProgress, ClaimProgressOutcome, HolderKeyRequest, HolderStepStart, OfferedKey,
        ProcessorBranchSlot, ProcessorPartitionMoves, begin_holder_step, finish_forget,
        finish_release,
    },
    processor_unit_steps::{
        StepDone, StepReach, UnitSteps, begin_owner_removals, finish_branch_stops,
        finish_checkpoint, start_checkpoint,
    },
    processor_wasm_state_reset::{
        AfterPreparation, CommitStart, PreparationAsked, ProcessorWasmStateResetContext,
        WasmStateResetFence, abort_processor_wasm_state_reset, complete_processor_wasm_state_reset,
    },
    relay_interaction::{
        RELAY_INTERACTION_COMMAND_CAPACITY, RelayCommandDrain, RelayInteractionFailure,
        RelayInteractionWork,
    },
    state_change::{
        ChangeTurn,
        branch::BranchStateChange,
        lookup::{BranchLookup, UnitBranches},
    },
    state_replication::HeldBy,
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

/// Who asks a processor's unit to checkpoint its branches.
#[derive(Debug)]
pub(super) enum UnitCheckpointPurpose {
    /// A backup capture reads the state of the branches next.
    BackupCut,
    /// The planned move `coordination` froze the unit and moves it next. The unit refuses once that
    /// move is over, also when it was asked before.
    OwnershipHandoff { coordination: GateOperation },
}
/// What a processor's branches publish when they are asked to checkpoint, decided by who asks.
#[derive(Debug, Clone)]
pub(super) enum ProcessorCheckpointPurpose {
    /// A backup capture reads the branch's state next. A branch publishes the state its periodic
    /// snapshot may not hold yet. A WASM branch publishes nothing: its guest saved after its last
    /// callback, and the capture reads that save from memory while the disk does not hold it.
    BackupCut,
    /// An ownership handoff moves the processor next, so every branch checkpoints its live state,
    /// a WASM guest included. The unit stays frozen for as long as a branch holds this.
    OwnershipHandoff(HandOver),
}

impl ProcessorCheckpointPurpose {
    /// Whether whoever asked can still use the checkpoint.
    pub(super) fn is_wanted(&self) -> bool {
        match self {
            Self::BackupCut => true,
            Self::OwnershipHandoff(hand_over) => hand_over.is_wanted(),
        }
    }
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

/// Per-branch rest and prompt-handover state owned by a timed branch (`WindowProcessor` /
/// `WasmProcessor`) during a partition transition.
pub(super) struct BranchMoveRestSender {
    sender: watch::Sender<super::unit_course::BranchMoveRest>,
    prompt_handover: nervix_primitives::sync::atomic::AtomicU8,
}

impl BranchMoveRestSender {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "zero encodes no prompt handover started since own partition last held the \
                      branch"
        )
    )]
    const IDLE: u8 = 0;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "one encodes a prompt handover task currently locating or handing off the \
                      moved branch"
        )
    )]
    const IN_FLIGHT: u8 = 1;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "two encodes a completed prompt handover so dead or expired branches are \
                      removed instead of looping"
        )
    )]
    const CHECKED: u8 = 2;

    pub(super) fn new(sender: watch::Sender<super::unit_course::BranchMoveRest>) -> Self {
        Self {
            sender,
            prompt_handover: nervix_primitives::sync::atomic::AtomicU8::new(Self::IDLE),
        }
    }
}

pub(super) struct ProcessorBranchTask {
    pub(super) input: mpsc::Sender<Box<ProcessorBranchInput>>,
    pub(super) commands: mpsc::Sender<ProcessorBranchCommand>,
    /// Ends the branch's deliveries, for a drop, which waits for none. A branch whose lifetime ended
    /// ends them itself as it takes its stop.
    pub(super) delivery_lifetime: CancellationToken,
    /// The branch's task. It is ended when this handle is dropped, so a branch never outlives the
    /// processor task that owns it: a processor task ended before it could stop its branches, as an
    /// enforced stop ends one, ends every branch with it rather than leaving them running without
    /// an owner.
    pub(super) task: nervix_primitives::sync::blocking::Mutex<Option<AbortOnDropHandle<()>>>,
    /// The branch's count on this node, which knows what the partition's tables say of the branch.
    /// `None` where no installed partition decides about it.
    pub(super) work: Option<BranchWork>,
    /// The copy a restore continued the branch from, when the partition's list of branches decides
    /// whether the branch keeps the rows of that copy.
    pub(super) continued_copy: Option<ContinuedCopy>,
    /// The generation of guest state a WASM branch runs, which its unit's lifecycle lists for the
    /// branch. `None` for any other kind of processor.
    pub(super) wasm_generation: Option<WasmStateGeneration>,
    /// While a restored misplaced branch rests waiting for its claimant to confirm it did not
    /// take the key over.
    pub(super) claim_rest: Option<BranchRestControl>,
    /// Where the branch's unit claimed its state from, when the branch came here with one key's
    /// claim. A branch the unit restored or began itself has none.
    pub(super) claimed: Option<ClaimOrigin>,
    /// Per-branch rest signal and prompt-handover state for timed processors (`WindowProcessor` /
    /// `WasmProcessor`) during a partition transition: set to `Resting` as soon as the branch's
    /// own partition gives the key away or a release begins so timers stop and due results remain
    /// in state for the new partition's unit.
    pub(super) rest_tx: Option<BranchMoveRestSender>,
    /// The copy that a claim of the branch's unit took the branch over with, which the unit's
    /// lifecycles tell its replicas. A branch the unit restored still has it.
    pub(super) claimed_copy: Option<Arc<ClaimedCopy>>,
}

impl ProcessorBranchTask {
    /// Whether this branch is currently marked resting for a partition move or release.
    pub(super) fn is_resting(&self) -> bool {
        self.rest_tx.as_ref().is_some_and(|rest| {
            *rest.sender.borrow() == super::unit_course::BranchMoveRest::Resting
        })
    }

    /// Updates whether this branch rests because its own partition gave its key away or a release
    /// is in progress during a partition transition. No-op for branches without a rest signal.
    pub(super) fn set_resting(&self, resting: bool) {
        let target = if resting {
            super::unit_course::BranchMoveRest::Resting
        } else {
            super::unit_course::BranchMoveRest::Active
        };
        if let Some(rest) = &self.rest_tx {
            if !resting {
                rest.prompt_handover.store(
                    BranchMoveRestSender::IDLE,
                    nervix_primitives::sync::atomic::Ordering::Relaxed,
                );
            }
            rest.sender.send_if_modified(|current| {
                let changed = *current != target;
                *current = target;
                changed
            });
        }
    }

    /// Ends the per-branch transition rest watch once the partition transition has retired.
    pub(super) fn retire_transition_rest(&self) {
        if let Some(rest) = &self.rest_tx {
            rest.prompt_handover.store(
                BranchMoveRestSender::IDLE,
                nervix_primitives::sync::atomic::Ordering::Relaxed,
            );
            rest.sender.send_if_modified(|current| {
                let changed = *current != super::unit_course::BranchMoveRest::Retired;
                *current = super::unit_course::BranchMoveRest::Retired;
                changed
            });
        }
    }

    /// Attempts to claim the branch's single prompt-handover slot from `IDLE`. Returns `true` if
    /// this caller should start a prompt handover task, or `false` if one is already running,
    /// already finished without moving the branch, or the branch has no transition rest state.
    pub(super) fn try_begin_prompt_handover(&self) -> bool {
        let Some(rest) = &self.rest_tx else {
            return false;
        };
        rest.prompt_handover
            .compare_exchange(
                BranchMoveRestSender::IDLE,
                BranchMoveRestSender::IN_FLIGHT,
                nervix_primitives::sync::atomic::Ordering::Relaxed,
                nervix_primitives::sync::atomic::Ordering::Relaxed,
            )
            .is_ok()
    }

    /// Whether a prompt handover task for this moved timed branch is currently running.
    pub(super) fn has_prompt_handover(&self) -> bool {
        self.rest_tx.as_ref().is_some_and(|rest| {
            rest.prompt_handover
                .load(nervix_primitives::sync::atomic::Ordering::Relaxed)
                == BranchMoveRestSender::IN_FLIGHT
        })
    }

    /// Marks this branch's prompt-handover task as finished (`CHECKED`) so an unplaced or expired
    /// branch is not held alive by an infinite re-triggering loop.
    pub(super) fn end_prompt_handover(&self) {
        if let Some(rest) = &self.rest_tx
            && rest
                .prompt_handover
                .load(nervix_primitives::sync::atomic::Ordering::Relaxed)
                == BranchMoveRestSender::IN_FLIGHT
        {
            rest.prompt_handover.store(
                BranchMoveRestSender::CHECKED,
                nervix_primitives::sync::atomic::Ordering::Relaxed,
            );
        }
    }
    /// Whether a restore continued the branch from a copy, and no list of branches is known to have
    /// named the branch since.
    fn is_an_unlisted_copy(&self) -> bool {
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

impl ProcessorBranchInput {
    /// Sends the batch back for `reason`: its source hears that nothing took it, and sends it again.
    pub(super) fn return_to_source(self, reason: &str) {
        let Self { batch, work, .. } = self;
        for ack in batch.acks.iter() {
            ack.no_ack(reason);
        }
        drop(work);
    }
}
pub(super) struct ProcessorBranchRunIdentity {
    pub(super) processor: ModelName,
    pub(super) incarnation: u64,
    /// See [`ProcessorBranchTask::claimed_copy`]. The branch hands it on with its lifetime.
    pub(super) claimed_copy: Option<Arc<ClaimedCopy>>,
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
/// processors, reorderers and correlators answer snapshot requests; other processors still report
/// their spawned task, or neither where the branch keeps no state or the node no store.
pub(super) struct SpawnedSnapshotTask {
    pub(super) task: Option<JoinHandle<()>>,
    pub(super) requests: Option<mpsc::Receiver<ProcessorSnapshotRequest>>,
}

#[derive(Debug)]
pub(super) struct ProcessorBranchHandoff {
    pub(super) key: Option<BranchKey>,
    pub(super) restored_at: Timestamp,
    pub(super) incarnation: u64,
    pub(super) wasm_generation: Option<WasmStateGeneration>,
    /// The partition epoch in which the unit last took this branch over from another unit, if any.
    pub(super) claimed_in: Option<nervix_models::PartitionEpochNumber>,
    /// See [`ProcessorBranchTask::claimed_copy`].
    pub(super) claimed_copy: Option<Arc<ClaimedCopy>>,
    pub(super) pending_materialized: VecDeque<PendingMaterializedBatch>,
}

pub(super) enum ProcessorNodeCommand {
    Checkpoint {
        purpose: UnitCheckpointPurpose,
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
    /// A forget's saved removal reached this unit's replicas; release its pending publication.
    PartitionForgetReplicated {
        epoch: PartitionEpochNumber,
        revision: u64,
        held: HeldBy,
        response: oneshot::Sender<bool>,
    },
    /// A claim task this unit started reports its progress.
    PartitionClaim(ClaimProgress),
    /// The holder of a key that belongs to this unit now offers it, because the key is in use and
    /// no record of it reaches this unit.
    PartitionOffer(OfferedKey),
    /// The holder of a key that belongs to this unit now waits until this unit took it over.
    PartitionDemand(DemandedKey),
    /// The partition transition of the unit's parametrizer retired: every key lies in its
    /// partition, so the unit stops claiming keys and runs the input it parked.
    PartitionTransitionRetired,
    /// A sync wants what the unit's branches keep saved now. The unit saves its branch list, asks
    /// the writers of every branch it runs and answers with their save, which the sync waits for.
    SaveBranches { response: BranchSavesResponse },
}

/// Where a unit that saved its branch list for a sync answers with the save it asked of every
/// branch it runs. A unit that ends first drops it.
pub(in crate::runtime) type BranchSavesResponse =
    oneshot::Sender<error_stack::Result<AskedUnitSave, BranchLruSnapshotError>>;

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
    /// Reports whether this claimant unit holds or is claiming `fingerprint`, answered at once
    /// without waiting for lifecycle steps or input.
    CheckTakenOver {
        epoch: PartitionEpochNumber,
        fingerprint: BranchKeyFingerprint,
        response: oneshot::Sender<
            Result<nervix_interconnect::PartitionKeyTakeover, RemoteOperationFailure>,
        >,
    },
    /// Names the partition that goes on with a branch the unit holds, which the unit is about to
    /// offer there.
    PartitionOfBranch(HeldBranchQuestion),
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
    /// Where a sync asks the writers of the unit's branches for a save, which every branch the
    /// unit starts joins.
    pub(super) saves: UnitSaves,
    /// What the unit's handle told it of its end and of its state. The unit reads it where it
    /// cannot take a command, while a batch in its hands waits for the owner of its partition, while
    /// input waits for a WASM state reset, and before each batch. A branch reads it before each save
    /// of its WASM guest.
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
            saves: UnitSaves::default(),
            tenure,
        }
    }

    /// Whether the unit ends, and has to hold nothing by then. A drop asks that of no unit: it
    /// destroys the unit with all it holds.
    fn has_to_empty(&self) -> bool {
        UnitTenure::ends(&self.tenure) && UnitCourse::current(&self.course) != UnitCourse::Dropped
    }

    /// Returns once the unit [has to empty](Self::has_to_empty). A dropped unit never has to, and
    /// takes the command that destroys it instead.
    async fn until_it_has_to_empty(&self) {
        UnitTenure::until_it_ends(&self.tenure).await;
        if UnitCourse::current(&self.course) == UnitCourse::Dropped {
            std::future::pending::<()>().await;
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
    let change_turn = ChangeTurn::of_new_task();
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
mod prepared_branch;
mod reset_backlog;
use branch_question::BatchBranch;
pub(super) use node_runtime::run_processor_node_runtime;
#[cfg(test)]
pub(super) use node_runtime::{ProcessorUnitStart, run_processor_unit};
pub(super) use prepared_branch::{
    PreparedProcessorBranch, ProcessorBranchLifetime, spawn_processor_branch_task,
};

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
    /// Where a sync asks the unit's branches for a save, which a branch built for a key's first
    /// batch joins as the unit's restored branches do.
    pub(super) saves: &'a UnitSaves,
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
        parts: &mut ProcessorParts,
        key: &Option<BranchKey>,
        accepted_at: Timestamp,
    ) -> Option<Arc<ProcessorBranchSlot>> {
        if key
            .as_ref()
            .is_some_and(|key| key.external_partition().is_some())
            || self
                .template
                .partition_transition
                .as_ref()
                .is_some_and(|transition| transition.needs_key_lookup())
        {
            parts.follow_origin(key);
        }
        parts.touch(key, accepted_at)
    }
}

/// What dispatching one batch left to do.
pub(super) enum DispatchedInput {
    /// The batch reached its branch, or was answered.
    Done,
    /// The batch's key had no branch, and the branch's build waits for capacity on a task of its
    /// own. The batch follows the build.
    Building(PendingBranchBuild),
    /// The batch waits for a step of the unit.
    Held(HeldInput),
}

/// A batch that reaches no branch yet.
pub(super) enum HeldInput {
    /// A step is changing the batch's branch.
    Changing(ProcessorBranchInput),
    /// The unit still runs a branch of an earlier lifetime of the batch's key, which stops before
    /// the batch begins the branch of its own.
    Replacing(ProcessorBranchInput),
}

impl HeldInput {
    /// Has the branch the batch replaces stop, if it replaces one, and gives the batch back, for its
    /// unit to dispatch again afterwards.
    ///
    /// The branch stops as a step, beside whatever else the unit answers, because it can have a
    /// result left to send and wait for its relay to take it. If a step that changes single branches
    /// runs already, the stop follows it: the batch is dispatched again then, and asks once more.
    ///
    /// `lost` takes the branch up if the partition lost it.
    pub(super) fn park(
        self,
        context: &ProcessorRuntimeContext,
        template: &Arc<BranchTemplate>,
        parts: &mut ProcessorParts,
        steps: &mut UnitSteps,
        lost: &mut LostBranches,
    ) -> ProcessorBranchInput {
        let input = match self {
            Self::Changing(input) => return input,
            Self::Replacing(input) => input,
        };
        if !steps.branch_step_runs() {
            lost.add(begin_owner_removals(
                context,
                template,
                [input.batch.key.clone()],
                parts,
                steps,
            ));
        }
        input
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

/// What a pending fresh-branch build completed with: either this batch built the branch under its
/// exclusive reservation, or it waited for the unit's concurrent branch creation to finish.
pub(super) enum NewBranchBuild {
    Built {
        guard: super::parametrizer_partition::PartBuildGuard,
        result: error_stack::Result<Box<PreparedProcessorBranch>, ProcessorBranchTaskError>,
    },
    WaitedForCreation,
}

impl PendingBranchBuild {
    /// Whether this in-flight fresh branch build is for the key with `fingerprint`.
    pub(super) fn matches_fingerprint(&self, fingerprint: BranchKeyFingerprint) -> bool {
        self.first
            .key
            .as_ref()
            .is_some_and(|key| key.fingerprint() == fingerprint)
    }
}

/// Wakes every resting misplaced branch in `parts` once its partition transition retires.
pub(super) fn wake_all_resting_branches(parts: &ProcessorParts) {
    let read = parts.read();
    for branch in read.held(parts.node()) {
        if let Some(task) = branch.slot.live() {
            task.wake_claim_rest();
        }
    }
}

/// The input, command, and misplaced-key rest channels owned by one running processor branch task.
pub(super) struct BranchTaskChannels {
    pub(super) input: mpsc::Receiver<Box<ProcessorBranchInput>>,
    pub(super) commands: BranchCommands,
    pub(super) claim_rest: Option<BranchRestWait>,
}

/// Dispatch one batch to its branch, building the branch when its key has none and waiting for
/// that build however long it waits for capacity, as input that other input follows in order does.
/// Returns the batch when it waits for a step of the unit.
pub(super) async fn dispatch_processor_node_input(
    context: ProcessorNodeDispatchContext<'_>,
    parts: &mut ProcessorParts,
    relay: RelayName,
    batch: RelayRecordBatch,
    dequeued_work: NodeQuiesceWorkGuard,
) -> Option<HeldInput> {
    let dispatched =
        dispatch_processor_node_input_beside_builds(&context, parts, relay, batch, dequeued_work)
            .await;
    match dispatched {
        DispatchedInput::Done => None,
        DispatchedInput::Building(pending) => {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a key's first batch waits for the build of its branch once",
                pending.complete(&context, parts)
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
/// runs: a domain's teardown takes the execution, which names the owner, out of the node before the
/// units end, so a unit that waited for the owner's answer would never end.
pub(super) async fn deliver_processor_node_input_at_unit_end(
    context: ProcessorNodeDispatchContext<'_>,
    parts: &mut ProcessorParts,
    input: ProcessorBranchInput,
) -> Option<ProcessorBranchInput> {
    let key = input.batch.key.clone();
    let accepted_at = context.accept(&key, &input.batch)?;
    let Some(state) = context.branch_for_input(parts, &key, accepted_at) else {
        return Some(input);
    };
    deliver_processor_node_input(&context, parts, state, key, input).await;
    None
}

/// Dispatch one batch to its branch. When the batch's key has no branch, the dispatch builds one,
/// alone while the build makes progress; a build that waits for capacity goes on on a task of its
/// own and comes back with the batch, which follows it. The batch comes back alone while a step
/// changes its branch, and when a branch of an earlier lifetime of its key has to stop first.
pub(super) async fn dispatch_processor_node_input_beside_builds(
    context: &ProcessorNodeDispatchContext<'_>,
    parts: &mut ProcessorParts,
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
    if let Some(state) = parts.get(&key)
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
    let held_incarnation = parts.incarnation_of(&key);
    let owned_incarnation = match (template.parametrizer.as_ref(), key.as_ref()) {
        (Some(parametrizer), Some(branch_key)) => {
            match context.learn_branch(parametrizer, branch_key, &batch).await {
                BatchBranch::Held(incarnation) => Some(incarnation),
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
        && let Some(slot) = parts.get(&key)
    {
        if slot.live().is_some() {
            return DispatchedInput::Held(HeldInput::Replacing(ProcessorBranchInput {
                relay,
                batch,
                work: dequeued_work,
            }));
        }
        // A released slot runs no branch, so it leaves at once.
        parts.remove(&key);
    }
    let input = ProcessorBranchInput {
        relay,
        batch,
        work: dequeued_work,
    };
    if let Some(state) = context.branch_for_input(parts, &key, accepted_at) {
        deliver_processor_node_input(context, parts, state, key, input).await;
        return DispatchedInput::Done;
    }
    let incarnation = owned_incarnation.unwrap_or_else(|| parts.next_lifetime());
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
        incarnation,
    };
    first.dispatch_missing(context, parts).await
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

    /// Install what the build produced and deliver the batch that waited for it. Returns a follow-up
    /// pending build only when the batch waited for concurrent creation that failed and its own
    /// fallback build now waits for capacity.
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
        parts: &mut ProcessorParts,
        built: Option<NewBranchBuild>,
    ) -> Option<Self> {
        let Self { first, build } = self;
        drop(build);
        match built {
            Some(built) => first.install(context, parts, built).await,
            // The unit is ending with its runtime: the batch's source sends it again.
            None => {
                first.refuse("the processor unit stopped before its key's branch was built");
                None
            }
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
        parts: &mut ProcessorParts,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let built = self.ended().await;
            match self.finish(context, parts, built).await {
                Some(next) => self = next,
                None => return,
            }
        }
    }
}

impl BranchTemplate {
    /// Whether a new branch of this processor offers the processor's lifecycle to its replicas as
    /// the branch is installed: an unparametrized processor's, whose one branch is all of its work.
    /// The unit of every other processor offers the branches that appeared from its loop.
    fn offers_lifecycle_as_branches_appear(&self) -> bool {
        self.parametrizer.is_none()
    }

    /// Offer the lifecycle that names the branches just installed among `parts`, when this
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
        parts: &ProcessorParts,
    ) {
        if !self.offers_lifecycle_as_branches_appear() {
            return;
        }
        if let Err(error) = publish_branch_lru_snapshot(runtime, domain, self, parts) {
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
    /// Reserve and build the missing branch, or wait for the unit's concurrent branch creation of
    /// the same key when one is already in flight.
    async fn dispatch_missing(
        self,
        context: &ProcessorNodeDispatchContext<'_>,
        parts: &mut ProcessorParts,
    ) -> DispatchedInput {
        let ProcessorNodeDispatchContext {
            runtime_handle,
            domain,
            template,
            ..
        } = *context;
        let guard = match parts.begin_building(&self.key, self.incarnation) {
            processor_parts::BeginProcessorBuild::Claimed(guard) => guard,
            processor_parts::BeginProcessorBuild::AlreadyHeld => {
                if let Some(state) = context.branch_for_input(parts, &self.key, self.accepted_at) {
                    let input = ProcessorBranchInput {
                        relay: self.relay,
                        batch: self.batch,
                        work: self.work,
                    };
                    deliver_processor_node_input(context, parts, state, self.key, input).await;
                    return DispatchedInput::Done;
                }
                runtime_handle.handle_internal_processor_error_for_acks(
                    domain,
                    template.owner.node.kind,
                    &template.owner.node.identifier,
                    self.batch.acks.iter(),
                    &Report::new(ProcessorBranchTaskError::OwnerDecision {
                        branch: BranchScope::from(&self.key),
                    }),
                );
                drop(self.work);
                return DispatchedInput::Done;
            }
            processor_parts::BeginProcessorBuild::Unavailable => {
                runtime_handle.handle_internal_processor_error_for_acks(
                    domain,
                    template.owner.node.kind,
                    &template.owner.node.identifier,
                    self.batch.acks.iter(),
                    &Report::new(ProcessorBranchTaskError::OwnerDecision {
                        branch: BranchScope::from(&self.key),
                    }),
                );
                drop(self.work);
                return DispatchedInput::Done;
            }
            processor_parts::BeginProcessorBuild::InProgress(done) => {
                let attempt = CapacityAttempt::start(CapacityWaits::new(), async move {
                    done.cancelled().await;
                    NewBranchBuild::WaitedForCreation
                });
                return DispatchedInput::Building(PendingBranchBuild {
                    first: self,
                    build: nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a key's first batch waits for the unit's concurrent branch creation on a \
                         task of its own",
                        attempt.detach()
                    ),
                });
            }
        };
        let mut attempt = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the missing or replacement branch builds one retained task under its branch key and \
             incarnation",
            self.begin_build(context, guard)
        );
        let progress = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a key's first batch builds its branch once, and the unit answers nothing while the \
             build makes progress",
            attempt.run_until_waiting()
        )
        .await;
        match progress {
            AttemptProgress::Ended => {
                let built = attempt
                    .into_outcome()
                    .verified("the attempt whose build just ended holds its outcome");
                match nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a key's first batch installs the branch built for it once",
                    self.install(context, parts, built)
                )
                .await
                {
                    Some(pending) => DispatchedInput::Building(pending),
                    None => DispatchedInput::Done,
                }
            }
            AttemptProgress::Waiting => DispatchedInput::Building(PendingBranchBuild {
                first: self,
                build: nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a key's first branch whose build waits for capacity continues it once, on a \
                     task of its own",
                    attempt.detach()
                ),
            }),
        }
    }

    /// Begin building the batch's branch as an attempt, opening its retained state through an
    /// executor handle that tells the attempt while the build waits for a place or for room.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a key's first batch builds its branch once")
    )]
    fn begin_build(
        &self,
        unit: &ProcessorNodeDispatchContext<'_>,
        guard: super::parametrizer_partition::PartBuildGuard,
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
            saves: unit.saves.clone(),
            tenure: unit.tenure.clone(),
        };
        let template = Arc::clone(unit.template);
        let key = self.key.clone();
        let incarnation = self.incarnation;
        CapacityAttempt::start(waits, async move {
            let result = PreparedProcessorBranch::prepare(
                context,
                &template,
                key,
                ProcessorBranchLifetime::Appeared,
                incarnation,
                BranchWasmGeneration::Recorded,
                &opening,
            )
            .await
            .map(Box::new);
            NewBranchBuild::Built { guard, result }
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
        parts: &mut ProcessorParts,
        built: NewBranchBuild,
    ) -> Option<PendingBranchBuild> {
        let ProcessorNodeDispatchContext {
            runtime_handle,
            domain,
            template,
            ..
        } = *context;
        let (guard, prepared) = match built {
            NewBranchBuild::WaitedForCreation => {
                if let Some(state) = context.branch_for_input(parts, &self.key, self.accepted_at) {
                    let input = ProcessorBranchInput {
                        relay: self.relay,
                        batch: self.batch,
                        work: self.work,
                    };
                    deliver_processor_node_input(context, parts, state, self.key, input).await;
                    return None;
                }
                return match Box::pin(self.dispatch_missing(context, parts)).await {
                    DispatchedInput::Building(pending) => Some(pending),
                    DispatchedInput::Done | DispatchedInput::Held(_) => None,
                };
            }
            NewBranchBuild::Built { guard, result } => match result {
                Ok(prepared) => (guard, *prepared),
                Err(error) => {
                    drop(guard);
                    parts.release_unbuilt(&self.key);
                    parts.follow_again(&self.key);
                    runtime_handle.handle_internal_processor_error_for_acks(
                        domain,
                        template.owner.node.kind,
                        &template.owner.node.identifier,
                        self.batch.acks.iter(),
                        &error,
                    );
                    return None;
                }
            },
        };
        let Self {
            key,
            relay,
            batch,
            work: dequeued_work,
            accepted_at,
            incarnation,
        } = self;
        // Nothing changes the branch registry while a key's first branch is built, so the
        // registry records the branch under the lifetime it was built for.
        if template.parametrizer.is_none() {
            debug_assert_eq!(
                parts.next_lifetime(),
                incarnation,
                "the branch registry changed while a key's first branch was built"
            );
        }
        let task = prepared.start(VecDeque::new(), None);
        let state = parts.finish_building(
            guard,
            &key,
            incarnation,
            accepted_at,
            ProcessorBranchSlot::Live(Box::new(task)),
        );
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
        template.offer_appeared_lifecycle(runtime_handle, domain, parts);
        let input = ProcessorBranchInput {
            relay,
            batch,
            work: dequeued_work,
        };
        deliver_processor_node_input(context, parts, state, key, input).await;
        None
    }

    /// Refuse the batch, so that its source sends it again.
    fn refuse(self, reason: &'static str) {
        let Self {
            relay, batch, work, ..
        } = self;
        ProcessorBranchInput { relay, batch, work }.return_to_source(reason);
    }
}

/// Deliver one batch to its key's branch, `state`, which the registry holds.
async fn deliver_processor_node_input(
    context: &ProcessorNodeDispatchContext<'_>,
    parts: &mut ProcessorParts,
    state: Arc<ProcessorBranchSlot>,
    key: Option<BranchKey>,
    input: ProcessorBranchInput,
) {
    if context.refuses_for_lost_state(&key, &input.batch) {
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
        let ProcessorBranchInput { batch, work, .. } = input;
        for ack in batch.acks.iter() {
            ack.no_ack("the key moved to the partition its parametrizer's count places it in");
        }
        drop(work);
        return;
    };
    if let Err(mpsc::error::SendError(boxed)) = task.input.send(Box::new(input)).await {
        let input = *boxed;
        runtime_handle.handle_internal_processor_error_for_acks(
            domain,
            template.owner.node.kind,
            &template.owner.node.identifier,
            input.batch.acks.iter(),
            &Report::new(ProcessorBranchTaskError::Unavailable {
                branch: BranchScope::from(&key),
            }),
        );
        if let Some(entry) = parts.remove(&key) {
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

/// Checks whether a timed branch (`WindowProcessor` or `WasmProcessor`) in an active partition
/// transition is still held non-draining by its own partition before firing a due timer.
///
/// Uses a read-only branch-table refresh (never an activity report) so cross-node propagation lag
/// cannot let a former partition emit a timed result after another partition already took the key
/// over, without ever confirming the key in the former partition.
async fn confirm_own_partition_before_timer(
    runtime_handle: &Runtime,
    domain: &DomainName,
    transition: &crate::runtime::partition_claims::UnitPartitionTransition,
    key: &BranchKey,
    incarnation: u64,
    course: &mut BranchCourse,
) -> bool {
    if runtime_handle.own_partition_holds_branch(domain, transition, key, incarnation)
        == Some(false)
    {
        course.rest_locally();
        return false;
    }
    match runtime_handle
        .refresh_own_partition_table(domain, transition)
        .await
    {
        Ok(()) => {
            if runtime_handle.own_partition_holds_branch(domain, transition, key, incarnation)
                == Some(false)
            {
                course.rest_locally();
                return false;
            }
            true
        }
        Err(_) => {
            if runtime_handle.own_partition_holds_branch(domain, transition, key, incarnation)
                == Some(false)
            {
                course.rest_locally();
                return false;
            }
            nervix_primitives::declare_timer!(
                retry,
                "Wait briefly before retrying own-partition check for a due timed branch",
                setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                    runtime_handle.branch_follow_retry_interval()
                )
            )
            .await;
            false
        }
    }
}

pub(super) struct TimedBranchMoveControl {
    transition: crate::runtime::partition_claims::UnitPartitionTransition,
    rests: watch::Receiver<super::unit_course::BranchMoveRest>,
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
pub(super) async fn run_processor_branch_task(
    context: ProcessorRuntimeContext,
    identity: ProcessorBranchRunIdentity,
    mut branch: BranchRuntime,
    channels: BranchTaskChannels,
    quiesce_counters: Arc<NodeQuiesceCounters>,
    mut snapshot: ProcessorSnapshotTask,
    move_control: Option<TimedBranchMoveControl>,
) {
    let BranchTaskChannels {
        mut input,
        mut commands,
        mut claim_rest,
    } = channels;
    let ProcessorBranchRunIdentity {
        processor,
        incarnation,
        claimed_copy,
    } = identity;
    let ProcessorRuntimeContext {
        runtime_handle,
        domain,
        course,
        tenure,
        ..
    } = context;
    let (partition_transition, branch_rests) = match move_control {
        Some(TimedBranchMoveControl { transition, rests }) => (Some(transition), Some(rests)),
        None => (None, None),
    };
    branch.unit_tenure = Some(tenure);
    let _held_task = branch.hold_processor_branch_task(
        std::mem::size_of::<Box<ProcessorBranchInput>>(),
        std::mem::size_of::<ProcessorBranchCommand>(),
        std::mem::size_of::<ProcessorBranchTask>(),
    );
    let mut course = BranchCourse::follow_with_rest(course, branch.owner.node.kind, branch_rests);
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
        // What the branch leaves in its state while the unit waits still has to leave, so the
        // branch's `TTL` doesn't count meanwhile.
        let waits = ownership_frozen || course.latest() == UnitCourse::Rests;
        branch.count_owed_results(now, waits);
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
        let processor_timer_due = branch
            .next_deadline(effective_course)
            .is_some_and(|deadline| deadline <= now);
        if !ownership_frozen && !resting_for_claim && (buffer_deadline_due || processor_timer_due) {
            if processor_timer_due
                && course.has_move_rest()
                && branch.owner.node.kind.starts_results_in_time()
                && let Some(transition) = partition_transition.as_ref()
                && transition.needs_key_lookup()
                && let Some(key) = branch.key.as_ref()
                && !confirm_own_partition_before_timer(
                    &runtime_handle,
                    &domain,
                    transition,
                    key,
                    incarnation,
                    &mut course,
                )
                .await
            {
                continue;
            }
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
        // A draining branch has no deadline for what it would start by itself, such as closing a
        // window by time. Those deadlines count again if the branch lives again.
        let draining = branch.work.as_ref().filter(|work| !work.is_living());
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
                        let at_rest = input.is_empty()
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
                        // The freeze may have ended since this turn read it, and whoever asks may
                        // have waited for that.
                        if !ownership_freeze.observe().is_frozen() {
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
            next = input.recv(), if !ownership_frozen => {
                match next {
                    Some(boxed) => {
                        let ProcessorBranchInput { relay, batch, work } = *boxed;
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
                    None => {
                        stop_mode = Some(ProcessorBranchStopMode::Detach);
                        break;
                    }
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
            () = async {
                draining
                    .verified("this select branch only runs for a draining branch")
                    .lives()
                    .await
            }, if draining.is_some() => {}
            result = wait_for_branch_buffer_deadlines(&domain_clock, buffer_deadlines),
                if has_buffer_deadlines =>
            {
                if let Err(error) = result {
                    if !error
                        .downcast_ref::<DomainClockAccessError>()
                        .is_some_and(DomainClockAccessError::is_stopped)
                    {
                        runtime_handle.events().report_error(format!(
                            "processor branch '{}' in domain '{}' could not wait for a buffer \
                             deadline: {error:#}",
                            processor.as_str(),
                            domain.as_str(),
                        ));
                    }
                    stop_mode = Some(ProcessorBranchStopMode::Detach);
                    break;
                }
            }
            result = wait_for_branch_deadline(&domain_clock, awaited_branch_deadline.clone()),
                if awaited_branch_deadline.is_some() =>
            {
                if let Err(error) = result {
                    if !error
                        .downcast_ref::<DomainClockAccessError>()
                        .is_some_and(DomainClockAccessError::is_stopped)
                    {
                        runtime_handle.events().report_error(format!(
                            "processor branch '{}' in domain '{}' could not wait for a branch \
                             deadline: {error:#}",
                            processor.as_str(),
                            domain.as_str(),
                        ));
                    }
                    stop_mode = Some(ProcessorBranchStopMode::Detach);
                    break;
                }
            }
        }
    }
    finalize_processor_branch(ProcessorBranchFinalization {
        runtime_handle,
        domain,
        identity: ProcessorBranchRunIdentity {
            processor,
            incarnation,
            claimed_copy,
        },
        branch,
        input,
        commands,
        claim_rest,
        course,
        ownership_freeze,
        quiesce_counters,
        quiesce_gauges,
        snapshot,
        domain_clock,
        stop_mode,
        handoff_execution_snapshot,
    })
    .await;
}

/// Owned state handed from [`run_processor_branch_task`] to [`finalize_processor_branch`] once its
/// recurring loop ends.
struct ProcessorBranchFinalization {
    runtime_handle: Runtime,
    domain: DomainName,
    identity: ProcessorBranchRunIdentity,
    branch: BranchRuntime,
    input: mpsc::Receiver<Box<ProcessorBranchInput>>,
    commands: BranchCommands,
    claim_rest: Option<BranchRestWait>,
    course: BranchCourse,
    ownership_freeze: OwnershipHandoffFreezeWatch,
    quiesce_counters: Arc<NodeQuiesceCounters>,
    quiesce_gauges: BranchQuiesceGauges,
    snapshot: ProcessorSnapshotTask,
    domain_clock: DomainClock,
    stop_mode: Option<ProcessorBranchStopMode>,
    handoff_execution_snapshot: Option<DomainExecutionSnapshot>,
}

/// Completes teardown for a processor branch after its recurring loop exits: finishes owed results
/// and queued input, runs the finalizing flush or eviction, stops its snapshot task, withdraws its
/// metrics, and answers any handoff or drop requester.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained processor branch finalizes its state and answers its stop mode at \
                  the end of its loop"
    )
)]
async fn finalize_processor_branch(finalization: ProcessorBranchFinalization) {
    let ProcessorBranchFinalization {
        runtime_handle,
        domain,
        identity:
            ProcessorBranchRunIdentity {
                processor,
                incarnation,
                claimed_copy,
            },
        mut branch,
        mut input,
        mut commands,
        claim_rest,
        mut course,
        ownership_freeze,
        quiesce_counters,
        mut quiesce_gauges,
        mut snapshot,
        domain_clock,
        stop_mode,
        handoff_execution_snapshot,
    } = finalization;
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
    let released = finish_queued_input(
        &mut branch,
        &processor,
        &mut input,
        &stop_mode,
        course.latest(),
        &mut quiesce_gauges,
    )
    .await;
    let finalization_snapshot = resolve_finalization_snapshot(
        &runtime_handle,
        &domain,
        &mut branch,
        &processor,
        &domain_clock,
        stop_mode.as_ref(),
        handoff_execution_snapshot,
    )
    .await;
    if let Some(snapshot) = &finalization_snapshot {
        let final_course = finalization_course(
            stop_mode.as_ref(),
            ownership_freeze.observe().is_frozen(),
            claim_rest.as_ref().is_some_and(BranchRestWait::is_resting),
            course.read(),
        );
        branch.force_flush(final_course, snapshot).await;
    }
    finish_processor_branch_stop(
        &mut branch,
        &mut snapshot,
        BranchStopFinalization {
            processor,
            incarnation,
            claimed_copy,
            stop_mode,
            finalization_snapshot,
            released,
        },
    )
    .await;
}

/// The state needed to complete a processor branch's stop after its finalizing flush.
struct BranchStopFinalization {
    processor: ModelName,
    incarnation: u64,
    claimed_copy: Option<Arc<ClaimedCopy>>,
    stop_mode: Option<ProcessorBranchStopMode>,
    finalization_snapshot: Option<DomainExecutionSnapshot>,
    released: entity_drop::DiscardedWorkCounts,
}

/// The unit course a stopping branch finalizes under.
///
/// A frozen holder that releases a key while still running (`UnitCourse::RunsOn`) — or a resting
/// misplaced branch handed off before its wake — leaves due results in its state for the claimant
/// so the frozen holder neither emits on the old partition nor overwrites an unfetched handoff
/// capture. When the same commit alters or ends the processor (`UnitCourse::Ends`), a non-resting
/// branch still finalizes under `Ends` and sends what fell due after its copy.
fn finalization_course(
    stop_mode: Option<&ProcessorBranchStopMode>,
    frozen: bool,
    resting_for_claim: bool,
    course: UnitCourse,
) -> UnitCourse {
    if matches!(stop_mode, Some(ProcessorBranchStopMode::Handoff(_)))
        && frozen
        && course == UnitCourse::RunsOn
    {
        UnitCourse::HandedOver
    } else {
        course_with_claim_rest(course, resting_for_claim)
    }
}

/// Captures the domain clock snapshot for a detached or handed-off branch's finalizing flush.
async fn resolve_finalization_snapshot(
    runtime_handle: &Runtime,
    domain: &DomainName,
    branch: &mut BranchRuntime,
    processor: &ModelName,
    domain_clock: &DomainClock,
    stop_mode: Option<&ProcessorBranchStopMode>,
    handoff_execution_snapshot: Option<DomainExecutionSnapshot>,
) -> Option<DomainExecutionSnapshot> {
    match stop_mode {
        Some(ProcessorBranchStopMode::Handoff(_) | ProcessorBranchStopMode::Reset(_)) => {
            Some(handoff_execution_snapshot.verified(
                "the handoff command arm captures the validated domain time for this stop mode",
            ))
        }
        Some(ProcessorBranchStopMode::Detach) | None => match domain_clock.snapshot() {
            Ok(snapshot) => Some(snapshot),
            Err(error) => {
                if branch.processor_holds_unpublished_output(processor) {
                    runtime_handle.events().report_error(format!(
                        "processor branch '{}' in domain '{}' stopped without its clock and \
                         cannot publish its accepted output: {error:#}",
                        processor.as_str(),
                        domain.as_str(),
                    ));
                    branch.flush_processor_collected_inputs(processor).await;
                }
                None
            }
        },
        Some(
            ProcessorBranchStopMode::Evict
            | ProcessorBranchStopMode::Forget
            | ProcessorBranchStopMode::Discard(_),
        ) => None,
    }
}

async fn finish_processor_branch_stop(
    branch: &mut BranchRuntime,
    snapshot: &mut ProcessorSnapshotTask,
    finalization: BranchStopFinalization,
) {
    let BranchStopFinalization {
        processor,
        incarnation,
        claimed_copy,
        stop_mode,
        finalization_snapshot,
        mut released,
    } = finalization;
    if let Some(ProcessorBranchStopMode::Evict | ProcessorBranchStopMode::Forget) = &stop_mode {
        branch.evict().await;
    }
    if let Some(ProcessorBranchStopMode::Discard(_)) = &stop_mode {
        branch.release_processor_held_work_as_done(&processor, &mut released);
    }
    stop_processor_snapshot_task(branch, &processor, snapshot, stop_mode.as_ref()).await;
    nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "a stopping processor branch task withdraws the exact per-branch metric series it \
         installed",
        branch.retire_branch_metrics()
    );
    match stop_mode {
        Some(ProcessorBranchStopMode::Evict | ProcessorBranchStopMode::Forget) => {
            if let Some(node) = branch.processors.get(&processor) {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the evicted branch and its final writer have ended before exact route \
                     retirement",
                    node.retire_evicted_state(&branch.runtime)
                );
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the removed branch and its guest have ended before its guest state ends",
                    node.retire_removed_wasm_state(branch)
                );
            }
        }
        Some(
            ProcessorBranchStopMode::Handoff(response) | ProcessorBranchStopMode::Reset(response),
        ) => {
            let restored_at = finalization_snapshot
                .verified("a handoff stop always finalizes with the snapshot its command captured")
                .now();
            let (wasm_generation, pending_materialized) =
                match branch.processors.get_mut(&processor) {
                    Some(processor) => (
                        processor.wasm_generation(),
                        std::mem::take(&mut processor.pending_materialized),
                    ),
                    None => (None, VecDeque::new()),
                };
            let handoff = ProcessorBranchHandoff {
                key: branch.key.clone(),
                restored_at,
                incarnation,
                wasm_generation,
                claimed_in: None,
                claimed_copy,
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
/// each batch as done and counts it in what the drop reports; every other end runs it, so the
/// branch finishes with nothing accepted left in its channel.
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
    input: &mut mpsc::Receiver<Box<ProcessorBranchInput>>,
    stop_mode: &Option<ProcessorBranchStopMode>,
    course: UnitCourse,
    quiesce_gauges: &mut BranchQuiesceGauges,
) -> entity_drop::DiscardedWorkCounts {
    let mut released = entity_drop::DiscardedWorkCounts::default();
    while let Ok(boxed) = input.try_recv() {
        let ProcessorBranchInput { relay, batch, work } = *boxed;
        if let Some(ProcessorBranchStopMode::Discard(_)) = stop_mode {
            released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
            drop(work);
            continue;
        }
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

#[cfg(test)]
pub(super) use node_runtime::shutdown_all_processor_branches;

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
