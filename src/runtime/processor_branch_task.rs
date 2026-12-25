//! Branch-local processor task lifecycle and persisted handoff state.
//!
//! Layer: data plane.
//!
//! - **Owns.** Processor branch task creation, the execution of each batch a branch takes, ticking,
//!   checkpointing, handoff, and eviction.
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
use nervix_interconnect::PartitionReleaseTime;
use nervix_models::{DiscardedWorkKind, WasmStateGeneration};

use super::{
    capacity_attempt::{CapacityAttempt, DetachedAttempt},
    claimed_lifecycle::{ClaimedLifecycleSave, LifecycleSaveEnd},
    entity_drop,
    materialized_wait::MaterializedStateWait,
    partition_holdings::ClaimStepTurn,
    processor_branch_events::{BranchCommands, beside_commands},
    processor_partition_moves::{
        ClaimProgress, HolderKeyRequest, HolderStepStart, KeyAdmission, OfferedKey,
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
    relay_branch_readers::RelayBranchReaders,
    relay_interaction::{RELAY_INTERACTION_COMMAND_CAPACITY, wait_for_shutdown},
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
        reason = "a branch's commands admit one pending ownership handoff"
    )
)]
const BRANCH_COMMAND_CAPACITY: usize = 1;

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
    #[error("could not follow the parametrizer partition's branch decision ({branch})")]
    OwnerDecision { branch: BranchScope },
    #[error("the processor task is unavailable ({branch})")]
    Unavailable { branch: BranchScope },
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
        response: oneshot::Sender<BranchStateView>,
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
    /// Where the unit lets the branch read for itself ([`UnitRelays::begin_reading`]). A branch
    /// starts before that: what a restore, a claim or a reset still owes the branch comes before its
    /// input.
    reading: ReadingOffer,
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
    /// The generation of guest state a WASM branch runs, which its unit's lifecycle lists for the
    /// branch. `None` for any other kind of processor.
    pub(super) wasm_generation: Option<WasmStateGeneration>,
    /// Where the branch's unit claimed its state from, when the branch came here with one key's
    /// claim. A branch the unit restored or began itself has none.
    pub(super) claimed: Option<ClaimOrigin>,
}

impl ProcessorBranchTask {
    /// Whether the branch reads for itself, as its unit let it.
    pub(super) fn reads_for_itself(&self) -> bool {
        self.reading.is_taken()
    }

    /// Whether the branch let go of its inputs, because the partition's owner no longer named its
    /// lifetime.
    pub(super) fn has_let_go(&self) -> bool {
        self.reading.follows_a_reading()
    }

    /// Whether a restore continued the branch from a copy, and no list of branches is known to have
    /// named the branch since.
    pub(super) fn is_an_unlisted_copy(&self) -> bool {
        self.continued_copy
            .as_ref()
            .is_some_and(ContinuedCopy::is_unlisted)
    }

    /// How the branch stops once its lifetime ended.
    pub(super) fn stop_after_removal(&self) -> ProcessorBranchStopMode {
        if self.is_an_unlisted_copy() {
            ProcessorBranchStopMode::Forget
        } else {
            ProcessorBranchStopMode::Evict
        }
    }
}

#[cfg(test)]
impl ProcessorBranchTask {
    /// The handle of a branch that never reads and whose commands go to `commands`, where a test
    /// answers them itself.
    pub(super) fn answering_through(commands: mpsc::Sender<ProcessorBranchCommand>) -> Self {
        Self::of_test_reading(ReadingOffer::of_no_reader(), commands, None)
    }

    /// The handle of a branch whose `task` never reads and whose commands go to `commands`.
    pub(super) fn of_test_task(
        commands: mpsc::Sender<ProcessorBranchCommand>,
        task: JoinHandle<()>,
    ) -> Self {
        Self::of_test_reading(ReadingOffer::of_no_reader(), commands, Some(task))
    }

    /// The handle of a branch in its lifetime `incarnation` that `run` plays: it takes the branch's
    /// input, once the unit lets the branch read, and its commands.
    pub(super) fn stand_in<F>(
        clock: DomainClock,
        incarnation: u64,
        counters: Arc<NodeQuiesceCounters>,
        run: impl FnOnce(BranchIntake, mpsc::Receiver<ProcessorBranchCommand>) -> F,
    ) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let intake = BranchIntake::new(clock, incarnation, counters);
        let reading = intake.offer();
        let (commands, command_rx) = mpsc::channel(BRANCH_COMMAND_CAPACITY);
        let task = nervix_primitives::task::spawn(run(intake, command_rx));
        Self::of_test_reading(reading, commands, Some(task))
    }

    fn of_test_reading(
        reading: ReadingOffer,
        commands: mpsc::Sender<ProcessorBranchCommand>,
        task: Option<JoinHandle<()>>,
    ) -> Self {
        Self {
            reading,
            commands,
            delivery_lifetime: CancellationToken::new(),
            task: nervix_primitives::sync::blocking::Mutex::new(task.map(AbortOnDropHandle::new)),
            continued_copy: None,
            wasm_generation: None,
            claimed: None,
        }
    }
}

pub(super) struct ProcessorBranchInput {
    pub(super) relay: RelayName,
    pub(super) batch: RelayRecordBatch,
    pub(super) work: NodeQuiesceWorkGuard,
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
    /// partition, so the unit stops claiming keys, and what waited for a claim begins its key here.
    PartitionTransitionRetired,
}

/// A read of a processor unit, answered from the unit's own state at once, beside whatever its
/// lifecycle commands and its data work wait for.
pub(super) enum ProcessorUnitRead {
    /// Names the branch tasks an operator inspection reads, without waiting for any of them.
    SelectStateBranches {
        selection: nervix_models::StateInspectionBranchSelection,
        response: oneshot::Sender<error_stack::Result<SelectedStateBranches, BranchStateReadError>>,
    },
    /// Finds the running branches of a page a statement changes, once each has settled.
    LocateBranches(BranchLookup),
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

/// What a command follows of the input its unit looks after.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CommandTurn {
    /// The batches that waited with the unit as the command arrived, so that their branches are
    /// there for the command.
    BehindInput,
    /// The branch the unit is opening. The command reads or changes which branches the unit has, so
    /// it finds that branch as it left the opening.
    BehindOpening,
    /// Nothing. A command that ends the unit has nothing to wait for: a handoff looks after what waits
    /// as the unit ends, and a drop releases it. An offered key is declined, which changes nothing,
    /// when it comes at a time at which the unit takes none.
    AtOnce,
}

impl ProcessorNodeCommand {
    fn turn(&self) -> CommandTurn {
        match self {
            Self::Checkpoint { .. } | Self::PrepareWasmStateReset { .. } => {
                CommandTurn::BehindInput
            }
            Self::AbortWasmStateReset { .. }
            | Self::ApplyWasmStateReset { .. }
            | Self::PartitionKey(_)
            | Self::PartitionClaim(_)
            | Self::PartitionTransitionRetired => CommandTurn::BehindOpening,
            Self::PartitionOffer(_) | Self::Handoff { .. } | Self::Discard { .. } => {
                CommandTurn::AtOnce
            }
        }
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
    /// Cancelled once a handover or the drop of the processor tells the unit to end, ahead of the
    /// command that ends it.
    pub(super) told_to_end: CancellationToken,
}

/// The domain-scoped execution context a processor task runs inside.
#[derive(Clone)]
pub(in crate::runtime) struct ProcessorRuntimeContext {
    pub(super) runtime_handle: Runtime,
    pub(super) domain: DomainName,
    /// What becomes of the unit, which its branches read as a timer falls due, as they flush and as
    /// they stop.
    pub(super) course: watch::Receiver<UnitCourse>,
}

impl ProcessorRuntimeContext {
    /// The context of a unit that runs on for as long as it is there. Nothing can tell it anything
    /// else, so only a test or a benchmark that runs a unit or a branch by itself has such a unit.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(in crate::runtime) fn new(runtime_handle: Runtime, domain: DomainName) -> Self {
        Self::on_course(runtime_handle, domain, UnitCourse::RunsOn)
    }

    /// The context of a unit that starts on `course`. The unit's spawn installs the publication its
    /// scheduled handle sets.
    pub(in crate::runtime) fn on_course(
        runtime_handle: Runtime,
        domain: DomainName,
        course: UnitCourse,
    ) -> Self {
        let (_unit, course) = watch::channel(course);
        Self {
            runtime_handle,
            domain,
            course,
        }
    }
}

pub(in crate::runtime) fn spawn_processor_node_runtime(
    context: ProcessorRuntimeContext,
    shutdown_tx: &watch::Sender<bool>,
    template: BranchTemplate,
    inputs: Vec<(RelayName, RelayBranchReaders)>,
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

/// Spawns the task of a processor unit, whose parts follow the partition its template names and
/// which goes on with the branches of `handoffs`.
pub(in crate::runtime) fn spawn_processor_node_runtime_with_handoffs(
    context: ProcessorRuntimeContext,
    shutdown_tx: &watch::Sender<bool>,
    template: BranchTemplate,
    inputs: Vec<(RelayName, RelayBranchReaders)>,
    handoffs: Vec<ProcessorBranchHandoff>,
    expiration_scan_interval: Duration,
) -> ScheduledNodeTask {
    let parts = ProcessorParts::new(&context.runtime_handle, &context.domain, &template);
    spawn_processor_unit(
        context,
        shutdown_tx,
        ProcessorUnitStart { template, parts },
        inputs,
        handoffs,
        expiration_scan_interval,
    )
}

/// Spawns the task of the processor unit that begins with `start`.
pub(in crate::runtime) fn spawn_processor_unit(
    mut context: ProcessorRuntimeContext,
    shutdown_tx: &watch::Sender<bool>,
    start: ProcessorUnitStart,
    inputs: Vec<(RelayName, RelayBranchReaders)>,
    handoffs: Vec<ProcessorBranchHandoff>,
    expiration_scan_interval: Duration,
) -> ScheduledNodeTask {
    let (course, course_rx) = watch::channel(UnitCourse::current(&context.course));
    context.course = course_rx;
    let shutdown_rx = shutdown_tx.subscribe();
    let (commands, command_rx) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
    let (reads, read_rx) = mpsc::channel(PROCESSOR_UNIT_READ_CAPACITY);
    // While its parametrizer's keys move between units, the supervisor's claim tasks report through
    // its own command channel. It stops on shutdown or handoff, never on its commands closing.
    let claim_reports = if start.template.partition_transition.is_some() {
        Some(commands.clone())
    } else {
        None
    };
    let told_to_end = CancellationToken::new();
    let channels = ProcessorNodeChannels {
        commands: command_rx,
        reads: read_rx,
        claim_reports,
        told_to_end: told_to_end.clone(),
    };
    let owner = &start.template.owner;
    let metrics = if owner.node.kind == ModelKind::Inferencer {
        Some(context.runtime_handle.inferencer_state_metrics(
            &context.domain,
            &owner.node.identifier,
            owner.unit,
        ))
    } else {
        None
    };
    let change_turn = ChangeTurn::default();
    let running = change_turn.held_by_task();
    let task = nervix_primitives::task::spawn(async move {
        let _running = running;
        let _inferencer_state_metrics = metrics;
        run_processor_unit(
            context,
            start,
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
        change_turn,
        claim_turn: ClaimStepTurn::default(),
        course,
        told_to_end,
        task,
    }
}

mod branch_inputs;
mod branch_question;
mod lifecycle_offers;
mod node_runtime;
#[cfg(test)]
pub(in crate::runtime) mod stepped_unit;
mod waiting_input;
pub(super) use branch_inputs::{BranchIntake, UnitRelays};
use branch_inputs::{FoundInput, ReadingOffer, WaitingCut};
use branch_question::{BatchBranch, BranchQuestion};
pub(super) use node_runtime::{ProcessorUnitStart, run_processor_unit};
use waiting_input::{Attention, BranchOpening, OpeningProgress, OpeningTurn, WaitingInput};

/// A command that waits for what came before it, the opening of a branch included. The unit takes no
/// further command meanwhile, so nothing overtakes it.
struct ParkedCommand {
    /// How many steps had ended when it began to wait for one to end.
    at: Option<u64>,
    /// The batches that waited with the unit as the command arrived, which the unit looks after
    /// first.
    follows: Option<WaitingCut>,
    command: ProcessorNodeCommand,
}

impl ParkedCommand {
    /// A command that waits until the unit looked after the batches of `cut`.
    fn behind_input(cut: WaitingCut, command: ProcessorNodeCommand) -> Self {
        Self {
            at: None,
            follows: Some(cut),
            command,
        }
    }

    /// A command that waits for nothing but the branch the unit is opening.
    fn behind_opening(command: ProcessorNodeCommand) -> Self {
        Self {
            at: None,
            follows: None,
            command,
        }
    }

    /// A command that waits for another step to end, after `ended` steps did.
    fn behind_steps(ended: u64, command: ProcessorNodeCommand) -> Self {
        Self {
            at: Some(ended),
            follows: None,
            command,
        }
    }
}

/// What a processor unit's supervisor woke for.
enum UnitEvent {
    /// A read of the unit, or nothing once every reader handle has gone.
    Read(Option<ProcessorUnitRead>),
    /// A step ended, or the runtime ended its task as it shut down.
    Step(Option<StepDone>),
    /// The opening of a waiting batch's branch went on.
    Opened(OpeningProgress),
    /// A batch waits with the unit, or none comes any more because every relay ended.
    Waits(Option<FoundInput>),
    /// A command arrived, or nobody is left to send one.
    Command(Option<ProcessorNodeCommand>),
    /// The unit was told to stop.
    Stop,
    /// The command that waited, offered again once what it waited for may have come.
    Resumed(ParkedCommand),
    /// A restore attempt no longer waits for capacity, or a maintenance deadline passed.
    Progressed,
    /// The parametrizer partition published a new branch lifetime table.
    BranchTable,
    /// The owners of the lists that decide about the branches the unit restored answered, so the
    /// unit may compare those branches with the lists again.
    ListsConfirmed,
    /// The save of the unit's lifecycle that its installed claims wait for ended, or the runtime
    /// ended its task as it shut down.
    LifecycleSaved(Option<LifecycleSaveEnd>),
}

/// How a processor unit ends once no step runs, no command waits and it looked after the batches
/// that waited with it.
enum UnitEnding {
    /// It was told to stop, its relays ended, or its domain's clock did: its branches stop with it.
    Stopped(WaitingCut),
    /// An ownership handoff moves its branches to its successor.
    Handoff {
        response: oneshot::Sender<Vec<ProcessorBranchHandoff>>,
        cut: WaitingCut,
    },
    /// The drop that destroys the processor releases what the unit holds as done.
    Discard(oneshot::Sender<entity_drop::DiscardedWorkCounts>),
}

impl UnitEnding {
    /// The batches the unit looks after before it ends.
    fn follows(&self) -> Option<&WaitingCut> {
        match self {
            Self::Stopped(cut) | Self::Handoff { cut, .. } => Some(cut),
            Self::Discard(_) => None,
        }
    }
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

/// What the opening of a waiting batch's branch waited for; pending while the unit opens none.
async fn until_opened(opening: &mut Option<BranchOpening>) -> OpeningProgress {
    match opening {
        Some(opening) => {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a waiting batch's branch is opened once in its lifetime",
                opening.progress()
            )
            .await
        }
        None => std::future::pending().await,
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
    wasm_generation: BranchWasmGeneration,
) -> error_stack::Result<ProcessorBranchTask, ProcessorBranchTaskError> {
    // A WASM reset's rebuilds build branches whose guest their task instantiates later, so a build
    // here waits for no capacity in the unit's loop; the opening of a waiting batch's branch and a
    // partition move build theirs as attempts instead.
    let branch = PreparedProcessorBranch::prepare(
        context,
        template,
        key,
        lifetime,
        incarnation,
        wasm_generation,
        &RetainedStateOpening::OnNodeExecutor,
    )
    .await?;
    Ok(branch.start(pending_materialized))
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
        wasm_generation: BranchWasmGeneration,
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
                wasm_generation,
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

    /// Start the branch's task with the messages it still holds parked. It takes no input before its
    /// unit lets it read.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "one processor branch installs its task handles")
    )]
    pub(super) fn start(
        self,
        pending_materialized: VecDeque<PendingMaterializedBatch>,
    ) -> ProcessorBranchTask {
        let Self {
            context,
            mut branch,
            delivery_lifetime,
            incarnation,
            claimed,
        } = self;
        let processor = branch.owner.node.identifier.clone();
        let mut wasm_generation = None;
        if let Some(node) = branch.processors.get_mut(&processor) {
            node.pending_materialized = pending_materialized;
            wasm_generation = node.wasm_generation();
        }
        let (command_tx, command_rx) = mpsc::channel(BRANCH_COMMAND_CAPACITY);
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
        let intake = BranchIntake::new(
            branch.domain_clock.clone(),
            incarnation,
            quiesce_counters.clone(),
        );
        let reading = intake.offer();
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
            intake,
            commands,
            quiesce_counters,
            snapshot_task,
        ));
        ProcessorBranchTask {
            reading,
            commands: command_tx,
            delivery_lifetime,
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            continued_copy: awaited_listing.map(ContinuedCopy::HeldRows),
            wasm_generation,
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
    mut intake: BranchIntake,
    mut commands: BranchCommands,
    quiesce_counters: Arc<NodeQuiesceCounters>,
    mut snapshot: ProcessorSnapshotTask,
) {
    let ProcessorBranchRunIdentity {
        processor,
        incarnation,
    } = identity;
    let ProcessorRuntimeContext {
        runtime_handle,
        domain,
        course,
    } = context;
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
    let mut events = HandledEvents::default();
    loop {
        nervix_primitives::task::consume_budget().await;
        // Commands kept for the end of the last event come before every other, in arrival order,
        // and a drop that threw the last event away ends the branch here.
        if commands.keeps_commands()
            && let Some(stop) = commands
                .answer_kept(&mut branch, &mut intake, &mut events)
                .await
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
        if !ownership_frozen
            && (buffer_deadline_due
                || branch
                    .next_deadline(course.latest())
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
            beside_commands!(commands, intake, branch, events, now, |node| {
                branch.tick_processor(node, on_course, &execution_snapshot)
            });
            quiesce_gauges.observe(&branch, &processor, course.latest());
            drop(work);
            continue;
        }
        commands.has_no_due_timer(course.latest(), ownership_frozen);
        // Freeze rechecks are physical, so they stay a plain monotonic sleep. The branch's own
        // deadline is logical and is awaited on the domain clock below. An unfrozen branch with
        // no deadline waits only for its input and commands.
        let awaited_branch_deadline = if ownership_frozen {
            None
        } else {
            branch
                .next_deadline(course.latest())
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
                        answer_branch_state(response, incarnation, events, held);
                    }
                    Some(ProcessorBranchCommand::HandOffAtRest(response)) => {
                        let at_rest = intake.finds_nothing_waiting()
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
                    beside_commands!(commands, intake, branch, events, now, |node| {
                        branch.release_processor_held_rows(node, &execution_snapshot)
                    });
                    quiesce_gauges.observe(&branch, &processor, course.latest());
                }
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
                    beside_commands!(commands, intake, branch, events, now, |node| {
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
            ProcessorBranchInput { relay, batch, work } = intake.next(), if !ownership_frozen => {
                let accepting = branch.owner.node.in_domain(&domain);
                beside_commands!(commands, intake, branch, events, now, |node| {
                    runtime_handle.inner.fault_injection.run_accepted_processor_input(
                        &accepting,
                        branch.accept_processor_input(&processor, node, &relay, batch),
                    )
                });
                // Under an ended key nothing holds rows back for an order that no longer applies:
                // the batch leaves while it still counts as work in motion.
                if course.latest() == UnitCourse::Ends {
                    beside_commands!(commands, intake, branch, events, now, |node| {
                        branch.release_processor_held_rows(node, &execution_snapshot)
                    });
                }
                quiesce_gauges.observe(&branch, &processor, course.latest());
                drop(work);
            }
            () = parked_rows.until_ready(parked), if parked.has_parked() => {
                // A frozen unit leaves its parked messages parked. They are no part of what the move
                // copies, so their source sends them to the unit's next owner.
                let Some(work) = ownership_freeze.begin_own_work(&quiesce_counters) else {
                    continue;
                };
                parked_rows.arm();
                beside_commands!(commands, intake, branch, events, now, |node| {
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
                let on_course = commands.acts_on(course.read());
                let flushed = beside_commands!(commands, intake, branch, events, now, |node| {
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
    match &stop_mode {
        Some(
            ProcessorBranchStopMode::Detach
            | ProcessorBranchStopMode::Handoff(_)
            | ProcessorBranchStopMode::Reset(_),
        )
        | None => {
            run_waiting_input(
                &mut branch,
                &processor,
                &mut intake,
                course.latest(),
                &mut quiesce_gauges,
            )
            .await;
        }
        // What the evicted branch has not taken belongs to the next lifetime of its key, or is
        // refused by the unit. What a dropped one has not taken, the unit has released.
        Some(
            ProcessorBranchStopMode::Evict
            | ProcessorBranchStopMode::Forget
            | ProcessorBranchStopMode::Discard(_),
        ) => {}
    }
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
        branch.force_flush(course.read(), snapshot).await;
    }
    if let Some(ProcessorBranchStopMode::Evict | ProcessorBranchStopMode::Forget) = &stop_mode {
        branch.evict().await;
    }
    let mut released = entity_drop::DiscardedWorkCounts::default();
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
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the removed branch and its guest have ended before its guest state ends",
                    node.retire_removed_wasm_state(&branch)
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
    // What the branch leaves goes back to the unit with its inputs. The unit that finds it there
    // sees by the closed commands that this task ended.
    drop(commands);
    drop(intake);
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

/// Runs the input that waits for a branch whose loop ended, so that the branch finishes with nothing
/// it could still take. What comes after this began stays in the relay.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained processor branch runs the input that waits at its end"
    )
)]
async fn run_waiting_input(
    branch: &mut BranchRuntime,
    processor: &ModelName,
    intake: &mut BranchIntake,
    course: UnitCourse,
    quiesce_gauges: &mut BranchQuiesceGauges,
) {
    intake.end_after_what_waits();
    while let Some(ProcessorBranchInput { relay, batch, work }) = intake.next_left().await {
        branch
            .execute_processor_input(processor, &relay, batch)
            .await;
        quiesce_gauges.observe(branch, processor, course);
        drop(work);
    }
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
    parts: &mut ProcessorParts,
) -> Vec<ProcessorBranchHandoff> {
    let processor = processor.into();
    let mut handoffs = Vec::new();
    let read = parts.read();
    let node = parts.node().clone();
    for HeldBranch { key, .. } in read.held(&node) {
        let Some(entry) = parts.remove(&key) else {
            continue;
        };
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
    parts: &mut ProcessorParts,
    released: &mut entity_drop::DiscardedWorkCounts,
) {
    let processor = processor.into();
    let read = parts.read();
    let node = parts.node().clone();
    for HeldBranch { key, .. } in read.held(&node) {
        let Some(entry) = parts.remove(&key) else {
            continue;
        };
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
    parts: &mut ProcessorParts,
) {
    let processor = processor.into();
    let read = parts.read();
    let node = parts.node().clone();
    for HeldBranch { key, .. } in read.held(&node) {
        let Some(entry) = parts.remove(&key) else {
            continue;
        };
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
