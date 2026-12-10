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
use nervix_execution::CapacityWaits;
use nervix_models::DiscardedWorkKind;

use super::{
    capacity_attempt::{CapacityAttempt, DetachedAttempt},
    entity_drop,
    materialized_read::MaterializedStateWait,
    processor_branch_events::{BranchCommands, beside_commands},
    processor_partition_moves::{
        ClaimProgress, ClaimProgressOutcome, HolderKeyRequest, HolderStepStart,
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
        RelayInteractionWork,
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
    #[error("the processor task is unavailable ({branch})")]
    Unavailable { branch: BranchScope },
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
    Evict,
    Detach,
    Handoff(oneshot::Sender<ProcessorBranchHandoff>),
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
    /// A backup capture reads the state store next. A branch publishes the state its periodic
    /// snapshot may not hold yet. A WASM branch publishes nothing: the checkpoint that completed
    /// its last callback already holds the guest state on its owner and its replicas, and saving
    /// the guest again would wait for those replicas inside the cut.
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
    Stop(ProcessorBranchStopMode),
}

pub(super) struct ProcessorBranchTask {
    pub(super) input: mpsc::Sender<ProcessorBranchInput>,
    pub(super) commands: mpsc::Sender<ProcessorBranchCommand>,
    pub(super) delivery_lifetime: CancellationToken,
    /// The branch's task. It is ended when this handle is dropped, so a branch never outlives the
    /// processor task that owns it: a processor task ended before it could stop its branches, as an
    /// enforced stop ends one, ends every branch with it rather than leaving them running without
    /// an owner.
    pub(super) task: nervix_primitives::sync::blocking::Mutex<Option<AbortOnDropHandle<()>>>,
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

/// What spawning a processor's snapshot task produced. Stateful inferencers, deduplicators and
/// window processors answer snapshot requests; other processors still report their spawned task.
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
    /// The partition transition of the unit's branch retired: every key lies in its partition, so
    /// the unit stops claiming keys and runs the input it parked.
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
    /// A sender into `commands` the supervisor hands its claim tasks, present while its branch's
    /// keys move between units.
    pub(super) claim_reports: Option<mpsc::Sender<ProcessorNodeCommand>>,
}

/// The domain-scoped execution context a processor task runs inside.
#[derive(Clone)]
pub(in crate::runtime) struct ProcessorRuntimeContext {
    pub(super) runtime_handle: Runtime,
    pub(super) domain: DomainName,
}

impl ProcessorRuntimeContext {
    pub(in crate::runtime) fn new(runtime_handle: Runtime, domain: DomainName) -> Self {
        Self {
            runtime_handle,
            domain,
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
    context: ProcessorRuntimeContext,
    shutdown_tx: &watch::Sender<bool>,
    template: BranchTemplate,
    inputs: Vec<(RelayName, RelayRuntimeFanIn)>,
    handoffs: Vec<ProcessorBranchHandoff>,
    expiration_scan_interval: Duration,
) -> ScheduledNodeTask {
    let shutdown_rx = shutdown_tx.subscribe();
    let (commands, command_rx) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
    let (reads, read_rx) = mpsc::channel(PROCESSOR_UNIT_READ_CAPACITY);
    // While its branch's keys move between units, the supervisor's claim tasks report through its
    // own command channel. It stops on shutdown or handoff, never on its commands closing.
    let claim_reports = if template.partition_transition.is_some() {
        Some(commands.clone())
    } else {
        None
    };
    let channels = ProcessorNodeChannels {
        commands: command_rx,
        reads: read_rx,
        claim_reports,
    };
    let task = if template.owner.node.kind == ModelKind::Inferencer {
        let metrics = context.runtime_handle.inferencer_state_metrics(
            &context.domain,
            &template.owner.node.identifier,
            template.owner.unit,
        );
        nervix_primitives::task::spawn(async move {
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
        })
    } else {
        nervix_primitives::task::spawn(run_processor_node_runtime(
            context,
            template,
            inputs,
            shutdown_rx,
            channels,
            handoffs,
            expiration_scan_interval,
        ))
    };
    ScheduledNodeTask {
        commands,
        reads,
        task,
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the installed processor supervisor dispatches every batch and maintenance poll"
    )
)]
pub(super) async fn run_processor_node_runtime(
    context: ProcessorRuntimeContext,
    template: BranchTemplate,
    inputs: Vec<(RelayName, RelayRuntimeFanIn)>,
    shutdown_rx: watch::Receiver<bool>,
    channels: ProcessorNodeChannels,
    restored_handoffs: Vec<ProcessorBranchHandoff>,
    expiration_scan_interval: Duration,
) {
    let ProcessorNodeChannels {
        commands: command_rx,
        mut reads,
        mut claim_reports,
    } = channels;
    let ProcessorRuntimeContext {
        runtime_handle,
        domain,
    } = context;
    // Builds that wait for capacity go on on tasks of their own, which share the template rather
    // than copy it.
    let mut template = Arc::new(template);
    let processor = template.owner.node.identifier.clone();
    let domain_clock = match nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "this task or branch transition attaches its retained domain clock before executing in \
         the selected lifetime",
        runtime_handle.bind_domain_clock(&domain)
    ) {
        Ok(clock) => clock,
        Err(error) => {
            runtime_handle.events().report_error(format!(
                "processor '{}' in domain '{}' could not bind its clock: {error:#}",
                processor.as_str(),
                domain.as_str(),
            ));
            return;
        }
    };
    let ownership_entity = DomainNodeRef::node_in(
        domain.clone(),
        template.owner.node.kind,
        ModelName::from(&processor),
    );
    let ownership_freeze = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "this task binds its exact ownership freeze publication before entering its recurring loop",
        OwnershipHandoffFreezeWatch::for_unit(
            &runtime_handle,
            DomainNodeUnitRef::new(ownership_entity.clone(), template.owner.unit),
        )
    );
    if template.parametrizer.is_none() {
        runtime_handle.register_branch_lifecycle_metrics(&domain, None);
    }
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
        )
    )]
    let mut instances = ProcessorBranches::new();
    let mut last_persisted_lru_lsm = 0;
    // The task restores its branches before it takes any input. Until one attempt installs every
    // branch, its input stays queued in its relays, so no record starts a new lifetime for a branch
    // the restore would resume. An attempt that makes progress keeps every command waiting behind
    // it; one that waits for a place in a full worker class, or for room in a memory class, keeps
    // its place in line while the task answers its commands as unrestored.
    let restore_context = ProcessorRuntimeContext::new(runtime_handle.clone(), domain.clone());
    let mut pending_restore = Some(PendingProcessorBranchRestore::new(
        restored_handoffs,
        runtime_handle.inner.data_plane,
        runtime_handle.inner.connector_host.retry,
    ));
    let mut restore_attempt = None::<ProcessorBranchRestoreAttempt>;
    let quiesce_counters = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "task startup installs and retains the exact node quiesce counters before processing input",
        runtime_handle.unit_quiesce_counters(&domain, template.owner.clone())
    );
    let interaction_inputs = inputs
        .into_iter()
        // Processor collection is branch-local and paced by the domain clock. The outer relay
        // interaction therefore delivers each dequeued batch unchanged.
        .map(|(relay, receiver)| RelayInteractionInput::immediate(relay, receiver))
        .collect();
    let mut interaction = RelayInteraction::with_commands(
        interaction_inputs,
        shutdown_rx,
        // Branch tasks own processor state and output buffers, so they remain the force-flush
        // participants. The supervisor only drains and dispatches relay input.
        None,
        Some(quiesce_counters),
        command_rx,
    )
    .verified("the registry validated these processor inputs before the node was started");
    let mut next_expiration_scan = Instant::now() + expiration_scan_interval;
    let mut next_lru_snapshot = Instant::now() + runtime_handle.state_snapshot_interval();
    let mut reset_fence = template
        .wasm_state_reset
        .clone()
        .filter(|reset| reset.phase() == nervix_models::WasmStateResetPhase::Publishing);
    let mut prepared_reset = None::<PreparedWasmStateReset>;
    let mut moves = None::<ProcessorPartitionMoves>;
    // The first batch of a key the unit had not seen, waiting for its branch's build, which goes on
    // beside the unit's reads, its maintenance and its running steps; every other event follows it.
    let mut pending_build = None::<PendingBranchBuild>;
    // The heavy lifecycle steps that run on tasks of their own beside this loop.
    let mut steps = UnitSteps::new();
    // The one event that waits for what came before it: an event that follows a new key's build, a
    // batch whose branch a step changes or that a step holds back, or a command that needs what a
    // running step holds. While one waits the loop takes nothing further from its relays or its
    // commands, so nothing overtakes it. It is tried again once the unit has made progress since.
    let mut waiting = None::<ParkedEvent>;
    // How many steps and builds have ended, so a waiting event is tried again only after one did.
    let mut progress = 0_u64;
    // The end a stop, a handoff or a drop asked for, taken once every running step has ended and no
    // event waits.
    let mut ending = None::<UnitEnding>;
    // Whether the unit restored its branches or began a key's branch since it was last within its
    // branch limit: it then evicts down to the limit before it takes more input.
    let mut eviction_due = false;
    let mut owner_removal_due = false;
    let mut branch_changes = template.parametrizer.as_ref().and_then(|parametrizer| {
        runtime_handle.branch_partition_changes(&domain, parametrizer, template.owner.unit)
    });
    let mut reads_open = true;
    loop {
        nervix_primitives::task::consume_budget().await;
        // The observation registers for the freeze's next change before it is read, so a frozen
        // unit waits for that change rather than polling it.
        let freeze = ownership_freeze.observe();
        let ownership_frozen = freeze.is_frozen();
        let now = match domain_clock.snapshot() {
            Ok(snapshot) => Some(snapshot.now()),
            Err(error) => {
                // The clock of a domain whose stop ended it stops before its tasks end, so the
                // processor ends with it once its running steps have, and each branch reports what
                // it could not publish. Any other loss of the clock is a failure.
                if ending.is_none() {
                    if !error.current_context().is_stopped() {
                        runtime_handle.events().report_error(format!(
                            "processor '{}' in domain '{}' lost its clock: {error:#}",
                            processor.as_str(),
                            domain.as_str(),
                        ));
                    }
                    ending = Some(UnitEnding::Stopped);
                }
                None
            }
        };
        // A stop, a handoff or a drop is taken once every step it waits for has ended.
        if ending.is_some() && steps.is_idle() && waiting.is_none() {
            break;
        }
        let mut did_scheduled_work = false;
        if let Some(restore) = pending_restore.as_ref()
            && restore_attempt.is_none()
            && Instant::now() >= restore.retry_at()
        {
            restore_attempt = Some(nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the processor task begins an attempt to restore its branch lifetimes at start \
                 and again only after a failed attempt's backoff",
                restore.begin(&restore_context, &template)
            ));
        }
        let restore_progress = match restore_attempt.as_mut() {
            Some(attempt) => Some(
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the processor task builds the branch lifetimes it restores before it accepts \
                     input, and answers nothing while the build makes progress",
                    attempt.run_until_waiting()
                )
                .await,
            ),
            None => None,
        };
        if let Some(AttemptProgress::Ended) = restore_progress {
            let attempt = restore_attempt
                .take()
                .verified("the attempt whose build just ended is the one in progress");
            let restore = pending_restore
                .as_mut()
                .verified("an attempt is in progress only while its restore is pending");
            let installed = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the processor task installs the branch lifetimes it restored before it accepts \
                 input, and a failed attempt retries only after its backoff",
                restore.finish(
                    attempt,
                    &restore_context,
                    &template,
                    &mut instances,
                    &mut last_persisted_lru_lsm,
                )
            );
            match installed {
                Ok(()) => {
                    pending_restore = None;
                    // A unit over its branch limit evicts its least recently active branches
                    // before it takes input: the eviction below starts at once.
                    eviction_due = template.parametrizer.is_none();
                    if let (Some(transition), Some(reports)) =
                        (template.partition_transition.clone(), claim_reports.clone())
                    {
                        // Each claim parks one batch of its key's input; a unit parks no more than
                        // its input relay's owner buffers.
                        let capacity = match template.relays.get(&template.root_relay) {
                            Some(relay) => relay.services.owner_capacity(),
                            None => 1,
                        };
                        moves = Some(nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a unit in a partition transition begins its moves once, after its \
                             restore installed its branches",
                            ProcessorPartitionMoves::begin(
                                &runtime_handle,
                                &domain,
                                &template,
                                transition,
                                &instances,
                                reports,
                                capacity,
                            )
                        ));
                    }
                }
                Err(error) => {
                    warn!(
                        domain = domain.as_str(),
                        processor = processor.as_str(),
                        error = %format_args!("{error:#}"),
                        "failed to restore processor branches; their input waits for the next attempt"
                    );
                }
            }
            did_scheduled_work = true;
        }
        if owner_removal_due
            && pending_restore.is_none()
            && pending_build.is_none()
            && !steps.branch_step_runs()
            && !steps.visits_whole_unit()
        {
            if let Some(parametrizer) = template.parametrizer.as_ref() {
                // The lifecycle snapshot keeps incarnation metadata beside each key. Consume it
                // while stops mutate the live registry; no second branch-key list is needed.
                let entries = instances.snapshot_entries();
                let stale = entries.into_iter().filter_map(|entry| {
                    let key = entry.key;
                    let branch_key = key.as_ref()?;
                    let current = runtime_handle
                        .entrypoint_branch_incarnation(&domain, parametrizer, branch_key)
                        .ok()?;
                    // The owner can move the lifetime to another partition before that
                    // partition's processor claims the state. Retain the old handle while any
                    // published owner view still holds this incarnation, including a draining
                    // old view. An eviction has no such owner and can be removed here.
                    if current.is_none()
                        && let Some(transition) = template.partition_transition.as_ref()
                        && transition.misplaces(&key)
                        && runtime_handle.branch_partition_views_hold_incarnation(
                            &domain,
                            parametrizer,
                            transition,
                            branch_key,
                            entry.incarnation,
                        ) != Some(false)
                    {
                        return None;
                    }
                    (current != Some(entry.incarnation)).then_some(key)
                });
                begin_owner_removals(
                    &restore_context,
                    &template,
                    stale,
                    &mut instances,
                    &mut steps,
                );
                if let Some(moves) = moves.as_mut() {
                    moves.retain_held(&instances);
                }
            }
            owner_removal_due = false;
            did_scheduled_work = true;
        }
        // A unit that restored its branches or began a key's branch, and is over its branch limit,
        // stops its least recently active branches as a step and takes no input until they have
        // stopped. One step changes single branches at a time, a checkpoint visits every branch,
        // and a pending build's lifetime was allocated from the branch registry, so the eviction
        // waits for each of them.
        if template.parametrizer.is_some() {
            eviction_due = false;
        }
        if eviction_due && !over_branch_limit(&template, &instances) {
            eviction_due = false;
        }
        if eviction_due
            && let Some(max_branches) = template.branch_max_branches
            && pending_restore.is_none()
            && pending_build.is_none()
            && !steps.branch_step_runs()
            && !steps.visits_whole_unit()
            && begin_eviction(
                &restore_context,
                &template,
                max_branches,
                &mut instances,
                &mut steps,
            )
        {
            if let Some(moves) = moves.as_mut() {
                moves.retain_held(&instances);
            }
            did_scheduled_work = true;
        }
        // An expiry scan changes the branch registry, which a pending build's lifetime was
        // allocated from, so it waits for the build, and for a running step that changes single
        // branches or visits every branch.
        if let Some(now) = now
            && pending_restore.is_none()
            && pending_build.is_none()
            && !steps.branch_step_runs()
            && !steps.visits_whole_unit()
            && ending.is_none()
            && !ownership_frozen
            && Instant::now() >= next_expiration_scan
        {
            if template.parametrizer.is_none()
                && let Some(branch_ttl) = template.branch_ttl
            {
                begin_expiry(
                    &restore_context,
                    &template,
                    now,
                    branch_ttl,
                    &mut instances,
                    &mut steps,
                );
                if let Some(moves) = moves.as_mut() {
                    moves.retain_held(&instances);
                }
            } else if template.parametrizer.is_some() {
                // A holding unit can keep a moved key while the parametrizer's current
                // partition owns its lifetime. That other partition's publication does
                // not wake this unit, so check it on the maintenance cadence too.
                owner_removal_due = true;
            }
            next_expiration_scan = Instant::now() + expiration_scan_interval;
            did_scheduled_work = true;
        }
        if let Some(moves) = moves.as_mut()
            && moves
                .next_retry()
                .is_some_and(|retry_at| Instant::now() >= retry_at)
        {
            moves.retry_due(&runtime_handle, &domain, &template);
            did_scheduled_work = true;
        }
        // A reset offers and confirms the branch lifecycle it changes itself, from its preparation
        // until it is complete, so the unit takes no lifecycle snapshot of its own meanwhile.
        let snapshots_lifecycle =
            pending_restore.is_none() && prepared_reset.is_none() && steps.reset_scope().is_none();
        if snapshots_lifecycle && Instant::now() >= next_lru_snapshot {
            if let Err(error) = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "explicit checkpoint cadence or terminal teardown captures one branch lifecycle \
                 generation; the record path does not invoke it",
                persist_branch_lru_snapshot(
                    &runtime_handle,
                    &domain,
                    &template,
                    &instances,
                    &mut last_persisted_lru_lsm,
                )
            ) {
                warn!(
                    domain = domain.as_str(),
                    processor = processor.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to persist processor branch lru snapshot"
                );
            }
            next_lru_snapshot = Instant::now() + runtime_handle.state_snapshot_interval();
            did_scheduled_work = true;
        }
        if did_scheduled_work {
            continue;
        }

        let maintenance_timeout = if ownership_frozen {
            // A frozen unit does no maintenance. Its freeze's change wakes it to look again.
            None
        } else if restore_attempt.is_some() {
            // The attempt's own progress wakes the task, and nothing else falls due while its
            // restore is pending.
            None
        } else {
            // Only maintenance the unit can do now falls due. A due wake comes before the unit's
            // input, so a deadline it could not act on would keep it from taking any. The end of a
            // build, a step, a reset or the unit wakes the task for the rest: the expiry scan
            // waits for a build, a step that changes single branches or visits every branch, and
            // the unit's end, and the lifecycle snapshot waits for a reset.
            let restore_retry = pending_restore
                .as_ref()
                .map(PendingProcessorBranchRestore::retry_at);
            let expiry_scan = (pending_restore.is_none()
                && pending_build.is_none()
                && !steps.branch_step_runs()
                && !steps.visits_whole_unit()
                && ending.is_none())
            .then_some(next_expiration_scan);
            let lifecycle_snapshot = snapshots_lifecycle.then_some(next_lru_snapshot);
            let claim_retry = moves.as_ref().and_then(ProcessorPartitionMoves::next_retry);
            [restore_retry, expiry_scan, lifecycle_snapshot, claim_retry]
                .into_iter()
                .flatten()
                .min()
                .map(|due| {
                    due.checked_duration_since(Instant::now())
                        .unwrap_or(Duration::ZERO)
                })
        };
        let wake = match maintenance_timeout {
            Some(timeout) => match RuntimeWake::after(timeout) {
                Ok(wake) => wake,
                Err(error) => {
                    runtime_handle.events().report_error(format!(
                        "processor '{}' in domain '{}' could not schedule its next maintenance \
                         scan: {error:#}",
                        processor.as_str(),
                        domain.as_str(),
                    ));
                    break;
                }
            },
            None => RuntimeWake::never(),
        };
        // A pending restore keeps new input in the relays. A handover captures a finite cut of
        // that input and waits to drain it until the restore has installed its branches. A unit
        // whose parked input fills its bound also pauses input, as do steps that hold input back
        // and due evictions to the branch limit.
        let restoring = pending_restore.is_some();
        let parked_full = match moves.as_ref() {
            Some(moves) => moves.is_full(),
            None => false,
        };
        let receive_input = !restoring
            && pending_build.is_none()
            && !parked_full
            && !steps.pauses_input()
            && !eviction_due;
        // While an event waits, or the unit ends, nothing further is taken from the relays or the
        // commands. Dropping the interaction's wait loses nothing: what it collected and every
        // pending command stay in the interaction for its next call.
        let takes_events = waiting.is_none() && ending.is_none();
        let command_drain = |command: &ProcessorNodeCommand| {
            let drain = command.input_drain(restoring);
            #[cfg(feature = "testing")]
            if drain == RelayCommandDrain::Deferred {
                runtime_handle
                    .inner
                    .fault_injection
                    .record_processor_restore_input_drain(&domain, &template.owner.node);
            }
            drain
        };
        let event = match waiting.take() {
            Some(parked) if parked.at != progress => UnitEvent::Resumed(parked.event),
            parked => {
                waiting = parked;
                nervix_primitives::select! {
                    biased;
                    read = reads.recv(), if reads_open => UnitEvent::Read(read),
                    done = steps.next_done(), if !steps.is_idle() && pending_build.is_none() => {
                        UnitEvent::Step(done)
                    }
                    () = until_restore_progresses(&mut restore_attempt),
                        if restore_attempt.is_some() => UnitEvent::Progressed,
                    () = freeze.changed(), if ownership_frozen => UnitEvent::Progressed,
                    () = until_branch_table_change(&mut branch_changes) => UnitEvent::BranchTable,
                    built = until_built(&mut pending_build), if pending_build.is_some() => {
                        UnitEvent::Built(built.map(Box::new))
                    }
                    next = interaction.next_with_command_drain(wake.clone(), receive_input, command_drain),
                        if takes_events => UnitEvent::Relay(next),
                    woke = wake.wait(), if !takes_events => match woke {
                        Ok(()) => UnitEvent::Progressed,
                        Err(error) => {
                            runtime_handle.events().report_error(format!(
                                "processor '{}' in domain '{}' could not wait for its next \
                                 maintenance scan: {error:#}",
                                processor.as_str(),
                                domain.as_str(),
                            ));
                            break;
                        }
                    },
                }
            }
        };
        let taken = match event {
            UnitEvent::Read(Some(ProcessorUnitRead::SelectStateBranches {
                selection,
                response,
            })) => {
                SelectedStateBranches::answer(
                    response,
                    &instances,
                    selection,
                    pending_restore.is_some(),
                );
                continue;
            }
            UnitEvent::Read(None) => {
                reads_open = false;
                continue;
            }
            // The runtime ended the step's task as it shut down, and ends this one with it.
            UnitEvent::Step(None) => continue,
            UnitEvent::Step(Some(done)) => {
                progress = progress
                    .checked_add(1)
                    .assured("a unit ends fewer than 2^64 steps and builds over its lifetime");
                match done {
                    StepDone::Checkpointed(checkpointed) => {
                        finish_checkpoint(&instances, checkpointed);
                    }
                    StepDone::Prepared(prepared) => {
                        let reset_context = ProcessorWasmStateResetContext::new(
                            &runtime_handle,
                            &domain,
                            &template,
                        );
                        let end = reset_context
                            .finish_prepare(&mut instances, &mut prepared_reset, prepared)
                            .await;
                        reset_context
                            .apply_preparation_end(
                                &mut instances,
                                &mut steps,
                                &mut last_persisted_lru_lsm,
                                &mut prepared_reset,
                                &mut reset_fence,
                                end,
                            )
                            .await;
                    }
                    StepDone::Confirmed(confirmed) => {
                        ProcessorWasmStateResetContext::finish_commit(
                            &mut prepared_reset,
                            confirmed,
                        );
                    }
                    StepDone::Released(released) => {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a holder releases each key it holds outside its partition once per \
                             claim",
                            finish_release(&mut instances, released)
                        );
                    }
                    StepDone::Forgotten(forgotten) => {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a holder forgets each key it holds outside its partition once per \
                             claim",
                            finish_forget(&restore_context, &template, &mut instances, forgotten)
                        );
                    }
                    StepDone::Stopped(stopped) => {
                        finish_branch_stops(&restore_context, &template, &mut instances, stopped);
                    }
                }
                if let Some(moves) = moves.as_mut() {
                    moves.retain_held(&instances);
                }
                continue;
            }
            UnitEvent::Progressed => continue,
            UnitEvent::BranchTable => {
                owner_removal_due = true;
                continue;
            }
            UnitEvent::Built(built) => {
                progress = progress
                    .checked_add(1)
                    .assured("a unit ends fewer than 2^64 steps and builds over its lifetime");
                let pending = pending_build
                    .take()
                    .verified("the build that just ended is the pending one");
                let dispatch = ProcessorNodeDispatchContext {
                    runtime_handle: &runtime_handle,
                    domain: &domain,
                    template: &template,
                    domain_clock: &domain_clock,
                };
                let branches = instances.len();
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a key's first batch installs the branch built for it once",
                    pending.finish(&dispatch, &mut instances, built.map(|built| *built))
                )
                .await;
                // The key's branch, once its build succeeded, may take the unit over its limit.
                if template.parametrizer.is_none() && instances.len() > branches {
                    eviction_due = template.parametrizer.is_none();
                }
                continue;
            }
            UnitEvent::Relay(Err(failure)) => {
                runtime_handle.handle_internal_processor_error_for_acks(
                    &domain,
                    template.owner.node.kind,
                    &processor,
                    &template.general_error_policy,
                    [&failure.acks],
                    &failure.error,
                );
                continue;
            }
            UnitEvent::Relay(Ok(work)) => {
                let (event, work) = work.into_parts();
                WaitingEvent::Relay { event, work }
            }
            UnitEvent::Resumed(waiting_event) => waiting_event,
        };
        // A key's first branch that waits to be built goes on beside the unit's reads, its
        // maintenance and its running steps. Every other event follows it, in the order it
        // arrived: input a drain delivers, and every command that drains input, changes the unit's
        // branches or dispatches input.
        if pending_build.is_some() && !taken.goes_beside_a_build() {
            waiting = Some(ParkedEvent {
                at: progress,
                event: taken,
            });
            continue;
        }
        let item = match taken {
            WaitingEvent::Relay {
                event: RelayInteractionEvent::Batch { relay, batch },
                work,
            } => {
                let work = work.verified(
                    "a batch event always carries the quiesce work the interaction recorded for it",
                );
                if pending_restore.is_some() {
                    // A terminal stop can end the restore while a batch is still waiting.
                    // Processing it here would start a new lifetime for an unrestored branch.
                    runtime_handle.handle_internal_processor_error_for_acks(
                        &domain,
                        template.owner.node.kind,
                        &processor,
                        &template.general_error_policy,
                        batch.acks.iter(),
                        &Report::new(ProcessorBranchTaskError::RestorePending),
                    );
                    drop(work);
                    continue;
                }
                UnitItem::Input(ProcessorBranchInput { relay, batch, work })
            }
            WaitingEvent::Relay {
                event: RelayInteractionEvent::Wake,
                ..
            } => continue,
            WaitingEvent::Relay {
                event: RelayInteractionEvent::ForceFlush(completion),
                ..
            } => {
                // The supervisor never registers as a participant; keep the exhaustive arm from
                // stranding an obligation if that ownership changes in the future.
                completion.complete();
                continue;
            }
            WaitingEvent::Relay {
                event: RelayInteractionEvent::Stopped(reason),
                ..
            } => {
                debug!(
                    domain = domain.as_str(),
                    processor = processor.as_str(),
                    ?reason,
                    "processor relay interaction stopped"
                );
                if ending.is_none() {
                    ending = Some(UnitEnding::Stopped);
                }
                continue;
            }
            WaitingEvent::Relay {
                event: RelayInteractionEvent::Command(command),
                ..
            }
            | WaitingEvent::Command(command) => UnitItem::Command(command),
            WaitingEvent::Input(input) => UnitItem::Input(input),
            WaitingEvent::Inputs(inputs) => UnitItem::Inputs(inputs),
        };
        let released = match item {
            UnitItem::Input(input) => {
                let branch = input.batch.key.as_ref().map(BranchKey::fingerprint);
                if reset_fence
                    .as_ref()
                    .is_some_and(|reset| reset.scope().contains(branch.as_ref()))
                {
                    for ack in input.batch.acks.iter() {
                        ack.no_ack("WASM guest-state reset is not ready for this branch");
                    }
                    drop(input.work);
                    continue;
                }
                let admitted = match moves.as_mut() {
                    Some(moves) => {
                        moves.admit(&runtime_handle, &domain, &template, &instances, input)
                    }
                    None => Some(input),
                };
                let Some(input) = admitted else {
                    continue;
                };
                // A step that holds the input back, or an eviction that is due, keeps the batch
                // waiting; so does a step changing the batch's branch.
                if steps.holds_back(&input.batch.key) || eviction_due {
                    waiting = Some(ParkedEvent {
                        at: progress,
                        event: WaitingEvent::Input(input),
                    });
                    continue;
                }
                let branches = instances.len();
                let dispatched = dispatch_processor_node_input_beside_builds(
                    &ProcessorNodeDispatchContext {
                        runtime_handle: &runtime_handle,
                        domain: &domain,
                        template: &template,
                        domain_clock: &domain_clock,
                    },
                    &mut instances,
                    input.relay,
                    input.batch,
                    input.work,
                )
                .await;
                // A batch that began its key's branch may take the unit over its limit.
                if instances.len() > branches {
                    eviction_due = true;
                }
                match dispatched {
                    DispatchedInput::Done => {}
                    DispatchedInput::Building(pending) => pending_build = Some(pending),
                    DispatchedInput::Changing(input) => {
                        waiting = Some(ParkedEvent {
                            at: progress,
                            event: WaitingEvent::Input(input),
                        });
                    }
                }
                continue;
            }
            UnitItem::Inputs(inputs) => inputs,
            UnitItem::Command(command) => match command {
                // The branches the processor has not restored exist only in its lifecycle, so it
                // cannot checkpoint them or reset their guest state yet.
                ProcessorNodeCommand::Checkpoint { response, .. } if pending_restore.is_some() => {
                    response
                        .send(Err(Report::new(
                            OwnershipHandoffError::BranchesUnrestored {
                                kind: template.owner.node.kind,
                                identifier: ModelName::from(&processor),
                            },
                        )))
                        .means_peer_left("processor lifecycle checkpoint requester");
                    continue;
                }
                ProcessorNodeCommand::PrepareWasmStateReset { response, .. }
                    if pending_restore.is_some() =>
                {
                    response
                        .send(Err(Report::new(
                            WasmStateResetRuntimeError::BranchesUnrestored {
                                processor: ModelName::from(&processor),
                            },
                        )))
                        .means_peer_left("WASM state reset preparation requester");
                    continue;
                }
                ProcessorNodeCommand::ApplyWasmStateReset { reset, response }
                    if pending_restore.is_some()
                        && reset.phase() == nervix_models::WasmStateResetPhase::Publishing =>
                {
                    response
                        .send(Err(Report::new(
                            WasmStateResetRuntimeError::BranchesUnrestored {
                                processor: ModelName::from(&processor),
                            },
                        )))
                        .means_peer_left("WASM state reset schedule application requester");
                    continue;
                }
                // A checkpoint visits every branch, so it waits for every running step and for
                // an eviction the branch limit asks for.
                ProcessorNodeCommand::Checkpoint { purpose, response } => {
                    if !steps.is_idle() || eviction_due {
                        waiting = Some(ParkedEvent {
                            at: progress,
                            event: WaitingEvent::Command(ProcessorNodeCommand::Checkpoint {
                                purpose,
                                response,
                            }),
                        });
                        continue;
                    }
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "the explicit checkpoint command captures the retained branch generations",
                        start_checkpoint(
                            &ModelName::from(&processor),
                            &instances,
                            &mut steps,
                            purpose,
                            response
                        )
                    );
                    continue;
                }
                ProcessorNodeCommand::Handoff { response } => {
                    ending = Some(UnitEnding::Handoff(response));
                    continue;
                }
                ProcessorNodeCommand::Discard { response } => {
                    ending = Some(UnitEnding::Discard(response));
                    continue;
                }
                ProcessorNodeCommand::PartitionKey(request) => {
                    let started = nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a claimant's release or forget moves one key's branch out of this unit \
                         once per claim",
                        begin_holder_step(
                            &restore_context,
                            &template,
                            &mut instances,
                            &mut steps,
                            pending_restore.is_some(),
                            &domain_clock,
                            request
                        )
                    );
                    match started {
                        HolderStepStart::Answered => {
                            if let Some(moves) = moves.as_mut() {
                                moves.retain_held(&instances);
                            }
                        }
                        HolderStepStart::Started => {}
                        HolderStepStart::Waits(request) => {
                            waiting = Some(ParkedEvent {
                                at: progress,
                                event: WaitingEvent::Command(ProcessorNodeCommand::PartitionKey(
                                    request,
                                )),
                            });
                        }
                    }
                    continue;
                }
                // A claim's progress and a retired transition change the unit's branches and
                // hand input to them, so they wait for a checkpoint that visits every branch and
                // for a reset that owns some of them.
                ProcessorNodeCommand::PartitionTransitionRetired if steps.unit_step_runs() => {
                    waiting = Some(ParkedEvent {
                        at: progress,
                        event: WaitingEvent::Command(
                            ProcessorNodeCommand::PartitionTransitionRetired,
                        ),
                    });
                    continue;
                }
                ProcessorNodeCommand::PartitionTransitionRetired => {
                    // The leader retires a transition once no unit holds or claims a key outside
                    // its partition, so a claim still in flight finds no state: the input it
                    // parked begins its key here, in arrival order. A claimant still in the
                    // transition elsewhere is told this unit is not ready until it retires too.
                    Arc::make_mut(&mut template).partition_transition = None;
                    // Without claims the supervisor keeps no sender of its own commands, so they
                    // close with its handle as any supervisor's do.
                    claim_reports = None;
                    let Some(mut retired) = moves.take() else {
                        continue;
                    };
                    VecDeque::from(retired.drain_parked())
                }
                ProcessorNodeCommand::PartitionClaim(claim) if steps.unit_step_runs() => {
                    waiting = Some(ParkedEvent {
                        at: progress,
                        event: WaitingEvent::Command(ProcessorNodeCommand::PartitionClaim(claim)),
                    });
                    continue;
                }
                ProcessorNodeCommand::PartitionClaim(claim) => {
                    let Some(moves_in_progress) = moves.as_mut() else {
                        continue;
                    };
                    let ClaimProgressOutcome {
                        mut released,
                        install,
                    } = nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a claim task's report settles one catalog read, claim, forget or build, \
                         and an installed claim starts its key's branch once",
                        moves_in_progress.progress(
                            &restore_context,
                            &template,
                            &mut instances,
                            claim
                        )
                    );
                    // A claim or a confirmed origin that brings a key's state builds the key's
                    // branch as an attempt. It runs alone while it makes progress, as an install
                    // awaited inline did; one that waits for capacity goes on beside the unit's
                    // commands and reports back once built, while the key's input stays parked.
                    if let Some(install) = install {
                        let mut attempt = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "an installed claim builds its key's branch once",
                            install.begin(&restore_context, &template)
                        );
                        let attempted = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "an installed claim builds its key's branch once, and the unit \
                             answers nothing while the build makes progress",
                            attempt.run_until_waiting()
                        )
                        .await;
                        match attempted {
                            AttemptProgress::Ended => {
                                let built = attempt.into_outcome().verified(
                                    "the attempt whose build just ended holds its outcome",
                                );
                                released.extend(nervix_primitives::expect_lint!(
                                    nervix::lifecycle_call,
                                    "an installed claim starts its key's branch once and settles \
                                     its claim",
                                    moves_in_progress.finish_install(
                                        &restore_context,
                                        &template,
                                        &mut instances,
                                        install,
                                        built,
                                    )
                                ));
                            }
                            AttemptProgress::Waiting => {
                                nervix_primitives::expect_lint!(
                                    nervix::lifecycle_call,
                                    "an installed claim whose build waits for capacity continues \
                                     it once, on a task of its own",
                                    moves_in_progress.finish_install_later(install, attempt)
                                );
                            }
                        }
                    }
                    VecDeque::from(released)
                }
                // A reset's preparation and its commit wait for the unit's other step that needs
                // the whole unit or a reset's scope.
                ProcessorNodeCommand::PrepareWasmStateReset {
                    preparation,
                    response,
                } => {
                    let asked = PreparationAsked {
                        preparation,
                        then: AfterPreparation::Answer(response),
                    };
                    if steps.unit_step_runs() {
                        waiting = Some(ParkedEvent {
                            at: progress,
                            event: WaitingEvent::Command(asked.into_command()),
                        });
                        continue;
                    }
                    let reset_context =
                        ProcessorWasmStateResetContext::new(&runtime_handle, &domain, &template);
                    if let Some(command) = reset_context
                        .start_preparation(
                            &mut instances,
                            &mut steps,
                            &mut last_persisted_lru_lsm,
                            &mut prepared_reset,
                            &mut reset_fence,
                            asked,
                        )
                        .await
                    {
                        waiting = Some(ParkedEvent {
                            at: progress,
                            event: WaitingEvent::Command(command),
                        });
                    }
                    continue;
                }
                ProcessorNodeCommand::AbortWasmStateReset { request, response }
                    if steps.unit_step_runs() =>
                {
                    waiting = Some(ParkedEvent {
                        at: progress,
                        event: WaitingEvent::Command(ProcessorNodeCommand::AbortWasmStateReset {
                            request,
                            response,
                        }),
                    });
                    continue;
                }
                ProcessorNodeCommand::AbortWasmStateReset { request, response } => {
                    let result = abort_processor_wasm_state_reset(
                        &runtime_handle,
                        &domain,
                        &template,
                        &mut instances,
                        &request,
                        &mut prepared_reset,
                    )
                    .await;
                    if result.is_ok() {
                        reset_fence = template.wasm_state_reset.clone().filter(|reset| {
                            reset.phase() == nervix_models::WasmStateResetPhase::Publishing
                        });
                    }
                    response
                        .send(result)
                        .means_peer_left("WASM state reset abort requester");
                    continue;
                }
                ProcessorNodeCommand::ApplyWasmStateReset { reset, response }
                    if steps.unit_step_runs() =>
                {
                    waiting = Some(ParkedEvent {
                        at: progress,
                        event: WaitingEvent::Command(ProcessorNodeCommand::ApplyWasmStateReset {
                            reset,
                            response,
                        }),
                    });
                    continue;
                }
                ProcessorNodeCommand::ApplyWasmStateReset { reset, response } => {
                    match reset.phase() {
                        nervix_models::WasmStateResetPhase::Publishing => {
                            reset_fence = Some(reset.clone());
                            let reset_context = ProcessorWasmStateResetContext::new(
                                &runtime_handle,
                                &domain,
                                &template,
                            );
                            let started = reset_context
                                .begin_commit(
                                    &mut instances,
                                    &mut steps,
                                    &mut last_persisted_lru_lsm,
                                    reset,
                                    &mut prepared_reset,
                                    response,
                                )
                                .await;
                            if let CommitStart::Prepare(asked) = started
                                && let Some(command) = reset_context
                                    .start_preparation(
                                        &mut instances,
                                        &mut steps,
                                        &mut last_persisted_lru_lsm,
                                        &mut prepared_reset,
                                        &mut reset_fence,
                                        asked,
                                    )
                                    .await
                            {
                                waiting = Some(ParkedEvent {
                                    at: progress,
                                    event: WaitingEvent::Command(command),
                                });
                            }
                        }
                        nervix_models::WasmStateResetPhase::Ready => {
                            let result = complete_processor_wasm_state_reset(
                                &ModelName::from(&processor),
                                &reset,
                                &mut reset_fence,
                                &mut prepared_reset,
                            );
                            response
                                .send(result)
                                .means_peer_left("WASM state reset schedule application requester");
                        }
                    }
                    continue;
                }
            },
        };
        // Input a claim or a retired transition released runs in the order it was parked. Input
        // whose branch a step changes, or that a step holds back, waits with the rest behind it.
        let mut released = released;
        while let Some(input) = released.pop_front() {
            nervix_primitives::task::consume_budget().await;
            if steps.holds_back(&input.batch.key) || eviction_due {
                released.push_front(input);
                waiting = Some(ParkedEvent {
                    at: progress,
                    event: WaitingEvent::Inputs(released),
                });
                break;
            }
            let branches = instances.len();
            let held = dispatch_processor_node_input(
                ProcessorNodeDispatchContext {
                    runtime_handle: &runtime_handle,
                    domain: &domain,
                    template: &template,
                    domain_clock: &domain_clock,
                },
                &mut instances,
                input.relay,
                input.batch,
                input.work,
            )
            .await;
            // A batch that began its key's branch may take the unit over its limit.
            if template.parametrizer.is_none() && instances.len() > branches {
                eviction_due = true;
            }
            if let Some(input) = held {
                released.push_front(input);
                waiting = Some(ParkedEvent {
                    at: progress,
                    event: WaitingEvent::Inputs(released),
                });
                break;
            }
        }
    }

    let mut handoff_response = None;
    let mut discard_response = None;
    match ending {
        Some(UnitEnding::Handoff(response)) => handoff_response = Some(response),
        Some(UnitEnding::Discard(response)) => discard_response = Some(response),
        Some(UnitEnding::Stopped) | None => {}
    }

    // A drop destroys the unit at once: nothing it took in is processed or published, and every
    // message it holds is released as done. The branches it never restored hold nothing in memory.
    if let Some(response) = discard_response {
        drop(restore_attempt);
        let mut released = entity_drop::DiscardedWorkCounts::default();
        // A key's first batch whose branch still waits to be built ends with the unit, and its
        // build with it.
        if let Some(pending) = pending_build.take() {
            let batch = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the drop that destroys the processor ends its first batch's build once",
                pending.discard()
            );
            released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
        }
        if let Some(moves) = moves.as_mut() {
            for input in moves.drain_parked() {
                released.release_batch(DiscardedWorkKind::UnprocessedMessages, input.batch);
                drop(input.work);
            }
        }
        interaction
            .release_held_input_as_done(DiscardedWorkKind::UnprocessedMessages, &mut released);
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the drop that destroys the processor ends its exact retained branch generations",
            discard_all_processor_branches(
                &runtime_handle,
                &domain,
                &processor,
                template.parametrizer.as_ref(),
                &mut instances,
                &mut released,
            )
        )
        .await;
        response
            .send(released)
            .means_peer_left("processor drop requester");
        return;
    }
    // A key's first batch whose branch still waits to be built is work in motion, so the task's
    // end waits for the build and delivers the batch.
    if let Some(pending) = pending_build.take() {
        let dispatch = ProcessorNodeDispatchContext {
            runtime_handle: &runtime_handle,
            domain: &domain,
            template: &template,
            domain_clock: &domain_clock,
        };
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a key's first batch waits for and installs the branch built for it once",
            pending.complete(&dispatch, &mut instances)
        )
        .await;
    }
    // An attempt still in progress ends here: its build gives up its place in line and drops the
    // branches it built unstarted, so the task's successor, or its next start, restores them.
    drop(restore_attempt);
    if let Some(moves) = moves.as_mut() {
        // Input still waiting for its key's claim cannot be handed over with the key's state,
        // which stays in its holder: it is refused, and its source sends it again.
        for input in moves.drain_parked() {
            for ack in input.batch.acks.iter() {
                ack.no_ack("the processor unit stopped before its key's claim settled");
            }
            drop(input.work);
        }
    }
    if let Err(error) = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "explicit checkpoint cadence or terminal teardown captures one branch lifecycle \
         generation; the record path does not invoke it",
        persist_branch_lru_snapshot(
            &runtime_handle,
            &domain,
            &template,
            &instances,
            &mut last_persisted_lru_lsm,
        )
    ) {
        warn!(
            domain = domain.as_str(),
            processor = processor.as_str(),
            error = %format_args!("{error:#}"),
            "failed to persist final processor branch lru snapshot"
        );
    }
    if let Some(response) = handoff_response {
        let handoffs = match pending_restore {
            // The successor restores the branches this task never installed.
            Some(restore) => restore.into_handoffs(),
            None => {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the ownership transfer transition captures and detaches its retained branch \
                     generations",
                    handoff_all_processor_branches(
                        &runtime_handle,
                        &domain,
                        &processor,
                        template.parametrizer.as_ref(),
                        &mut instances,
                    )
                )
                .await
            }
        };
        response
            .send(handoffs)
            .means_peer_left("processor handoff requester");
    } else {
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "terminal processor teardown ends its exact retained branch generations",
            shutdown_all_processor_branches(
                &runtime_handle,
                &domain,
                &processor,
                template.parametrizer.as_ref(),
                &mut instances,
            )
        )
        .await;
    }
}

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
    /// maintenance wake, or a force-flush the supervisor never takes part in.
    fn goes_beside_a_build(&self) -> bool {
        match self {
            Self::Relay {
                event: RelayInteractionEvent::Wake | RelayInteractionEvent::ForceFlush(_),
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
}

/// What dispatching one batch left to do.
pub(super) enum DispatchedInput {
    /// The batch reached its branch, or was answered.
    Done,
    /// The batch's key had no branch, and the branch's build waits for capacity on a task of its
    /// own. The batch follows the build.
    Building(PendingBranchBuild),
    /// A step of the unit is changing the batch's branch, so the batch waits for the step.
    Changing(ProcessorBranchInput),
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

/// Dispatch one batch to its branch, building the branch when its key has none and waiting for
/// that build however long it waits for capacity, as input that other input follows in order does.
/// Returns the batch when a step of the unit is changing its branch, so that it waits for the step.
pub(super) async fn dispatch_processor_node_input(
    context: ProcessorNodeDispatchContext<'_>,
    instances: &mut ProcessorBranches,
    relay: RelayName,
    batch: RelayRecordBatch,
    dequeued_work: NodeQuiesceWorkGuard,
) -> Option<ProcessorBranchInput> {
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
        DispatchedInput::Changing(input) => Some(input),
    }
}

/// Dispatch one batch to its branch. When the batch's key has no branch, the dispatch builds one,
/// alone while the build makes progress; a build that waits for capacity goes on on a task of its
/// own and comes back with the batch, which follows it.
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
        domain_clock,
    } = *context;
    let key = batch.key.clone();
    // A step running beside the unit is stopping the key's branch or replacing it: the batch waits
    // for the step's outcome, and is dispatched once it has applied.
    if let Some(state) = instances.get(&key)
        && state.is_changing()
    {
        return DispatchedInput::Changing(ProcessorBranchInput {
            relay,
            batch,
            work: dequeued_work,
        });
    }
    // Branch activity is the domain time at which this input was accepted. The supervisor reads it
    // here, after the wait that delivered the batch, so an idle supervisor never records the
    // activity of a live branch at the instant it started waiting.
    let accepted_at = match domain_clock.snapshot() {
        Ok(snapshot) => snapshot.now(),
        Err(error) => {
            runtime_handle.handle_internal_processor_error_for_acks(
                domain,
                template.owner.node.kind,
                &template.owner.node.identifier,
                &template.general_error_policy,
                batch.acks.iter(),
                &error.change_context(ProcessorBranchTaskError::AcceptedInputClock {
                    branch: BranchScope::from(&key),
                }),
            );
            return DispatchedInput::Done;
        }
    };
    let owned_incarnation = if let (Some(parametrizer), Some(branch_key)) =
        (template.parametrizer.as_ref(), key.as_ref())
    {
        let incarnation = loop {
            if let Ok(Some(incarnation)) =
                runtime_handle.entrypoint_branch_incarnation(domain, parametrizer, branch_key)
            {
                break incarnation;
            }
            match runtime_handle
                .refresh_branch_partition_view(domain, parametrizer, branch_key)
                .await
            {
                Ok(()) => match runtime_handle.entrypoint_branch_incarnation(
                    domain,
                    parametrizer,
                    branch_key,
                ) {
                    Ok(Some(incarnation)) => break incarnation,
                    Ok(None) => {
                        // A complete current-owner table says this branch was removed while
                        // its input was in flight. The old lifetime cannot consume it.
                        runtime_handle.handle_internal_processor_error_for_acks(
                            domain,
                            template.owner.node.kind,
                            &template.owner.node.identifier,
                            &template.general_error_policy,
                            batch.acks.iter(),
                            &Report::new(ProcessorBranchTaskError::OwnerDecision {
                                branch: BranchScope::from(&key),
                            }),
                        );
                        return DispatchedInput::Done;
                    }
                    Err(_) => {}
                },
                Err(error) => runtime_handle.events().report_error(format!(
                    "processor branch table refresh in domain '{}' will retry: {error:#}",
                    domain.as_str(),
                )),
            }
            nervix_primitives::time::sleep(runtime_handle.branch_follow_retry_interval()).await;
        };
        Some(incarnation)
    } else {
        None
    };
    if let Some(incarnation) = owned_incarnation {
        if let (Some(parametrizer), Some(branch_key)) =
            (template.parametrizer.as_ref(), key.as_ref())
        {
            loop {
                match runtime_handle
                    .report_branch_activity(
                        domain,
                        parametrizer,
                        branch_key,
                        incarnation,
                        nervix_interconnect::BranchActivitySource::ProcessorInput,
                        accepted_at,
                    )
                    .await
                {
                    Ok(()) => break,
                    Err(error) => {
                        if runtime_handle
                            .refresh_branch_partition_view(domain, parametrizer, branch_key)
                            .await
                            .is_ok()
                            && let Ok(decision) = runtime_handle.entrypoint_branch_incarnation(
                                domain,
                                parametrizer,
                                branch_key,
                            )
                            && decision != Some(incarnation)
                        {
                            runtime_handle.handle_internal_processor_error_for_acks(
                                domain,
                                template.owner.node.kind,
                                &template.owner.node.identifier,
                                &template.general_error_policy,
                                batch.acks.iter(),
                                &error.change_context(ProcessorBranchTaskError::OwnerDecision {
                                    branch: BranchScope::from(&key),
                                }),
                            );
                            return DispatchedInput::Done;
                        }
                        tracing::debug!(
                            domain = domain.as_str(),
                            branch = %BranchScope::from(&key),
                            error = %format_args!("{error:#}"),
                            "processor branch activity will retry after owner handoff"
                        );
                        nervix_primitives::time::sleep(
                            runtime_handle.branch_follow_retry_interval(),
                        )
                        .await;
                    }
                }
            }
        }
        if instances
            .incarnation_of(&key)
            .is_some_and(|stored| stored != incarnation)
            && let Some(slot) = instances.remove(&key)
            && let Some(task) = slot.live()
        {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the partition owner published one removal of this branch incarnation; its \
                 follower task ends once",
                stop_processor_branch_task(
                    domain,
                    &template.owner.node.identifier,
                    &key,
                    task,
                    ProcessorBranchStopMode::Evict,
                    runtime_handle.graceful_task_stop(),
                )
                .await,
            );
        }
    }
    if (key
        .as_ref()
        .is_some_and(|key| key.external_partition().is_some())
        || template
            .partition_transition
            .as_ref()
            .is_some_and(|transition| transition.needs_key_lookup()))
        && instances
            .stored_key(&key)
            .is_some_and(|stored| !BranchKey::same_origin(stored, &key))
    {
        instances.replace_key(key.clone());
    }
    if let Some(state) = instances.touch(&key, accepted_at) {
        deliver_processor_node_input(context, instances, state, key, relay, batch, dequeued_work)
            .await;
        return DispatchedInput::Done;
    }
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
        first.begin_build(runtime_handle, domain, template)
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

impl FirstBatch {
    /// Begin building the batch's branch as an attempt, opening its retained state through an
    /// executor handle that tells the attempt while the build waits for a place or for room.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a key's first batch builds its branch once")
    )]
    fn begin_build(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &Arc<BranchTemplate>,
    ) -> CapacityAttempt<NewBranchBuild> {
        let waits = CapacityWaits::new();
        let opening =
            RetainedStateOpening::ReportingWaits(runtime.executor().reporting_waits_to(&waits));
        let context = ProcessorRuntimeContext::new(runtime.clone(), domain.clone());
        let template = Arc::clone(template);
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
                    &template.general_error_policy,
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
        let task = prepared.start(VecDeque::new());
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
        // A replica installs a branch's checkpoint only once it knows the branch, and a WASM
        // branch acknowledges nothing before its replicas hold its checkpoint. Offering the new
        // branch to them now, rather than on the next lifecycle snapshot, keeps the branch's first
        // checkpoint from waiting on that snapshot.
        if template.owner.node.kind == ModelKind::WasmProcessor
            && let Err(error) =
                publish_branch_lru_snapshot(runtime_handle, domain, template, instances)
        {
            warn!(
                domain = domain.as_str(),
                processor = template.owner.node.identifier.as_str(),
                error = %format_args!("{error:#}"),
                "failed to offer a new processor branch to its replicas"
            );
        }
        deliver_processor_node_input(context, instances, state, key, relay, batch, dequeued_work)
            .await;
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
    relay: RelayName,
    batch: RelayRecordBatch,
    dequeued_work: NodeQuiesceWorkGuard,
) {
    let ProcessorNodeDispatchContext {
        runtime_handle,
        domain,
        template,
        ..
    } = *context;
    let Some(task) = state.live() else {
        // The key was released to the unit its branch's partition count places it in, which
        // receives its input from here on; input that still reaches this unit is refused, and
        // its source sends it again.
        for ack in batch.acks.iter() {
            ack.no_ack("the key moved to the partition its branch's count places it in");
        }
        drop(dequeued_work);
        return;
    };
    let input = ProcessorBranchInput {
        relay,
        batch,
        work: dequeued_work,
    };
    if let Err(mpsc::error::SendError(input)) = task.input.send(input).await {
        runtime_handle.handle_internal_processor_error_for_acks(
            domain,
            template.owner.node.kind,
            &template.owner.node.identifier,
            &template.general_error_policy,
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
        reason = "one concrete processor branch installs its clock, routing and task handles"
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
    Ok(branch.start(pending_materialized))
}

/// A concrete processor branch built from its plan and not started yet.
///
/// Building a branch opens its retained state and can fail; starting it cannot. A restore builds
/// every branch it installs before it starts any, so a failed attempt leaves nothing running.
pub(super) struct PreparedProcessorBranch {
    context: ProcessorRuntimeContext,
    branch: BranchRuntime,
    delivery_lifetime: CancellationToken,
    incarnation: u64,
}

impl PreparedProcessorBranch {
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
            reason = "one concrete processor branch opens its retained state and binds its clock"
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
        if template.owner.node.kind == ModelKind::WindowProcessor
            && let ProcessorBranchLifetime::Appeared = lifetime
        {
            let processor = ModelName::from(&template.owner.node.identifier);
            if let Some(node) = branch.processors.get_mut(&processor) {
                node.reset_window_state();
            }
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
        })
    }

    /// Start the branch's task with the input still pending for it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one concrete processor branch installs its task handles"
        )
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
        } = self;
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
        let task = nervix_primitives::task::spawn(run_processor_branch_task(
            context,
            ProcessorBranchRunIdentity {
                processor,
                incarnation,
            },
            branch,
            input_rx,
            command_rx,
            quiesce_counters,
            snapshot_task,
        ));
        ProcessorBranchTask {
            input: input_tx,
            commands: command_tx,
            delivery_lifetime,
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
        }
    }
}

pub(super) async fn stop_processor_snapshot_task(
    branch: &mut BranchRuntime,
    processor: &ModelName,
    snapshot: &mut ProcessorSnapshotTask,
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
    if let Some(task) = snapshot.task.take()
        && let Err(error) = task.await
    {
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
    mut input: mpsc::Receiver<ProcessorBranchInput>,
    command_rx: mpsc::Receiver<ProcessorBranchCommand>,
    quiesce_counters: Arc<NodeQuiesceCounters>,
    mut snapshot: ProcessorSnapshotTask,
) {
    // Commands are answered beside every event the branch runs (`processor_branch_events`).
    let mut commands = BranchCommands::new(&context, &identity, &branch, command_rx);
    let ProcessorBranchRunIdentity {
        processor,
        incarnation,
    } = identity;
    let ProcessorRuntimeContext {
        runtime_handle,
        domain,
    } = context;
    let mut force_flush = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "branch task startup registers and retains its exact force-flush participant before \
         processing input",
        runtime_handle.force_flush_participant(&domain, quiesce_counters.clone())
    );
    let mut quiesce_gauges = BranchQuiesceGauges::new(quiesce_counters.clone());
    let ownership_freeze = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "this task binds its exact ownership freeze publication before entering its recurring loop",
        OwnershipHandoffFreezeWatch::for_unit(
            &runtime_handle,
            DomainNodeUnitRef::new(branch.owner.node.in_domain(&domain), branch.owner.unit)
        )
    );
    let domain_clock = branch.domain_clock.clone();
    let mut materialized_wait =
        MaterializedStateWait::new(&runtime_handle.inner.materialized_state_changed);
    quiesce_gauges.observe(&branch, &processor);
    let stop_mode;
    let mut handoff_execution_snapshot = None;
    let mut events = HandledEvents::default();
    loop {
        nervix_primitives::task::consume_budget().await;
        // Commands kept for the end of the last event come before every other, in arrival order,
        // and a drop that threw the last event away ends the branch here.
        if commands.keeps_commands()
            && let Some(stop) = commands.answer_kept(&mut branch, events).await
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
                    .next_deadline()
                    .is_some_and(|deadline| deadline <= now))
        {
            beside_commands!(commands, branch, events, now, |node| {
                branch.tick_processor(node, &execution_snapshot)
            });
            quiesce_gauges.observe(&branch, &processor);
            continue;
        }
        // Freeze rechecks are physical, so they stay a plain monotonic sleep. The branch's own
        // deadline is logical and is awaited on the domain clock below. An unfrozen branch with
        // no deadline waits only for its input and commands.
        let awaited_branch_deadline = if ownership_frozen {
            None
        } else {
            branch
                .next_deadline()
                .map(|deadline| domain_clock.deadline_at(deadline))
        };
        let buffer_deadlines = if ownership_frozen {
            Vec::new()
        } else {
            branch.buffer_deadlines()
        };
        let has_buffer_deadlines = !buffer_deadlines.is_empty();
        let has_pending_materialized = branch.processor_has_pending_materialized(&processor);
        nervix_primitives::select! {
            biased;
            command = commands.recv() => {
                match command {
                    Some(ProcessorBranchCommand::Checkpoint { purpose, response }) => {
                        // The loop's next turn runs it, beside further commands.
                        commands.keep_checkpoint(purpose, response);
                    }
                    Some(ProcessorBranchCommand::Inspect { response }) => {
                        let held = commands.held(&mut branch, now);
                        answer_branch_state(response, incarnation, events, held);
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
            snapshot_request = async {
                snapshot.requests
                    .as_mut()
                    .verified("this select branch only runs while the snapshot receiver is present")
                    .recv()
                    .await
            }, if snapshot.requests.is_some() => {
                match snapshot_request {
                    Some(response) => {
                        let result = branch.snapshot_processor_live_state(&processor);
                        response
                            .send(result)
                            .means_peer_left("processor snapshot requester");
                    }
                    None => snapshot.requests = None,
                }
            }
            received = input.recv(), if !ownership_frozen => {
                match received {
                    Some(ProcessorBranchInput { relay, batch, work }) => {
                        let accepting = branch.owner.node.in_domain(&domain);
                        beside_commands!(commands, branch, events, now, |node| {
                            runtime_handle.inner.fault_injection.run_accepted_processor_input(
                                &accepting,
                                branch.accept_processor_input(&processor, node, &relay, batch),
                            )
                        });
                        quiesce_gauges.observe(&branch, &processor);
                        drop(work);
                    }
                    None => {
                        stop_mode = Some(ProcessorBranchStopMode::Detach);
                        break;
                    }
                }
            }
            _ = async {
                nervix_primitives::select! {
                    () = materialized_wait.changed() => {}
                    _ = sleep(runtime_handle.inner.state_replication_poll_interval) => {}
                }
            }, if has_pending_materialized && !ownership_frozen => {
                materialized_wait.register_again();
                beside_commands!(commands, branch, events, now, |node| {
                    branch.retry_processor_parked(node)
                });
                quiesce_gauges.observe(&branch, &processor);
            }
            completion = force_flush.changed(), if !ownership_frozen => {
                let Ok(completion) = completion else {
                    stop_mode = Some(ProcessorBranchStopMode::Detach);
                    break;
                };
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
                    materialized_wait.register_again();
                }
                let now = flush_snapshot.now();
                let flushed = beside_commands!(commands, branch, events, now, |node| {
                    branch.force_flush_processor(node, &flush_snapshot)
                });
                quiesce_gauges.observe(&branch, &processor);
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
    let mut released = finish_queued_input(
        &mut branch,
        &processor,
        &mut input,
        &stop_mode,
        &mut quiesce_gauges,
    )
    .await;
    // A detached and a handed-off branch both finish with nothing accepted left inside them, so both
    // publish through the one finalizing flush below: collected input, guest buffers and route
    // output. Only eviction drops branch-local work, which is its contract.
    let finalization_snapshot = match &stop_mode {
        Some(ProcessorBranchStopMode::Handoff(_)) => Some(handoff_execution_snapshot.verified(
            "the handoff command arm captures the validated domain time for this stop mode",
        )),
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
        Some(ProcessorBranchStopMode::Evict | ProcessorBranchStopMode::Discard(_)) => None,
    };
    if let Some(snapshot) = &finalization_snapshot {
        branch.force_flush(snapshot).await;
    }
    if let Some(ProcessorBranchStopMode::Evict) = &stop_mode {
        branch.evict().await;
    }
    if let Some(ProcessorBranchStopMode::Discard(_)) = &stop_mode {
        branch.release_processor_held_work_as_done(&processor, &mut released);
    }
    stop_processor_snapshot_task(&mut branch, &processor, &mut snapshot).await;
    match stop_mode {
        Some(ProcessorBranchStopMode::Evict) => {
            if let Some(node) = branch.processors.get(&processor) {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the evicted branch and its final writer have ended before exact route \
                     retirement",
                    node.retire_evicted_inferencer_state(&branch.runtime)
                );
            }
        }
        Some(ProcessorBranchStopMode::Handoff(response)) => {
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
    input: &mut mpsc::Receiver<ProcessorBranchInput>,
    stop_mode: &Option<ProcessorBranchStopMode>,
    quiesce_gauges: &mut BranchQuiesceGauges,
) -> entity_drop::DiscardedWorkCounts {
    let mut released = entity_drop::DiscardedWorkCounts::default();
    while let Ok(ProcessorBranchInput { relay, batch, work }) = input.try_recv() {
        if let Some(ProcessorBranchStopMode::Discard(_)) = stop_mode {
            released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
            drop(work);
            continue;
        }
        branch
            .execute_processor_input(processor, &relay, batch)
            .await;
        quiesce_gauges.observe(branch, processor);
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
    if matches!(
        &mode,
        ProcessorBranchStopMode::Evict | ProcessorBranchStopMode::Discard(_)
    ) {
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
            if let Err(error) = task.await
                && !error.is_cancelled()
            {
                warn!(
                    domain = domain.as_str(),
                    processor = processor.as_str(),
                    scope = %BranchScope::from(key),
                    error = %error,
                    "ended processor branch task join failed"
                );
            }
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
        let (response, receiver) = oneshot::channel();
        stop_processor_branch_task(
            domain,
            processor.clone(),
            &key,
            task,
            ProcessorBranchStopMode::Handoff(response),
            runtime.graceful_task_stop(),
        )
        .await;
        if let Ok(handoff) = receiver.await {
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
