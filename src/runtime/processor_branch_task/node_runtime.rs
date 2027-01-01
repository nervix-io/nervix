//! The recurring supervisor of a scheduled processor unit.
//!
//! Layer: data plane.
//!
//! - **Owns.** Taking processor input and commands in order, following branch decisions, and
//!   supervising branch tasks.
//! - **Depends on.** Processor branch state, relay interactions and partition ownership.
//! - **Must not know.** Plexus text, connector protocols or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::{
    reset_backlog::{ResetBacklog, ResetCover, refuse_stopped},
    *,
};
use crate::runtime::{
    branch_lru_state::BranchLruSnapshotError,
    branch_runtime::{handoff_branch_lru_snapshot, save_branch_list},
    lifecycle_offers::LifecycleOffers,
    parametrizer_partition::copy_home::HeldCopy,
    partition_key_offers::PartitionKeyOffers,
};

/// Run one processor unit, whose parts follow the partition its template names.
pub(in crate::runtime) async fn run_processor_node_runtime(
    context: ProcessorRuntimeContext,
    template: BranchTemplate,
    inputs: Vec<(RelayName, RelayRuntimeFanIn)>,
    shutdown_rx: watch::Receiver<bool>,
    channels: ProcessorNodeChannels,
    restored_handoffs: Vec<ProcessorBranchHandoff>,
    expiration_scan_interval: Duration,
) {
    let parts = ProcessorParts::new(&context.runtime_handle, &context.domain, &template);
    run_processor_unit(
        context,
        ProcessorUnitStart { template, parts },
        inputs,
        shutdown_rx,
        channels,
        restored_handoffs,
        expiration_scan_interval,
    )
    .await;
}

/// What a processor unit starts from: its template, and the parts through which it reaches the
/// parts of its branches.
pub(in crate::runtime) struct ProcessorUnitStart {
    pub(in crate::runtime) template: BranchTemplate,
    pub(in crate::runtime) parts: ProcessorParts,
}

/// The syncs that asked the unit to save what its branches keep and have no answer yet. The unit
/// answers them together, once it holds every branch it restores and no reset of guest state
/// changes its branches. A unit that ends drops them, which tells each sync to look the unit up
/// again.
#[derive(Default)]
struct AskedBranchSyncs {
    responses: Vec<BranchSavesResponse>,
}

impl AskedBranchSyncs {
    /// Keep `response` until the unit can answer it. A sync that has ended meanwhile needs none.
    fn keep(&mut self, response: BranchSavesResponse) {
        self.responses.retain(|waiting| !waiting.is_closed());
        self.responses.push(response);
    }

    fn is_empty(&self) -> bool {
        self.responses.is_empty()
    }

    /// Save the branch list of `parts` once for every waiting sync, then ask the writers of every
    /// branch it names for a save on behalf of each. Answers whether the list was saved.
    ///
    /// The unit's loop starts and stops its branches, so the writers that take part at this moment
    /// are the writers of exactly the branches the saved list names, and of those that are ending.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a sync has the unit save its branch list and ask its branches once"
        )
    )]
    fn answer(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        parts: &ProcessorParts,
        last_persisted_lsm: &mut u64,
    ) -> bool {
        let mut saved = false;
        for response in self.responses.drain(..) {
            if response.is_closed() {
                continue;
            }
            let list = save_branch_list(
                &context.runtime_handle,
                &context.domain,
                template,
                parts,
                last_persisted_lsm,
            );
            saved |= list.is_ok();
            response
                .send(list.map(|()| context.saves.ask()))
                .means_peer_left("processor branch save requester");
        }
        saved
    }
}

/// An event the unit took that waits for what came before it.
enum WaitingEvent {
    /// An event of the unit's relays or commands, with the quiesce work recorded for it.
    Relay {
        event: RelayInteractionEvent<ProcessorNodeCommand>,
        work: Option<NodeQuiesceWorkGuard>,
    },
    /// A batch for one branch, which the unit took from its relays already.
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
    /// The owners of the lists that decide about the branches the unit restored answered, so the
    /// unit may compare those branches with the lists again.
    ListsConfirmed,
    /// The save of the unit's lifecycle that its installed claims wait for ended, or the runtime
    /// ended its task as it shut down.
    LifecycleSaved(Option<LifecycleSaveEnd>),
    /// The unit has to look for the gate of the WASM state reset that reached it: it has not yet, or
    /// the gate it found opened. Or it has to empty, and waits for no reset any more.
    ResetGate,
    /// A claim report that waited for a WASM state reset can go on.
    DueClaim,
    /// Input that waited for a WASM state reset can run.
    DueInput,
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

/// Where an ending unit stores its lifecycle, and what its placement already holds of it.
struct FinalLifecycle {
    /// The placement the unit began under, when a handoff ends it. The lifecycle stays there for a
    /// rollback, and goes to the placement the unit has now when that is another one.
    handed_over_from: Option<RuntimeStatePlacement>,
    last_persisted_lru_lsm: u64,
}

impl FinalLifecycle {
    /// Stores the lifecycle `live_branches` form, or, for a unit that ends before it restored its
    /// branches, leaves the one it began from to its successor.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit stores the lifecycle it leaves as it ends, and once more before it \
                      settles the claims that wait for one"
        )
    )]
    fn store(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        live_branches: Option<&ProcessorParts>,
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        let runtime = &context.runtime_handle;
        if let Some(previous) = &self.handed_over_from
            && let Ok(placement) = branch_lru_placement(runtime, &context.domain, template)
            && *previous != placement
        {
            return handoff_branch_lru_snapshot(
                runtime,
                template,
                previous.clone(),
                placement,
                live_branches,
            );
        }
        let Some(parts) = live_branches else {
            return Ok(());
        };
        persist_branch_lru_snapshot(
            runtime,
            &context.domain,
            template,
            parts,
            &mut self.last_persisted_lru_lsm,
        )
    }
}

/// Refuses input whose key's claim did not settle before its unit ended: its source sends it again.
fn refuse_unsettled_input(input: ProcessorBranchInput) {
    input.return_to_source("the processor unit stopped before its key's claim settled");
}

/// Rests timed branches (`WindowProcessor` / `WasmProcessor`) whose own partition gave their key
/// away during a partition transition, prompts the new partition's unit to claim them right away,
/// and un-rests any branch whose own partition holds its incarnation again.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "updates per-branch rest and starts at most one deduplicated prompt handover per \
                  moved timed branch when the own partition table updates during a partition \
                  transition"
    )
)]
fn sync_moved_timed_branches(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    parts: &ProcessorParts,
    mut moves: Option<&mut ProcessorPartitionMoves>,
) {
    if !template.owner.node.kind.starts_results_in_time() {
        return;
    }
    let Some(transition) = template.partition_transition.as_ref() else {
        return;
    };
    if !transition.needs_key_lookup() {
        return;
    }
    let read = parts.read();
    let node = parts.node();
    for held in read.held(node) {
        let (Some(key), Some(branch)) = (held.key.as_ref(), held.slot.live()) else {
            continue;
        };
        match context.runtime_handle.own_partition_holds_branch(
            &context.domain,
            transition,
            key,
            held.incarnation,
        ) {
            Some(true) => branch.set_resting(false),
            Some(false) => {
                branch.set_resting(true);
                let may_be_elsewhere = context.runtime_handle.own_partition_is_giving_away(
                    &context.domain,
                    transition,
                    key,
                    held.incarnation,
                ) || context
                    .runtime_handle
                    .copy_home(
                        &context.domain,
                        transition,
                        key,
                        HeldCopy::Branch(held.incarnation),
                    )
                    .may_be_elsewhere()
                    || context.runtime_handle.has_remote_dispatcher();
                if may_be_elsewhere
                    && let Some(moves) = moves.as_deref_mut()
                    && branch.try_begin_prompt_handover()
                {
                    moves.prompt_handover_timed_branch(context, key.clone(), held.incarnation);
                }
            }
            None => {}
        }
    }
}

/// Run one processor unit from `start`.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the installed processor supervisor dispatches every batch and maintenance poll"
    )
)]
pub(in crate::runtime) async fn run_processor_unit(
    context: ProcessorRuntimeContext,
    start: ProcessorUnitStart,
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
        restore: restore_state,
    } = channels;
    let ProcessorRuntimeContext {
        runtime_handle,
        domain,
        course,
        saves,
        tenure,
    } = context;
    let ProcessorUnitStart {
        template,
        mut parts,
    } = start;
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
    let unit = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(
            domain.clone(),
            template.owner.node.kind,
            ModelName::from(&processor),
        ),
        template.owner.unit,
    );
    let ownership_freeze = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "this task binds its exact ownership freeze publication before entering its recurring loop",
        OwnershipHandoffFreezeWatch::for_unit(&runtime_handle, unit.clone())
    );
    if template.parametrizer.is_none() {
        runtime_handle.register_branch_lifecycle_metrics(&domain, None);
    }
    let mut last_persisted_lru_lsm = 0;
    let initial_lru_placement = branch_lru_placement(&runtime_handle, &domain, &template);
    // The task restores its branches before it takes any input. Until one attempt installs every
    // branch, its input stays queued in its relays, so no record starts a new lifetime for a branch
    // the restore would resume. An attempt that makes progress keeps every command waiting behind
    // it; one that waits for a CPU permit, or for room in a memory class, keeps
    // its place in line while the task answers its commands as unrestored.
    // Every branch this unit starts reads the unit's own publications, whether a restore, a first
    // batch, a claimed key or a reset of its guest's state starts it: what becomes of the unit, and
    // whether anybody goes on from its state.
    let restore_context = ProcessorRuntimeContext {
        runtime_handle: runtime_handle.clone(),
        domain: domain.clone(),
        course,
        saves,
        tenure,
    };
    let mut pending_restore = Some(PendingProcessorBranchRestore::new(restored_handoffs));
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
    // The dispatch of a batch waits for the partition's owner outside the interaction, and the stop
    // ends that wait too.
    let stop = shutdown_rx.clone();
    let mut interaction = RelayInteraction::with_commands(
        interaction_inputs,
        shutdown_rx,
        // Branch tasks own processor state and output buffers, so they remain the force-flush
        // participants. The supervisor only drains and dispatches relay input.
        None,
        Some(quiesce_counters.clone()),
        command_rx,
    )
    .verified("the registry validated these processor inputs before the node was started");
    let mut next_expiration_scan = Instant::now() + expiration_scan_interval;
    let mut next_lru_snapshot = Instant::now() + runtime_handle.state_snapshot_interval();
    let mut reset_fence = WasmStateResetFence::of_published(template.wasm_state_reset.as_ref());
    let mut prepared_reset = None::<PreparedWasmStateReset>;
    // The input and the claim reports of the keys a reset covers, which wait for the reset.
    let mut reset_backlog = ResetBacklog::default();
    let mut moves = None::<ProcessorPartitionMoves>;
    // The offers of the keys the unit holds outside its partition, while it has moves.
    let mut key_offers = None::<PartitionKeyOffers>;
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
    let mut owner_removal_due = false;
    // Whether the unit brought windows back from running copies, or a reorderer's or a correlator's
    // branches back with what theirs held, and has yet to compare those branches with its
    // partition's list. A node recovers that list apart from the copies, so the list can lack a
    // branch whose copy came back, and the unit ends that branch.
    let mut copies_await_list = false;
    // The branches the unit ended because the partition lost them, until it reports them.
    let mut lost_branches = LostBranches::default();
    // Whether the lists this node knows may decide about the branches the unit restored. Until
    // their owners confirmed them the unit ends no branch by them.
    let mut confirmation = ListConfirmation::without_restored_branches();
    let mut reads_open = true;
    // The branches a statement looks for, kept while one of them is still being restored, built,
    // claimed or changed. Only this loop ends such a phase, and each time it does it takes another
    // turn.
    let mut locating = None::<BranchLookup>;
    // The offers of the unit's lifecycle that its new branches ask for. An unparametrized processor
    // offers its one branch as that is installed instead.
    let mut lifecycle_offers = LifecycleOffers::new();
    let mut asked_syncs = AskedBranchSyncs::default();
    // The save of the unit's lifecycle that its installed claims and its forgets wait for, beside
    // this loop.
    let mut claimed_lifecycle_save = ClaimedLifecycleSave::default();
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
        // Every command and step that changes what a reset covers ends its turn, so this turn reads
        // it once.
        let reset_cover = ResetCover::of(&steps, prepared_reset.as_ref(), reset_fence.as_ref());
        if reset_backlog.follow(reset_cover) {
            if let Some(moves) = moves.as_mut() {
                moves.follow_reset(reset_cover.replaced());
            }
            // The unit kept every branch the reset was changing, whatever its partition decided
            // about the branch meanwhile.
            if reset_cover.replaced().is_none() {
                owner_removal_due = true;
            }
        }
        // A stop, a handoff or a drop is taken once every step it waits for has ended. A stop and a
        // handoff also follow the input that a reset let go of, which is work in motion.
        let ends_now = match &ending {
            Some(UnitEnding::Stopped | UnitEnding::Handoff(_)) => !reset_backlog.input_is_due(),
            Some(UnitEnding::Discard(_)) => true,
            None => false,
        };
        if ends_now && steps.is_idle() && waiting.is_none() {
            break;
        }
        // A unit that is ending finds no branch for a statement: its branches end with it, some of
        // them before it does. The statement sees its lookup dropped and waits for the unit's end.
        if let Some(lookup) = locating.take()
            && ending.is_none()
        {
            locating = lookup.advance(&mut UnitBranches {
                runtime: &runtime_handle,
                domain: &domain,
                template: &template,
                parts: &parts,
                restoring: pending_restore.is_some(),
                building: pending_build.as_ref().map(|pending| &pending.first.key),
                confirmation: &confirmation,
                moves: moves.as_mut(),
            });
        }
        let mut did_scheduled_work = false;
        if let Some(restore) = pending_restore.as_mut()
            && restore_attempt.is_none()
            && restore.attempt_due()
        {
            restore_attempt = Some(nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the processor task begins an attempt to restore its branch lifetimes at start \
                 and again only once what a failed attempt waited for arrived",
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
                 input, and a failed attempt waits for what can end its cause",
                restore.finish(
                    attempt,
                    &restore_context,
                    &template,
                    &mut parts,
                    &mut last_persisted_lru_lsm,
                )
            );
            match installed {
                Ok(restored) => {
                    pending_restore = None;
                    confirmation = restored.confirmation;
                    restore_state.send_replace(UnitRestore::Finished);
                    let restored_lifecycle = parts.version();
                    if restored.copies_await_list && template.parametrizer.is_some() {
                        copies_await_list = true;
                        owner_removal_due = true;
                    }
                    if let (Some(transition), Some(reports)) =
                        (template.partition_transition.clone(), claim_reports.clone())
                    {
                        // The template resolves only the relays the unit writes to, never the one
                        // it reads, so a unit parks one batch of keys it still locates or claims,
                        // and one more of keys whose installed claims wait for a stored lifecycle.
                        let capacity = match template.relays.get(&template.root_relay) {
                            Some(relay) => relay.services.owner_capacity(),
                            None => 1,
                        };
                        let offered = transition.clone();
                        let begun = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a unit in a partition transition begins its moves once, after its \
                             restore installed its branches",
                            ProcessorPartitionMoves::begin(
                                &runtime_handle,
                                &domain,
                                &template,
                                transition,
                                &mut parts,
                                reports,
                                capacity,
                            )
                        );
                        // The holder of a key the unit had claimed may not have heard that it can
                        // forget the key. The unit tells it once its partition's table names the
                        // branch here, which this comparison finds out. A unit that restored
                        // misplaced branches resting for a takeover check (or timed misplaced
                        // branches during a transition) also runs this comparison at once so
                        // unclaimed keys wake and moved timed keys hand over without waiting for a
                        // record.
                        if begun.may_owe_forgets()
                            || restored.has_resting_misplaced
                            || (template.owner.node.kind.starts_results_in_time()
                                && template
                                    .partition_transition
                                    .as_ref()
                                    .is_some_and(|transition| transition.needs_key_lookup())
                                && begun.holds_misplaced())
                        {
                            owner_removal_due = true;
                        }
                        if begun.holds_misplaced() {
                            key_offers = Some(nervix_primitives::expect_lint!(
                                nervix::lifecycle_call,
                                "a unit in a partition transition begins its offers once, with \
                                 its moves",
                                PartitionKeyOffers::begin(
                                    &runtime_handle,
                                    &domain,
                                    template.owner.node.clone(),
                                    offered,
                                    template.branch_ttl,
                                )
                            ));
                        }
                        moves = Some(begun);
                    }
                    // The replicas read the restored lifecycle themselves as they start. They have
                    // to be told of one that the unit's moves gave a revision of its own, and at
                    // once, because theirs can name a copy that a branch no longer goes on from.
                    if parts.version() == restored_lifecycle {
                        lifecycle_offers.resumed(parts.appearances());
                    }
                }
                Err(error) => {
                    if restore.has_failed() {
                        // Nothing this node announces ends the failure, so it fails the same way
                        // however often it is tried.
                        tracing::error!(
                            domain = domain.as_str(),
                            processor = processor.as_str(),
                            error = %format_args!("{error:#}"),
                            "failed to restore processor branches; this node makes no further \
                             attempt, and their input waits until the processor moves or this \
                             node restarts"
                        );
                    } else {
                        debug!(
                            domain = domain.as_str(),
                            processor = processor.as_str(),
                            error = %format_args!("{error:#}"),
                            "processor branches wait to restore until what they read arrives on \
                             this node"
                        );
                    }
                }
            }
            did_scheduled_work = true;
        }
        // Each branch the partition created gets this unit's part at once, as a step beside the
        // loop. A reset owns the branches of its scope until it completes, and a frozen unit changes
        // nothing, so what the partition decides meanwhile is followed afterwards. A unit that
        // restored branches follows its list only once the list's owner confirmed it: this node may
        // have been out of reach, and its list may still name branches the owner ended. A batch
        // that reaches a branch meanwhile builds the branch's part as it comes.
        if let Some(now) = now
            && pending_restore.is_none()
            && pending_build.is_none()
            && ending.is_none()
            && !ownership_frozen
            && !steps.unit_step_runs()
            && prepared_reset.is_none()
            && reset_fence.is_none()
            && confirmation.own_list_decides()
            && let Some(decisions) = parts.take_decisions()
        {
            let pass = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "each branch the partition creates instantiates the unit's part once",
                decisions.instantiate(restore_context.clone(), Arc::clone(&template), now)
            );
            steps.start_unit_step(
                StepReach::Creating,
                async move { StepDone::Created(pass.await) },
            );
            did_scheduled_work = true;
        }
        if owner_removal_due
            && pending_restore.is_none()
            && pending_build.is_none()
            && !steps.branch_step_runs()
            && !steps.visits_whole_unit()
        {
            // A list that lacks a branch the unit restored may only be behind: this node was out of
            // reach as the branch began. Until its owner confirmed it the unit compares nothing, and
            // its branches keep what they hold. Whatever confirms it makes the comparison due again.
            if let Some(parametrizer) = template.parametrizer.as_ref()
                && confirmation.own_list_decides()
            {
                // For timed processors in a partition transition, rest any branch whose own
                // partition already gave it away and prompt the new partition to claim it right
                // away, before comparing stale entries.
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a moved timed branch is rested and prompted for handover once per partition \
                     transition when the own partition table updates",
                    sync_moved_timed_branches(&restore_context, &template, &parts, moves.as_mut())
                );
                let read = parts.read();
                let node = parts.node().clone();
                let lists = UnitBranchLists::new(
                    &runtime_handle,
                    &domain,
                    parametrizer,
                    template.partition_transition.as_ref(),
                    &confirmation,
                );
                // Whether this node knew, for every branch, the table that decides about it.
                let mut every_branch_compared = true;
                let stale = read.held(&node).filter_map(|held| {
                    let key = held.key;
                    match lists.find(&key, held.incarnation) {
                        ListedLifetime::Named => return None,
                        ListedLifetime::Unknown => {
                            every_branch_compared = false;
                            return None;
                        }
                        ListedLifetime::Unnamed => {}
                    }
                    // While a claim waits for its stored lifecycle, none of its key's input ran
                    // yet, and ending its branch would lose the state it brought. Likewise, while a
                    // prompt handover for a moved timed branch is actively refreshing follower
                    // tables and handing off to its new partition, keep the branch alive until the
                    // handover settles; an explicit replacement (`HeldInput::Replacing`) still
                    // stops the old incarnation directly.
                    if moves
                        .as_ref()
                        .is_some_and(|moves| moves.holds_input_of(&key))
                        || held
                            .slot
                            .live()
                            .is_some_and(ProcessorBranchTask::has_prompt_handover)
                    {
                        return None;
                    }
                    Some(key)
                });
                lost_branches.add(begin_owner_removals(
                    &restore_context,
                    &template,
                    stale,
                    &mut parts,
                    &mut steps,
                ));
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a unit reports the branches its partition lost once, after it compared its \
                     own with the partition's list",
                    lost_branches.report(&restore_context, &template)
                );
                // A branch that holds back the rows it continued with learns here that the list
                // names it, and passes them on.
                let branches_wait = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a unit tells the branches its restore brought back what its partition's list \
                     says when the list changes and at its maintenance cadence",
                    lists.confirm(&parts)
                );
                if copies_await_list {
                    copies_await_list = !every_branch_compared || branches_wait;
                }
                if let Some(moves) = moves.as_mut() {
                    moves.retain_held(&parts);
                    moves.settle_owed_forgets(&runtime_handle, &domain, &mut parts, &confirmation);
                    if confirmation.every_list_decides() {
                        moves.check_resting_misplaced(
                            &runtime_handle,
                            &domain,
                            &template,
                            &parts,
                            &lists,
                        );
                    }
                }
            }
            owner_removal_due = false;
            did_scheduled_work = true;
        }
        // A holding unit can keep a moved key while the parametrizer's current partition owns its
        // lifetime. That other partition's publication does not wake this unit, so the unit checks
        // what it holds on the maintenance cadence too.
        if let Some(now) = now
            && template.parametrizer.is_some()
            && pending_restore.is_none()
            && pending_build.is_none()
            && !steps.branch_step_runs()
            && !steps.visits_whole_unit()
            && ending.is_none()
            && !ownership_frozen
            && Instant::now() >= next_expiration_scan
        {
            owner_removal_due = true;
            if let Some(offers) = key_offers.as_mut() {
                offers.scanned(now);
            }
            next_expiration_scan = Instant::now() + expiration_scan_interval;
            did_scheduled_work = true;
        }
        let snapshots_lifecycle = pending_restore.is_none();
        if snapshots_lifecycle && Instant::now() >= next_lru_snapshot {
            match nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "explicit checkpoint cadence or terminal teardown captures one branch lifecycle \
                 generation; the record path does not invoke it",
                persist_branch_lru_snapshot(
                    &runtime_handle,
                    &domain,
                    &template,
                    &parts,
                    &mut last_persisted_lru_lsm,
                )
            ) {
                Ok(()) => lifecycle_offers.published(
                    parts.appearances(),
                    *runtime_handle.inner.state_publication_interval.value(),
                ),
                Err(error) => warn!(
                    domain = domain.as_str(),
                    processor = processor.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to persist processor branch lru snapshot"
                ),
            }
            next_lru_snapshot = Instant::now() + runtime_handle.state_snapshot_interval();
            did_scheduled_work = true;
        }
        if snapshots_lifecycle
            && prepared_reset.is_none()
            && steps.reset_scope().is_none()
            && !asked_syncs.is_empty()
        {
            let saved = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a sync has the unit save its branch list and ask its branches once; the record \
                 path does not invoke it",
                asked_syncs.answer(
                    &restore_context,
                    &template,
                    &parts,
                    &mut last_persisted_lru_lsm,
                )
            );
            if saved {
                lifecycle_offers.published(
                    parts.appearances(),
                    *runtime_handle.inner.state_publication_interval.value(),
                );
            }
            did_scheduled_work = true;
        }
        if snapshots_lifecycle
            && nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "branches that appeared share one stored offer of their unit's lifecycle every \
                 publication interval; a batch of a branch the unit holds owes none",
                lifecycle_offers.offer_due(
                    &runtime_handle,
                    &domain,
                    &template,
                    &parts,
                    &mut last_persisted_lru_lsm,
                )
            )
        {
            did_scheduled_work = true;
        }
        // Whatever stored the lifecycle settles the installed claims it names and confirms the
        // forgets of keys it no longer names. Those that came since the last save for them ask for
        // another. Each save above has the unit's replicas offered what it stored.
        if let Some(moves) = moves.as_mut() {
            moves.observe_freeze(ownership_frozen);
            moves.observe_offered_lifecycle(
                &runtime_handle,
                &domain,
                last_persisted_lru_lsm,
                &parts,
            );
            if snapshots_lifecycle && ending.is_none() {
                moves.store_owed_lifecycle(
                    &mut claimed_lifecycle_save,
                    &restore_context,
                    &template,
                    &parts,
                );
            }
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
            // build, a step or the unit wakes the task for the rest: the expiry scan waits for a
            // build, a step that changes single branches or visits every branch, and the unit's
            // end.
            let expiry_scan = (template.parametrizer.is_some()
                && pending_restore.is_none()
                && pending_build.is_none()
                && !steps.branch_step_runs()
                && !steps.visits_whole_unit()
                && ending.is_none())
            .then_some(next_expiration_scan);
            let lifecycle_snapshot = snapshots_lifecycle.then_some(next_lru_snapshot);
            let lifecycle_offer = if snapshots_lifecycle {
                lifecycle_offers.due()
            } else {
                None
            };
            [expiry_scan, lifecycle_snapshot, lifecycle_offer]
                .into_iter()
                .flatten()
                .min()
                .map(|due| {
                    due.checked_duration_since(Instant::now())
                        .unwrap_or(Duration::ZERO)
                })
        };
        let wake = match maintenance_timeout {
            Some(timeout) => match nervix_primitives::declare_timer!(
                deadline,
                "Wakes the unit when its branch expiry scan, its next lifecycle snapshot or its \
                 next lifecycle offer falls due",
                RuntimeWake::after(timeout)
            ) {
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
        // whose parked input fills its bound also pauses input, as do steps that hold input back,
        // and input that waits for a reset once it fills its own bound. Input that a reset let go
        // of runs before the relays hand on more.
        let restoring = pending_restore.is_some();
        let parked_full = match moves.as_ref() {
            Some(moves) => moves.is_full(),
            None => false,
        };
        let takes_input =
            !restoring && pending_build.is_none() && !parked_full && !steps.pauses_input();
        let receive_input = takes_input && !reset_backlog.pauses_input();
        // While an event waits, or the unit ends, nothing further is taken from the relays or the
        // commands. Dropping the interaction's wait loses nothing: what it collected and every
        // pending command stay in the interaction for its next call.
        let takes_events = waiting.is_none() && ending.is_none();
        let takes_due_claims =
            takes_events && pending_build.is_none() && reset_backlog.claim_is_due();
        // The unit took this input from its relays already, so it runs it before it ends too.
        let takes_due_input =
            waiting.is_none() && (takes_input || ending.is_some()) && reset_backlog.input_is_due();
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
                    () = until_restore_due(&mut pending_restore),
                        if restore_attempt.is_none()
                            && pending_restore.as_ref().is_some_and(|restore| !restore.attempt_due())
                        => UnitEvent::Progressed,
                    () = freeze.changed(), if ownership_frozen => UnitEvent::Progressed,
                    () = parts.changed() => UnitEvent::BranchTable,
                    () = confirmation.progressed(), if !confirmation.is_settled() => {
                        UnitEvent::ListsConfirmed
                    }
                    () = lifecycle_offers.until_replicated(),
                        if lifecycle_offers.awaits_replica() => UnitEvent::Progressed,
                    saved = claimed_lifecycle_save.until_ended(),
                        if claimed_lifecycle_save.runs() => UnitEvent::LifecycleSaved(saved),
                    built = until_built(&mut pending_build), if pending_build.is_some() => {
                        UnitEvent::Built(built.map(Box::new))
                    }
                    () = restore_context.until_it_has_to_empty(),
                        if reset_backlog.watches_gate(reset_cover) => UnitEvent::ResetGate,
                    () = reset_backlog.until_gate_opens(),
                        if reset_backlog.watches_gate(reset_cover) => UnitEvent::ResetGate,
                    () = std::future::ready(()), if takes_due_claims => UnitEvent::DueClaim,
                    next = interaction.next_with_command_drain(wake.clone(), receive_input, command_drain),
                        if takes_events => UnitEvent::Relay(next),
                    // No command waits for the input a reset let go of, as none waits for the
                    // batches that the relays hold.
                    () = std::future::ready(()), if takes_due_input => UnitEvent::DueInput,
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
            UnitEvent::Read(Some(ProcessorUnitRead::ListStateBranches { response })) => {
                SelectedStateBranch::answer_all(response, &parts, pending_restore.is_some());
                continue;
            }
            UnitEvent::Read(Some(ProcessorUnitRead::FindStateBranch { key, response })) => {
                SelectedStateBranch::answer(response, &parts, key, pending_restore.is_some());
                continue;
            }
            UnitEvent::Read(Some(ProcessorUnitRead::LocateBranches(lookup))) => {
                locating = Some(lookup);
                continue;
            }
            UnitEvent::Read(Some(ProcessorUnitRead::CheckTakenOver {
                epoch,
                fingerprint,
                response,
            })) => {
                answer_taken_over_check(
                    TakenOverView {
                        domain: &domain,
                        template: &template,
                        restoring: pending_restore.is_some(),
                        parts: &parts,
                        moves: moves.as_ref(),
                        pending_build: pending_build.as_ref(),
                    },
                    epoch,
                    fingerprint,
                    response,
                );
                continue;
            }
            UnitEvent::Read(Some(ProcessorUnitRead::PartitionOfBranch(question))) => {
                if let Some(moves) = moves.as_ref() {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "the unit asks itself about a key it holds outside its partition at most \
                         twice per expiry scan",
                        question.answer(&runtime_handle, &domain, moves.transition(), &parts)
                    );
                }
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
                        finish_checkpoint(&template, &parts, checkpointed);
                    }
                    StepDone::Prepared(prepared) => {
                        let reset_context =
                            ProcessorWasmStateResetContext::new(&restore_context, &template);
                        let end = reset_context
                            .finish_prepare(&mut parts, &mut prepared_reset, prepared)
                            .await;
                        reset_context
                            .apply_preparation_end(
                                &mut parts,
                                &mut steps,
                                &mut prepared_reset,
                                &mut reset_fence,
                                end,
                            )
                            .await;
                    }
                    StepDone::Recorded(recorded) => {
                        ProcessorWasmStateResetContext::new(&restore_context, &template)
                            .finish_record(&mut parts, &mut prepared_reset, recorded)
                            .await;
                    }
                    StepDone::Released(released) => {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a holder releases each key it holds outside its partition once per \
                             claim",
                            finish_release(&mut parts, released)
                        );
                    }
                    StepDone::Forgotten(forgotten) => {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a holder forgets each key it holds outside its partition once per \
                             claim",
                            finish_forget(
                                &restore_context,
                                &template,
                                &mut parts,
                                moves.as_mut(),
                                forgotten
                            )
                        );
                    }
                    StepDone::Created(followed) => {
                        owner_removal_due |= followed.ended || parts.has_undecided();
                        if let Some(latest) = followed.created {
                            parts.branches_appeared(latest);
                        }
                    }
                    StepDone::Stopped(stopped) => {
                        finish_branch_stops(&restore_context, &template, &mut parts, stopped);
                    }
                }
                if let Some(moves) = moves.as_mut() {
                    moves.retain_held(&parts);
                }
                continue;
            }
            UnitEvent::Progressed => continue,
            // The loop follows what the partition decided as soon as no other step keeps it from it.
            // A reset keeps new branches from beginning until it completes, but not the removal of
            // branches outside its scope.
            UnitEvent::BranchTable => {
                owner_removal_due |= steps.reset_scope().is_some()
                    || prepared_reset.is_some()
                    || reset_fence.is_some()
                    || copies_await_list
                    || !confirmation.is_settled()
                    || parts.has_undecided()
                    || (template.owner.node.kind.starts_results_in_time()
                        && template
                            .partition_transition
                            .as_ref()
                            .is_some_and(|transition| transition.needs_key_lookup()))
                    || moves
                        .as_ref()
                        .is_some_and(ProcessorPartitionMoves::may_owe_forgets);
                continue;
            }
            UnitEvent::ListsConfirmed => {
                // Whatever an owner confirmed makes the comparison of the restored branches due,
                // and lets the unit follow its partition's decisions.
                owner_removal_due = true;
                continue;
            }
            UnitEvent::ResetGate => {
                let Some(scope) = reset_cover.fenced() else {
                    continue;
                };
                // The change that ends the unit waits until the unit holds nothing, and its node
                // goes on with the reset only after that change. So the unit waits for no reset.
                let gate = if restore_context.has_to_empty() {
                    None
                } else {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a unit looks for the gate of the reset that reached it once, and once \
                         more when that gate opens",
                        runtime_handle.wasm_state_reset_gate(&unit, scope)
                    )
                };
                if let Some(gate) = gate {
                    reset_backlog.found_gate(gate);
                    continue;
                }
                for input in reset_backlog.stop_waiting() {
                    refuse_stopped(input);
                }
                if let Some(moves) = moves.as_mut() {
                    for input in moves.take_parked_in(scope, &parts) {
                        refuse_stopped(input);
                    }
                }
                continue;
            }
            UnitEvent::DueClaim => {
                let Some(claim) = reset_backlog.next_claim() else {
                    continue;
                };
                WaitingEvent::Command(ProcessorNodeCommand::PartitionClaim(claim))
            }
            UnitEvent::DueInput => {
                let Some(input) = reset_backlog.next_input() else {
                    continue;
                };
                WaitingEvent::Input(input)
            }
            UnitEvent::LifecycleSaved(saved) => {
                // A save that outlived the unit's moves has no claim or forget left to settle.
                if let Some(moves) = moves.as_mut()
                    && moves.lifecycle_saved(&runtime_handle, &domain, saved, &parts)
                {
                    next_lru_snapshot = Instant::now();
                }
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
                    course: &restore_context.course,
                    saves: &restore_context.saves,
                    stop: &stop,
                    tenure: &restore_context.tenure,
                };
                pending_build = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a key's first batch installs the branch built for it once",
                    pending.finish(&dispatch, &mut parts, built.map(|built| *built))
                )
                .await;
                if let Some(moves) = moves.as_ref() {
                    moves.publish();
                }
                continue;
            }
            UnitEvent::Relay(Err(failure)) => {
                runtime_handle.handle_internal_processor_error_for_acks(
                    &domain,
                    template.owner.node.kind,
                    &processor,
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
                        batch.acks.iter(),
                        &Report::new(ProcessorBranchTaskError::RestorePending),
                    );
                    drop(work);
                    continue;
                }
                let taken = ProcessorBranchInput { relay, batch, work };
                let Some(input) = reset_backlog.line_up(taken) else {
                    continue;
                };
                UnitItem::Input(input)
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
                let Some(input) = reset_backlog.pass(reset_cover, input) else {
                    continue;
                };
                let admitted = match moves.as_mut() {
                    Some(moves) => moves.admit(&runtime_handle, &domain, &template, &parts, input),
                    None => Some(input),
                };
                let Some(input) = admitted else {
                    continue;
                };
                // A step that holds the input back keeps the batch waiting; so does a step
                // changing the batch's branch.
                if steps.pauses_input() {
                    waiting = Some(ParkedEvent {
                        at: progress,
                        event: WaitingEvent::Input(input),
                    });
                    continue;
                }
                let dispatched = dispatch_processor_node_input_beside_builds(
                    &ProcessorNodeDispatchContext {
                        runtime_handle: &runtime_handle,
                        domain: &domain,
                        template: &template,
                        domain_clock: &domain_clock,
                        course: &restore_context.course,
                        saves: &restore_context.saves,
                        stop: &stop,
                        tenure: &restore_context.tenure,
                    },
                    &mut parts,
                    input.relay,
                    input.batch,
                    input.work,
                )
                .await;
                match dispatched {
                    DispatchedInput::Done => {}
                    DispatchedInput::Building(pending) => pending_build = Some(pending),
                    DispatchedInput::Held(held) => {
                        let input = held.park(
                            &restore_context,
                            &template,
                            &mut parts,
                            &mut steps,
                            &mut lost_branches,
                        );
                        owner_removal_due |= lost_branches.await_report();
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
                // A checkpoint visits every branch, so it waits for every running step.
                ProcessorNodeCommand::Checkpoint { purpose, response } => {
                    if !steps.is_idle() {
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
                            &template.owner.node,
                            &parts,
                            &mut steps,
                            &ownership_freeze,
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
                ProcessorNodeCommand::SaveBranches { response } => {
                    asked_syncs.keep(response);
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
                            &mut parts,
                            &mut steps,
                            moves.as_mut(),
                            &domain_clock,
                            request
                        )
                    );
                    match started {
                        // A forgotten key stays published as held until the assigned replicas
                        // confirm the saved removal.
                        HolderStepStart::Answered | HolderStepStart::Started => {}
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
                ProcessorNodeCommand::PartitionForgetReplicated {
                    epoch,
                    revision,
                    held,
                    response,
                } => {
                    let confirmed = match moves.as_mut() {
                        Some(moves)
                            if moves.transition().epoch == epoch
                                && runtime_handle.is_still_held(&held) =>
                        {
                            moves.confirm_forgotten(revision);
                            true
                        }
                        Some(_) | None => false,
                    };
                    response
                        .send(confirmed)
                        .means_peer_left("the claimant stopped waiting for its holder's replicas");
                    continue;
                }
                // A retired transition changes the unit's branches and hands input to them, so it
                // waits for a checkpoint that visits every branch and for a reset that owns some
                // of them.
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
                    let retired = Arc::make_mut(&mut template).partition_transition.take();
                    wake_all_resting_branches(&parts);
                    if retired.is_some() {
                        // The unit's lifecycle named the transition, so it says something else now.
                        parts.set_version(parts.next_lifetime());
                    }
                    {
                        let read = parts.read();
                        let node = parts.node();
                        for held in read.held(node) {
                            if let Some(branch) = held.slot.live() {
                                branch.retire_transition_rest();
                            }
                        }
                    }
                    // Without claims the supervisor keeps no sender of its own commands, so they
                    // close with its handle as any supervisor's do.
                    claim_reports = None;
                    key_offers = None;
                    let Some(mut retired) = moves.take() else {
                        continue;
                    };
                    VecDeque::from(retired.drain_parked())
                }
                // The unit takes no key in while a reset replaces its guest state, whatever the
                // claim brings. The report waits beside the unit's other work until the unit
                // commits or aborts the reset.
                ProcessorNodeCommand::PartitionClaim(claim) if reset_cover.holds_claim(&claim) => {
                    let Some(moves) = moves.as_mut() else {
                        continue;
                    };
                    if let Some(claim) = moves.set_aside(&restore_context, &template, &parts, claim)
                    {
                        reset_backlog.keep_claim(claim);
                    }
                    continue;
                }
                // A claim's progress changes the unit's branches and hands input to them, so it
                // waits for a checkpoint that visits every branch.
                ProcessorNodeCommand::PartitionClaim(claim) if steps.visits_whole_unit() => {
                    // A report that waits holds the unit's input back, so the claim of a key no
                    // input waits for ends instead.
                    let claim = match moves.as_mut() {
                        Some(moves) => nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "an offered claim that reports while a step holds the unit ends once",
                            moves.give_way(&restore_context, &template, &parts, claim)
                        ),
                        None => None,
                    };
                    if let Some(claim) = claim {
                        waiting = Some(ParkedEvent {
                            at: progress,
                            event: WaitingEvent::Command(ProcessorNodeCommand::PartitionClaim(
                                claim,
                            )),
                        });
                    }
                    continue;
                }
                // The unit takes an offered key only while nothing else changes its branches, and
                // as work of its own that every hold of the unit or its domain waits for or keeps
                // from starting. Dropping the offer says that it takes no key now.
                ProcessorNodeCommand::PartitionOffer(offered) => {
                    let undisturbed = pending_build.is_none()
                        && !steps.unit_step_runs()
                        && reset_fence.is_none()
                        && prepared_reset.is_none();
                    if undisturbed
                        && let Some(moves) = moves.as_mut()
                        && let Some(work) = ownership_freeze.begin_own_work(&quiesce_counters)
                        && !domain_clock.holds_intake()
                        && !runtime_handle.gates_unit(&domain, &template.owner)
                    {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a holder offers a key it holds outside its partition at most twice \
                             per expiry scan",
                            moves.take_offer(&restore_context, &template, &parts, offered, work)
                        );
                    }
                    continue;
                }
                // The key's holder keeps input of it waiting until this unit has the branch, so the
                // unit takes the key as it takes one whose input waits here.
                ProcessorNodeCommand::PartitionDemand(demanded) => {
                    if let Some(moves) = moves.as_mut() {
                        moves.take_demand(&restore_context, &template, &parts, demanded);
                    }
                    continue;
                }
                // What a frozen unit holds is captured for its next owner, so a claimed branch waits
                // for the freeze to end. A move that captures this unit asks it to through this loop,
                // after it published the freeze that this turn read.
                ProcessorNodeCommand::PartitionClaim(claim)
                    if ownership_frozen && claim.installs_claimed_key() =>
                {
                    if let Some(moves) = moves.as_ref() {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a claimed branch that arrives at a frozen unit waits once for the \
                             freeze to end",
                            moves.install_once_thawed(ownership_freeze.clone(), claim)
                        );
                    }
                    continue;
                }
                ProcessorNodeCommand::PartitionClaim(claim) => {
                    let Some(moves_in_progress) = moves.as_mut() else {
                        continue;
                    };
                    if matches!(claim, ClaimProgress::PromptHandoverEnded { .. }) {
                        owner_removal_due = true;
                    }
                    // This unit cannot tell any more where the state of the branch is that a
                    // statement looks for. The statement sees its lookup dropped and waits for the
                    // unit's end.
                    if claim.is_given_up() {
                        locating = None;
                    }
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
                            &mut parts,
                            &confirmation,
                            claim
                        )
                    );
                    // A claim or a confirmed origin that brings a key's state builds the key's
                    // branch as an attempt. It runs alone while it makes progress, as an install
                    // awaited inline did; one that waits for capacity goes on beside the unit's
                    // commands and reports back once built, while the key's input stays parked.
                    if let Some(mut install) = install {
                        let installed = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "an installed claim writes its fetched checkpoints only while this \
                             unit owns them",
                            install.install_checkpoints(&restore_context).await
                        );
                        if let Err(error) = installed {
                            tracing::error!(
                                domain = domain.as_str(),
                                processor = template.owner.node.identifier.as_str(),
                                branch = %crate::runtime::BranchScope::from(&Some(install.key().clone())),
                                error = %format_args!("{error:#}"),
                                "partition claim failed for good; the key's input stays parked"
                            );
                            continue;
                        }
                        let offered = install.is_offered();
                        let mut attempt = nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "an installed claim builds its key's branch once",
                            install.begin(&restore_context, &template)
                        );
                        // Input never waits for a build that only an offer asked for.
                        let attempted = if offered {
                            AttemptProgress::Waiting
                        } else {
                            nervix_primitives::expect_lint!(
                                nervix::lifecycle_call,
                                "an installed claim builds its key's branch once, and the unit \
                                 answers nothing while the build makes progress",
                                attempt.run_until_waiting()
                            )
                            .await
                        };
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
                                        &mut parts,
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
                    reset_backlog.reset_arrived();
                    let reset_context =
                        ProcessorWasmStateResetContext::new(&restore_context, &template);
                    if let Some(command) = reset_context
                        .start_preparation(
                            &mut parts,
                            &mut steps,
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
                        &restore_context,
                        &template,
                        &mut parts,
                        &request,
                        &mut prepared_reset,
                    )
                    .await;
                    if result.is_ok() {
                        reset_fence =
                            WasmStateResetFence::of_published(template.wasm_state_reset.as_ref());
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
                            reset_fence = WasmStateResetFence::of_published(Some(&reset));
                            if let Some(moves) = moves.as_mut() {
                                moves.give_up_offered_claims();
                            }
                            let reset_context =
                                ProcessorWasmStateResetContext::new(&restore_context, &template);
                            let started = reset_context
                                .begin_commit(
                                    &mut parts,
                                    &mut steps,
                                    reset,
                                    &mut prepared_reset,
                                    response,
                                )
                                .await;
                            if let CommitStart::Prepare(asked) = started
                                && let Some(command) = reset_context
                                    .start_preparation(
                                        &mut parts,
                                        &mut steps,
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
                                &mut parts,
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
        // Input a claim or a retired transition released runs in the order it was parked, except
        // what a reset covers, which waits for the reset. Input whose branch a step changes, or
        // that a step holds back, waits with the rest behind it.
        let mut released = reset_backlog.pass_released(reset_cover, released);
        while let Some(input) = released.pop_front() {
            nervix_primitives::task::consume_budget().await;
            if steps.pauses_input() {
                released.push_front(input);
                waiting = Some(ParkedEvent {
                    at: progress,
                    event: WaitingEvent::Inputs(released),
                });
                break;
            }
            let held = dispatch_processor_node_input(
                ProcessorNodeDispatchContext {
                    runtime_handle: &runtime_handle,
                    domain: &domain,
                    template: &template,
                    domain_clock: &domain_clock,
                    course: &restore_context.course,
                    saves: &restore_context.saves,
                    stop: &stop,
                    tenure: &restore_context.tenure,
                },
                &mut parts,
                input.relay,
                input.batch,
                input.work,
            )
            .await;
            if let Some(held) = held {
                let input = held.park(
                    &restore_context,
                    &template,
                    &mut parts,
                    &mut steps,
                    &mut lost_branches,
                );
                owner_removal_due |= lost_branches.await_report();
                released.push_front(input);
                waiting = Some(ParkedEvent {
                    at: progress,
                    event: WaitingEvent::Inputs(released),
                });
                break;
            }
        }
    }

    // A batch can have ended a lost branch after the unit compared its branches for the last time.
    nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "a unit that ends reports the branches its partition lost, if it has yet to",
        lost_branches.report(&restore_context, &template)
    );
    // The unit ends, so a sync still waiting here looks it up again where it runs next.
    drop(asked_syncs);
    let mut handoff_response = None;
    let mut discard_response = None;
    match ending {
        Some(UnitEnding::Handoff(response)) => handoff_response = Some(response),
        Some(UnitEnding::Discard(response)) => discard_response = Some(response),
        Some(UnitEnding::Stopped) | None => {}
    }
    // The unit answers no command any more, so it offers no key either.
    drop(key_offers);
    // Nothing of the unit is stored once it has ended, so its end waits for a save that writes.
    let saved = claimed_lifecycle_save.finish().await;
    if let Some(moves) = moves.as_mut() {
        moves.lifecycle_saved(&runtime_handle, &domain, saved, &parts);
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
        for input in reset_backlog.into_input() {
            released.release_batch(DiscardedWorkKind::UnprocessedMessages, input.batch);
            drop(input.work);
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
                &mut parts,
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
            course: &restore_context.course,
            saves: &restore_context.saves,
            stop: &stop,
            tenure: &restore_context.tenure,
        };
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a key's first batch waits for and installs the branch built for it once",
            pending.complete(&dispatch, &mut parts)
        )
        .await;
    }
    // An attempt still in progress ends here: its build gives up its place in line and drops the
    // branches it built unstarted, so the task's successor, or its next start, restores them.
    drop(restore_attempt);
    let mut final_lifecycle = FinalLifecycle {
        handed_over_from: match initial_lru_placement {
            Ok(initial) if handoff_response.is_some() => Some(initial),
            Ok(_) | Err(_) => None,
        },
        last_persisted_lru_lsm,
    };
    if let Some(moves) = moves.as_mut() {
        // The branch of an installed claim runs here, and only the stored lifecycle its input
        // waits for is missing. The unit's end stores one, so that input is delivered with the
        // rest of the unit's work in motion, unless this node's table no longer names the branch.
        if moves.awaits_stored_lifecycle(&parts) {
            let stored = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a unit that ends stores the lifecycle its installed claims wait for once",
                final_lifecycle.store(&restore_context, &template, Some(&parts))
            );
            match stored {
                Ok(()) => {
                    for input in moves.settle_installed(&runtime_handle, &domain, &parts) {
                        nervix_primitives::task::consume_budget().await;
                        let undelivered = deliver_processor_node_input_at_unit_end(
                            ProcessorNodeDispatchContext {
                                runtime_handle: &runtime_handle,
                                domain: &domain,
                                template: &template,
                                domain_clock: &domain_clock,
                                course: &restore_context.course,
                                saves: &restore_context.saves,
                                stop: &stop,
                                tenure: &restore_context.tenure,
                            },
                            &mut parts,
                            input,
                        )
                        .await;
                        if let Some(input) = undelivered {
                            refuse_unsettled_input(input);
                        }
                    }
                }
                Err(error) => warn!(
                    domain = domain.as_str(),
                    processor = processor.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to store the branch lifecycle that names claimed keys as their unit \
                     ended; their input is refused"
                ),
            }
        }
        // Input still waiting for its key's claim cannot be handed over with the key's state,
        // which stays in its holder: it is refused, and its source sends it again.
        for input in moves.drain_parked() {
            refuse_unsettled_input(input);
        }
    }
    // So is input that waits for a reset the unit does not see end: the guest that would take it
    // starts in another unit, or once this one starts again.
    for input in reset_backlog.into_input() {
        input.return_to_source("the processor unit stopped before its WASM state reset was ready");
    }
    let final_lifecycle = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "terminal teardown or a handoff stores the lifecycle the unit leaves once",
        final_lifecycle.store(
            &restore_context,
            &template,
            pending_restore.is_none().then_some(&parts),
        )
    );
    if let Err(error) = final_lifecycle {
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
                // A branch that still holds back the rows it continued with learns here whether
                // its partition lists it, so an order key that ends with this unit releases them.
                if copies_await_list && let Some(parametrizer) = template.parametrizer.as_ref() {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a unit compares the copies its restore brought back with its partition's \
                         list once more before it hands its branches over",
                        UnitBranchLists::new(
                            &runtime_handle,
                            &domain,
                            parametrizer,
                            template.partition_transition.as_ref(),
                            &confirmation,
                        )
                        .confirm(&parts)
                    );
                }
                let mut handoffs = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the ownership transfer transition captures and detaches its retained branch \
                     generations",
                    handoff_all_processor_branches(
                        &runtime_handle,
                        &domain,
                        &processor,
                        template.parametrizer.as_ref(),
                        &mut parts,
                    )
                )
                .await;
                // The branches a reset stopped handed over already. The successor opens the state
                // of the generation in force: the one they ended with, or the fresh one once the
                // reset was published.
                if let Some(prepared) = prepared_reset {
                    handoffs.extend(prepared.into_handoffs());
                }
                handoffs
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
                &mut parts,
            )
        )
        .await;
    }
    nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "terminal processor teardown withdraws any remaining per-branch series of the stopped unit",
        runtime_handle
            .inner
            .metrics
            .remove_processor_unit_branch_series(
                &domain,
                template.owner.node.kind,
                &processor,
                template.owner.unit,
            )
    );
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "ownership transfer checkpoints and detaches branch lifetimes"
    )
)]
async fn handoff_all_processor_branches(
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
    for HeldBranch {
        key, claimed_in, ..
    } in read.held(&node)
    {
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
                    wasm_generation: released.wasm_generation,
                    claimed_in,
                    claimed_copy: released.claimed_copy.clone(),
                    pending_materialized: VecDeque::new(),
                });
                continue;
            }
            // A unit hands its branches over once no step runs, so a changing slot remains only
            // when the runtime ended its step's task as it shut down, and the branch with it, or
            // while a WASM state reset is prepared, which hands over the branches it stopped.
            ProcessorBranchSlot::Changing { .. } => continue,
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
        if let Some(mut handoff) = handoff {
            handoff.claimed_in = claimed_in;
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
async fn discard_all_processor_branches(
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
pub(in crate::runtime) async fn shutdown_all_processor_branches(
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

struct TakenOverView<'a> {
    domain: &'a DomainName,
    template: &'a BranchTemplate,
    restoring: bool,
    parts: &'a ProcessorParts,
    moves: Option<&'a ProcessorPartitionMoves>,
    pending_build: Option<&'a PendingBranchBuild>,
}

/// Answers a moved holding unit's `CheckTakenOver` read immediately from this claimant unit's
/// current state without waiting for lifecycle steps, checkpoints, resets, or input.
fn answer_taken_over_check(
    view: TakenOverView<'_>,
    epoch: PartitionEpochNumber,
    fingerprint: BranchKeyFingerprint,
    response: oneshot::Sender<
        Result<nervix_interconnect::PartitionKeyTakeover, RemoteOperationFailure>,
    >,
) {
    let subject = RemoteOperationSubject::entity(
        view.domain,
        view.template.owner.node.kind,
        ModelName::from(&view.template.owner.node.identifier),
    );
    let Some(moves) = view
        .moves
        .filter(|moves| !view.restoring && moves.epoch() == epoch)
    else {
        response
            .send(Err(RemoteOperationFailure::not_ready(subject)))
            .means_peer_left("partition takeover check requester");
        return;
    };
    let read = view.parts.read();
    let taken = read.held(view.parts.node()).any(|branch| {
        branch
            .key
            .as_ref()
            .is_some_and(|concrete| concrete.fingerprint() == fingerprint)
    });
    let status = if taken {
        nervix_interconnect::PartitionKeyTakeover::Taken
    } else if moves.is_moving_fingerprint(fingerprint)
        || view
            .pending_build
            .is_some_and(|build| build.matches_fingerprint(fingerprint))
    {
        nervix_interconnect::PartitionKeyTakeover::Claiming
    } else {
        nervix_interconnect::PartitionKeyTakeover::Absent
    };
    response
        .send(Ok(status))
        .means_peer_left("partition takeover check requester");
}
