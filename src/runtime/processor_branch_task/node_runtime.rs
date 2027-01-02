//! The recurring supervisor of a scheduled processor unit.
//!
//! Layer: data plane.
//!
//! - **Owns.** Taking a processor unit's commands in order, looking after the batches no branch
//!   reads, following branch decisions, and supervising branch tasks.
//! - **Depends on.** Processor branch state, the unit's relays and partition ownership.
//! - **Must not know.** Plexus text, connector protocols or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::future::poll_fn;

use super::{
    reset_backlog::{RESET_STOPPED, ResetBacklog, ResetCover},
    *,
};
use crate::runtime::{
    branch_lru_state::BranchLruSnapshotError,
    branch_runtime::{handoff_branch_lru_snapshot, save_branch_list},
    lifecycle_offers::LifecycleOffers,
    parametrizer_partition::copy_home::HeldCopy,
    partition_key_offers::PartitionKeyOffers,
};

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

/// What a processor unit starts from: its template, and the parts through which it reaches the
/// parts of its branches.
pub(in crate::runtime) struct ProcessorUnitStart {
    pub(in crate::runtime) template: BranchTemplate,
    pub(in crate::runtime) parts: ProcessorParts,
}

/// The unit's input relays and quiesce counters, prepared synchronously before spawning so drains
/// observe waiting relay inputs before the supervisor task is first polled.
pub(super) struct PreparedUnitRelays {
    quiesce_counters: Arc<NodeQuiesceCounters>,
    relays: Arc<UnitRelays>,
}

impl PreparedUnitRelays {
    pub(super) fn new(
        runtime_handle: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        inputs: Vec<(RelayName, RelayBranchReaders)>,
        shutdown_rx: &watch::Receiver<bool>,
    ) -> Self {
        let quiesce_counters = runtime_handle.unit_quiesce_counters(domain, template.owner.clone());
        let question = template.parametrizer.as_ref().map(|parametrizer| {
            Arc::new(BranchQuestion {
                runtime: runtime_handle.clone(),
                domain: domain.clone(),
                parametrizer: parametrizer.clone(),
                stop: shutdown_rx.clone(),
                partition_transition: template.partition_transition.clone(),
            })
        });
        let relays = Arc::new(UnitRelays::new(inputs, quiesce_counters.clone(), question));
        Self {
            quiesce_counters,
            relays,
        }
    }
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
#[cfg(test)]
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
    inputs: Vec<(RelayName, RelayBranchReaders)>,
    shutdown_rx: watch::Receiver<bool>,
    channels: ProcessorNodeChannels,
    restored_handoffs: Vec<ProcessorBranchHandoff>,
    expiration_scan_interval: Duration,
) {
    let prepared_relays = PreparedUnitRelays::new(
        &context.runtime_handle,
        &context.domain,
        &start.template,
        inputs,
        &shutdown_rx,
    );
    run_processor_unit_with_relays(
        context,
        start,
        prepared_relays,
        shutdown_rx,
        channels,
        restored_handoffs,
        expiration_scan_interval,
    )
    .await;
}

/// Run one processor unit from `start` with synchronously prepared input relays.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the installed processor supervisor dispatches every batch and maintenance poll"
    )
)]
pub(super) async fn run_processor_unit_with_relays(
    context: ProcessorRuntimeContext,
    start: ProcessorUnitStart,
    prepared_relays: PreparedUnitRelays,
    mut shutdown_rx: watch::Receiver<bool>,
    channels: ProcessorNodeChannels,
    restored_handoffs: Vec<ProcessorBranchHandoff>,
    expiration_scan_interval: Duration,
) {
    let ProcessorNodeChannels {
        mut commands,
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
    // Each branch reads its relays for itself. The unit looks only after batches whose branch does
    // not read yet, or not any more.
    let PreparedUnitRelays {
        quiesce_counters,
        relays,
    } = prepared_relays;
    let mut look = relays.look();
    let mut next_expiration_scan = Instant::now() + expiration_scan_interval;
    let mut next_lru_snapshot = Instant::now() + runtime_handle.state_snapshot_interval();
    let mut reset_fence = WasmStateResetFence::of_published(template.wasm_state_reset.as_ref());
    let mut prepared_reset = None::<PreparedWasmStateReset>;
    // The claim reports of the keys a reset covers, and the gate its scope waits on.
    let mut reset_backlog = ResetBacklog::default();
    let mut last_reset_cover = ResetCover::default();
    let mut moves = None::<ProcessorPartitionMoves>;
    // The offers of the keys the unit holds outside its partition, while it has moves.
    let mut key_offers = None::<PartitionKeyOffers>;
    // The opening of the branch a waiting batch needs, which goes on beside the unit's reads, its
    // maintenance and its running steps. The unit opens one branch at a time and takes no command
    // meanwhile.
    let mut opening = None::<BranchOpening>;
    // The heavy lifecycle steps that run on tasks of their own beside this loop.
    let mut steps = UnitSteps::new();
    // The one command that waits for what came before it: for the batches that waited with the unit
    // as it arrived, or for a running step that holds what it needs. While one waits the loop takes
    // no further command, so nothing overtakes it.
    let mut waiting = None::<ParkedCommand>;
    // How many steps have ended, so a command that waits for one is tried again only after one did.
    let mut progress = 0_u64;
    // The end a stop, a handoff or a drop asked for, taken once every running step has ended, no
    // command waits and the unit looked after what waited with it.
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
    let mut tenure_updates = restore_context.tenure.clone();
    let mut tenure_open = template.partition_transition.is_some();
    let mut leave_waiting_input =
        *tenure_updates.borrow_and_update() == UnitTenure::LeavesWaitingInput;
    let mut retains_waiting_input = false;
    loop {
        nervix_primitives::task::consume_budget().await;
        // A command already behind input still gets its turn. A batch whose branch has yet to
        // open remains unread, so cancelling that opening leaves it for the replacement.
        let retain = leave_waiting_input
            && (retains_waiting_input || waiting.is_none())
            && !matches!(ending, Some(UnitEnding::Stopped(_)));
        if retain != retains_waiting_input {
            if retain {
                drop(opening.take());
            }
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a forced recovery changes whether the unit leaves its waiting queue once per \
                 tenure change",
                relays.retain_waiting_input(retain)
            );
            retains_waiting_input = retain;
            look.start_over();
        }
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
                    ending = Some(UnitEnding::Stopped(relays.cut()));
                }
                // Without the domain's clock no branch begins. What still waits stays in its relays.
                opening = None;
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
        if last_reset_cover != reset_cover {
            last_reset_cover = reset_cover;
            if reset_cover == ResetCover::default() {
                look.start_over();
            }
        }
        // The end the unit was asked for is taken once every step ended, no command waits and the
        // unit looked after what waited with it.
        let looked_after = match &ending {
            None => false,
            Some(UnitEnding::Discard(_)) => true,
            // A unit that stops before it restored its branches begins none of them anew.
            Some(UnitEnding::Stopped(_)) if pending_restore.is_some() => true,
            Some(UnitEnding::Handoff { .. }) if retains_waiting_input => true,
            Some(UnitEnding::Stopped(cut) | UnitEnding::Handoff { cut, .. }) => {
                now.is_none() || (opening.is_none() && relays.has_passed(&look, cut))
            }
        };
        if looked_after && steps.is_idle() && waiting.is_none() {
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
                restoring: pending_restore.is_some() || steps.creates_branches(),
                building: opening.as_ref().map(BranchOpening::key),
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
                        // it reads, so a unit finds or claims one key at a time, and one more key's
                        // installed claim may wait for a stored lifecycle.
                        let capacity = match template.relays.get(&template.root_relay) {
                            Some(relay) => relay.services.capacity().get(),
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
                decisions.instantiate(
                    restore_context.clone(),
                    Arc::clone(&template),
                    Arc::clone(&relays),
                    now,
                )
            );
            steps.start_unit_step(
                StepReach::Creating,
                async move { StepDone::Created(pass.await) },
            );
            did_scheduled_work = true;
        }
        if owner_removal_due
            && pending_restore.is_none()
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
                        moves.settle_ended_forgets(&runtime_handle, &domain, &mut parts);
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
            // input, so a deadline it could not act on would keep it from looking after any. The end
            // of a step, a reset or the unit wakes the task for the rest: the expiry scan waits for a
            // step that changes single branches or visits every branch, and the unit's end, and the
            // lifecycle snapshot and offers wait for a reset.
            let expiry_scan = (template.parametrizer.is_some()
                && pending_restore.is_none()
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
        let restoring = pending_restore.is_some();
        // A waiting command, or else the unit's end, follows the batches that waited as it came.
        let follows = match (&waiting, &ending) {
            (Some(parked), _) => parked.follows.as_ref(),
            (None, Some(ending)) => ending.follows(),
            (None, None) => None,
        };
        let follows_input = match follows {
            Some(cut) if !retains_waiting_input => now.is_some() && !relays.has_passed(&look, cut),
            Some(_) | None => false,
        };
        let takes_commands = waiting.is_none() && ending.is_none();
        let takes_due_claims = takes_commands && opening.is_none() && reset_backlog.claim_is_due();
        // A pending restore keeps new input in the relays. A handover that comes meanwhile waits until
        // the restore has installed its branches and then looks after what waited. The look also rests
        // while a branch opens, while a step holds the unit's input back, and while the unit finds or
        // claims as many keys as it may.
        let looks = now.is_some()
            && !retains_waiting_input
            && !restoring
            && opening.is_none()
            && !steps.pauses_input()
            && (follows_input || (takes_commands && !look.stands()));
        let hears_stop = match &ending {
            None => true,
            // A handover that waits for the restore gives way to the stop.
            Some(UnitEnding::Handoff { .. }) => restoring,
            Some(UnitEnding::Stopped(_) | UnitEnding::Discard(_)) => false,
        };
        let event = match waiting.take() {
            Some(parked) if opening.is_none() && !follows_input && parked.at != Some(progress) => {
                UnitEvent::Resumed(parked)
            }
            parked => {
                waiting = parked;
                nervix_primitives::select! {
                    biased;
                    read = reads.recv(), if reads_open => UnitEvent::Read(read),
                    done = steps.next_done(), if !steps.is_idle() => UnitEvent::Step(done),
                    () = until_restore_progresses(&mut restore_attempt),
                        if restore_attempt.is_some() => UnitEvent::Progressed,
                    () = until_restore_due(&mut pending_restore),
                        if restore_attempt.is_none()
                            && pending_restore.as_ref().is_some_and(|restore| !restore.attempt_due())
                        => UnitEvent::Progressed,
                    () = freeze.changed(), if ownership_frozen => UnitEvent::Progressed,
                    changed = tenure_updates.changed(), if tenure_open => {
                        tenure_open = changed.is_ok();
                        leave_waiting_input = *tenure_updates.borrow_and_update() == UnitTenure::LeavesWaitingInput;
                        UnitEvent::Progressed
                    }
                    () = parts.changed() => UnitEvent::BranchTable,
                    () = confirmation.progressed(), if !confirmation.is_settled() => {
                        UnitEvent::ListsConfirmed
                    }
                    () = lifecycle_offers.until_replicated(),
                        if lifecycle_offers.awaits_replica() => UnitEvent::Progressed,
                    saved = claimed_lifecycle_save.until_ended(),
                        if claimed_lifecycle_save.runs() => UnitEvent::LifecycleSaved(saved),
                    opened = until_opened(&mut opening), if opening.is_some() => {
                        UnitEvent::Opened(opened)
                    }
                    () = restore_context.until_it_has_to_empty(),
                        if reset_backlog.watches_gate(reset_cover) => UnitEvent::ResetGate,
                    () = reset_backlog.until_gate_opens(),
                        if reset_backlog.watches_gate(reset_cover) => UnitEvent::ResetGate,
                    () = std::future::ready(()), if takes_due_claims => UnitEvent::DueClaim,
                    command = commands.recv(), if takes_commands => UnitEvent::Command(command),
                    () = wait_for_shutdown(&mut shutdown_rx), if hears_stop => UnitEvent::Stop,
                    woke = wake.wait() => match woke {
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
                    found = poll_fn(|cx| relays.poll_waiting(&look, cx)), if looks => {
                        UnitEvent::Waits(found)
                    }
                }
            }
        };
        let command = match event {
            UnitEvent::Read(Some(ProcessorUnitRead::BackupLifecycle { response })) => {
                let lifecycle = if pending_restore.is_some() {
                    Err(Report::new(OwnershipHandoffError::BranchesUnrestored {
                        kind: template.owner.node.kind,
                        identifier: ModelName::from(&processor),
                    }))
                } else {
                    checkpointed_lifecycle(&template, &parts)
                };
                response
                    .send(lifecycle)
                    .means_peer_left("paused backup lifecycle requester");
                continue;
            }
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
                        opening: opening.as_ref(),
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
                    .assured("a unit ends fewer than 2^64 steps over its lifetime");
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
                        // A copy the unit continued from waits for its partition's list, and what
                        // the pass followed can be that list without naming the branch.
                        owner_removal_due |=
                            followed.ended || copies_await_list || parts.has_undecided();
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
                look.start_over();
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
                        .is_some_and(ProcessorPartitionMoves::may_owe_forgets)
                    || moves
                        .as_ref()
                        .is_some_and(ProcessorPartitionMoves::has_pending_forgotten_removals);
                continue;
            }
            // Whatever an owner confirmed makes the comparison of the restored branches due, and
            // lets the unit follow its partition's decisions.
            UnitEvent::ListsConfirmed => {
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
                let _ = reset_backlog.stop_waiting();
                if let Some(moves) = moves.as_mut() {
                    let _ = moves.take_parked_in(scope, &parts);
                }
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a stopped WASM state reset refuses waiting relay batches for the reset scope \
                     once",
                    relays.refuse_waiting_for(
                        |key| {
                            let fingerprint = key.as_ref().map(BranchKey::fingerprint);
                            scope.contains(fingerprint.as_ref())
                        },
                        RESET_STOPPED,
                    )
                );
                look.start_over();
                continue;
            }
            UnitEvent::DueClaim => {
                let Some(claim) = reset_backlog.next_claim() else {
                    continue;
                };
                ProcessorNodeCommand::PartitionClaim(claim)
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
            UnitEvent::Opened(progressed) => {
                let begun = opening
                    .take()
                    .verified("the opening that went on is the one in progress");
                let input = WaitingInput {
                    context: &restore_context,
                    template: &template,
                    relays: &relays,
                };
                let turn = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a waiting batch's branch is opened once in its lifetime",
                    input.go_on(&mut parts, begun, progressed)
                )
                .await;
                match turn {
                    OpeningTurn::GoesOn(next) => opening = Some(next),
                    OpeningTurn::Over(found) => look.pass(&found),
                    OpeningTurn::Superseded(found) => {
                        // The lifetime the unit still holds ends before the one its owner named
                        // begins. A running step that changes single branches or visits all of them
                        // ends first.
                        if !steps.branch_step_runs() && !steps.visits_whole_unit() {
                            lost_branches.add(begin_owner_removals(
                                &restore_context,
                                &template,
                                std::iter::once(found.key.clone()),
                                &mut parts,
                                &mut steps,
                            ));
                            owner_removal_due |= lost_branches.await_report();
                        }
                        // The end of a step makes the unit look again. A branch whose state had moved
                        // on leaves without one, and its batch is found again at once.
                        if !steps.is_idle() {
                            look.pass(&found);
                        }
                    }
                }
                if let Some(moves) = moves.as_ref() {
                    moves.publish();
                }
                continue;
            }
            UnitEvent::Waits(Some(found)) => {
                let input = WaitingInput {
                    context: &restore_context,
                    template: &template,
                    relays: &relays,
                };
                let attention = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a batch waits with its unit only until its branch reads",
                    input.attend(
                        &parts,
                        &steps,
                        reset_cover,
                        &reset_backlog,
                        moves.as_mut(),
                        &found
                    )
                );
                match attention {
                    Attention::Settled => look.pass(&found),
                    // What a command or the unit's end follows is passed, because the claims it waits
                    // for report through the unit's commands, which come later.
                    Attention::NoClaimFree if follows_input => look.pass(&found),
                    Attention::NoClaimFree => look.stand_still(),
                    Attention::Unopened => {
                        // The batch came during the wait, so the time it is accepted at is read after
                        // it. A lost clock ends the unit in its next turn.
                        if let Ok(snapshot) = domain_clock.snapshot() {
                            opening = Some(nervix_primitives::expect_lint!(
                                nervix::lifecycle_call,
                                "a waiting batch's branch is opened once in its lifetime",
                                input.open(&parts, found, snapshot.now())
                            ));
                        }
                    }
                    Attention::TaskEnded => {
                        nervix_primitives::expect_lint!(
                            nervix::lifecycle_call,
                            "a branch whose task ended without being told to leaves the unit once",
                            input.end_unavailable(&mut parts, &found)
                        )
                        .await;
                        look.pass(&found);
                    }
                }
                continue;
            }
            // Every relay ended, so nothing is left of what the unit's end follows.
            UnitEvent::Waits(None) if ending.is_some() => continue,
            UnitEvent::Waits(None) | UnitEvent::Stop | UnitEvent::Command(None) => {
                debug!(
                    domain = domain.as_str(),
                    processor = processor.as_str(),
                    "processor unit stops"
                );
                ending = Some(UnitEnding::Stopped(relays.cut()));
                continue;
            }
            UnitEvent::Command(Some(command)) => match command.turn() {
                // A unit that has not restored its branches refuses such a command at once.
                CommandTurn::BehindInput if pending_restore.is_none() => {
                    waiting = Some(ParkedCommand::behind_input(relays.cut(), command));
                    continue;
                }
                CommandTurn::BehindOpening if opening.is_some() => {
                    waiting = Some(ParkedCommand::behind_opening(command));
                    continue;
                }
                CommandTurn::BehindInput | CommandTurn::BehindOpening | CommandTurn::AtOnce => {
                    command
                }
            },
            UnitEvent::Resumed(parked) => parked.command,
        };
        // The node's drain waits for a command the unit handles.
        let _work = relays.begin_work();
        match command {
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
                    waiting = Some(ParkedCommand::behind_steps(
                        progress,
                        ProcessorNodeCommand::Checkpoint { purpose, response },
                    ));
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
                        response,
                    )
                );
                continue;
            }
            ProcessorNodeCommand::Handoff { response } => {
                #[cfg(feature = "testing")]
                if pending_restore.is_some() {
                    runtime_handle
                        .inner
                        .fault_injection
                        .record_processor_restore_input_drain(&domain, &template.owner.node);
                }
                ending = Some(UnitEnding::Handoff {
                    response,
                    cut: relays.cut(),
                });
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
                    "a claimant's release or forget moves one key's branch out of this unit once \
                     per claim",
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
                        waiting = Some(ParkedCommand::behind_steps(
                            progress,
                            ProcessorNodeCommand::PartitionKey(request),
                        ));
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
            // A claim's progress and a retired transition change which branches the unit has, so
            // they wait for a checkpoint that visits every branch and for a reset that owns some
            // of them.
            ProcessorNodeCommand::PartitionTransitionRetired if steps.unit_step_runs() => {
                waiting = Some(ParkedCommand::behind_steps(
                    progress,
                    ProcessorNodeCommand::PartitionTransitionRetired,
                ));
                continue;
            }
            ProcessorNodeCommand::PartitionTransitionRetired => {
                // The leader retires a transition once no unit holds or claims a key outside
                // its partition, so a claim still in flight finds no state: what waits for it
                // begins its key here, in arrival order. A claimant still in the transition
                // elsewhere is told this unit is not ready until it retires too.
                let retired = Arc::make_mut(&mut template).partition_transition.take();
                wake_all_resting_branches(&parts);
                if retired.is_some() {
                    // The unit's lifecycle named the transition, so it says something else now.
                    parts.advance_version();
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
                moves = None;
                look.start_over();
            }
            // The unit takes no key in while a reset replaces its guest state, whatever the claim
            // brings. The report waits beside the unit's other work until the unit commits or
            // aborts the reset.
            ProcessorNodeCommand::PartitionClaim(claim) if reset_cover.holds_claim(&claim) => {
                let Some(moves) = moves.as_mut() else {
                    continue;
                };
                if let Some(claim) = moves.set_aside(&restore_context, &template, &parts, claim) {
                    reset_backlog.keep_claim(claim);
                }
                continue;
            }
            // A claim's progress changes which branches the unit has, so it waits for a checkpoint
            // that visits every branch.
            ProcessorNodeCommand::PartitionClaim(claim) if steps.visits_whole_unit() => {
                // While a report waits the unit takes no command and looks after no batch, so the
                // claim of a key no input waits for ends instead.
                let claim = match moves.as_mut() {
                    Some(moves) => nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "an offered claim that reports while a step holds the unit ends once",
                        moves.give_way(&restore_context, &template, &parts, claim)
                    ),
                    None => None,
                };
                if let Some(claim) = claim {
                    waiting = Some(ParkedCommand::behind_steps(
                        progress,
                        ProcessorNodeCommand::PartitionClaim(claim),
                    ));
                }
                continue;
            }
            // The unit takes an offered key only while nothing else changes its branches, and as
            // work of its own that every hold of the unit or its domain waits for or keeps from
            // starting. Dropping the offer says that it takes no key now.
            ProcessorNodeCommand::PartitionOffer(offered) => {
                let undisturbed = opening.is_none()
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
                        "a holder offers a key it holds outside its partition at most twice per \
                         expiry scan",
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
            // What a frozen unit holds is captured for its next owner, so a claimed branch waits for
            // the freeze to end. A move that captures this unit asks it to through this loop, after
            // it published the freeze that this turn read.
            ProcessorNodeCommand::PartitionClaim(claim)
                if ownership_frozen && claim.installs_claimed_key() =>
            {
                if let Some(moves) = moves.as_ref() {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a claimed branch that arrives at a frozen unit waits once for the freeze \
                         to end",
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
                let ClaimProgressOutcome { refused, install } = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a claim task's report settles one catalog read, claim, forget or build, and \
                     an installed claim starts its key's branch once",
                    moves_in_progress.progress(
                        &restore_context,
                        &template,
                        &mut parts,
                        &confirmation,
                        claim,
                    )
                );
                if let Some(refused) = refused
                    && !retains_waiting_input
                {
                    nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "an abandoned partition lookup, claim, handover, or catalog read refuses \
                         its waiting relay batches once",
                        relays.refuse_waiting_for(
                            |key| moves_in_progress.refuses_waiting(&parts, &refused, key),
                            refused.reason,
                        )
                    );
                }
                // A claim or a confirmed origin that brings a key's state builds the key's
                // branch as an attempt. It runs alone while it makes progress, as an install
                // awaited inline did; one that waits for capacity goes on beside the unit's
                // commands and reports back once built, while the key's input waits.
                if let Some(mut install) = install {
                    let installed = nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "an installed claim writes its fetched checkpoints only while this unit \
                         owns them",
                        install.install_checkpoints(&restore_context).await
                    );
                    if let Err(error) = installed {
                        tracing::error!(
                            domain = domain.as_str(),
                            processor = template.owner.node.identifier.as_str(),
                            branch = %crate::runtime::BranchScope::from(&Some(install.key().clone())),
                            error = %format_args!("{error:#}"),
                            "partition claim failed for good; the key's input stays in the relays"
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
                            let built = attempt
                                .into_outcome()
                                .verified("the attempt whose build just ended holds its outcome");
                            nervix_primitives::expect_lint!(
                                nervix::lifecycle_call,
                                "an installed claim starts its key's branch once and settles its \
                                 claim",
                                moves_in_progress.finish_install(
                                    &restore_context,
                                    &template,
                                    &mut parts,
                                    install,
                                    built,
                                )
                            );
                        }
                        AttemptProgress::Waiting => {
                            nervix_primitives::expect_lint!(
                                nervix::lifecycle_call,
                                "an installed claim whose build waits for capacity continues it \
                                 once, on a task of its own",
                                moves_in_progress.finish_install_later(install, attempt)
                            );
                        }
                    }
                }
                // What waited for this claim is found again, and so is what waited until the unit
                // may claim another key.
                look.start_over();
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
                    waiting = Some(ParkedCommand::behind_steps(progress, asked.into_command()));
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
                    waiting = Some(ParkedCommand::behind_steps(progress, command));
                }
                continue;
            }
            ProcessorNodeCommand::AbortWasmStateReset { request, response }
                if steps.unit_step_runs() =>
            {
                waiting = Some(ParkedCommand::behind_steps(
                    progress,
                    ProcessorNodeCommand::AbortWasmStateReset { request, response },
                ));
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
                    look.start_over();
                }
                response
                    .send(result)
                    .means_peer_left("WASM state reset abort requester");
                continue;
            }
            ProcessorNodeCommand::ApplyWasmStateReset { reset, response }
                if steps.unit_step_runs() =>
            {
                waiting = Some(ParkedCommand::behind_steps(
                    progress,
                    ProcessorNodeCommand::ApplyWasmStateReset { reset, response },
                ));
                continue;
            }
            ProcessorNodeCommand::ApplyWasmStateReset { reset, response } => {
                match reset.phase() {
                    nervix_models::WasmStateResetPhase::Publishing => {
                        reset_fence = WasmStateResetFence::of_published(Some(&reset));
                        reset_backlog.reset_arrived();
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
                            waiting = Some(ParkedCommand::behind_steps(progress, command));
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
                        look.start_over();
                        response
                            .send(result)
                            .means_peer_left("WASM state reset schedule application requester");
                    }
                }
                continue;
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
        Some(UnitEnding::Handoff { response, .. }) => handoff_response = Some(response),
        Some(UnitEnding::Discard(response)) => discard_response = Some(response),
        Some(UnitEnding::Stopped(_)) | None => {}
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
        // A branch that was still opening never began. Its batch waits in its relay and is released
        // with the rest.
        drop(opening);
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the drop that destroys the processor ends its reading once",
            relays.depart_releasing(&mut released)
        );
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
    if let Some(moves) = moves.as_mut()
        && moves.awaits_stored_lifecycle(&parts)
    {
        // The branch of an installed claim runs here, and only the stored lifecycle its input waits
        // for is missing. The unit's end stores one, so the branch runs that input with the rest of
        // the unit's work in motion, unless this node's table no longer names the branch.
        let stored = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a unit that ends stores the lifecycle its installed claims wait for once",
            final_lifecycle.store(&restore_context, &template, Some(&parts))
        );
        match stored {
            Ok(()) => nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a unit that ends settles its installed claims once",
                moves.settle_installed(&runtime_handle, &domain, &parts, &relays)
            ),
            Err(error) => warn!(
                domain = domain.as_str(),
                processor = processor.as_str(),
                error = %format_args!("{error:#}"),
                "failed to store the branch lifecycle that names claimed keys as their unit ended; \
                 their input stays in the relays"
            ),
        }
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

struct TakenOverView<'a> {
    domain: &'a DomainName,
    template: &'a BranchTemplate,
    restoring: bool,
    parts: &'a ProcessorParts,
    moves: Option<&'a ProcessorPartitionMoves>,
    opening: Option<&'a BranchOpening>,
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
        || view.opening.is_some_and(|opening| {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "inspecting the fingerprint of an already-started branch opening is a bounded \
                 field read",
                opening.matches_fingerprint(fingerprint)
            )
        })
    {
        nervix_interconnect::PartitionKeyTakeover::Claiming
    } else {
        nervix_interconnect::PartitionKeyTakeover::Absent
    };
    response
        .send(Ok(status))
        .means_peer_left("partition takeover check requester");
}
