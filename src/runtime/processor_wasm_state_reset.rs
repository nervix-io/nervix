//! A processor task's part in a coordinated WASM guest-state reset.
//!
//! Layer: data plane.
//!
//! - **Owns.** Selecting the branches a reset's scope reaches, preparing their replacement
//!   lifetimes as a step beside the unit's loop, committing the prepared reset by saving each
//!   fresh guest's first state in memory and starting its branch, aborting it, and completing it
//!   once the schedule marks it ready.
//! - **Depends on.** Planned processor templates, branch runtimes, runtime persistence, the
//!   processor's branch task lifecycle and the unit's steps.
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

use super::{
    parametrizer_partition::BranchTableView,
    processor_branch_task::*,
    processor_unit_steps::{StepDone, StepReach, UnitSteps},
    *,
};

pub(super) struct ProcessorWasmStateResetContext<'a> {
    /// The unit's own context. The branches a reset starts run inside it, as every other branch of
    /// the unit does, so whatever the unit is told reaches them too.
    unit: &'a ProcessorRuntimeContext,
    template: &'a Arc<BranchTemplate>,
}

impl<'a> ProcessorWasmStateResetContext<'a> {
    pub(super) fn new(
        unit: &'a ProcessorRuntimeContext,
        template: &'a Arc<BranchTemplate>,
    ) -> Self {
        Self { unit, template }
    }
}

/// The branches a reset of `scope` reaches in the unit whose branches are `instances`: each one the
/// unit holds, whatever partition its key belongs to.
///
/// A published reset names its partition's `published_view` too, since the unit may have restarted
/// after the reset stopped a branch here. A key that only the view names begins here, unless it may
/// still lie in another unit: that unit's own reset covers it there, and this unit claims it later.
pub(super) fn processor_reset_targets(
    processor: &ModelName,
    template: &BranchTemplate,
    instances: &ProcessorBranches,
    scope: WasmStateResetScope,
    branch_key: Option<BranchKey>,
    published_view: Option<&BranchTableView>,
) -> error_stack::Result<Vec<ResetTarget>, WasmStateResetRuntimeError> {
    if template.owner.node.kind != ModelKind::WasmProcessor {
        return Err(Report::new(WasmStateResetRuntimeError::NotWasmProcessor {
            processor: processor.clone(),
        }));
    }
    match (template.parametrizer.as_ref(), scope, branch_key) {
        (None, WasmStateResetScope::Unparametrized, None) => {
            return Ok(vec![ResetTarget::of(instances, published_view, None)]);
        }
        (Some(_), WasmStateResetScope::Branch(selected), Some(branch))
            if branch.fingerprint() == selected =>
        {
            let branch = Some(branch);
            let begins_here = match published_view {
                Some(view) => begins_from_view(template, view, &branch),
                None => false,
            };
            if begins_here || instances.contains_key(&branch) {
                return Ok(vec![ResetTarget::of(instances, published_view, branch)]);
            }
            return Err(Report::new(WasmStateResetRuntimeError::BranchUnavailable {
                processor: processor.clone(),
            }));
        }
        (Some(_), WasmStateResetScope::Branch(_) | WasmStateResetScope::AllBranches, None) => {}
        _ => {
            return Err(Report::new(WasmStateResetRuntimeError::InvalidScope {
                processor: processor.clone(),
            }));
        }
    }
    let mut targets = Vec::new();
    for entry in instances.snapshot_entries() {
        if scope.contains(entry.key.as_ref().map(BranchKey::fingerprint).as_ref()) {
            targets.push(ResetTarget::of(instances, published_view, entry.key));
        }
    }
    let Some(view) = published_view else {
        return Ok(targets);
    };
    for (branch, _) in view.branches.iter() {
        if !scope.contains(Some(&branch.fingerprint())) {
            continue;
        }
        let branch = Some(branch.clone());
        if !instances.contains_key(&branch) && begins_from_view(template, view, &branch) {
            targets.push(ResetTarget::of(instances, published_view, branch));
        }
    }
    Ok(targets)
}

/// Whether the branch `view` names for `key`, which the unit of `template` may not hold, runs in this
/// unit: its partition did not remove it, and no other unit of a partition transition may hold it.
fn begins_from_view(
    template: &BranchTemplate,
    view: &BranchTableView,
    key: &Option<BranchKey>,
) -> bool {
    let Some(branch) = key else {
        return false;
    };
    let Some(entry) = view.entry(branch) else {
        return false;
    };
    let elsewhere = match &template.partition_transition {
        Some(transition) => transition.may_lie_elsewhere(key),
        None => false,
    };
    !entry.draining && !elsewhere
}

/// Starts each of `branches`, which a reset stopped, with the lifetime it handed over, in place of
/// the changing slot its key kept.
async fn restore_processor_wasm_state_reset_branches(
    unit: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    instances: &mut ProcessorBranches,
    branches: VecDeque<PreparedWasmStateResetBranch>,
) -> error_stack::Result<(), WasmStateResetRuntimeError> {
    let ProcessorRuntimeContext {
        runtime_handle: runtime,
        domain,
        ..
    } = unit;
    let processor = ModelName::from(&template.owner.node.identifier);
    // No step ends the slots once a restore fails, so none of them outlives this one.
    for branch in &branches {
        instances.remove(&branch.key);
    }
    for branch in branches {
        nervix_primitives::task::consume_budget().await;
        let PreparedWasmStateResetBranch { key, previous, .. } = branch;
        let Some(handoff) = previous else {
            continue;
        };
        let ProcessorBranchHandoff {
            restored_at,
            incarnation,
            claimed_in,
            claimed_copy,
            pending_materialized,
            ..
        } = handoff;
        let task = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the missing or replacement branch installs one retained task under its branch key \
             and incarnation",
            spawn_processor_branch_task(
                unit.clone(),
                template,
                key.clone(),
                pending_materialized,
                ProcessorBranchLifetime::Restored { claimed_copy },
                incarnation,
            )
        )
        .await
        .change_context_lazy(|| WasmStateResetRuntimeError::RestoreAfterAbort {
            processor: processor.clone(),
        })?;
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the branch creation transition registers its one metric identity",
            runtime.observe_branch_created(domain, template.parametrizer.as_ref(), &key)
        );
        instances.insert_external_changed_claimed(
            key,
            restored_at,
            incarnation,
            claimed_in,
            ProcessorBranchSlot::Live(task),
        );
    }
    Ok(())
}

/// The answer a WASM reset command waits for.
pub(super) type ResetResponse =
    oneshot::Sender<error_stack::Result<(), WasmStateResetRuntimeError>>;

/// Who waits for the answer to a reset's preparation.
const PREPARATION_REQUESTER: &str = "WASM state reset preparation requester";

/// Who waits for the answer to the schedule application that publishes a reset.
const PUBLICATION_REQUESTER: &str = "WASM state reset schedule application requester";

/// What follows a reset's preparation that runs as a step.
pub(super) enum AfterPreparation {
    /// The preparation's own request is answered.
    Answer(ResetResponse),
    /// The commit of a published reset whose unit had not prepared it goes on, and is answered
    /// once it is done.
    Commit {
        reset: nervix_models::WasmStateReset,
        response: ResetResponse,
    },
}

/// A reset's preparation a command asks for, and what follows it.
pub(super) struct PreparationAsked {
    pub(super) preparation: WasmStateResetPreparation,
    pub(super) then: AfterPreparation,
}

impl PreparationAsked {
    /// The command that asked for the preparation, put back together to wait for a running step.
    pub(super) fn into_command(self) -> ProcessorNodeCommand {
        let Self { preparation, then } = self;
        match then {
            AfterPreparation::Answer(response) => ProcessorNodeCommand::PrepareWasmStateReset {
                preparation,
                response,
            },
            AfterPreparation::Commit { reset, response } => {
                ProcessorNodeCommand::ApplyWasmStateReset { reset, response }
            }
        }
    }
}

/// A reset's preparation request, carried through its step to its end.
pub(super) struct ResetPreparationRequest {
    request: CommandExecutionReference,
    scope: WasmStateResetScope,
    published: bool,
    reason: nervix_models::WasmStateResetReason,
    then: AfterPreparation,
}

/// One branch a reset reaches: its key, the incarnation it keeps, and the slot its unit holds it in,
/// unless the unit has no branch for the key yet.
pub(super) struct ResetTarget {
    pub(super) key: Option<BranchKey>,
    incarnation: Option<u64>,
    claimed_in: Option<nervix_models::PartitionEpochNumber>,
    slot: Option<Arc<ProcessorBranchSlot>>,
}

impl ResetTarget {
    fn of(
        instances: &ProcessorBranches,
        published_view: Option<&BranchTableView>,
        key: Option<BranchKey>,
    ) -> Self {
        Self {
            incarnation: Self::kept_incarnation(instances, published_view, &key),
            claimed_in: instances.claimed_in_of(&key),
            slot: instances.get(&key),
            key,
        }
    }

    /// The incarnation a reset leaves the branch of `key` under: the one its unit holds it under, or
    /// the one its partition names when the unit has no such branch. None for unparametrized work
    /// that is not running, whose incarnation no partition decides.
    fn kept_incarnation(
        instances: &ProcessorBranches,
        published_view: Option<&BranchTableView>,
        key: &Option<BranchKey>,
    ) -> Option<u64> {
        if let Some(held) = instances.incarnation_of(key) {
            return Some(held);
        }
        let entry = published_view?.entry(key.as_ref()?)?;
        Some(entry.incarnation)
    }
}

/// What a reset's preparation reports once it has ended.
pub(super) struct PreparedReset {
    request: ResetPreparationRequest,
    outcome: Result<Vec<PreparedWasmStateResetBranch>, PreparationShortfall>,
}

/// What a preparation that stopped short leaves to put back.
pub(super) struct PreparationShortfall {
    /// The branches it stopped, each with the lifetime it handed over.
    stopped: Vec<PreparedWasmStateResetBranch>,
    /// The branch whose stop failed, which ended without handing its lifetime over.
    ended: Option<ResetTarget>,
    /// The branches it never reached, still running.
    unreached: Vec<ResetTarget>,
    error: Report<WasmStateResetRuntimeError>,
}

/// How a reset's preparation starts.
pub(super) enum PreparationStart {
    /// Ended without a step: an earlier preparation of the same request took it, or it was
    /// refused.
    Ended(PreparationEnd),
    /// The preparation stops and rebuilds its branches as a step.
    Started,
    /// A running step changes a branch the reset reaches: the preparation waits for that step.
    Waits(PreparationAsked),
}

/// What the unit does once a reset's preparation has ended.
pub(super) enum PreparationEnd {
    /// The request is answered; a preparation that succeeded fences the reset's scope while the
    /// reset publishes.
    Answered {
        response: ResetResponse,
        result: error_stack::Result<(), WasmStateResetRuntimeError>,
        fence: Option<nervix_models::WasmStateReset>,
        /// Who waits for the answer, as the debug record of an answer nobody took names it.
        requester: &'static str,
    },
    /// The commit that needed the preparation goes on.
    Commit {
        reset: nervix_models::WasmStateReset,
        response: ResetResponse,
    },
}

impl PreparationEnd {
    /// How a preparation that ended with `result` goes on: its own request is answered, a
    /// preparation that succeeded fencing the reset's scope as `fence` while the reset publishes,
    /// or the commit that needed it goes on once it succeeded.
    fn of(
        then: AfterPreparation,
        result: error_stack::Result<(), WasmStateResetRuntimeError>,
        fence: nervix_models::WasmStateReset,
    ) -> Self {
        match (then, result) {
            (AfterPreparation::Answer(response), Ok(())) => Self::Answered {
                response,
                result: Ok(()),
                fence: Some(fence),
                requester: PREPARATION_REQUESTER,
            },
            (AfterPreparation::Answer(response), Err(error)) => Self::Answered {
                response,
                result: Err(error),
                fence: None,
                requester: PREPARATION_REQUESTER,
            },
            (AfterPreparation::Commit { reset, response }, Ok(())) => {
                Self::Commit { reset, response }
            }
            (AfterPreparation::Commit { response, .. }, Err(error)) => Self::Answered {
                response,
                result: Err(error),
                fence: None,
                requester: PUBLICATION_REQUESTER,
            },
        }
    }
}

impl ProcessorWasmStateResetContext<'_> {
    /// Starts a reset's preparation. The branches it reaches change while it runs: a step stops
    /// each, which drains its accepted input and finalizes its output, and builds its fresh guest.
    /// The unit keeps the input of its other branches flowing meanwhile.
    pub(super) fn begin_prepare(
        &self,
        instances: &mut ProcessorBranches,
        steps: &mut UnitSteps,
        prepared: &mut Option<PreparedWasmStateReset>,
        asked: PreparationAsked,
    ) -> PreparationStart {
        let PreparationAsked { preparation, then } = asked;
        let processor = ModelName::from(&self.template.owner.node.identifier);
        let fence = nervix_models::WasmStateReset::publishing(
            preparation.request.clone(),
            preparation.scope,
            preparation.reason,
        );
        if let Some(current) = prepared.as_mut() {
            let result = if current.matches(&preparation.request, preparation.scope) {
                current.published |= preparation.published;
                Ok(())
            } else {
                Err(Report::new(WasmStateResetRuntimeError::RequestConflict {
                    processor,
                }))
            };
            return PreparationStart::Ended(PreparationEnd::of(then, result, fence));
        }
        // A published reset can have stopped its old processor branch before a crash. Its
        // schedule remembers the fingerprint but not the key's fields, so recover the key from
        // the partition owner's one published view. A removed key must not be revived.
        let published_view = if preparation.published {
            match self.template.parametrizer.as_ref() {
                Some(parametrizer) => {
                    match self.unit.runtime_handle.branch_partition_view_for_unit(
                        &self.unit.domain,
                        parametrizer,
                        self.template.owner.unit,
                    ) {
                        Ok(view) => Some(view),
                        Err(error) => {
                            let error = error.change_context(
                                WasmStateResetRuntimeError::BranchDecisionUnavailable {
                                    processor: processor.clone(),
                                },
                            );
                            return PreparationStart::Ended(PreparationEnd::of(
                                then,
                                Err(error),
                                fence,
                            ));
                        }
                    }
                }
                None => None,
            }
        } else {
            None
        };
        let targets = match processor_reset_targets(
            &processor,
            self.template,
            instances,
            preparation.scope,
            preparation.branch_key.clone(),
            published_view.as_deref(),
        ) {
            Ok(targets) => targets,
            Err(error) => {
                return PreparationStart::Ended(PreparationEnd::of(then, Err(error), fence));
            }
        };
        for target in &targets {
            if let Some(slot) = &target.slot
                && slot.is_changing()
            {
                return PreparationStart::Waits(PreparationAsked { preparation, then });
            }
        }
        let mut reached = Vec::with_capacity(targets.len());
        for target in targets {
            if let Some(slot) = &target.slot {
                match slot.as_ref() {
                    ProcessorBranchSlot::Live(_) => {
                        instances.replace_state(&target.key, slot.changing());
                    }
                    // A released key's state moves to the unit claiming it, whose own reset covers
                    // it. A changing one kept the preparation waiting above.
                    ProcessorBranchSlot::Released(_) | ProcessorBranchSlot::Changing { .. } => {
                        continue;
                    }
                }
            }
            reached.push(target);
        }
        let WasmStateResetPreparation {
            request,
            scope,
            published,
            reason,
            ..
        } = preparation;
        let request = ResetPreparationRequest {
            request,
            scope,
            published,
            reason,
            then,
        };
        let runtime = self.unit.runtime_handle.clone();
        let domain = self.unit.domain.clone();
        let template = Arc::clone(self.template);
        steps.start_unit_step(StepReach::Reset(scope), async move {
            let outcome = prepare_reset_targets(&runtime, &domain, &template, reached).await;
            StepDone::Prepared(PreparedReset { request, outcome })
        });
        PreparationStart::Started
    }

    /// Starts a reset's preparation as a step, or ends it at once when it needs none. Returns the
    /// command to wait with when a running step changes a branch the reset reaches.
    pub(super) async fn start_preparation(
        &self,
        instances: &mut ProcessorBranches,
        steps: &mut UnitSteps,
        prepared: &mut Option<PreparedWasmStateReset>,
        fence: &mut Option<nervix_models::WasmStateReset>,
        asked: PreparationAsked,
    ) -> Option<ProcessorNodeCommand> {
        match self.begin_prepare(instances, steps, prepared, asked) {
            PreparationStart::Started => None,
            PreparationStart::Ended(end) => {
                self.apply_preparation_end(instances, prepared, fence, end)
                    .await;
                None
            }
            PreparationStart::Waits(asked) => Some(asked.into_command()),
        }
    }

    /// Goes on from a reset's preparation that ended: answers its request, fencing the reset's
    /// scope while the reset publishes once it succeeded, or commits the published reset that
    /// needed it.
    pub(super) async fn apply_preparation_end(
        &self,
        instances: &mut ProcessorBranches,
        prepared: &mut Option<PreparedWasmStateReset>,
        fence: &mut Option<nervix_models::WasmStateReset>,
        end: PreparationEnd,
    ) {
        match end {
            PreparationEnd::Answered {
                response,
                result,
                fence: publishing,
                requester,
            } => {
                if let Some(publishing) = publishing {
                    *fence = Some(publishing);
                }
                response.send(result).means_peer_left(requester);
            }
            PreparationEnd::Commit { reset, response } => {
                self.commit_prepared(instances, reset, prepared, response)
                    .await;
            }
        }
    }

    /// Applies a reset's preparation that ended. A preparation that succeeded keeps what it built
    /// until the reset publishes. The branches it stopped keep their place in the unit until then:
    /// the unit still holds their keys, names them in its lifecycle and lets no other unit take one
    /// for a key nobody holds. A preparation that stopped short restarts every branch it stopped
    /// with the lifetime it handed over, and puts back the branches it never reached.
    pub(super) async fn finish_prepare(
        &self,
        instances: &mut ProcessorBranches,
        prepared: &mut Option<PreparedWasmStateReset>,
        done: PreparedReset,
    ) -> PreparationEnd {
        let PreparedReset { request, outcome } = done;
        let ResetPreparationRequest {
            request,
            scope,
            published,
            reason,
            then,
        } = request;
        let result = match outcome {
            Ok(branches) => {
                *prepared = Some(PreparedWasmStateReset {
                    request: request.clone(),
                    scope,
                    published,
                    unstarted: branches.into(),
                    committed: false,
                });
                Ok(())
            }
            Err(shortfall) => self.put_back(instances, shortfall).await,
        };
        let fence = nervix_models::WasmStateReset::publishing(request, scope, reason);
        PreparationEnd::of(then, result, fence)
    }

    /// Puts back what a preparation that stopped short took, and returns why it stopped.
    async fn put_back(
        &self,
        instances: &mut ProcessorBranches,
        shortfall: PreparationShortfall,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        let PreparationShortfall {
            stopped,
            ended,
            unreached,
            error,
        } = shortfall;
        let restored = restore_processor_wasm_state_reset_branches(
            self.unit,
            self.template,
            instances,
            stopped.into(),
        )
        .await;
        if let Some(ended) = ended {
            instances.remove(&ended.key);
        }
        // A branch the preparation never reached kept running and its metric identity: it only
        // takes its input again.
        for target in unreached {
            let Some(running) = target.slot else {
                continue;
            };
            instances.restore_state(&target.key, running);
        }
        restored?;
        Err(error)
    }
}

/// Stops each branch a reset reaches, which hands over the lifetime it ends, and builds its fresh
/// guest, one branch after another. The last write of an ended lifetime goes on beside this.
async fn prepare_reset_targets(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    targets: Vec<ResetTarget>,
) -> Result<Vec<PreparedWasmStateResetBranch>, PreparationShortfall> {
    let processor = ModelName::from(&template.owner.node.identifier);
    let mut branches = Vec::with_capacity(targets.len());
    let mut remaining = targets.into_iter();
    while let Some(target) = remaining.next() {
        nervix_primitives::task::consume_budget().await;
        let previous = match &target.slot {
            Some(slot) => {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the branch ending or detach transition withdraws its exact metric identity",
                    runtime.observe_branch_removed(
                        domain,
                        template.parametrizer.as_ref(),
                        &target.key,
                        None,
                    )
                );
                let (response, receiver) = oneshot::channel();
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the eviction, reset or ownership transfer transition ends its exact retained \
                     branch task lifetime",
                    stop_processor_branch_task(
                        domain,
                        processor.clone(),
                        &target.key,
                        slot.live()
                            .verified("a reset's preparation is given only running branches"),
                        ProcessorBranchStopMode::Reset(response),
                        runtime.graceful_task_stop()
                    )
                )
                .await;
                match receiver.await {
                    Ok(mut handoff) => {
                        handoff.claimed_in = target.claimed_in;
                        Some(handoff)
                    }
                    Err(error) => {
                        let error =
                            Report::new(WasmStateResetRuntimeError::StopBranch { processor })
                                .attach_printable(error);
                        return Err(PreparationShortfall {
                            stopped: branches,
                            ended: Some(target),
                            unreached: remaining.collect(),
                            error,
                        });
                    }
                }
            }
            None => None,
        };
        runtime
            .inner
            .fault_injection
            .pause_wasm_state_reset_preparation_if_armed(domain, &template.owner.node)
            .await;
        let initial_state = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the state-generation reset constructs its one fresh guest before publishing the \
             replacement save",
            template.prepare_fresh_wasm_state(runtime, domain, target.key.clone())
        )
        .await;
        match initial_state {
            Ok(initial_state) => branches.push(PreparedWasmStateResetBranch {
                key: target.key,
                incarnation: target.incarnation,
                initial_state: Some(initial_state),
                previous,
            }),
            Err(error) => {
                branches.push(PreparedWasmStateResetBranch {
                    key: target.key,
                    incarnation: target.incarnation,
                    initial_state: None,
                    previous,
                });
                return Err(PreparationShortfall {
                    stopped: branches,
                    ended: None,
                    unreached: remaining.collect(),
                    error,
                });
            }
        }
    }
    Ok(branches)
}

pub(super) async fn abort_processor_wasm_state_reset(
    unit: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    instances: &mut ProcessorBranches,
    request: &CommandExecutionReference,
    prepared: &mut Option<PreparedWasmStateReset>,
) -> error_stack::Result<(), WasmStateResetRuntimeError> {
    let processor = ModelName::from(&template.owner.node.identifier);
    let Some(current) = prepared.as_ref() else {
        return Ok(());
    };
    if &current.request != request || current.published {
        return Err(Report::new(WasmStateResetRuntimeError::RequestConflict {
            processor,
        }));
    }
    let current = prepared
        .take()
        .verified("the reset preparation was observed immediately before this take");
    restore_processor_wasm_state_reset_branches(unit, template, instances, current.unstarted).await
}

/// How a published reset's commit goes on.
pub(super) enum CommitStart {
    /// The unit has not prepared the reset yet: its preparation runs first, and the commit follows
    /// it.
    Prepare(PreparationAsked),
    /// The commit ended and was answered.
    Answered,
}

impl ProcessorWasmStateResetContext<'_> {
    /// Commits a published reset: saves the first state of each fresh guest it prepared in memory,
    /// starts the guest's branch, and answers the command, all in the unit's loop, as it waits for
    /// no copy of the state.
    pub(super) async fn begin_commit(
        &self,
        instances: &mut ProcessorBranches,
        reset: nervix_models::WasmStateReset,
        prepared: &mut Option<PreparedWasmStateReset>,
        response: ResetResponse,
    ) -> CommitStart {
        if prepared.is_none() {
            let preparation = WasmStateResetPreparation {
                request: reset.request().clone(),
                scope: *reset.scope(),
                branch_key: None,
                published: true,
                reason: reset.reason(),
            };
            return CommitStart::Prepare(PreparationAsked {
                preparation,
                then: AfterPreparation::Commit { reset, response },
            });
        }
        self.commit_prepared(instances, reset, prepared, response)
            .await;
        CommitStart::Answered
    }

    /// Commits a reset the unit has prepared, and answers the command.
    pub(super) async fn commit_prepared(
        &self,
        instances: &mut ProcessorBranches,
        reset: nervix_models::WasmStateReset,
        prepared: &mut Option<PreparedWasmStateReset>,
        response: ResetResponse,
    ) {
        let result = self.start_fresh_branches(instances, &reset, prepared).await;
        response.send(result).means_peer_left(PUBLICATION_REQUESTER);
    }

    /// Starts each branch the reset prepared and has not started yet again, with a fresh guest and
    /// that guest's first state as the branch's newest save in memory.
    ///
    /// The branch keeps its incarnation. Under another one the unit would take it for a branch its
    /// partition replaced, and stop it at the next change of the partition's branch table or before
    /// the branch's next batch, which would then wait for the disk.
    ///
    /// The replicas learn of the branches as they learn of any other branch that appears, and the
    /// saves reach them and the disk at the pace of every branch's state. A commit that failed to
    /// start a branch goes on from that branch when the reset is applied again.
    async fn start_fresh_branches(
        &self,
        instances: &mut ProcessorBranches,
        reset: &nervix_models::WasmStateReset,
        prepared: &mut Option<PreparedWasmStateReset>,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        let ProcessorRuntimeContext {
            runtime_handle: runtime,
            domain,
            ..
        } = self.unit;
        let template = self.template;
        let processor = ModelName::from(&template.owner.node.identifier);
        let current = prepared
            .as_mut()
            .verified("a commit starts its fresh branches only once its reset is prepared");
        if !current.matches(reset.request(), *reset.scope()) {
            return Err(Report::new(WasmStateResetRuntimeError::RequestConflict {
                processor,
            }));
        }
        current.published = true;
        let failed = || WasmStateResetRuntimeError::FreshBranch {
            processor: processor.clone(),
        };

        let execution_now = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "this task or branch transition attaches its retained domain clock before executing \
             in the selected lifetime",
            runtime.bind_domain_clock(domain)
        )
        .change_context_lazy(failed)?
        .snapshot()
        .change_context_lazy(failed)?
        .now();
        while let Some(branch) = current.unstarted.front_mut() {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the state-generation reset saves the first state of its one fresh guest before \
                 the guest's branch starts from it",
                runtime.save_fresh_wasm_state(domain, &processor, template.owner.unit, branch)
            )?;
            let key = branch.key.clone();
            let incarnation = match branch.incarnation {
                Some(kept) => kept,
                None => instances.next_incarnation(),
            };
            let task = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the missing or replacement branch installs one retained task under its branch \
                 key and incarnation",
                spawn_processor_branch_task(
                    self.unit.clone(),
                    template,
                    key.clone(),
                    VecDeque::new(),
                    ProcessorBranchLifetime::Appeared,
                    incarnation,
                )
            )
            .await
            .change_context_lazy(failed)?;
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the branch creation transition registers its one metric identity",
                runtime.observe_branch_created(domain, template.parametrizer.as_ref(), &key)
            );
            // The fresh branch takes the place its key kept while the reset replaced it, as one
            // that appears: its replicas hold nothing of its new lifetime yet.
            instances.remove(&key);
            instances.insert_external_changed(
                key,
                execution_now,
                incarnation,
                ProcessorBranchSlot::Live(task),
            );
            // The branch runs, so nothing of the guest it replaces is needed any more.
            current.unstarted.pop_front();
        }
        current.committed = true;
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "one published reset offers the lifecycle of the fresh branches it just installed, \
             once for all of them",
            template.offer_appeared_lifecycle(runtime, domain, instances)
        );
        Ok(())
    }
}

/// Ends a reset that is ready. A branch it stopped here and never started, on a node that applied
/// only the ready reset, begins afresh with its next input.
pub(super) fn complete_processor_wasm_state_reset(
    processor: &ModelName,
    instances: &mut ProcessorBranches,
    reset: &nervix_models::WasmStateReset,
    fence: &mut Option<nervix_models::WasmStateReset>,
    prepared: &mut Option<PreparedWasmStateReset>,
) -> error_stack::Result<(), WasmStateResetRuntimeError> {
    if let Some(current) = fence.as_ref()
        && (current.request() != reset.request() || current.scope() != reset.scope())
    {
        return Err(Report::new(WasmStateResetRuntimeError::RequestConflict {
            processor: processor.clone(),
        }));
    }
    if let Some(current) = prepared.as_ref()
        && !current.matches(reset.request(), *reset.scope())
    {
        return Err(Report::new(WasmStateResetRuntimeError::RequestConflict {
            processor: processor.clone(),
        }));
    }
    if let Some(ended) = prepared.take() {
        for branch in ended.unstarted {
            instances.remove(&branch.key);
        }
    }
    *fence = None;
    Ok(())
}
