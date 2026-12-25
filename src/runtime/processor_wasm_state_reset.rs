//! A processor task's part in a coordinated WASM guest-state reset.
//!
//! Layer: data plane.
//!
//! - **Owns.** Selecting the branches a reset's scope reaches, preparing their replacement
//!   lifetimes as a step beside the unit's loop, committing the prepared reset with the
//!   confirmations it waits for as a step too, aborting it, and completing it once the schedule
//!   marks it ready.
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
use nervix_branches::BranchLifetime;

use super::{
    parametrizer_partition::BranchTableView,
    processor_branch_task::*,
    processor_unit_steps::{StepDone, StepReach, UnitSteps},
    *,
};

pub(super) struct ProcessorWasmStateResetContext<'a> {
    runtime: &'a Runtime,
    domain: &'a DomainName,
    template: &'a Arc<BranchTemplate>,
}

impl<'a> ProcessorWasmStateResetContext<'a> {
    pub(super) fn new(
        runtime: &'a Runtime,
        domain: &'a DomainName,
        template: &'a Arc<BranchTemplate>,
    ) -> Self {
        Self {
            runtime,
            domain,
            template,
        }
    }
}

pub(super) fn processor_reset_target_keys(
    processor: &ModelName,
    template: &BranchTemplate,
    parts: &ProcessorParts,
    scope: WasmStateResetScope,
    branch_key: Option<BranchKey>,
    published_view: Option<&BranchTableView>,
) -> error_stack::Result<Vec<Option<BranchKey>>, WasmStateResetRuntimeError> {
    if template.owner.node.kind != ModelKind::WasmProcessor {
        return Err(Report::new(WasmStateResetRuntimeError::NotWasmProcessor {
            processor: processor.clone(),
        }));
    }
    match (template.parametrizer.as_ref(), scope, branch_key) {
        (None, WasmStateResetScope::Unparametrized, None) => Ok(vec![None]),
        (Some(_), WasmStateResetScope::Branch(selected), Some(branch))
            if branch.fingerprint() == selected =>
        {
            let live = match published_view {
                Some(view) => view.entry(&branch).is_some_and(|entry| !entry.draining),
                None => parts.contains_key(&Some(branch.clone())),
            };
            if live {
                Ok(vec![Some(branch)])
            } else {
                Err(Report::new(WasmStateResetRuntimeError::BranchUnavailable {
                    processor: processor.clone(),
                }))
            }
        }
        (Some(_), WasmStateResetScope::Branch(selected), None) => Ok(match published_view {
            Some(view) => view
                .decided()
                .filter(|(key, entry)| key.fingerprint() == selected && !entry.draining)
                .map(|(key, _)| Some(key.clone()))
                .collect(),
            None => parts
                .snapshot_entries()
                .into_iter()
                .map(|entry| entry.key)
                .filter(|key| {
                    key.as_ref()
                        .is_some_and(|branch| branch.fingerprint() == selected)
                })
                .collect(),
        }),
        (Some(_), WasmStateResetScope::AllBranches, None) => Ok(match published_view {
            Some(view) => view
                .decided()
                .filter(|(_, entry)| !entry.draining)
                .map(|(key, _)| Some(key.clone()))
                .collect(),
            None => parts
                .snapshot_entries()
                .into_iter()
                .map(|entry| entry.key)
                .collect(),
        }),
        _ => Err(Report::new(WasmStateResetRuntimeError::InvalidScope {
            processor: processor.clone(),
        })),
    }
}

async fn restore_processor_wasm_state_reset_branches(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    parts: &mut ProcessorParts,
    branches: &mut Vec<PreparedWasmStateResetBranch>,
) -> error_stack::Result<(), WasmStateResetRuntimeError> {
    let processor = ModelName::from(&template.owner.node.identifier);
    for mut branch in branches.drain(..) {
        nervix_primitives::task::consume_budget().await;
        let Some(handoff) = branch.previous.take() else {
            continue;
        };
        let restored_at = handoff.restored_at;
        let incarnation = handoff.incarnation;
        let key = branch.key.clone();
        let task = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the missing or replacement branch installs one retained task under its branch key \
             and incarnation",
            spawn_processor_branch_task(
                ProcessorRuntimeContext::new(runtime.clone(), domain.clone()),
                template,
                key.clone(),
                handoff.pending_materialized,
                ProcessorBranchLifetime::Restored,
                incarnation,
                // An aborted reset was never published, so its partition recorded nothing and the
                // branch resumes the generation it ran.
                BranchWasmGeneration::Recorded,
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
        parts.install_changed(
            &key,
            incarnation,
            restored_at,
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
    then: AfterPreparation,
}

/// One branch a reset's preparation reaches: its key, and its running slot unless the unit has
/// no branch for the key yet.
pub(super) struct ResetTarget {
    key: Option<BranchKey>,
    /// The lifetime of the branch, which the reset keeps: its fresh guest's first save names it.
    lifetime: BranchLifetime,
    running: Option<Arc<ProcessorBranchSlot>>,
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

/// The branches a reset in progress fences: their input waits until the reset is ready. A
/// preparation fences its scope before the reset publishes a generation, and a published reset
/// until it is ready.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WasmStateResetFence {
    request: CommandExecutionReference,
    scope: WasmStateResetScope,
}

impl WasmStateResetFence {
    /// The fence of a reset this unit prepared, before its generation is published.
    pub(super) fn preparing(
        request: CommandExecutionReference,
        scope: WasmStateResetScope,
    ) -> Self {
        Self { request, scope }
    }

    /// The fence of `reset`, while it is published and not ready yet.
    pub(super) fn of_published(reset: Option<&nervix_models::WasmStateReset>) -> Option<Self> {
        let reset = reset?;
        if reset.phase() != nervix_models::WasmStateResetPhase::Publishing {
            return None;
        }
        Some(Self::preparing(reset.request().clone(), *reset.scope()))
    }

    /// Whether the fence holds back input of the branch `branch` identifies.
    pub(super) fn contains(&self, branch: Option<&BranchKeyFingerprint>) -> bool {
        self.scope.contains(branch)
    }

    /// Whether the fence belongs to the reset `request` of `scope`.
    fn is_for(&self, request: &CommandExecutionReference, scope: &WasmStateResetScope) -> bool {
        &self.request == request && &self.scope == scope
    }
}

/// What the unit does once a reset's preparation has ended.
pub(super) enum PreparationEnd {
    /// The request is answered; a preparation that succeeded fences the reset's scope while the
    /// reset publishes.
    Answered {
        response: ResetResponse,
        result: error_stack::Result<(), WasmStateResetRuntimeError>,
        fence: Option<WasmStateResetFence>,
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
        fence: WasmStateResetFence,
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
        parts: &mut ProcessorParts,
        steps: &mut UnitSteps,
        prepared: &mut Option<PreparedWasmStateReset>,
        asked: PreparationAsked,
    ) -> PreparationStart {
        let PreparationAsked { preparation, then } = asked;
        let processor = ModelName::from(&self.template.owner.node.identifier);
        let fence = WasmStateResetFence::preparing(preparation.request.clone(), preparation.scope);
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
                Some(parametrizer) => match self.runtime.branch_partition_view_for_unit(
                    self.domain,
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
                },
                None => None,
            }
        } else {
            None
        };
        let targets = match processor_reset_target_keys(
            &processor,
            self.template,
            parts,
            preparation.scope,
            preparation.branch_key.clone(),
            published_view.as_deref(),
        ) {
            Ok(targets) => targets,
            Err(error) => {
                return PreparationStart::Ended(PreparationEnd::of(then, Err(error), fence));
            }
        };
        for key in &targets {
            if let Some(slot) = parts.get(key)
                && slot.is_changing()
            {
                return PreparationStart::Waits(PreparationAsked { preparation, then });
            }
        }
        let mut reached = Vec::with_capacity(targets.len());
        for key in targets {
            let running = match parts.get(&key) {
                Some(slot) => match slot.as_ref() {
                    ProcessorBranchSlot::Live(_) => Some(slot),
                    // A released key's state moves to the unit claiming it, whose own reset covers
                    // it. A changing one kept the preparation waiting above.
                    ProcessorBranchSlot::Released(_) | ProcessorBranchSlot::Changing => continue,
                },
                None => None,
            };
            let incarnation = match &key {
                None => None,
                Some(branch) => match parts.incarnation_of(&key) {
                    Some(incarnation) => Some(incarnation),
                    None => match published_view.as_deref() {
                        Some(view) => view.entry(branch).map(|entry| entry.incarnation),
                        None => None,
                    },
                },
            };
            let incarnation = match (&key, incarnation) {
                (Some(_), None) => {
                    let error = Report::new(WasmStateResetRuntimeError::BranchUnavailable {
                        processor: processor.clone(),
                    });
                    return PreparationStart::Ended(PreparationEnd::of(then, Err(error), fence));
                }
                (_, incarnation) => incarnation,
            };
            if running.is_some() {
                parts.replace_slot(&key, Arc::new(ProcessorBranchSlot::Changing));
            }
            reached.push(ResetTarget {
                key,
                lifetime: BranchLifetime::new(incarnation),
                running,
            });
        }
        let WasmStateResetPreparation {
            request,
            scope,
            published,
            ..
        } = preparation;
        let request = ResetPreparationRequest {
            request,
            scope,
            published,
            then,
        };
        let runtime = self.runtime.clone();
        let domain = self.domain.clone();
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
        parts: &mut ProcessorParts,
        steps: &mut UnitSteps,
        last_persisted_lru_lsm: &mut u64,
        prepared: &mut Option<PreparedWasmStateReset>,
        fence: &mut Option<WasmStateResetFence>,
        asked: PreparationAsked,
    ) -> Option<ProcessorNodeCommand> {
        match self.begin_prepare(parts, steps, prepared, asked) {
            PreparationStart::Started => None,
            PreparationStart::Ended(end) => {
                self.apply_preparation_end(
                    parts,
                    steps,
                    last_persisted_lru_lsm,
                    prepared,
                    fence,
                    end,
                )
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
        parts: &mut ProcessorParts,
        steps: &mut UnitSteps,
        last_persisted_lru_lsm: &mut u64,
        prepared: &mut Option<PreparedWasmStateReset>,
        fence: &mut Option<WasmStateResetFence>,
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
                self.commit_prepared(
                    parts,
                    steps,
                    last_persisted_lru_lsm,
                    reset,
                    prepared,
                    response,
                )
                .await;
            }
        }
    }

    /// Applies a reset's preparation that ended. A preparation that succeeded keeps what it built
    /// until the reset publishes, and the branches it stopped leave the unit's lifecycle. One that
    /// stopped short restarts every branch it stopped with the lifetime it handed over, and puts
    /// back the branches it never reached.
    pub(super) async fn finish_prepare(
        &self,
        parts: &mut ProcessorParts,
        prepared: &mut Option<PreparedWasmStateReset>,
        done: PreparedReset,
    ) -> PreparationEnd {
        let PreparedReset { request, outcome } = done;
        let ResetPreparationRequest {
            request,
            scope,
            published,
            then,
        } = request;
        let result = match outcome {
            Ok(branches) => {
                for branch in &branches {
                    parts.remove(&branch.key);
                }
                *prepared = Some(PreparedWasmStateReset {
                    request: request.clone(),
                    scope,
                    published,
                    branches,
                });
                Ok(())
            }
            Err(shortfall) => self.put_back(parts, shortfall).await,
        };
        let fence = WasmStateResetFence::preparing(request, scope);
        PreparationEnd::of(then, result, fence)
    }

    /// Puts back what a preparation that stopped short took, and returns why it stopped.
    async fn put_back(
        &self,
        parts: &mut ProcessorParts,
        shortfall: PreparationShortfall,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        let PreparationShortfall {
            mut stopped,
            ended,
            unreached,
            error,
        } = shortfall;
        for branch in &stopped {
            parts.remove(&branch.key);
        }
        let restored = restore_processor_wasm_state_reset_branches(
            self.runtime,
            self.domain,
            self.template,
            parts,
            &mut stopped,
        )
        .await;
        if let Some(ended) = ended {
            parts.remove(&ended.key);
        }
        // A branch the preparation never reached kept running and its metric identity: it only
        // takes its input again.
        for target in unreached {
            let Some(running) = target.running else {
                continue;
            };
            parts.replace_slot(&target.key, running);
        }
        restored?;
        Err(error)
    }
}

/// Stops each branch a reset reaches, which hands over the lifetime it ends, and builds its fresh
/// guest, one branch after another.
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
        let previous = match &target.running {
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
                        ProcessorBranchStopMode::Handoff(response),
                        runtime.graceful_task_stop()
                    )
                )
                .await;
                match receiver.await {
                    Ok(handoff) => Some(handoff),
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
            template.prepare_fresh_wasm_state(runtime, domain, target.key.clone(), target.lifetime)
        )
        .await;
        match initial_state {
            Ok(initial_state) => branches.push(PreparedWasmStateResetBranch {
                key: target.key,
                initial_state: Some(initial_state),
                previous,
                activated: false,
            }),
            Err(error) => {
                branches.push(PreparedWasmStateResetBranch {
                    key: target.key,
                    initial_state: None,
                    previous,
                    activated: false,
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
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    parts: &mut ProcessorParts,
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
    let mut current = prepared
        .take()
        .verified("the reset preparation was observed immediately before this take");
    restore_processor_wasm_state_reset_branches(
        runtime,
        domain,
        template,
        parts,
        &mut current.branches,
    )
    .await
}

/// One fresh branch's first save, which a reset's commit makes the first checkpoint of its new
/// generation.
struct InitialSave {
    key: Option<BranchKey>,
    /// The fresh guest's save, sealed with its branch's lifetime.
    stored: Vec<u8>,
}

/// What a reset's commit reports once its confirmations have ended.
pub(super) struct ConfirmedReset {
    response: ResetResponse,
    /// How many of the first saves it was given the commit made checkpoints, in the order it was
    /// given them.
    committed: usize,
    result: error_stack::Result<(), WasmStateResetRuntimeError>,
}

/// How a published reset's commit starts.
pub(super) enum CommitStart {
    /// The unit has not prepared the reset yet: its preparation runs first, and the commit follows
    /// it.
    Prepare(PreparationAsked),
    /// The commit started its fresh branches and waits for its confirmations as a step, or it
    /// failed before them and was answered.
    Started,
}

impl ProcessorWasmStateResetContext<'_> {
    /// Commits a published reset: starts a fresh branch for each branch it prepared and offers the
    /// recreated branch lifecycle to the replicas, all in the unit's loop, as they wait for nothing
    /// there. The replicas' confirmation of that lifecycle and each fresh branch's first save run as
    /// a step, and the command is answered once they end.
    pub(super) async fn begin_commit(
        &self,
        parts: &mut ProcessorParts,
        steps: &mut UnitSteps,
        last_persisted_lru_lsm: &mut u64,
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
            };
            return CommitStart::Prepare(PreparationAsked {
                preparation,
                then: AfterPreparation::Commit { reset, response },
            });
        }
        self.commit_prepared(
            parts,
            steps,
            last_persisted_lru_lsm,
            reset,
            prepared,
            response,
        )
        .await;
        CommitStart::Started
    }

    /// Commits a reset the unit has prepared: starts its fresh branches, and waits for the commit's
    /// confirmations as a step, answering the command once they end.
    pub(super) async fn commit_prepared(
        &self,
        parts: &mut ProcessorParts,
        steps: &mut UnitSteps,
        last_persisted_lru_lsm: &mut u64,
        reset: nervix_models::WasmStateReset,
        prepared: &mut Option<PreparedWasmStateReset>,
        response: ResetResponse,
    ) {
        match self
            .start_fresh_branches(parts, last_persisted_lru_lsm, &reset, prepared)
            .await
        {
            Ok(confirmation) => {
                let runtime = self.runtime.clone();
                let domain = self.domain.clone();
                let processor = ModelName::from(&self.template.owner.node.identifier);
                let unit = self.template.owner.unit;
                steps.start_unit_step(StepReach::Reset(*reset.scope()), async move {
                    let (committed, result) =
                        confirm_reset(&runtime, &domain, &processor, unit, confirmation).await;
                    StepDone::Confirmed(ConfirmedReset {
                        response,
                        committed,
                        result,
                    })
                });
            }
            Err(error) => {
                response
                    .send(Err(error))
                    .means_peer_left(PUBLICATION_REQUESTER);
            }
        }
    }

    /// Starts the fresh branch of each branch the reset prepared and has not started yet, and
    /// offers and persists the branch lifecycle that names them, returning what the commit's
    /// confirmations need.
    async fn start_fresh_branches(
        &self,
        parts: &mut ProcessorParts,
        last_persisted_lru_lsm: &mut u64,
        reset: &nervix_models::WasmStateReset,
        prepared: &mut Option<PreparedWasmStateReset>,
    ) -> error_stack::Result<ResetConfirmation, WasmStateResetRuntimeError> {
        let runtime = self.runtime;
        let domain = self.domain;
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

        let execution_now = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "this task or branch transition attaches its retained domain clock before executing \
             in the selected lifetime",
            runtime.bind_domain_clock(domain)
        )
        .change_context_lazy(|| WasmStateResetRuntimeError::InitialCheckpoint {
            processor: processor.clone(),
        })?
        .snapshot()
        .change_context_lazy(|| WasmStateResetRuntimeError::InitialCheckpoint {
            processor: processor.clone(),
        })?
        .now();
        for branch in &mut current.branches {
            nervix_primitives::task::consume_budget().await;
            if branch.activated {
                continue;
            }
            let key = branch.key.clone();
            // The reset gives the branch a fresh guest, not a new lifetime. A branch its partition
            // removed while the reset ran has nothing to start.
            let Some(incarnation) = parts.decided_lifetime(&key) else {
                branch.activated = true;
                continue;
            };
            let task = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the missing or replacement branch installs one retained task under its branch \
                 key and incarnation",
                spawn_processor_branch_task(
                    ProcessorRuntimeContext::new(runtime.clone(), domain.clone()),
                    template,
                    key.clone(),
                    VecDeque::new(),
                    ProcessorBranchLifetime::Appeared,
                    incarnation,
                    BranchWasmGeneration::Begun(reset.generation()),
                )
            )
            .await
            .change_context_lazy(|| WasmStateResetRuntimeError::InitialCheckpoint {
                processor: processor.clone(),
            })?;
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the branch creation transition registers its one metric identity",
                runtime.observe_branch_created(domain, template.parametrizer.as_ref(), &key)
            );
            parts.install_changed(
                &key,
                incarnation,
                execution_now,
                ProcessorBranchSlot::Live(task),
            );
            branch.activated = true;
        }
        // Branches outside the reset read on and advance the lifecycle meanwhile. The replicas
        // confirm a revision that the offer below covers.
        let lifecycle_version = parts.version();
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a committed guest-state reset offers the recreated branch lifecycle to the replicas \
             once, as the new generation begins",
            publish_branch_lru_snapshot(runtime, domain, template, parts)
        )
        .change_context_lazy(|| WasmStateResetRuntimeError::InitialCheckpoint {
            processor: processor.clone(),
        })?;
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "explicit checkpoint cadence or terminal teardown captures one branch lifecycle \
             generation; the record path does not invoke it",
            persist_branch_lru_snapshot(runtime, domain, template, parts, last_persisted_lru_lsm,)
        )
        .change_context_lazy(|| WasmStateResetRuntimeError::InitialCheckpoint {
            processor: processor.clone(),
        })?;
        let branch_lru =
            branch_lru_placement(runtime, domain, template).change_context_lazy(|| {
                WasmStateResetRuntimeError::InitialCheckpoint {
                    processor: processor.clone(),
                }
            })?;
        let mut saves = Vec::with_capacity(current.branches.len());
        for branch in &current.branches {
            let Some(initial_state) = branch.initial_state.as_ref() else {
                continue;
            };
            saves.push(InitialSave {
                key: branch.key.clone(),
                stored: initial_state.clone(),
            });
        }
        let records = self.branch_generation_records(parts, reset, current);
        Ok(ResetConfirmation {
            branch_lru,
            lifecycle_version,
            generation: reset.generation(),
            records,
            saves,
        })
    }

    /// What the partition records for a reset of one branch: the lifetime the reset's fresh
    /// branch runs in, and the placement of the generation it replaces, which ends once the new
    /// one is committed. A reset of every branch or of unparametrized execution records nothing
    /// per branch: its generation is every branch's, which the schedule publishes.
    fn branch_generation_records(
        &self,
        parts: &ProcessorParts,
        reset: &nervix_models::WasmStateReset,
        current: &PreparedWasmStateReset,
    ) -> Option<BranchGenerationRecords> {
        let WasmStateResetScope::Branch(_) = reset.scope() else {
            return None;
        };
        let parametrizer = self
            .template
            .parametrizer
            .clone()
            .verified("preparation refuses a branch reset of an unparametrized processor");
        let processor = ModelName::from(&self.template.owner.node.identifier);
        let mut branches = Vec::new();
        for branch in &current.branches {
            let Some(key) = branch.key.clone() else {
                continue;
            };
            let Some(incarnation) = parts.decided_lifetime(&branch.key) else {
                continue;
            };
            let own = self.runtime.recorded_branch_wasm_generation(
                self.domain,
                &parametrizer,
                &key,
                incarnation,
                &processor,
            );
            let superseded = self
                .runtime
                .run_wasm_state_placement_for_branch(
                    self.domain,
                    processor.clone(),
                    self.template.owner.unit,
                    Some(key.clone()),
                    own,
                )
                .ok();
            branches.push(BranchGenerationRecord {
                key,
                incarnation,
                superseded,
            });
        }
        Some(BranchGenerationRecords {
            parametrizer,
            branches,
        })
    }

    /// Applies a reset's commit whose confirmations ended: each first save it committed is no
    /// longer kept, and once all are committed neither are the lifetimes the reset replaced.
    pub(super) fn finish_commit(
        prepared: &mut Option<PreparedWasmStateReset>,
        confirmed: ConfirmedReset,
    ) {
        let ConfirmedReset {
            response,
            committed,
            result,
        } = confirmed;
        let current = prepared.as_mut().verified(
            "a commit's confirmations run as the unit's one reset step, which nothing else \
             changing the reset runs beside",
        );
        let mut left = committed;
        for branch in &mut current.branches {
            if left == 0 {
                break;
            }
            if branch.initial_state.take().is_some() {
                left = left
                    .checked_sub(1)
                    .verified("the loop stops once no committed save is left");
            }
        }
        if result.is_ok() {
            for branch in &mut current.branches {
                branch.previous.take();
            }
        }
        response.send(result).means_peer_left(PUBLICATION_REQUESTER);
    }
}

/// What a reset's commit waits for once its fresh branches started: the partition's record of
/// each reset branch's generation, the replicas' copy of the branch lifecycle version that names
/// them, and each fresh branch's first save.
struct ResetConfirmation {
    branch_lru: RuntimeStatePlacement,
    lifecycle_version: u64,
    generation: WasmStateGeneration,
    /// `None` for a reset of every branch or of unparametrized execution, whose generation the
    /// schedule publishes.
    records: Option<BranchGenerationRecords>,
    saves: Vec<InitialSave>,
}

/// The branches a reset of one branch began a generation for, at the partition that records it.
struct BranchGenerationRecords {
    parametrizer: ParametrizerName,
    branches: Vec<BranchGenerationRecord>,
}

impl BranchGenerationRecords {
    /// Has the partition owner record each branch's new `generation`, save it and publish it, so
    /// a later owner of the branch's unit, and the partition's own successor, run that generation.
    async fn record(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        processor: &ModelName,
        generation: WasmStateGeneration,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        for record in &self.branches {
            nervix_primitives::task::consume_budget().await;
            runtime
                .record_branch_wasm_generation(
                    BranchWasmLifetime {
                        domain,
                        parametrizer: &self.parametrizer,
                        key: &record.key,
                        incarnation: record.incarnation,
                        processor: processor.clone(),
                    },
                    generation,
                )
                .await
                .change_context_lazy(|| WasmStateResetRuntimeError::RecordBranchGeneration {
                    processor: processor.clone(),
                })?;
        }
        Ok(())
    }

    /// Ends, on this owner, the guest state of the generation each branch ran before `generation`.
    /// Each replica ends its copy when it installs the lifecycle that names the new one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed reset of one branch ends the generations it replaced once"
        )
    )]
    fn retire_superseded(
        self,
        runtime: &Runtime,
        processor: &ModelName,
        generation: WasmStateGeneration,
    ) -> error_stack::Result<(), WasmStateResetRuntimeError> {
        for record in self.branches {
            let Some(superseded) = record.superseded else {
                continue;
            };
            let RuntimeState::WasmProcessor {
                generation: previous,
                ..
            } = superseded.state
            else {
                continue;
            };
            if previous == generation {
                continue;
            }
            runtime
                .retire_superseded_wasm_guest_state(&superseded)
                .change_context_lazy(|| WasmStateResetRuntimeError::RetireSupersededGeneration {
                    processor: processor.clone(),
                })?;
        }
        Ok(())
    }
}

/// One branch a reset of that branch alone began a generation for.
struct BranchGenerationRecord {
    key: BranchKey,
    incarnation: u64,
    /// The placement of the generation the branch ran before, which ends once the new one is
    /// committed. `None` when the branch ran none this node could place.
    superseded: Option<RuntimeStatePlacement>,
}

/// Waits for the replicas to hold the reset's branch lifecycle, then makes each first save the
/// first checkpoint of its branch's new generation, in order. Returns how many it committed and
/// how the confirmations ended.
async fn confirm_reset(
    runtime: &Runtime,
    domain: &DomainName,
    processor: &ModelName,
    unit: Unit,
    confirmation: ResetConfirmation,
) -> (usize, error_stack::Result<(), WasmStateResetRuntimeError>) {
    let ResetConfirmation {
        branch_lru,
        lifecycle_version,
        generation,
        records,
        saves,
    } = confirmation;
    // The partition owner records each reset branch's generation before anything of it is
    // committed.
    if let Some(records) = &records
        && let Err(error) = records.record(runtime, domain, processor, generation).await
    {
        return (0, Err(error));
    }
    let confirmed = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "the state-generation reset confirms its exact branch lifecycle before publishing the \
         replacement save",
        runtime.confirm_branch_lru_checkpoint(&branch_lru, lifecycle_version)
    )
    .await
    .change_context_lazy(|| WasmStateResetRuntimeError::InitialCheckpoint {
        processor: processor.clone(),
    });
    if let Err(error) = confirmed {
        return (0, Err(error));
    }
    let mut committed = 0_usize;
    for save in saves {
        nervix_primitives::task::consume_budget().await;
        let InitialSave { key, stored } = save;
        let saved = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the state-generation reset installs and commits its one initial replacement save",
            runtime.commit_wasm_state_reset_checkpoint(
                domain, processor, unit, key, generation, stored
            )
        )
        .await;
        if let Err(error) = saved {
            return (committed, Err(error));
        }
        committed = committed
            .checked_add(1)
            .verified("a reset commits at most one save per branch it prepared");
    }
    let Some(records) = records else {
        return (committed, Ok(()));
    };
    let retired = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "the state-generation reset ends the generations its committed saves replaced once",
        records.retire_superseded(runtime, processor, generation)
    );
    (committed, retired)
}

pub(super) fn complete_processor_wasm_state_reset(
    processor: &ModelName,
    reset: &nervix_models::WasmStateReset,
    fence: &mut Option<WasmStateResetFence>,
    prepared: &mut Option<PreparedWasmStateReset>,
) -> error_stack::Result<(), WasmStateResetRuntimeError> {
    if let Some(current) = fence.as_ref()
        && !current.is_for(reset.request(), reset.scope())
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
    *prepared = None;
    *fence = None;
    Ok(())
}
