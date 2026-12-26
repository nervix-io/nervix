//! Restoring the branches a processor task owns before the task accepts input.
//!
//! Layer: data plane.
//!
//! - **Owns.** Installing every branch a processor's branch lifecycle checkpoint or its previous
//!   task's handoff names, all of them or none, except a branch the checkpoint names although
//!   another unit has its newest state; releasing that lifecycle only once they are installed, and
//!   telling the unit's replicas of it again then; building the branches on executor work that
//!   waits for capacity instead of being refused, while telling the task when it waits so that the
//!   task answers its commands meanwhile; when the owners of the lists that decide about the
//!   restored branches are asked about them; and what a failed attempt waits for before the next
//!   one.
//! - **Depends on.** Planned processor templates, processor branch startup, the runtime's
//!   restorable branch lifecycle, the save of a unit's branch list, the confirmation of the lists
//!   that decide about its branches, what the unit's partition tells of the keys the unit can have
//!   claimed, the bounded executor's capacity waits and the runtime's announcements of published
//!   state assignments and installed branch lifecycles.
//! - **Must not know.** Plexus text, control-plane transactions, consensus, or connector protocols.
//!
//! An attempt that fails because what it reads has not arrived on this node yet waits for it: a
//! state identity for the next published state assignment, the lifecycle of handed-over branches
//! for the next lifecycle this node installs, and whether a unit can have claimed a key that a
//! change of the partition count moved to it for the word of its partition's owner. Each attempt
//! subscribes to the first two before it reads anything, so one that arrives while the attempt runs
//! starts the next one, and the owner's word stays known. Any other failure, such as a checkpoint
//! that does not decode or a window larger than its whole memory class, fails the same way however
//! often it is tried: the restore makes no further attempt on this node, and its branches stay
//! pending for a successor to restore. A node database that cannot be read stops the node where the
//! read fails, so no attempt sees that failure.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "restoring a processor's branches installs their retained execution state when \
                  its task starts"
    )
)]

use error_stack::ResultExt as _;
use nervix_execution::CapacityWaits;

use super::{
    branch_runtime::save_restored_branch_list,
    capacity_attempt::CapacityAttempt,
    parametrizer_partition::{PriorClaim, TableAtRead, TableBeforeRead},
    partition_claims::UnitPartitionTransition,
    reorderer::held_copy::{report_continued_branches, report_lost_branches},
    *,
};

/// Whether a processor task runs every branch it restores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnitRestore {
    /// A branch the task has yet to restore can have state this node does not show.
    Pending,
    /// Every branch the task restored runs, and the state it retained is published. A task restores
    /// its branches once, so this never changes back.
    Finished,
}

/// Where the branches a processor task restores come from.
enum ProcessorBranchRestoreSource {
    /// The branches the processor's branch lifecycle checkpoint names, whether a transfer left it
    /// on this node, this node holds it, or its storage keeps it.
    Lifecycle,
    /// The branches the processor's previous task on this node handed over, with the input each
    /// of them still had pending.
    Handoffs(Vec<ProcessorBranchHandoff>),
}

/// The branches a processor task installs before it accepts input, kept until every one of them
/// runs so that a failed attempt loses none of them.
pub(super) struct PendingProcessorBranchRestore {
    source: ProcessorBranchRestoreSource,
    next: NextAttempt,
    /// What the restore asked about the lists that decide about its branches, once an attempt read
    /// which branches those are.
    asked: Option<AskedLists>,
}

/// When a pending restore makes its next attempt.
enum NextAttempt {
    /// At once: no attempt ran yet, or what the last one waited for arrived.
    Due,
    /// An attempt runs, subscribed before it read anything to what ends a cause it may fail on.
    Running(RestoreAnnouncements),
    /// Once this announcement, which ends the cause the last attempt failed on, changes.
    Awaiting(watch::Receiver<u64>),
    /// Once the unit's partition tells whether the unit can have claimed every key it names.
    AwaitingOwner(Arc<TableAtRead>),
    /// Never on this node: the last attempt failed on a cause nothing announces the end of.
    Failed,
}

/// The announcements an attempt takes before it reads what it restores from.
struct RestoreAnnouncements {
    /// State assignments published on this node, which publish the identities of its states.
    assignments: watch::Receiver<u64>,
    /// Branch lifecycles that become readable on this node.
    lifecycles: watch::Receiver<u64>,
}

/// What a restore asked about the lists that decide about its unit's branches.
struct AskedLists {
    /// The lifecycle the restore had read before it asked. Another one can name other branches, so
    /// an attempt that reads another one asks anew.
    lifecycle: nervix_models::CheckpointRevision,
    /// What tells which keys the unit can have claimed by then, while a partition transition moves
    /// keys to it and this node knows the table of its partition.
    claims: Option<Arc<TableAtRead>>,
    confirmation: ListConfirmation,
}

/// What a finished restore leaves its unit to compare with its partition's list of branches.
#[derive(Debug)]
pub(super) struct FinishedRestore {
    /// Whether any branch continued from a copy whose rows the list decides about.
    pub(super) copies_await_list: bool,
    /// Whether the lists this node knows may decide about the restored branches.
    pub(super) confirmation: ListConfirmation,
}

/// One attempt of a pending restore. It builds every branch the restore names, opening their
/// retained state on executor work that waits for a CPU permit, or for room in a full memory
/// class, and it tells its task whenever that work waits.
pub(super) type ProcessorBranchRestoreAttempt = CapacityAttempt<RestoreBuilt>;

/// What one attempt built: every branch its restore names with the lifecycle that names them,
/// nothing when the processor never formed a lifecycle, or why it could not build them.
pub(super) type RestoreBuilt = error_stack::Result<Option<BuiltBranches>, ProcessorBranchTaskError>;

/// The lifecycle a restore's branches belong to and the lifetime each of them resumes.
struct RestorePlan {
    lifecycle: RestorableBranchLifecycle,
    lifetimes: Vec<BranchSnapshotEntry<Option<BranchKey>>>,
    /// How many branches the lifecycle names although their keys had moved to another unit since,
    /// which has their newest state.
    moved_away: usize,
}

/// Every branch one attempt built and has not started yet, with the lifecycle that names them.
pub(super) struct BuiltBranches {
    lifecycle: RestorableBranchLifecycle,
    branches: Vec<BuiltBranch>,
    /// How many branches of the lifecycle the restore leaves out, since they moved away.
    moved_away: usize,
}

/// One branch an attempt built, with the lifetime it resumes.
struct BuiltBranch {
    branch: PreparedProcessorBranch,
    lifetime: BranchSnapshotEntry<Option<BranchKey>>,
}

/// What installing every branch of one restore left its unit.
struct InstalledBranches {
    /// The revision of the unit's lifecycle that its replicas were told of, or nothing where this
    /// node cannot say. It is the one the branches resumed, or an earlier one.
    offered: Option<u64>,
    /// Whether any of them continued from a copy whose rows the partition's list of branches
    /// decides about: a window's running copy, or the rows a reorderer held.
    copies_await_list: bool,
}

impl PendingProcessorBranchRestore {
    /// The restore a new processor task performs first: the branches its previous task handed
    /// over, or the branches its lifecycle checkpoint names when there are none.
    pub(super) fn new(handoffs: Vec<ProcessorBranchHandoff>) -> Self {
        let source = if handoffs.is_empty() {
            ProcessorBranchRestoreSource::Lifecycle
        } else {
            ProcessorBranchRestoreSource::Handoffs(handoffs)
        };
        Self {
            source,
            next: NextAttempt::Due,
            asked: None,
        }
    }

    /// Whether the next attempt may begin now.
    pub(super) fn attempt_due(&self) -> bool {
        matches!(self.next, NextAttempt::Due)
    }

    /// Whether the restore makes no further attempt on this node.
    pub(super) fn has_failed(&self) -> bool {
        matches!(self.next, NextAttempt::Failed)
    }

    /// Resolves once what the last failed attempt waits for arrived, so the next attempt is due.
    /// Never resolves while an attempt is due or runs, or once the restore failed for good.
    pub(super) async fn until_due(&mut self) {
        match &mut self.next {
            NextAttempt::Awaiting(announcement) => {
                if announcement.changed().await.is_err() {
                    // The runtime that announces is gone with its node, which ends this task.
                    std::future::pending::<()>().await;
                }
            }
            NextAttempt::AwaitingOwner(claims) => claims.until_answered().await,
            NextAttempt::Due | NextAttempt::Running(_) | NextAttempt::Failed => {
                std::future::pending::<()>().await;
            }
        }
        self.next = NextAttempt::Due;
    }

    /// The branches a processor whose restore is still pending hands to its successor, which
    /// restores them in its place.
    pub(super) fn into_handoffs(self) -> Vec<ProcessorBranchHandoff> {
        match self.source {
            ProcessorBranchRestoreSource::Lifecycle => Vec::new(),
            ProcessorBranchRestoreSource::Handoffs(handoffs) => handoffs,
        }
    }

    /// Begin one attempt to restore every branch this restore names.
    ///
    /// The attempt reads the lifecycle those branches belong to at once. It then builds each
    /// branch, opening its retained state through an executor handle that waits for capacity
    /// rather than being refused and that tells the attempt while it waits. Nothing the attempt
    /// builds runs, and nothing is taken from this restore, until [`Self::finish`] installs it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one restore attempt reads the processor's retained branch lifecycle and \
                      begins building its branch lifetimes"
        )
    )]
    pub(super) fn begin(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
    ) -> ProcessorBranchRestoreAttempt {
        self.subscribe(&context.runtime_handle);
        match self.plan(context, template) {
            Err(error) => ProcessorBranchRestoreAttempt::ended(Err(error)),
            // The processor has never formed a branch lifecycle, so it has no branch to restore.
            Ok(None) => ProcessorBranchRestoreAttempt::ended(Ok(None)),
            Ok(Some(plan)) if plan.lifetimes.is_empty() => {
                ProcessorBranchRestoreAttempt::ended(Ok(Some(BuiltBranches {
                    lifecycle: plan.lifecycle,
                    branches: Vec::new(),
                    moved_away: plan.moved_away,
                })))
            }
            Ok(Some(plan)) => {
                let waits = CapacityWaits::new();
                let executor = context.runtime_handle.executor().reporting_waits_to(&waits);
                let built = plan.build(context.clone(), Arc::new(template.clone()), executor);
                ProcessorBranchRestoreAttempt::start(waits, built)
            }
        }
    }

    /// The lifecycle this restore's branches belong to, with the lifetime each resumes, or nothing
    /// when the processor never formed a lifecycle and the restore names no handed-over branch.
    ///
    /// A key the lifecycle names although another unit has its newest state is left out, as if the
    /// unit had stored a lifecycle after it forgot the key.
    fn plan(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
    ) -> error_stack::Result<Option<RestorePlan>, ProcessorBranchTaskError> {
        let runtime = &context.runtime_handle;
        // Taken before the lifecycle is read: the partition can take a key over meanwhile.
        let table = match &template.partition_transition {
            Some(transition) => runtime.table_of_claims(&context.domain, transition),
            None => None,
        };
        let placement = branch_lru_placement(runtime, &context.domain, template)
            .change_context(ProcessorBranchTaskError::ReadLruSnapshot)?;
        let lifecycle = runtime
            .restorable_branch_lru_snapshot(&placement)
            .change_context(ProcessorBranchTaskError::ReadLruSnapshot)?;
        match &self.source {
            ProcessorBranchRestoreSource::Lifecycle => {
                let Some(lifecycle) = lifecycle else {
                    return Ok(None);
                };
                let mut lifetimes = lifecycle
                    .branches()
                    .change_context(ProcessorBranchTaskError::DecodeLruSnapshot)?;
                let named = lifetimes.len();
                lifetimes.retain(|lifetime| !template.has_moved_away(&lifetime.key));
                let moved_away = named
                    .checked_sub(lifetimes.len())
                    .assured("retaining some of the branches leaves no more than there were");
                let mut plan = RestorePlan {
                    lifecycle,
                    lifetimes,
                    moved_away,
                };
                let claims = self.ask_about_lists(context, template, &plan, table);
                if let (Some(transition), Some(claims)) =
                    (template.partition_transition.as_ref(), claims)
                    && let Err(error) = plan.leave_out_unclaimed(transition, &claims)
                {
                    self.next = NextAttempt::AwaitingOwner(claims);
                    return Err(error);
                }
                Ok(Some(plan))
            }
            ProcessorBranchRestoreSource::Handoffs(handoffs) => {
                let Some(lifecycle) = lifecycle else {
                    return Err(Report::new(
                        ProcessorBranchTaskError::HandedOffLifecycleUnavailable,
                    ));
                };
                let mut lifetimes = Vec::with_capacity(handoffs.len());
                for handoff in handoffs {
                    if handoff.incarnation > lifecycle.lsm() {
                        return Err(Report::new(
                            ProcessorBranchTaskError::HandedOffLifetimeAfterLifecycle {
                                branch: BranchScope::from(&handoff.key),
                                incarnation: handoff.incarnation,
                                lsm: lifecycle.lsm(),
                            },
                        ));
                    }
                    lifetimes.push(BranchSnapshotEntry {
                        key: handoff.key.clone(),
                        last_ingestion: handoff.restored_at,
                        incarnation: handoff.incarnation,
                    });
                }
                let plan = RestorePlan {
                    lifecycle,
                    lifetimes,
                    moved_away: 0,
                };
                // The unit had every one of these branches, so no table has to tell that.
                self.ask_about_lists(context, template, &plan, None);
                Ok(Some(plan))
            }
        }
    }

    /// Asks the owners of the lists that decide about the branches of `plan` whether the lists this
    /// node knows still are theirs, unless an earlier attempt asked for the same lifecycle. Returns
    /// what tells which of the keys that a partition transition moves to the unit it can have
    /// claimed, by the `table` this node held before the unit read the lifecycle.
    ///
    /// The question comes after the lifecycle was read: whatever that names began before, so the
    /// answers cover it.
    fn ask_about_lists(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        plan: &RestorePlan,
        table: Option<TableBeforeRead>,
    ) -> Option<Arc<TableAtRead>> {
        let parametrizer = template.parametrizer.as_ref()?;
        if plan.lifetimes.is_empty() {
            return None;
        }
        let lifecycle = plan.lifecycle.revision();
        if let Some(asked) = &self.asked
            && asked.lifecycle == lifecycle
        {
            return asked.claims.clone();
        }
        let claims = table.map(|table| Arc::new(table.lifecycle_read()));
        let confirmation = ListConfirmation::ask(
            &context.runtime_handle,
            &context.domain,
            parametrizer,
            template.owner.unit,
            template.partition_transition.as_ref(),
        );
        self.asked = Some(AskedLists {
            lifecycle,
            claims: claims.clone(),
            confirmation,
        });
        claims
    }

    /// Install every branch `attempt` built into `instances`, all of them or none, release the
    /// lifecycle that names them and tell the unit's replicas of it. Returns what the unit still
    /// has to compare with its partition's list of branches.
    ///
    /// A failed attempt leaves `instances`, the lifecycle and the handed-over input as they were,
    /// and the next attempt waits for what can end the failure.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one finished restore attempt installs the processor's retained branch \
                      lifetimes"
        )
    )]
    pub(super) fn finish(
        &mut self,
        attempt: ProcessorBranchRestoreAttempt,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &mut ProcessorBranches,
        last_persisted_lru_lsm: &mut u64,
    ) -> error_stack::Result<FinishedRestore, ProcessorBranchTaskError> {
        let built = attempt
            .into_outcome()
            .verified("the task finishes an attempt only once its build has ended");
        let built = match built {
            Ok(built) => {
                self.next = NextAttempt::Due;
                built
            }
            Err(error) => {
                self.failed(&error);
                return Err(error);
            }
        };
        let confirmation = match self.asked.take() {
            Some(asked) => asked.confirmation,
            None => ListConfirmation::without_restored_branches(),
        };
        let Some(built) = built else {
            return Ok(FinishedRestore {
                copies_await_list: false,
                confirmation,
            });
        };
        let installed = built.start(context, template, instances, &mut self.source);
        installed.tell_replicas(context, template, instances, last_persisted_lru_lsm);
        Ok(FinishedRestore {
            copies_await_list: installed.copies_await_list,
            confirmation,
        })
    }
}

impl InstalledBranches {
    /// Tell the unit's replicas of the lifecycle these branches resumed, and leave in
    /// `last_persisted_lru_lsm` the revision they were told of last.
    ///
    /// A replica takes a branch's state only once it holds a lifecycle that names the branch, and it
    /// is sent only what this process published. Branches that take no input do not change their
    /// lifecycle, so a replica assigned since the process started would keep nothing of them until
    /// their next input. The lifecycle a previous task of the unit in this process published is
    /// neither stored nor published again, unless the task was cut off before it stored it.
    ///
    /// A lifecycle that the replicas may not have been told of before counts as changed: the unit's
    /// next periodic snapshot tells them, which is no sooner than they are to hear of a key it no
    /// longer names.
    fn tell_replicas(
        &self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        last_persisted_lru_lsm: &mut u64,
    ) {
        let Some(offered) = self.offered else {
            return;
        };
        *last_persisted_lru_lsm = offered;
        if offered != instances.version() {
            return;
        }
        if let Err(error) = save_restored_branch_list(
            &context.runtime_handle,
            &context.domain,
            template,
            instances,
            last_persisted_lru_lsm,
        ) {
            // The unit's next lifecycle snapshot stores and publishes it instead.
            *last_persisted_lru_lsm = 0;
            warn!(
                domain = context.domain.as_str(),
                processor = template.owner.node.identifier.as_str(),
                error = %format_args!("{error:#}"),
                "failed to publish the restored branches of a processor to its replicas"
            );
        }
    }
}

/// Report the `branches` branches of a unit that a restore brought back from their copies and that
/// ended because the partition's list of branches does not name them.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit compares the copies its restore brought back with its partition's list \
                  once"
    )
)]
pub(super) fn report_lost_copies(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    branches: usize,
) {
    let processor = ModelName::from(&template.owner.node.identifier);
    match template.owner.node.kind {
        ModelKind::Reorderer => report_lost_branches(&context.domain, &processor, branches),
        _ => WindowRecoveries::report_lost_branches(
            &context.runtime_handle,
            &context.domain,
            &processor,
            branches,
        ),
    }
}

impl PendingProcessorBranchRestore {
    /// Subscribes, as an attempt begins and before it reads anything, to what ends a cause it may
    /// fail on, so what arrives while it runs ends the wait of a failure it meets.
    fn subscribe(&mut self, runtime: &Runtime) {
        self.next = NextAttempt::Running(RestoreAnnouncements {
            assignments: runtime.state_assignment_publications(),
            lifecycles: runtime.branch_lifecycle_installs(),
        });
    }

    /// Makes the next attempt wait for what ends the cause the running one failed on, or fails the
    /// restore for good when nothing announces its end.
    fn failed(&mut self, error: &Report<ProcessorBranchTaskError>) {
        self.next = match std::mem::replace(&mut self.next, NextAttempt::Failed) {
            NextAttempt::Running(announcements) => announcements.awaited_after(error),
            // The attempt found that only the partition's owner can end its cause.
            NextAttempt::AwaitingOwner(claims) => NextAttempt::AwaitingOwner(claims),
            NextAttempt::Due | NextAttempt::Awaiting(_) | NextAttempt::Failed => {
                NextAttempt::Failed
            }
        };
    }
}

impl RestoreAnnouncements {
    /// What the next attempt waits for after one failed with `error`: the announcement that ends
    /// its cause, or nothing when none does.
    fn awaited_after(self, error: &Report<ProcessorBranchTaskError>) -> NextAttempt {
        if error.contains::<StateIdentityError>() {
            return NextAttempt::Awaiting(self.assignments);
        }
        match error.current_context() {
            ProcessorBranchTaskError::HandedOffLifecycleUnavailable
            | ProcessorBranchTaskError::HandedOffLifetimeAfterLifecycle { .. } => {
                NextAttempt::Awaiting(self.lifecycles)
            }
            _ => NextAttempt::Failed,
        }
    }
}

impl RestorePlan {
    /// Leave out every branch of a key that `transition` moves to this unit and that the unit
    /// cannot have claimed yet, by what `claims` tells. The lifecycle is older than that move: the
    /// key's newest state lies in the unit that holds it, and the key's next input claims it from
    /// there.
    ///
    /// Fails, and leaves the plan unusable, while the owner of the unit's partition has yet to tell
    /// about one of the keys. Input that ran on an outdated branch would have the holder forget the
    /// newest state.
    fn leave_out_unclaimed(
        &mut self,
        transition: &UnitPartitionTransition,
        claims: &TableAtRead,
    ) -> error_stack::Result<(), ProcessorBranchTaskError> {
        let evidence = claims.evidence();
        let named = std::mem::take(&mut self.lifetimes);
        self.lifetimes.reserve(named.len());
        for lifetime in named {
            let claim = match &lifetime.key {
                Some(key) if transition.moves_here(&lifetime.key) => {
                    evidence.prior_claim(key, lifetime.incarnation)
                }
                Some(_) | None => PriorClaim::Possible,
            };
            match claim {
                PriorClaim::Possible => self.lifetimes.push(lifetime),
                PriorClaim::Excluded => {
                    self.moved_away = self
                        .moved_away
                        .checked_add(1)
                        .assured("a plan leaves out at most the branches its lifecycle names");
                }
                PriorClaim::Unanswered => {
                    return Err(Report::new(ProcessorBranchTaskError::ClaimUnanswered {
                        branch: BranchScope::from(&lifetime.key),
                    }));
                }
            }
        }
        Ok(())
    }

    /// Build every branch the plan names under the lifetime it resumes, opening its retained state
    /// on `executor` and waiting for a permit or for room in a full class rather than being
    /// refused.
    async fn build(
        self,
        context: ProcessorRuntimeContext,
        template: Arc<BranchTemplate>,
        executor: Executor,
    ) -> RestoreBuilt {
        let Self {
            lifecycle,
            lifetimes,
            moved_away,
        } = self;
        context
            .runtime_handle
            .inner
            .fault_injection
            .pause_processor_branch_restore_if_armed(&context.domain, &template.owner.node)
            .await;
        let opening = RetainedStateOpening::ReportingWaits(executor);
        let mut branches = Vec::with_capacity(lifetimes.len());
        for lifetime in lifetimes {
            nervix_primitives::task::consume_budget().await;
            let branch = PreparedProcessorBranch::prepare(
                context.clone(),
                &template,
                lifetime.key.clone(),
                ProcessorBranchLifetime::Restored,
                lifetime.incarnation,
                &opening,
            )
            .await?;
            branches.push(BuiltBranch { branch, lifetime });
        }
        Ok(Some(BuiltBranches {
            lifecycle,
            branches,
            moved_away,
        }))
    }
}

impl BuiltBranches {
    /// Start every built branch under its lifetime, with the input a handed-over branch still had
    /// pending, then release the lifecycle they resume.
    fn start(
        self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &mut ProcessorBranches,
        source: &mut ProcessorBranchRestoreSource,
    ) -> InstalledBranches {
        let Self {
            lifecycle,
            branches,
            moved_away,
        } = self;
        let runtime = &context.runtime_handle;
        let mut handed_over = match source {
            ProcessorBranchRestoreSource::Lifecycle => None,
            ProcessorBranchRestoreSource::Handoffs(handoffs) => {
                Some(std::mem::take(handoffs).into_iter())
            }
        };
        // A window reports once for the restore every branch that continued from a running copy,
        // and a reorderer every branch that continued with the rows of its copy.
        let mut recoveries = WindowRecoveries::default();
        let mut continued_with_rows = 0_usize;
        for mut built in branches {
            let continued_from = built.branch.take_window_recovery(template);
            if let Some(published_at) = continued_from {
                recoveries.observe(published_at);
            }
            let pending_materialized = match handed_over.as_mut() {
                Some(handoffs) => {
                    let handoff = handoffs.next().verified(
                        "an attempt builds one branch for each handoff it began with, in their \
                         order, and only this install takes them",
                    );
                    handoff.pending_materialized
                }
                None => VecDeque::new(),
            };
            let mut task = built.branch.start(pending_materialized);
            if continued_from.is_some() {
                task.continued_copy = Some(ContinuedCopy::window());
            } else if task.continued_copy.is_some() {
                continued_with_rows = continued_with_rows
                    .checked_add(1)
                    .verified("a restore builds far fewer branches than usize::MAX");
            }
            runtime.observe_branch_created(
                &context.domain,
                template.parametrizer.as_ref(),
                &built.lifetime.key,
            );
            instances.insert_restored(
                built.lifetime.key,
                built.lifetime.last_ingestion,
                built.lifetime.incarnation,
                ProcessorBranchSlot::Live(task),
            );
        }
        let processor = ModelName::from(&template.owner.node.identifier);
        recoveries.report(runtime, &context.domain, &processor);
        report_continued_branches(&context.domain, &processor, continued_with_rows);
        let offered = lifecycle.offered_lsm(template.may_have_given_keys_away());
        instances.set_version(lifecycle.lsm());
        runtime.release_restored_branch_lru_snapshot(lifecycle);
        if moved_away > 0 {
            // The unit's next snapshot stores a lifecycle that names them no longer.
            instances.set_version(instances.next_incarnation());
            info!(
                domain = context.domain.as_str(),
                processor = template.owner.node.identifier.as_str(),
                unit = ?template.owner.unit,
                branches = moved_away,
                "left out branches that had moved to other partitions before the node stopped"
            );
        }
        InstalledBranches {
            offered,
            copies_await_list: recoveries.any() || continued_with_rows > 0,
        }
    }
}

#[cfg(test)]
#[path = "processor_branch_restore_tests.rs"]
mod tests;
