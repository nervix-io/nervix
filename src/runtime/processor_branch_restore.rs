//! Restoring the branches a processor task owns before the task accepts input.
//!
//! Layer: data plane.
//!
//! - **Owns.** Installing every branch a processor's branch lifecycle checkpoint or its previous
//!   task's handoff names, all of them or none, except a branch the checkpoint names although its
//!   key moved to another unit for good; releasing that lifecycle only once they are installed,
//!   and publishing it to the unit's replicas then; building the branches on executor work that
//!   waits for capacity instead of being refused, while telling the task when it waits so that the
//!   task answers its commands meanwhile; and the backoff between attempts that fail.
//! - **Depends on.** Planned processor templates, processor branch startup, the runtime's
//!   restorable branch lifecycle, the save of a unit's branch list, the bounded executor's capacity
//!   waits and the runtime's retry backoff.
//! - **Must not know.** Plexus text, control-plane transactions, consensus, or connector protocols.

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
    branch_runtime::save_branch_list,
    capacity_attempt::CapacityAttempt,
    reorderer::held_copy::{report_continued_branches, report_lost_branches},
    *,
};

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
    backoff: RuntimeReconnectBackoff,
    retry_at: Instant,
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
    /// How many branches the lifecycle names although their keys moved to another unit for good.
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
    /// The revision of the lifecycle the branches resumed.
    lsm: u64,
    /// Whether any of them continued from a copy whose rows the partition's list of branches
    /// decides about: a window's running copy, or the rows a reorderer held.
    copies_await_list: bool,
}

impl PendingProcessorBranchRestore {
    /// The restore a new processor task performs first: the branches its previous task handed
    /// over, or the branches its lifecycle checkpoint names when there are none.
    pub(super) fn new(
        handoffs: Vec<ProcessorBranchHandoff>,
        settings: nervix_models::DataPlaneSettings,
        retry: nervix_connector::RetryBackoffSettings,
    ) -> Self {
        let source = if handoffs.is_empty() {
            ProcessorBranchRestoreSource::Lifecycle
        } else {
            ProcessorBranchRestoreSource::Handoffs(handoffs)
        };
        Self {
            source,
            backoff: RuntimeReconnectBackoff::from_settings(settings, retry),
            retry_at: Instant::now(),
        }
    }

    /// When the next attempt is due.
    pub(super) fn retry_at(&self) -> Instant {
        self.retry_at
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
        &self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
    ) -> ProcessorBranchRestoreAttempt {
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
    /// A key the lifecycle names although it moved to another unit for good is left out, as if the
    /// unit had stored a lifecycle after it forgot the key.
    fn plan(
        &self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
    ) -> error_stack::Result<Option<RestorePlan>, ProcessorBranchTaskError> {
        let runtime = &context.runtime_handle;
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
                Ok(Some(RestorePlan {
                    lifecycle,
                    lifetimes,
                    moved_away,
                }))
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
                Ok(Some(RestorePlan {
                    lifecycle,
                    lifetimes,
                    moved_away: 0,
                }))
            }
        }
    }

    /// Install every branch `attempt` built into `instances`, all of them or none, release the
    /// lifecycle that names them and publish it to the unit's replicas. Returns whether any of
    /// them continued from a copy whose rows the partition's list of branches decides about.
    ///
    /// A failed attempt leaves `instances`, the lifecycle and the handed-over input as they were,
    /// and schedules the next attempt after the backoff.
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
    ) -> error_stack::Result<bool, ProcessorBranchTaskError> {
        let built = attempt
            .into_outcome()
            .verified("the task finishes an attempt only once its build has ended");
        let built = match built {
            Ok(built) => built,
            Err(error) => {
                self.retry_at = Instant::now() + self.backoff.take_next_delay();
                return Err(error);
            }
        };
        let Some(built) = built else {
            return Ok(false);
        };
        let installed = built.start(context, template, instances, &mut self.source);
        installed.publish_lifecycle(context, template, instances, last_persisted_lru_lsm);
        Ok(installed.copies_await_list)
    }
}

impl InstalledBranches {
    /// Publish the lifecycle these branches resumed to the unit's replicas, and leave the revision
    /// of it this node stored last in `last_persisted_lru_lsm`.
    ///
    /// A replica takes a branch's state only once it holds a lifecycle that names the branch, and it
    /// is sent only what its owner published. Branches that take no input do not change their
    /// lifecycle, so a replica assigned meanwhile would keep nothing of them until their next input.
    /// The lifecycle a previous task of the unit on this node published is neither stored nor
    /// published again.
    fn publish_lifecycle(
        &self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        last_persisted_lru_lsm: &mut u64,
    ) {
        // The restored lifecycle is the revision this node last persisted or had transferred to it.
        *last_persisted_lru_lsm = self.lsm;
        if let Err(error) = save_branch_list(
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

impl RestorePlan {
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
                task.continued_copy = Some(ContinuedCopy::Window);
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
        let lsm = lifecycle.lsm();
        instances.set_version(lsm);
        runtime.release_restored_branch_lru_snapshot(lifecycle);
        if moved_away > 0 {
            // The lifecycle the unit publishes now names them no longer.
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
            lsm,
            copies_await_list: recoveries.any() || continued_with_rows > 0,
        }
    }
}

#[cfg(test)]
#[path = "processor_branch_restore_tests.rs"]
mod tests;
