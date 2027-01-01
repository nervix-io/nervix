//! A processor branch between its plan and its running task.
//!
//! Layer: data plane.
//!
//! - **Owns.** Building one branch from its unit's plan: whether it goes on with a lifetime the unit
//!   has already or begins one, the retained state it opens, and the claimed copy that state still
//!   goes on from. Starting the built branch's task, which cannot fail.
//! - **Depends on.** The planned processor template, the branch runtime, the checkpoint catalog of
//!   the unit's branches, and the loop the branch's task runs.
//! - **Must not know.** When a unit builds a branch, what it does with one that could not be built,
//!   Plexus text, control-plane transactions, consensus, or connector protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a branch opens its retained state and binds its task once, before it takes input"
    )
)]

use super::*;

/// Whether a branch resumes a known lifetime or appears after the lifecycle had no such key.
#[derive(Debug)]
pub(in crate::runtime) enum ProcessorBranchLifetime {
    Restored {
        /// The copy that a claim of the unit took the branch over with, if one did.
        claimed_copy: Option<Arc<ClaimedCopy>>,
    },
    Appeared,
}

impl ProcessorBranchLifetime {
    /// The copy that a claim of the unit took the branch of `key` over with, if the state that the
    /// branch has just opened goes on from it.
    ///
    /// An alteration of the processor can have its branches begin anew. The copies of such a branch
    /// count from zero again, so the claimed one says nothing about them.
    fn claimed_copy(
        self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        key: &Option<BranchKey>,
    ) -> error_stack::Result<Option<Arc<ClaimedCopy>>, StateIdentityError> {
        let Self::Restored {
            claimed_copy: Some(claimed),
        } = self
        else {
            return Ok(None);
        };
        let runtime = &context.runtime_handle;
        let lifecycle = branch_lru_placement(runtime, &context.domain, template)?;
        match runtime.branch_lifecycle(&lifecycle) {
            Some(lifecycle) if lifecycle.catalog().goes_on_from(key, &claimed) => Ok(Some(claimed)),
            Some(_) | None => Ok(None),
        }
    }
}
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one processor branch installs its clock, routing and task handles"
    )
)]
pub(in crate::runtime) async fn spawn_processor_branch_task(
    context: ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: Option<BranchKey>,
    pending_materialized: VecDeque<PendingMaterializedBatch>,
    lifetime: ProcessorBranchLifetime,
    incarnation: u64,
    wasm_generation: BranchWasmGeneration,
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
        wasm_generation,
        &RetainedStateOpening::OnNodeExecutor,
    )
    .await?;
    Ok(branch.start(pending_materialized, None))
}

/// A processor branch built from its plan and not started yet.
///
/// Building a branch opens its retained state and can fail; starting it cannot. A restore builds
/// every branch it installs before it starts any, so a failed attempt leaves nothing running.
pub(in crate::runtime) struct PreparedProcessorBranch {
    context: ProcessorRuntimeContext,
    branch: BranchRuntime,
    delivery_lifetime: CancellationToken,
    incarnation: u64,
    /// Where the unit claimed the state from that the branch was built for.
    claimed: Option<ClaimOrigin>,
    /// See [`ProcessorBranchTask::claimed_copy`].
    claimed_copy: Option<Arc<ClaimedCopy>>,
    /// Active partition transition of the unit when the branch was prepared, used to attach a
    /// per-branch rest watch and pre-timer own-partition check on timed processors.
    partition_transition: Option<crate::runtime::partition_claims::UnitPartitionTransition>,
}

impl PreparedProcessorBranch {
    /// The branch, built for the state its unit claimed from `origin`.
    pub(in crate::runtime) fn claimed_from(mut self, origin: ClaimOrigin) -> Self {
        self.claimed = Some(origin);
        self
    }

    /// When the window this branch was built for continued from a running copy, the domain time
    /// the copy was published at, taken once.
    pub(in crate::runtime) fn take_window_recovery(
        &mut self,
        template: &BranchTemplate,
    ) -> Option<Timestamp> {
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
    pub(in crate::runtime) async fn prepare(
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
            node.begin_branch_state(&branch.executor)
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
        let claimed_copy = lifetime
            .claimed_copy(&context, template, &branch_key)
            .change_context_lazy(|| ProcessorBranchTaskError::Instantiate {
                branch: BranchScope::from(&branch_key),
            })?;
        Ok(Self {
            context,
            branch,
            delivery_lifetime,
            incarnation,
            claimed: None,
            claimed_copy,
            partition_transition: template.partition_transition.clone(),
        })
    }

    /// Start the branch's task with the messages it still holds parked. It takes no input before its
    /// unit lets it read.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "one processor branch installs its task handles")
    )]
    pub(in crate::runtime) fn start(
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
            claimed_copy,
            partition_transition,
        } = self;
        let (claim_rest_control, claim_rest_wait) = match claim_rest {
            Some((control, wait)) => (Some(control), Some(wait)),
            None => (None, None),
        };
        let processor = branch.owner.node.identifier.clone();
        let mut wasm_generation = None;
        if let Some(node) = branch.processors.get_mut(&processor) {
            node.pending_materialized = pending_materialized;
            wasm_generation = node.wasm_generation();
        }
        let (command_tx, command_rx) = mpsc::channel(BRANCH_COMMAND_CAPACITY);
        let (snapshot_shutdown_tx, _) = watch::channel(false);
        let spawned = match branch.processors.get(&processor) {
            Some(node) => node.spawn_snapshot_task(
                &context.runtime_handle,
                &snapshot_shutdown_tx,
                &context.saves,
            ),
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
        let work = branch.work.clone();
        let intake = BranchIntake::new(
            branch.domain_clock.clone(),
            incarnation,
            quiesce_counters.clone(),
        );
        let reading = intake.offer();
        // A branch can come back with a result that is due already. It counts as work in motion
        // before the unit says that its branches are back.
        if let Ok(snapshot) = branch.domain_clock.snapshot() {
            let rests = UnitCourse::current(&context.course) == UnitCourse::Rests;
            branch.count_owed_results(snapshot.now(), rests);
        }
        let identity = ProcessorBranchRunIdentity {
            processor,
            incarnation,
            claimed_copy: claimed_copy.clone(),
        };
        // Commands are answered beside every event the branch runs (`processor_branch_events`).
        let commands = BranchCommands::new(
            &context,
            &identity,
            &branch,
            command_rx,
            delivery_lifetime.clone(),
        );
        let (rest_tx, move_control) = match partition_transition {
            Some(transition) if branch.owner.node.kind.starts_results_in_time() => {
                let (tx, rx) = watch::channel(super::unit_course::BranchMoveRest::Active);
                (
                    Some(BranchMoveRestSender::new(tx)),
                    Some(TimedBranchMoveControl {
                        transition,
                        rests: rx,
                    }),
                )
            }
            Some(_) | None => (None, None),
        };
        let task = nervix_primitives::task::spawn(run_processor_branch_task(
            context,
            identity,
            branch,
            BranchTaskChannels {
                intake,
                commands,
                claim_rest: claim_rest_wait,
            },
            quiesce_counters,
            snapshot_task,
            move_control,
        ));
        ProcessorBranchTask {
            reading,
            commands: command_tx,
            delivery_lifetime,
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            work,
            continued_copy: awaited_listing.map(ContinuedCopy::HeldRows),
            wasm_generation,
            claim_rest: claim_rest_control,
            claimed,
            claimed_copy,
            rest_tx,
        }
    }
}
