//! A processor branch between its plan and its running task.
//!
//! Layer: data plane.
//!
//! - **Owns.** Building one branch from its unit's plan: whether it goes on with a lifetime the unit
//!   has already or begins one, and the retained state it opens. Starting the built branch's task,
//!   which cannot fail.
//! - **Depends on.** The planned processor template, the branch runtime, and the loop the branch's
//!   task runs.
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
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) enum ProcessorBranchLifetime {
    Restored,
    Appeared,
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

    /// Start the branch's task with the input still pending for it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "one processor branch installs its task handles")
    )]
    pub(in crate::runtime) fn start(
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
        if let Some(node) = branch.processors.get_mut(&processor) {
            node.pending_materialized = pending_materialized;
        }
        let (input_tx, input_rx) = mpsc::channel(PROCESSOR_HANDOFF_CAPACITY);
        let (command_tx, command_rx) = mpsc::channel(PROCESSOR_HANDOFF_CAPACITY);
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
            input_rx,
            commands,
            quiesce_counters,
            snapshot_task,
        ));
        ProcessorBranchTask {
            input: input_tx,
            commands: command_tx,
            delivery_lifetime,
            task: nervix_primitives::sync::blocking::Mutex::new(Some(AbortOnDropHandle::new(task))),
            continued_copy: awaited_listing.map(ContinuedCopy::HeldRows),
            claimed,
        }
    }
}
