//! Layer: data plane.
//! Owns: one catch-up round of the replica task that keeps a branch-keyed entity current, and the
//! owner those rounds ask for the entity's lifecycle, catalog and checkpoints and tell which copies
//! this replica holds.
//! May depend on: the branch lifecycle a replica keeps, the replica's record of the entity's branch
//! checkpoints, replica installation and the interconnect dispatcher.
//! Must not know: how an owner answers a request or keeps its catalog, what a checkpoint holds,
//! Plexus parsing, or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a replica task's catch-up round runs when the task starts, on every offer of \
                  the owner that wakes it, when a sync finds this node's copy behind, and on a \
                  schedule one of its branches waits for"
    )
)]

use nervix_interconnect::{BranchCheckpointCursor, BranchCheckpointListingRequest};
use nervix_models::CheckpointRevision;
use nervix_recovery::Reported as _;

use super::*;
use crate::runtime::branch_lifecycle_state::NamedBranches;

/// The owner of the runtime state a replica keeps, as the replica task asks it for checkpoints and
/// tells it which ones this replica holds.
///
/// A replica task asks the owner over the interconnect. A benchmark reaches an owner runtime in the
/// same process through the same calls, so what it measures is the replica's side of the exchange.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a replica task asks its owner for the lifecycle, the catalog's pages and the \
                  checkpoints of every round"
    )
)]
pub(in crate::runtime) trait StateOwner: Send + Sync {
    /// The node that owns the state.
    fn node(&self) -> &ClusterNodeName;

    /// The node that asks, which keeps a copy of the state.
    fn replica(&self) -> &ClusterNodeName;

    /// The owner's checkpoint of `placement` when it holds one newer than `after_lsm`, received
    /// into this replica's store one chunk at a time.
    fn checkpoint_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> impl Future<Output = error_stack::Result<Option<ReceivedCopy>, StateReplicationError>> + Send;

    /// The owner's branch lifecycle `placement` places when it holds one newer than `after_lsm`,
    /// received into one buffer charged to its exact length, since the replica decodes it at once.
    fn lifecycle_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> impl Future<
        Output = error_stack::Result<
            Option<(PersistedRuntimeStateEntry, nervix_execution::Reservation)>,
            StateReplicationError,
        >,
    > + Send;

    /// The first changes after `after` in the owner's catalog of the branch checkpoints of the
    /// entity whose branch lifecycle `lifecycle` places.
    fn checkpoint_listing(
        &self,
        lifecycle: &RuntimeStatePlacement,
        after: Option<BranchCheckpointCursor>,
    ) -> impl Future<Output = error_stack::Result<OwnerCheckpointListing, StateReplicationError>> + Send;

    /// Tell the owner that this replica holds revision `revision` of `placement`. The replica goes
    /// on at once, whether or not the owner took that yet.
    fn acknowledge(&self, placement: &RuntimeStatePlacement, revision: CheckpointRevision);
}

/// The owner of the state one replica task keeps, asked and told over the interconnect. A
/// request runs until the owner answers, or until the task is told to stop while the owner is
/// away. The task holds this for as long as it runs.
pub(in crate::runtime) struct RemoteStateOwner {
    runtime: Runtime,
    node: ClusterNodeName,
    replica: ClusterNodeName,
    /// What this replica holds of the entity, read once more when the owner missed an
    /// acknowledgement.
    lifecycle: Arc<ReplicatedBranchLifecycle>,
    /// Ends the acknowledgements that wait for the owner's return once the replica task ended,
    /// whether it was told to stop or was cancelled.
    replica_ended: CancellationToken,
    /// Turns true once the replica task is told to stop.
    stop: watch::Receiver<bool>,
}

impl RemoteStateOwner {
    /// The owner `node`, which `runtime` asks as the node `replica` for the entity it keeps in
    /// `lifecycle`.
    pub(in crate::runtime) fn new(
        runtime: Runtime,
        node: ClusterNodeName,
        replica: ClusterNodeName,
        lifecycle: Arc<ReplicatedBranchLifecycle>,
        stop: watch::Receiver<bool>,
    ) -> Self {
        Self {
            runtime,
            node,
            replica,
            lifecycle,
            stop,
            replica_ended: CancellationToken::new(),
        }
    }
}

impl Drop for RemoteStateOwner {
    fn drop(&mut self) {
        self.replica_ended.cancel();
    }
}

impl StateOwner for RemoteStateOwner {
    fn node(&self) -> &ClusterNodeName {
        &self.node
    }

    fn replica(&self) -> &ClusterNodeName {
        &self.replica
    }

    async fn checkpoint_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> error_stack::Result<Option<ReceivedCopy>, StateReplicationError> {
        self.runtime
            .until_owner_answers::<nervix_interconnect::StateSyncRequest, _, _, _, _>(
                &self.node,
                &self.stop,
                || {
                    self.runtime
                        .request_state_sync_with_deadline(&self.node, placement, after, None)
                },
            )
            .await
    }

    async fn lifecycle_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> error_stack::Result<
        Option<(PersistedRuntimeStateEntry, nervix_execution::Reservation)>,
        StateReplicationError,
    > {
        self.runtime
            .until_owner_answers::<nervix_interconnect::StateSyncRequest, _, _, _, _>(
                &self.node,
                &self.stop,
                || {
                    self.runtime
                        .request_state_snapshot_with_deadline(&self.node, placement, after, None)
                },
            )
            .await
    }

    async fn checkpoint_listing(
        &self,
        lifecycle: &RuntimeStatePlacement,
        after: Option<BranchCheckpointCursor>,
    ) -> error_stack::Result<OwnerCheckpointListing, StateReplicationError> {
        let request_failed = || StateReplicationError::Request {
            target: self.node.clone(),
            placement: lifecycle.clone(),
        };
        let Some(dispatcher) = self.runtime.inner.remote_dispatcher.load_full() else {
            return Err(Report::new(StateReplicationError::DispatcherUnavailable {
                target: self.node.clone(),
                placement: lifecycle.clone(),
            }));
        };
        let request = BranchCheckpointListingRequest {
            lifecycle: lifecycle.to_remote(),
            after,
        };
        let response = self
            .runtime
            .until_owner_answers::<BranchCheckpointListingRequest, _, _, _, _>(
                &self.node,
                &self.stop,
                || dispatcher.request(&self.node, request.clone()),
            )
            .await
            .change_context_lazy(request_failed)?;
        let listing = response.result.map_err(|failure| {
            Report::new(StateReplicationError::RemoteFailure {
                target: self.node.clone(),
                placement: lifecycle.clone(),
                failure,
            })
        })?;
        OwnerCheckpointListing::from_remote(listing).change_context_lazy(|| {
            StateReplicationError::UndecodableListing {
                target: self.node.clone(),
                placement: lifecycle.clone(),
            }
        })
    }

    fn acknowledge(&self, placement: &RuntimeStatePlacement, revision: CheckpointRevision) {
        let runtime = self.runtime.clone();
        let owner = self.node.clone();
        let placement = placement.clone();
        let lifecycle = self.lifecycle.clone();
        let replica_ended = self.replica_ended.clone();
        drop(nervix_primitives::task::spawn(async move {
            // The lifecycle knows no revision of a copy this replica only found in its store, nor of
            // a branch that ended meanwhile. The revision acknowledged first stands for those.
            let held = || Some(lifecycle.held_revision(&placement).unwrap_or(revision));
            runtime
                .acknowledge_replica_copy(
                    &owner,
                    &placement,
                    revision,
                    held,
                    replica_ended.cancelled(),
                )
                .await;
        }));
    }
}

/// What starts a catch-up round of a replica task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum CatchUpRound {
    /// The task's first round, which learns everything the owner holds.
    First,
    /// The owner's offer of a checkpoint or of what changed among the entity's branches, or a sync
    /// that finds this node's copy behind.
    Offered,
    /// The schedule this node installed while a branch waited for the one that names its state.
    Scheduled,
}

/// One planned step of a round, and what happened to it.
struct SettledStep {
    step: BranchStep,
    outcome: StepOutcome,
}

impl Runtime {
    /// One round in which the replica task of a branch-keyed entity catches up with `owner`.
    ///
    /// The task synchronizes the entity's branch lifecycle, which it keeps in `lifecycle`, and,
    /// when the entity keeps state per branch, reads what changed in the owner's catalog of the
    /// entity's branch checkpoints since its previous round. Only the branches that changed, that
    /// the lifecycle names for the first time, that the owner announced, whose earlier step
    /// failed, or that wait for this node's next schedule are looked at, so a round in which no
    /// branch changed sends two requests however many branches the entity has, and reaches no
    /// shared map for any branch.
    pub(super) async fn catch_up_replica_branches(
        &self,
        owner: &impl StateOwner,
        branch_lru: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
        checkpoints: &mut ReplicaBranchCheckpoints,
        branch_states: Option<RuntimeStateKind>,
        round: CatchUpRound,
    ) {
        let announced = lifecycle.take_announcements();
        // An owner's offer of what changed among the entity's branches names the lifecycle its
        // replicas are to hold and how far its catalog reached, so a round it alone starts asks only
        // for what this replica lacks of either, unless a sync wants the newest of both. Every other
        // round asks for both.
        let offered = match round {
            CatchUpRound::First | CatchUpRound::Scheduled => None,
            CatchUpRound::Offered if announced.lifecycle.is_some() || announced.newest_wanted => {
                None
            }
            CatchUpRound::Offered => announced.changed,
        };
        let held_lifecycle = lifecycle.latest().map(|held| held.revision());
        let lifecycle_is_current =
            offered.is_some_and(|offered| held_lifecycle >= offered.lifecycle);
        if !lifecycle_is_current {
            self.catch_up_replica_lifecycle(
                owner,
                branch_lru,
                lifecycle,
                checkpoints,
                announced.lifecycle,
            )
            .await;
        }
        if branch_states.is_none() {
            return;
        }
        let catalog_is_read =
            offered.is_some_and(|offered| checkpoints.cursor() == Some(offered.catalog));
        if !catalog_is_read {
            self.read_owner_checkpoint_catalog(owner, branch_lru, checkpoints)
                .await;
        }
        checkpoints.take_announced(announced.branches);
        // Before this node holds a lifecycle, it names no branch: only unparametrized work is caught
        // up then.
        let unnamed = NamedBranches::default();
        let held = lifecycle.latest();
        let named = match held.as_ref() {
            Some(held) => match held.branches() {
                Ok(named) => named,
                Err(error) => {
                    warn!(
                        error = %format_args!("{error:#}"),
                        "failed to decode replicated branch lifecycle checkpoint"
                    );
                    return;
                }
            },
            None => &unnamed,
        };
        let mut steps = checkpoints.plan(named).into_iter();
        let mut running = FuturesUnordered::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            while running.len() < self.inner.data_plane.catch_up_concurrency().arch_into() {
                let Some(step) = steps.next() else {
                    break;
                };
                running.push(async move {
                    let outcome = self
                        .run_replica_branch_step(owner, branch_lru, lifecycle, &step)
                        .await;
                    SettledStep { step, outcome }
                });
            }
            let Some(settled) = running.next().await else {
                return;
            };
            checkpoints.settle(settled.step, settled.outcome);
        }
    }

    /// Synchronize the entity's branch lifecycle this replica keeps in `lifecycle` from `owner`,
    /// and acknowledge `announced`, the newest lifecycle revision the owner announced, when this
    /// replica already holds it.
    async fn catch_up_replica_lifecycle(
        &self,
        owner: &impl StateOwner,
        branch_lru: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
        checkpoints: &mut ReplicaBranchCheckpoints,
        announced: Option<CheckpointRevision>,
    ) {
        let previous = lifecycle.latest();
        let after = previous.as_ref().map(|previous| previous.revision());
        let fetched = match owner.lifecycle_after(branch_lru, after).await {
            Ok(fetched) => fetched,
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "failed to sync replicated branch lifecycle state");
                return;
            }
        };
        let Some((snapshot, _charge)) = fetched else {
            let Some(announced) = announced else {
                return;
            };
            let Some(held) = previous else {
                return;
            };
            if held.revision() < announced {
                return;
            }
            // The owner does not know yet that this node holds the revision it announced: an
            // earlier acknowledgement can have ended with the replica task that was to repeat it.
            if let Err(error) = self
                .acknowledge_durable_state_replica(owner, branch_lru, held.revision())
                .await
            {
                warn!(error = %format_args!("{error:#}"), "failed to acknowledge replicated branch lifecycle checkpoint");
            }
            return;
        };
        if let Err(error) = self
            .install_replica_branch_lifecycle(owner, branch_lru, snapshot, lifecycle)
            .await
        {
            warn!(error = %format_args!("{error:#}"), "failed to install replicated branch lifecycle checkpoint");
            return;
        }
        let Some(current) = lifecycle.latest() else {
            return;
        };
        let current = match current.branches() {
            Ok(current) => current,
            Err(error) => {
                warn!(
                    error = %format_args!("{error:#}"),
                    "failed to decode replicated branch lifecycle checkpoint"
                );
                return;
            }
        };
        // A lifecycle read from storage is held without being decoded, and one that does not
        // decode named no branch the task acted on, so every branch the new one names is new to it.
        let previous = previous.as_ref().and_then(|previous| {
            previous
                .branches()
                .inspect_err(|error| {
                    Err::<(), _>(error).reported("decode preceding replica lifecycle checkpoint")
                })
                .ok()
        });
        checkpoints.follow_lifecycle(previous, current);
    }

    /// Read the changes the owner's catalog of the entity's branch checkpoints lists after the
    /// cursor the replica task reached, page by page, up to a bounded number of pages.
    async fn read_owner_checkpoint_catalog(
        &self,
        owner: &impl StateOwner,
        branch_lru: &RuntimeStatePlacement,
        checkpoints: &mut ReplicaBranchCheckpoints,
    ) {
        for _ in 0..self.inner.data_plane.catch_up_pages() {
            nervix_primitives::task::consume_budget().await;
            let listing = match owner
                .checkpoint_listing(branch_lru, checkpoints.cursor())
                .await
            {
                Ok(listing) => listing,
                Err(error) => {
                    warn!(error = %format_args!("{error:#}"), "failed to read the owner's branch checkpoint catalog");
                    return;
                }
            };
            let OwnerCheckpointListing::Listed(listing) = listing else {
                checkpoints.forget_owner();
                return;
            };
            if !checkpoints.apply(listing) {
                return;
            }
        }
    }

    /// Carry out `step` for one branch: read what this node holds when the step does not know it
    /// yet, acknowledge an announced revision this node already holds, and otherwise fetch the
    /// owner's newer checkpoint and install it.
    async fn run_replica_branch_step(
        &self,
        owner: &impl StateOwner,
        branch_lru: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
        step: &BranchStep,
    ) -> StepOutcome {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: step.target.lineage.into(),
            domain: branch_lru.domain.clone(),
            state: step.state,
            kind: branch_lru.kind,
            identifier: branch_lru.identifier.clone(),
            unit: branch_lru.unit,
            branch_key: step.branch.clone(),
        };
        if !lifecycle.placement_is_current(&placement) {
            debug!(
                %placement,
                revision = ?step.target,
                "the owner has a checkpoint of a state this node's schedule does not name"
            );
            return StepOutcome::Unscheduled;
        }
        let held = match step.held {
            Some(held) => held,
            None => {
                let held = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a replica task reads what this node holds of a branch once, when it first \
                     looks at the branch, and keeps that record itself from then on",
                    self.held_branch_checkpoint(&placement, lifecycle)
                );
                match held {
                    Ok(held) => held,
                    Err(error) => {
                        warn!(error = %format_args!("{error:#}"), "failed to read replicated branch state progress");
                        return StepOutcome::Failed(None);
                    }
                }
            }
        };
        if held.covers(step.target) {
            if step.acknowledge
                && let Held::Revision(revision) = held
                && let Err(error) = self
                    .acknowledge_durable_state_replica(owner, &placement, revision)
                    .await
            {
                warn!(error = %format_args!("{error:#}"), "failed to acknowledge replicated branch state checkpoint");
                return StepOutcome::Failed(Some(held));
            }
            return StepOutcome::Settled(held);
        }
        let received = match owner
            .checkpoint_after(&placement, held.after_revision())
            .await
        {
            Ok(Some(received)) => received,
            // A state begins at revision zero, and a guest that has not saved yet has no copy to
            // give. Its first save comes with a later revision, which this node then asks for.
            Ok(None) if step.target.lsm == 0 => {
                return StepOutcome::Settled(Held::NothingSaved(step.target));
            }
            Ok(None) => return StepOutcome::Settled(held),
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "failed to sync replicated branch state");
                // No offer has this node fetch a copy again that arrived damaged or that its store
                // failed to take: the replica stops taking the entity's offers. Only a sync that
                // waits for the copy asks for it again.
                if StateReplicationError::declines_later_offers(&error) {
                    self.say_not_ready(owner.node(), branch_lru);
                }
                return StepOutcome::Failed(Some(held));
            }
        };
        match self
            .install_replica_branch_checkpoint(owner, &placement, received, lifecycle, held)
            .await
        {
            Ok(installed) => StepOutcome::Settled(installed),
            Err(error)
                if matches!(
                    error.current_context(),
                    RuntimeStateOperationError::Authority
                ) =>
            {
                debug!(
                    %placement,
                    error = %format_args!("{error:#}"),
                    "this node installed another schedule while it fetched a checkpoint"
                );
                StepOutcome::Overtaken(held)
            }
            Err(error) => {
                warn!(error = %format_args!("{error:#}"), "failed to install replicated branch state checkpoint");
                // A store that failed a write takes none after it, so this replica cannot take
                // the owner's offers of the entity any more.
                if matches!(
                    error.current_context(),
                    RuntimeStateOperationError::Persistence
                ) {
                    self.say_not_ready(owner.node(), branch_lru);
                } else if self
                    .inner
                    .fault_injection
                    .state_replica_installation_fails()
                {
                    self.decline_while_installations_fail(owner.node(), branch_lru);
                }
                StepOutcome::Failed(Some(held))
            }
        }
    }
}

impl Runtime {
    /// Decline `owner`'s offers of the entity `branch_lru` names after a scenario that has every
    /// node refuse installations failed this replica's install. The node says it is ready again
    /// once the scenario ends that, and at once when it ended before the decline was recorded, so
    /// the owner offers the newest revision whenever the refusals end.
    fn decline_while_installations_fail(
        &self,
        owner: &ClusterNodeName,
        branch_lru: &RuntimeStatePlacement,
    ) {
        self.say_not_ready(owner, branch_lru);
        if !self.inner.fault_injection.state_replicas_decline_offers() {
            self.say_ready_if_declined(owner, branch_lru);
        }
    }
}

#[cfg(test)]
#[path = "in_process_owner.rs"]
pub(super) mod in_process_owner;

#[cfg(test)]
#[path = "replica_catch_up_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "remote_owner_tests.rs"]
mod remote_owner_tests;
