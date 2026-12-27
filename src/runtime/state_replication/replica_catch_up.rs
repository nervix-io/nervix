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
                  the owner that wakes it, when a sync finds this node's copy behind, on a \
                  schedule one of its branches waits for, and while the owner's catalog has more \
                  for it to read"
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
    /// What the round before left unread of the owner's catalog.
    Unread,
}

/// How far a round read the owner's catalog of the entity's branch checkpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum CatalogRead {
    /// As far as it gets without another offer of the owner: to its newest change, or up to a page
    /// that could not be read.
    Finished,
    /// As many pages as one round reads. The owner has more.
    Interrupted,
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
    ///
    /// Returns whether the owner's catalog has more to read. The owner offers nothing for that
    /// again, so the task goes on with another round.
    pub(super) async fn catch_up_replica_branches(
        &self,
        owner: &impl StateOwner,
        branch_lru: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
        checkpoints: &mut ReplicaBranchCheckpoints,
        branch_states: Option<RuntimeStateKind>,
        round: CatchUpRound,
    ) -> CatalogRead {
        let announced = lifecycle.take_announcements();
        // An owner's offer of what changed among the entity's branches names the lifecycle its
        // replicas are to hold and how far its catalog reached, so a round it alone starts asks only
        // for what this replica lacks of either, unless a sync wants the newest of both. Every other
        // round asks for both.
        let offered = match round {
            CatchUpRound::First | CatchUpRound::Scheduled | CatchUpRound::Unread => None,
            CatchUpRound::Offered if announced.lifecycle.is_some() || announced.newest_wanted => {
                None
            }
            CatchUpRound::Offered => announced.changed,
        };
        let held_lifecycle = lifecycle.latest().map(|held| held.revision());
        let lifecycle_is_current =
            offered.is_some_and(|offered| held_lifecycle >= offered.lifecycle);
        if !lifecycle_is_current {
            // The first round tells the owner which lifecycle this node holds even when the owner
            // announced none: the acknowledgement of an earlier replica task can have ended with
            // that task, and the owner may still wait for it.
            let acknowledged_from = match round {
                CatchUpRound::First => held_lifecycle,
                CatchUpRound::Offered | CatchUpRound::Scheduled | CatchUpRound::Unread => {
                    announced.lifecycle
                }
            };
            self.catch_up_replica_lifecycle(
                owner,
                branch_lru,
                lifecycle,
                checkpoints,
                acknowledged_from,
            )
            .await;
        }
        if branch_states.is_none() {
            return CatalogRead::Finished;
        }
        let catalog_is_read =
            offered.is_some_and(|offered| checkpoints.cursor() == Some(offered.catalog));
        let catalog = if catalog_is_read {
            CatalogRead::Finished
        } else {
            self.read_owner_checkpoint_catalog(owner, branch_lru, checkpoints)
                .await
        };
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
                    return catalog;
                }
            },
            None => &unnamed,
        };
        let mut steps = checkpoints.plan(named).into_iter();
        let mut running = FuturesUnordered::new();
        // The newest history of the owner in which this round refused its later offers. One refusal
        // covers every branch, however many copies of the round this node could not keep.
        let mut refused = None;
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
                return catalog;
            };
            let history = settled.step.target.lineage;
            if let StepOutcome::NotKept(_) = settled.outcome
                && refused < Some(history)
            {
                self.refuse_offers_for_good(owner.node(), branch_lru, history);
                refused = Some(history);
            }
            checkpoints.settle(settled.step, settled.outcome);
        }
    }

    /// Synchronize the entity's branch lifecycle this replica keeps in `lifecycle` from `owner`.
    /// When the owner has none newer than the one held here, acknowledge that one if it reaches
    /// `acknowledged_from`.
    async fn catch_up_replica_lifecycle(
        &self,
        owner: &impl StateOwner,
        branch_lru: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
        checkpoints: &mut ReplicaBranchCheckpoints,
        acknowledged_from: Option<CheckpointRevision>,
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
            let Some(acknowledged_from) = acknowledged_from else {
                return;
            };
            let Some(held) = previous else {
                return;
            };
            if held.revision() < acknowledged_from {
                return;
            }
            // The owner may not know yet that this node holds the revision: an earlier
            // acknowledgement can have ended with the replica task that was to repeat it.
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
    ) -> CatalogRead {
        for _ in 0..self.inner.data_plane.catch_up_pages() {
            nervix_primitives::task::consume_budget().await;
            let listing = match owner
                .checkpoint_listing(branch_lru, checkpoints.cursor())
                .await
            {
                Ok(listing) => listing,
                Err(error) => {
                    warn!(error = %format_args!("{error:#}"), "failed to read the owner's branch checkpoint catalog");
                    return CatalogRead::Finished;
                }
            };
            let OwnerCheckpointListing::Listed(listing) = listing else {
                checkpoints.forget_owner();
                return CatalogRead::Finished;
            };
            if !checkpoints.apply(listing) {
                return CatalogRead::Finished;
            }
        }
        CatalogRead::Interrupted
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
                // failed to take: the replica refuses later offers in this history. A sync that
                // waits for the copy still asks for it again.
                if StateReplicationError::declines_later_offers(&error) {
                    return StepOutcome::NotKept(held);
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
                // This node's store did not take the copy.
                if let RuntimeStateOperationError::Persistence = error.current_context() {
                    return StepOutcome::NotKept(held);
                }
                if self
                    .inner
                    .fault_injection
                    .state_replica_installation_fails()
                {
                    self.answer_offer_let_go(owner.node(), branch_lru, step.target.lineage);
                }
                StepOutcome::Failed(Some(held))
            }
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
