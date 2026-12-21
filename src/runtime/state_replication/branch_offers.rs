//! Layer: data plane.
//! Owns: the owner's offers of what changed among the branches of a branch-keyed entity, paced by
//! the publication interval, and a replica's intake of an offer that describes a node's metric
//! totals whole.
//! May depend on: the branch lifecycle and checkpoint catalog an owner keeps, checkpoint
//! replication, the replicated metric totals, routing and the interconnect dispatcher.
//! Must not know: what a checkpoint holds, how a replica fetches or installs it, Plexus parsing,
//! or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::branch_checkpoint_catalog::BranchCheckpointCatalog;

impl Runtime {
    /// Start, once for each entity whose branch `branch` places a state of, the task that offers
    /// what changed among the entity's branches, as the owner starts a branch's snapshot task.
    pub(super) fn start_changed_branch_offers(&self, branch: &RuntimeStatePlacement) {
        let Some(entity) = branch.branch_lifecycle() else {
            return;
        };
        let Some(lifecycle) = self.branch_lifecycle(&entity) else {
            return;
        };
        if !lifecycle.claim_changed_branch_offers() {
            return;
        }
        self.spawn_changed_branch_offers(
            entity,
            lifecycle.catalog().clone(),
            lifecycle.offers_ended(),
        );
    }

    /// Start the task that offers what changed among the branches of the entity whose branch
    /// lifecycle `placement` places, while this node owns the entity, until `ended`, the end of
    /// the lifecycle this node holds for it.
    ///
    /// The task wakes on every change of `catalog`, the catalog of the branch checkpoints this
    /// node's branch states of the entity publish, and offers each replica that takes the entity's
    /// offers the newest lifecycle and how far the catalog reached, at most once every publication
    /// interval. A replica that already holds both asks for nothing. An entity whose branches do
    /// not change holds no timer.
    pub(super) fn spawn_changed_branch_offers(
        &self,
        placement: RuntimeStatePlacement,
        catalog: BranchCheckpointCatalog,
        ended: CancellationToken,
    ) {
        debug!(
            domain = placement.domain.as_str(),
            kind = placement.kind.as_str(),
            name = placement.identifier.as_str(),
            "starting the offers of an entity's changed branches"
        );
        let runtime = self.clone();
        drop(self.inner.state_replication_tasks.spawn(async move {
            // The earliest moment the task offers the entity's changes again.
            let mut publication_spacing: Option<Instant> = None;
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    biased;
                    () = ended.cancelled() => return,
                    () = catalog.changed().notified() => {}
                }
                if let Some(spacing) = publication_spacing {
                    nervix_primitives::select! {
                        biased;
                        () = ended.cancelled() => return,
                        () = nervix_primitives::declare_timer!(
                            pacing,
                            "an entity offers its changed branches to its replicas at most once \
                             every runtime-state-publication-interval",
                            sleep_until(spacing)
                        ) => {}
                    }
                }
                publication_spacing =
                    Some(Instant::now() + *runtime.inner.state_publication_interval.value());
                runtime.offer_changed_branches(&placement, &catalog);
            }
        }));
    }

    /// Offer what changed among the branches of the entity `placement` places, as `catalog` holds
    /// it now, to every replica that takes the entity's offers, while this node owns the entity.
    fn offer_changed_branches(
        &self,
        placement: &RuntimeStatePlacement,
        catalog: &BranchCheckpointCatalog,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        let Some(route) = self.inner.state_replication_routing.resolve(placement) else {
            return;
        };
        let Some(replicas) = route.owned_replicas(dispatcher.local_node_id()) else {
            return;
        };
        let Some(state) = route.state() else {
            return;
        };
        let ReplicatedState::BranchLru(lifecycle) = state.as_ref() else {
            return;
        };
        let ready = lifecycle.replication().ready_replicas(&replicas);
        if ready.is_empty() {
            return;
        }
        let latest = lifecycle.latest();
        let lifecycle_lineage = match latest.as_ref() {
            Some(held) => held.revision().lineage,
            None => placement.checkpoint_lineage.current(),
        };
        let changed = nervix_interconnect::BranchCheckpointsChanged {
            lifecycle: placement.to_remote(),
            lifecycle_lsm: latest.as_ref().map(|held| held.lsm()),
            lifecycle_lineage,
            catalog: catalog.cursor(),
        };
        trace!(
            domain = placement.domain.as_str(),
            kind = placement.kind.as_str(),
            name = placement.identifier.as_str(),
            lifecycle = ?changed.lifecycle_lsm,
            catalog = changed.catalog.sequence,
            replicas = ready.len(),
            "offering what changed among an entity's branches"
        );
        for replica in ready {
            self.send_changed_branches(&dispatcher, replica, changed.clone());
        }
    }

    /// Offer what changed among the branches of the entity `placement` places to `replica` alone,
    /// as it says it takes the entity's offers again.
    pub(super) fn offer_changed_branches_to(
        &self,
        replica: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        let latest = lifecycle.latest();
        let lifecycle_lineage = match latest.as_ref() {
            Some(held) => held.revision().lineage,
            None => placement.checkpoint_lineage.current(),
        };
        let changed = nervix_interconnect::BranchCheckpointsChanged {
            lifecycle: placement.to_remote(),
            lifecycle_lsm: latest.as_ref().map(|held| held.lsm()),
            lifecycle_lineage,
            catalog: lifecycle.catalog().cursor(),
        };
        self.send_changed_branches(&dispatcher, replica.clone(), changed);
    }

    /// Send `changed` to `replica` until it is delivered, beside every other replica's offer, so a
    /// replica whose link is down holds up no other.
    fn send_changed_branches(
        &self,
        dispatcher: &StdArc<RemoteDispatcher>,
        replica: ClusterNodeName,
        changed: nervix_interconnect::BranchCheckpointsChanged,
    ) {
        let dispatcher = dispatcher.clone();
        let runtime = self.clone();
        drop(self.inner.state_replication_tasks.spawn(async move {
            let placement = changed.lifecycle.clone();
            if let Err(error) = dispatcher
                .dispatch(
                    &replica,
                    Envelope::Control(
                        nervix_interconnect::ControlEnvelope::BranchCheckpointsChanged(changed),
                    ),
                )
                .await
            {
                warn!(
                    destination = %replica,
                    error = %format_args!("{error:#}"),
                    "failed to offer the changed branches of an entity"
                );
                // A replica membership dropped comes back to the entity's newest changes once
                // membership lists it again. No timer is armed: membership wakes the wait.
                if !matches!(
                    error.current_context(),
                    crate::runtime::remote_dispatch::RemoteDispatchError::TargetLeft { .. }
                ) {
                    return;
                }
                dispatcher.target_returned(&replica).await;
                let Ok(placement) = RuntimeStatePlacement::from_remote(placement) else {
                    return;
                };
                if let Some(lifecycle) = runtime.branch_lifecycle(&placement) {
                    runtime.offer_changed_branches_to(&replica, &placement, &lifecycle);
                }
            }
        }));
    }

    /// Take an offer of a node's metric totals that `placement` places: keep what it describes
    /// for the replica task and wake it. Returns whether this node keeps a copy of the totals to
    /// take the offer into.
    pub(super) fn take_branch_aggregated_offer(
        &self,
        placement: &RuntimeStatePlacement,
        offered: nervix_interconnect::OfferedCheckpoint,
    ) -> bool {
        let Some(route) = self.inner.state_replication_routing.resolve(placement) else {
            return false;
        };
        let Some(state) = route.state() else {
            return false;
        };
        let ReplicatedState::BranchAggregated(totals) = state.as_ref() else {
            return false;
        };
        if let nervix_interconnect::OfferedCheckpoint::Described(snapshot) = offered {
            totals.hold_offered_checkpoint(snapshot);
        }
        totals.replication().announced();
        true
    }

    /// Whether the committed schedule this node installed gives `placement`, which this node owns,
    /// a replica.
    pub(super) fn placement_has_replicas(&self, placement: &RuntimeStatePlacement) -> bool {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return false;
        };
        let Some(route) = self.inner.state_replication_routing.resolve(placement) else {
            return false;
        };
        match route.owned_replicas(dispatcher.local_node_id()) {
            Some(replicas) => !replicas.is_empty(),
            None => false,
        }
    }
}
