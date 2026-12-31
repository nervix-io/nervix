//! Layer: data plane.
//! Owns: the owner's offers of what changed among the branches of a branch-keyed entity, paced by
//! the publication interval, whom an offer of the entity's lifecycle reaches, and a replica's intake
//! of an offer that describes a node's metric totals whole.
//! May depend on: the branch lifecycle and checkpoint catalog an owner keeps, checkpoint
//! replication, the replicated metric totals, routing and the interconnect dispatcher.
//! Must not know: what a checkpoint holds, how a replica fetches or installs it, Plexus parsing,
//! or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::future::Future;

use nervix_primitives::sync::blocking::Mutex;

use super::*;
use crate::runtime::{
    branch_checkpoint_catalog::BranchCheckpointCatalog, branch_lifecycle_state::ChangedBranches,
    remote_dispatch::RemoteDispatchError,
    state_replication::checkpoint_announcement::wait_until_unassigned,
};

/// Per-replica state for an entity's changed-branch offers.
#[derive(Debug, Default)]
struct ReplicaBranchOffer {
    /// A newer publication or renewal arrived since the worker last began preparing a send.
    pending: bool,
    /// One worker task is currently sending or waiting for this replica's return.
    active: bool,
}

/// Coordinates changed-branch offers for one entity so at most one send or return-wait task runs
/// per replica at a time, coalescing repeated publications and ending cleanly when the replica is
/// dropped from the schedule or the lifecycle goes away.
#[derive(Debug, Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one entity's per-replica changed-branch offers",
        bound = "one synchronous replica-entry transition; the guard never crosses await",
        reason = "each entity keeps at most one entry per replica currently being offered changes"
    )
)]
pub(in crate::runtime) struct BranchOfferLedger {
    replicas: Mutex<BTreeMap<ClusterNodeName, ReplicaBranchOffer>>,
}

/// Clears `replica` from `ledger` if its worker task is cancelled before finishing normally.
struct BranchOfferGuard {
    ledger: Arc<BranchOfferLedger>,
    replica: ClusterNodeName,
    finished: bool,
}

impl Drop for BranchOfferGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.ledger.stop(&self.replica);
        }
    }
}

/// Hooks driving a single replica's changed-branch offer loop without holding the ledger lock
/// across snapshots, sends, or membership/assignment waits.
pub(super) struct BranchOfferHooks<
    IsStopped,
    WaitRouteEnded,
    NextOffer,
    Send,
    WaitUnassigned,
    TargetReturned,
> {
    pub(super) is_stopped: IsStopped,
    pub(super) wait_route_ended: WaitRouteEnded,
    pub(super) next_offer: NextOffer,
    pub(super) send: Send,
    pub(super) wait_unassigned: WaitUnassigned,
    pub(super) target_returned: TargetReturned,
}

impl BranchOfferLedger {
    /// Note that `replica` needs the entity's newest changed-branch offer. Returns `true` when no
    /// task is currently working on `replica`, so the caller must spawn one; returns `false` when
    /// the existing task will pick up the newest offer itself.
    pub(super) fn request(&self, replica: &ClusterNodeName) -> bool {
        let mut replicas = self.replicas.lock();
        let entry = replicas.entry(replica.clone()).or_default();
        entry.pending = true;
        if entry.active {
            return false;
        }
        entry.active = true;
        true
    }

    /// Re-arm `pending` for an already-active replica (after `target_returned` or a mid-flight
    /// assignment change) so the next loop step re-checks assignment, readiness and newest state.
    fn mark_pending(&self, replica: &ClusterNodeName) {
        let mut replicas = self.replicas.lock();
        if let Some(entry) = replicas.get_mut(replica) {
            entry.pending = true;
        }
    }

    /// Consume a pending offer for `replica`, returning `true` to continue working or `false` once
    /// idle (removing the entry atomically under the same lock).
    fn take_pending(&self, replica: &ClusterNodeName) -> bool {
        let mut replicas = self.replicas.lock();
        let Some(entry) = replicas.get_mut(replica) else {
            return false;
        };
        if entry.pending {
            entry.pending = false;
            return true;
        }
        replicas.remove(replica);
        false
    }

    /// Remove `replica`'s entry when its worker stops early (cancellation, route retirement, or
    /// non-`TargetLeft` error).
    fn stop(&self, replica: &ClusterNodeName) {
        self.replicas.lock().remove(replica);
    }

    /// Drive `replica`'s single changed-branch offer loop until idle, unassigned, not ready, or
    /// cancelled.
    ///
    /// `next_offer` runs outside this ledger's lock so it may safely read `route` and the entity's
    /// `CheckpointReplication` without nesting locks. If a concurrent `request` lands after
    /// `take_pending` cleared `pending` and before `next_offer` saw unassigned/not-ready, the next
    /// `take_pending` sees `pending == true` and re-reads rather than exiting.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the synchronous offer snapshot, \
                                   transport send, assignment wait and return wait")
    )]
    pub(super) async fn deliver_until_settled<
        Offer,
        RouteEnded,
        Sent,
        Unassigned,
        Returned,
        IsStopped,
        WaitRouteEnded,
        NextOffer,
        Send,
        WaitUnassigned,
        TargetReturned,
    >(
        ledger: &Arc<Self>,
        replica: &ClusterNodeName,
        ended: &CancellationToken,
        mut hooks: BranchOfferHooks<
            IsStopped,
            WaitRouteEnded,
            NextOffer,
            Send,
            WaitUnassigned,
            TargetReturned,
        >,
    ) -> Result<(), Report<RemoteDispatchError>>
    where
        IsStopped: FnMut() -> bool,
        WaitRouteEnded: FnMut() -> RouteEnded,
        NextOffer: FnMut() -> Option<Offer>,
        Send: FnMut(Offer) -> Sent,
        WaitUnassigned: FnMut() -> Unassigned,
        TargetReturned: FnMut() -> Returned,
        RouteEnded: Future<Output = ()>,
        Sent: Future<Output = Result<(), Report<RemoteDispatchError>>>,
        Unassigned: Future<Output = ()>,
        Returned: Future<Output = ()>,
    {
        let mut guard = BranchOfferGuard {
            ledger: Arc::clone(ledger),
            replica: replica.clone(),
            finished: false,
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            if (hooks.is_stopped)() || ended.is_cancelled() {
                return Ok(());
            }
            if !ledger.take_pending(replica) {
                guard.finished = true;
                return Ok(());
            }
            let Some(offer) = (hooks.next_offer)() else {
                continue;
            };
            let outcome = nervix_primitives::select! {
                biased;
                () = ended.cancelled() => return Ok(()),
                () = (hooks.wait_route_ended)() => return Ok(()),
                () = (hooks.wait_unassigned)() => {
                    ledger.mark_pending(replica);
                    continue;
                }
                result = (hooks.send)(offer) => result,
            };
            match outcome {
                Ok(()) => continue,
                Err(error) => {
                    if !matches!(
                        error.current_context(),
                        RemoteDispatchError::TargetLeft { .. }
                    ) {
                        return Err(error);
                    }
                    nervix_primitives::select! {
                        biased;
                        () = ended.cancelled() => return Ok(()),
                        () = (hooks.wait_route_ended)() => return Ok(()),
                        () = (hooks.wait_unassigned)() => {
                            ledger.mark_pending(replica);
                            continue;
                        }
                        () = (hooks.target_returned)() => {
                            ledger.mark_pending(replica);
                            continue;
                        }
                    }
                }
            }
        }
    }
}

/// Whom an offer of an entity's branch lifecycle would reach, as the node's published state
/// assignments say now.
#[derive(Debug)]
pub(in crate::runtime) enum LifecycleAudience {
    /// The entity's branches publish no state, so no replica waits for a lifecycle to name them.
    NoPublishedState,
    /// No replica is assigned to the entity. The report arrives once one is.
    NoReplica(oneshot::Receiver<()>),
    /// The entity has replicas.
    Replicas,
}

/// Report once `has_replicas` holds, reading it again after every change of a state assignment
/// `assignments` announces, until whoever waits for the report is gone.
///
/// An owner without replicas leaves this wait to a task of its own, because its recurring loop
/// would otherwise register with the node's one announcement channel for every batch it takes.
async fn report_first_replica(
    mut assignments: watch::Receiver<u64>,
    mut report: oneshot::Sender<()>,
    has_replicas: impl Fn() -> bool,
) {
    loop {
        nervix_primitives::task::consume_budget().await;
        // The announcements seen so far are marked before the assignment is read, so one that lands
        // between the read and the wait still ends the wait.
        assignments.borrow_and_update();
        if has_replicas() {
            report
                .send(())
                .means_peer_left("owner that waits for its first replica");
            return;
        }
        nervix_primitives::select! {
            biased;
            () = report.closed() => return,
            changed = assignments.changed() => {
                if changed.is_err() {
                    // The runtime that publishes the assignments is gone.
                    return;
                }
            }
        }
    }
}

/// What the task that offers an entity's changes reads, and whom it tells.
struct ChangeOfferHooks<Changes, Offer> {
    /// Reads what the entity's owner has to tell its replicas now, or nothing where this node holds
    /// no lifecycle of the entity.
    changes: Changes,
    /// Offers that to every replica that takes the entity's offers, and returns whether one does.
    offer: Offer,
}

/// Offers an entity's changes to its replicas whenever `catalog` signals that there may be some, at
/// most once every `interval`, until `ended`.
///
/// A signal can come although the last offer named everything there is. Of two changes close
/// together, the second one's signal stays behind the offer that names both. The save of a lifecycle
/// signals it once the store keeps it, and an offer may have named it while the save still wrote. A
/// signal without news sends the replicas nothing, and keeps no later change waiting.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the caller supplies the synchronous read of the entity's changes and the \
                  synchronous hand-over of an offer to each replica's own worker"
    )
)]
async fn offer_changes_until_ended<Changes, Offer>(
    catalog: &BranchCheckpointCatalog,
    ended: &CancellationToken,
    interval: Duration,
    mut hooks: ChangeOfferHooks<Changes, Offer>,
) where
    Changes: FnMut() -> Option<ChangedBranches>,
    Offer: FnMut() -> bool,
{
    // What a replica was offered last.
    let mut offered: Option<ChangedBranches> = None;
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
                    "an entity offers its changed branches to its replicas at most once every \
                     runtime-state-publication-interval",
                    sleep_until(spacing)
                ) => {}
            }
        }
        let changes = (hooks.changes)();
        if changes.is_some() && changes == offered {
            continue;
        }
        publication_spacing = Some(Instant::now() + interval);
        if (hooks.offer)() {
            offered = changes;
        }
    }
}

impl Runtime {
    /// Note that the branches of an entity publish state on this node, and start, once for each
    /// entity, the task that offers its replicas what changed among them. The owner calls this as it
    /// starts the snapshot task of the branch state that `branch` places.
    pub(super) fn start_changed_branch_offers(&self, branch: &RuntimeStatePlacement) {
        let Some(entity) = branch.branch_lifecycle() else {
            return;
        };
        let Some(lifecycle) = self.branch_lifecycle(&entity) else {
            return;
        };
        lifecycle.note_published_branch_state();
        self.start_offers_of_changes(entity, &lifecycle);
    }

    /// Have a unit's replicas offered `lifecycle`, which a save beside the unit's loop just stored for
    /// them, with the next offer of what changed among the unit's branches. `placement` places it.
    ///
    /// The first branch that publishes state here starts the task that makes these offers. A unit that
    /// restarted after its last key had moved away runs no branch, and a claimant whose forget got no
    /// answer asks it again. So the first lifecycle stored for the replicas starts that task too.
    pub(in crate::runtime) fn offer_stored_lifecycle(
        &self,
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) {
        self.start_offers_of_changes(placement.clone(), lifecycle);
        lifecycle.catalog().signal_news();
    }

    /// Start, unless it started before, the task that offers an entity's changes to its replicas.
    /// `lifecycle` is the entity's branch lifecycle, which `placement` places.
    fn start_offers_of_changes(
        &self,
        placement: RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) {
        if !lifecycle.claim_changed_branch_offers() {
            return;
        }
        self.spawn_changed_branch_offers(
            placement,
            lifecycle.catalog().clone(),
            lifecycle.offers_ended(),
        );
    }

    /// Start the task that offers what changed among the branches of the entity whose branch
    /// lifecycle `placement` places, while this node owns the entity, until `ended`, the end of
    /// the lifecycle this node holds for it.
    ///
    /// The task wakes on every change of `catalog`, the catalog of the branch checkpoints this
    /// node's branch states of the entity publish, and when a save beside the unit's loop stored a
    /// lifecycle for the entity's replicas. It offers each replica that takes the entity's offers the
    /// newest lifecycle for them and how far the catalog reached, at most once every publication
    /// interval and only when one of the two is news. A replica that already holds both asks for
    /// nothing. An entity whose branches do not change holds no timer.
    fn spawn_changed_branch_offers(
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
            // The routing table finds the lifecycle for each pass. The task must not hold it: the
            // lifecycle's end is what ends the task.
            offer_changes_until_ended(
                &catalog,
                &ended,
                *runtime.inner.state_publication_interval.value(),
                ChangeOfferHooks {
                    changes: || Some(runtime.branch_lifecycle(&placement)?.changed_branches()),
                    offer: || runtime.offer_changed_branches(&placement),
                },
            )
            .await;
        }));
    }

    /// Offer what changed among the branches of the entity `placement` places to every replica
    /// that takes the entity's offers, while this node owns the entity, and return whether one
    /// does. Each replica runs on at most one task, reading the newest lifecycle and catalog cursor
    /// right before sending.
    fn offer_changed_branches(&self, placement: &RuntimeStatePlacement) -> bool {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return false;
        };
        let Some(route) = self.inner.state_replication_routing.resolve(placement) else {
            return false;
        };
        let Some(replicas) = route.owned_replicas(dispatcher.local_node_id()) else {
            return false;
        };
        let Some(state) = route.state() else {
            return false;
        };
        let ReplicatedState::BranchLru(lifecycle) = state.as_ref() else {
            return false;
        };
        let ready = lifecycle.replication().ready_replicas(&replicas);
        if ready.is_empty() {
            return false;
        }
        trace!(
            domain = placement.domain.as_str(),
            kind = placement.kind.as_str(),
            name = placement.identifier.as_str(),
            replicas = ready.len(),
            "offering what changed among an entity's branches"
        );
        for replica in ready {
            self.enqueue_changed_branches(route.clone(), replica, lifecycle);
        }
        true
    }

    /// Offer what changed among the branches of the entity `placement` places to `replica` alone,
    /// as it says it takes the entity's offers again, joins the schedule, or returns to membership.
    pub(super) fn offer_changed_branches_to(
        &self,
        replica: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) {
        let Some(route) = self.inner.state_replication_routing.resolve(placement) else {
            return;
        };
        self.enqueue_changed_branches(route, replica.clone(), lifecycle);
    }

    /// Build the newest `BranchCheckpointsChanged` offer for `placement` from `lifecycle`.
    fn changed_branches_offer(
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
    ) -> nervix_interconnect::BranchCheckpointsChanged {
        let changed = lifecycle.changed_branches();
        let lifecycle_lineage = match changed.lifecycle {
            Some(offered) => offered.lineage,
            None => placement.checkpoint_lineage.current(),
        };
        nervix_interconnect::BranchCheckpointsChanged {
            lifecycle: placement.to_remote(),
            lifecycle_lsm: changed.lifecycle.map(|offered| offered.lsm),
            lifecycle_lineage,
            catalog: changed.catalog,
        }
    }

    /// Queue a changed-branch offer to `replica`, spawning at most one worker task per `(entity,
    /// replica)` so repeated publications coalesce while a send or return wait is in progress.
    fn enqueue_changed_branches(
        &self,
        route: Arc<routing::StateReplicationRoute>,
        replica: ClusterNodeName,
        lifecycle: &ReplicatedBranchLifecycle,
    ) {
        let ledger = Arc::clone(lifecycle.branch_offers());
        if !ledger.request(&replica) {
            return;
        }
        let ended = lifecycle.offers_ended();
        let runtime = self.clone();
        drop(self.inner.state_replication_tasks.spawn(async move {
            let result = BranchOfferLedger::deliver_until_settled(
                &ledger,
                &replica,
                &ended,
                BranchOfferHooks {
                    is_stopped: || {
                        runtime.inner.state_replication_tasks.is_closed() || route.is_ended()
                    },
                    wait_route_ended: || {
                        let route = Arc::clone(&route);
                        async move {
                            route.until_ended().await;
                        }
                    },
                    next_offer: || {
                        let dispatcher = runtime.inner.remote_dispatcher.load_full()?;
                        if !route.offers_to(dispatcher.local_node_id(), &replica) {
                            return None;
                        }
                        let state = route.state()?;
                        let ReplicatedState::BranchLru(lifecycle) = state.as_ref() else {
                            return None;
                        };
                        if !lifecycle.replication().is_replica_ready(&replica) {
                            return None;
                        }
                        let changed = Self::changed_branches_offer(route.placement(), lifecycle);
                        Some((dispatcher, changed))
                    },
                    send: |(dispatcher, changed): (
                        StdArc<RemoteDispatcher>,
                        nervix_interconnect::BranchCheckpointsChanged,
                    )| {
                        let replica = replica.clone();
                        async move {
                            dispatcher
                                .dispatch(
                                    &replica,
                                    Envelope::Control(
                                        nervix_interconnect::ControlEnvelope::BranchCheckpointsChanged(
                                            changed,
                                        ),
                                    ),
                                )
                                .await
                        }
                    },
                    wait_unassigned: || {
                        let route = Arc::clone(&route);
                        let replica = replica.clone();
                        let dispatcher = runtime.inner.remote_dispatcher.load_full();
                        let publications = runtime.state_assignment_publications();
                        async move {
                            let Some(dispatcher) = dispatcher else {
                                return;
                            };
                            let mut assignments = assignment_watch::AssignmentWatch::new(
                                route.assignment(),
                                publications,
                            );
                            wait_until_unassigned(
                                &route,
                                dispatcher.local_node_id(),
                                &replica,
                                &mut assignments,
                            )
                            .await;
                        }
                    },
                    target_returned: || {
                        let replica = replica.clone();
                        let dispatcher = runtime.inner.remote_dispatcher.load_full();
                        async move {
                            let Some(dispatcher) = dispatcher else {
                                return;
                            };
                            dispatcher.target_returned(&replica).await;
                        }
                    },
                },
            )
            .await;
            if let Err(error) = result {
                warn!(
                    destination = %replica,
                    error = %format_args!("{error:#}"),
                    "failed to offer the changed branches of an entity"
                );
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
        match offered {
            nervix_interconnect::OfferedCheckpoint::Described(snapshot) => {
                totals.hold_offered_checkpoint(snapshot);
            }
            nervix_interconnect::OfferedCheckpoint::Revision(revision) => {
                totals.discard_older_offered_checkpoint(revision);
            }
        }
        totals.replication().announced();
        true
    }

    /// Whom an offer of the branch lifecycle of a processor that `placement` places would reach
    /// now. The processor asks when a branch appears, after the branch began publishing its state:
    /// only the replicas of state a branch publishes wait for a lifecycle to name the branch.
    pub(in crate::runtime) fn lifecycle_audience(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> LifecycleAudience {
        let publishes = match self.branch_lifecycle(placement) {
            Some(lifecycle) => lifecycle.publishes_branch_states(),
            None => false,
        };
        if !publishes {
            return LifecycleAudience::NoPublishedState;
        }
        self.replica_audience(placement)
    }

    /// Whom an offer of the lifecycle `placement` places would reach now: the replicas the
    /// committed schedule gives it, or, while it gives none, nobody until an assignment gives it
    /// the first, which the report announces. The lifecycle need not exist on this node yet: the
    /// store that comes before an offer creates it, and a parametrizer partition whose registry
    /// did not change since its owner was installed has stored none.
    pub(in crate::runtime) fn replica_audience(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> LifecycleAudience {
        if self.assigns_replicas(placement) {
            return LifecycleAudience::Replicas;
        }
        let (report, reported) = oneshot::channel();
        let runtime = self.clone();
        let placement = placement.clone();
        let assignments = self.state_assignment_publications();
        drop(
            self.inner
                .state_replication_tasks
                .spawn(report_first_replica(assignments, report, move || {
                    runtime.assigns_replicas(&placement)
                })),
        );
        LifecycleAudience::NoReplica(reported)
    }

    /// Whether the committed schedule this node installed makes it the owner of `placement` and
    /// gives the placement a replica, whether or not this node holds the state it places yet.
    fn assigns_replicas(&self, placement: &RuntimeStatePlacement) -> bool {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return false;
        };
        let Some(assignment) = self.inner.state_replication_routing.assignment(placement) else {
            return false;
        };
        let assignment = assignment.load();
        let Some(assignment) = assignment.as_deref() else {
            return false;
        };
        match assignment.owned_replicas(placement, dispatcher.local_node_id()) {
            Some(replicas) => !replicas.is_empty(),
            None => false,
        }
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

#[cfg(test)]
#[path = "branch_offers_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "branch_offers_shuttle_tests.rs"]
mod shuttle_tests;
