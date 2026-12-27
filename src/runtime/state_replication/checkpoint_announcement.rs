//! Layer: data plane.
//! Owns: offering a placement's newest checkpoint to the replicas that lag behind it, and routing a
//! replica's acknowledgement to the replication of the state it names and an owner's announcement
//! to the replica task that keeps the state current.
//! May depend on: the replicated states this node holds, checkpoint replication, the committed
//! schedule and the interconnect dispatcher.
//! Must not know: what a checkpoint holds, how a replica installs it, Plexus parsing, or
//! control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "replica frames and steady checkpoint-announcer steps resolve placement state \
                  repeatedly"
    )
)]

use std::future::Future;

use super::*;

/// Announcement tasks retain their exact state until they finish or terminal teardown cancels
/// them. Closing the owner also interrupts a pending dispatch or retry wait.
#[derive(Default)]
pub(in crate::runtime) struct CheckpointAnnouncementTasks {
    tracker: TaskTracker,
    shutdown: CancellationToken,
}

impl CheckpointAnnouncementTasks {
    pub(in crate::runtime) fn spawn(
        &self,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> JoinHandle<()> {
        let shutdown = self.shutdown.clone();
        nervix_primitives::task::spawn(self.tracker.track_future(async move {
            nervix_primitives::select! {
                biased;
                _ = shutdown.cancelled() => {}
                _ = task => {}
            }
        }))
    }

    pub(in crate::runtime) fn is_closed(&self) -> bool {
        self.tracker.is_closed()
    }

    pub(in crate::runtime) fn close(&self) {
        self.shutdown.cancel();
        self.tracker.close();
    }

    pub(in crate::runtime) async fn wait(&self) {
        self.tracker.wait().await;
    }
}

/// Resolves once `route` no longer has `local` offer copies to `replica` (because a new schedule
/// dropped `replica` or moved ownership away, or the route retired).
pub(super) async fn wait_until_unassigned(
    route: &routing::StateReplicationRoute,
    local: &ClusterNodeName,
    replica: &ClusterNodeName,
    assignments: &mut assignment_watch::AssignmentWatch,
) {
    loop {
        nervix_primitives::task::consume_budget().await;
        assignments.look();
        if !route.offers_to(local, replica) {
            return;
        }
        assignments.replaced().await;
    }
}

impl Runtime {
    /// Offer revision `lsm` of `placement` to its replicas through `replication`, the replication of
    /// the state that holds it, and start one announcer per lagging ready replica that does not
    /// already have one.
    pub(in crate::runtime) fn announce_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        replication: &CheckpointReplication,
        lsm: u64,
    ) {
        let Some(route) = self.inner.state_replication_routing.resolve(placement) else {
            return;
        };
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let taking_entity_offers = dispatcher.as_deref().and_then(|dispatcher| {
            self.replicas_taking_entity_offers(&route, dispatcher.local_node_id())
        });
        let announcers = route.offer(replication, lsm, || {
            let Some(dispatcher) = dispatcher.as_deref() else {
                return BTreeSet::new();
            };
            match taking_entity_offers {
                Some(replicas) => replicas,
                None => route
                    .owned_replicas(dispatcher.local_node_id())
                    .unwrap_or_default(),
            }
        });
        for announcer in announcers {
            let runtime = self.clone();
            let route = route.clone();
            drop(self.inner.state_replication_tasks.spawn(async move {
                runtime.offer_to_replica(route, announcer).await;
            }));
        }
    }

    /// Announce a checkpoint of `placement` this node has just written, through the replication of
    /// the state it holds for the placement. A placement it holds no state for has no replication to
    /// announce through; its replicas catch up through their own synchronization.
    pub(super) fn announce_stored_checkpoint(&self, placement: &RuntimeStatePlacement, lsm: u64) {
        self.with_placement_replication(placement, |replication| {
            self.announce_checkpoint(placement, replication, lsm);
        });
    }

    /// Offer the announcer's newest revision to its one replica until the replica holds or was
    /// offered the newest revision, refuses offers, leaves the schedule, a later history begins,
    /// the state goes away, or the runtime stops.
    ///
    /// Each replica runs on its own task, so an unreachable replica never holds up offers to
    /// another. Nothing offers a revision again on a timer: `dispatch` waits while membership lists
    /// the replica, and when membership drops it (`TargetLeft`) this same task waits once for
    /// `target_returned`, ending early if the schedule stops naming the replica or the state goes
    /// away.
    pub(super) async fn offer_to_replica(
        &self,
        route: Arc<routing::StateReplicationRoute>,
        mut announcer: Announcer,
    ) {
        let route_ended = route.ended();
        let announcer_ended = announcer.ended().clone();
        let mut assignments = assignment_watch::AssignmentWatch::new(
            route.assignment(),
            self.state_assignment_publications(),
        );
        loop {
            nervix_primitives::task::consume_budget().await;
            // A stopping runtime closes the tracker this task runs under and waits for it, so an
            // announcer ends there. Dropping it hands its replica's slot back.
            if self.inner.state_replication_tasks.is_closed()
                || announcer_ended.is_cancelled()
                || route_ended.is_cancelled()
            {
                return;
            }
            // A runtime that has not joined a cluster has no replicas to offer anything to.
            let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
                return;
            };
            let local = dispatcher.local_node_id();
            let replica = announcer.replica().clone();
            let entity_ready = self.replica_is_ready_for_entity(&route, &replica);
            let step = announcer.next(|| entity_ready && route.offers_to(local, &replica));
            let AnnouncerStep::Offer { revision } = step else {
                return;
            };
            let Some(lineage) = announcer.lineage() else {
                return;
            };
            if route.checkpoint_lineage() != Some(lineage) {
                announcer.undelivered();
                return;
            }
            let checkpoint = nervix_interconnect::StateCheckpointAvailable {
                placement: route.placement().to_remote(),
                checkpoint: self.offered_checkpoint(route.placement(), lineage, revision),
            };
            let outcome = nervix_primitives::select! {
                biased;
                () = announcer_ended.cancelled() => return,
                () = route_ended.cancelled() => return,
                () = wait_until_unassigned(&route, local, &replica, &mut assignments) => {
                    announcer.undelivered();
                    continue;
                }
                result = dispatcher.dispatch(
                    &replica,
                    Envelope::Control(
                        nervix_interconnect::ControlEnvelope::StateCheckpointAvailable(checkpoint),
                    ),
                ) => result,
            };
            match outcome {
                Ok(()) => {
                    announcer.delivered();
                }
                Err(error) => {
                    announcer.undelivered();
                    warn!(
                        destination = %replica,
                        error = %format_args!("{error:#}"),
                        "failed to announce runtime state checkpoint"
                    );
                    if !matches!(
                        error.current_context(),
                        crate::runtime::remote_dispatch::RemoteDispatchError::TargetLeft { .. }
                    ) {
                        return;
                    }
                    // Membership dropped the replica. This single task waits for its return,
                    // coalescing every newer revision that arrives meanwhile, and exits at once if
                    // the schedule stops naming the replica or the state goes away.
                    nervix_primitives::select! {
                        biased;
                        () = announcer_ended.cancelled() => return,
                        () = route_ended.cancelled() => return,
                        () = wait_until_unassigned(&route, local, &replica, &mut assignments) => continue,
                        () = dispatcher.target_returned(&replica) => {
                            if let Some(state) = route.state()
                                && let ReplicatedState::BranchLru(lifecycle) = state.as_ref()
                            {
                                self.offer_changed_branches_to(
                                    &replica,
                                    route.placement(),
                                    lifecycle,
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /// Whether `replica` takes offers of the branch lifecycle owning `route`'s state, when `route`
    /// places one branch's state. Always true for any other state, whose own replication tracks
    /// replica readiness directly.
    ///
    /// The lifecycle's replication is read before the branch's own is locked, so no two
    /// replications are ever held at once.
    fn replica_is_ready_for_entity(
        &self,
        route: &routing::StateReplicationRoute,
        replica: &ClusterNodeName,
    ) -> bool {
        let Some(entity) = route.placement().branch_lifecycle() else {
            return true;
        };
        let Some(lifecycle) = self.branch_lifecycle(&entity) else {
            return false;
        };
        lifecycle.replication().is_replica_ready(replica)
    }

    /// The replicas that take the offers of the state `route` installs, when that is the state of
    /// one branch: those that take the offers of the entity's branch lifecycle, the placement a
    /// replica of the entity says it is ready or not for. Nothing for any other state, whose own
    /// replication knows which replicas take its offers.
    ///
    /// The lifecycle's replication is asked before the branch's own is held, so no two are held at
    /// once. A replica that takes the entity's offers again in between hears of this branch all the
    /// same. The offer it gets then names everything the entity's catalog lists, and a change of a
    /// branch is listed there before a checkpoint that has it is offered.
    fn replicas_taking_entity_offers(
        &self,
        route: &routing::StateReplicationRoute,
        local: &ClusterNodeName,
    ) -> Option<BTreeSet<ClusterNodeName>> {
        let entity = route.placement().branch_lifecycle()?;
        let lifecycle = self.branch_lifecycle(&entity)?;
        let replicas = route.owned_replicas(local)?;
        Some(lifecycle.replication().ready_replicas(&replicas))
    }

    /// What an offer of revision `lsm` of `placement` says of the checkpoint: the stored checkpoint
    /// whole when the placement's state is a node's metric totals, which a replica then fetches
    /// without describing it first, and its revision otherwise.
    fn offered_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        lineage: nervix_models::CheckpointLineage,
        lsm: u64,
    ) -> nervix_interconnect::OfferedCheckpoint {
        let revision = nervix_models::CheckpointRevision::new(lineage, lsm);
        if placement.state.kind() != RuntimeStateKind::BranchAggregated {
            return nervix_interconnect::OfferedCheckpoint::Revision(revision);
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return nervix_interconnect::OfferedCheckpoint::Revision(revision);
        };
        match store.selected_copy(placement) {
            Ok(Some(copy)) if copy.metadata.revision() == revision => {
                nervix_interconnect::OfferedCheckpoint::Described(
                    crate::runtime::state_checkpoint_transfer::envelope_of(copy.metadata),
                )
            }
            Ok(_) => nervix_interconnect::OfferedCheckpoint::Revision(revision),
            Err(error) => {
                warn!(
                    error = %format_args!("{error:#}"),
                    "failed to read the stored checkpoint an offer describes"
                );
                nervix_interconnect::OfferedCheckpoint::Revision(revision)
            }
        }
    }

    /// Use the installed state's retained replication handle without opening a state registry.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies a synchronous action on its retained replication handle"
        )
    )]
    pub(in crate::runtime) fn with_placement_replication(
        &self,
        placement: &RuntimeStatePlacement,
        use_replication: impl FnOnce(&CheckpointReplication),
    ) {
        self.inner
            .state_replication_routing
            .with_replication(placement, use_replication);
    }

    /// Record that `node_id` holds revision `ack.lsm` of `ack.placement` on its stable storage.
    pub(crate) fn handle_state_replication_ack(
        &self,
        node_id: &ClusterNodeName,
        ack: StateSyncAck,
    ) {
        self.inner
            .state_replication_routing
            .acknowledge(&ack.placement, node_id, ack.revision);
    }

    /// Act on `source`'s offer of a newer checkpoint of a placement this node replicates.
    ///
    /// A replica that can take the offer takes it silently: the branch lifecycle and the branch
    /// states of a branch-keyed entity are kept current by one replica task for the whole entity,
    /// so the offer is left with the entity's lifecycle, which wakes that task, and the task fetches
    /// or acknowledges the offered checkpoint in its next round. Any other state wakes the task that
    /// keeps this node's copy of it current. A replica that cannot take the offer, because it has
    /// not installed the schedule that names `source` its owner yet or keeps no copy of the state
    /// yet, lets it go and answers that it is not ready, and says it is ready again once the cause
    /// clears.
    pub(crate) fn handle_state_checkpoint_available(
        &self,
        source: &ClusterNodeName,
        checkpoint: nervix_interconnect::StateCheckpointAvailable,
    ) {
        let placement = match RuntimeStatePlacement::from_remote(checkpoint.placement) {
            Ok(placement) => placement,
            Err(error) => {
                warn!(
                    error = %format_args!("{error:#}"),
                    "ignored invalid runtime state checkpoint notification"
                );
                return;
            }
        };
        let offered = checkpoint.checkpoint;
        trace!(
            domain = placement.domain.as_str(),
            kind = placement.kind.as_str(),
            name = placement.identifier.as_str(),
            lsm = offered.lsm(),
            "runtime state checkpoint is available"
        );
        let history = offered.revision().lineage;
        if !self.takes_offers_of(&placement, source) {
            self.answer_offer_let_go(source, &placement, history);
            return;
        }
        let taken = match placement.state.kind() {
            RuntimeStateKind::BranchLru => match self.branch_lifecycle(&placement) {
                Some(lifecycle) => {
                    lifecycle.announce_lifecycle(offered.revision());
                    true
                }
                None => false,
            },
            RuntimeStateKind::Deduplicator
            | RuntimeStateKind::WasmProcessor
            | RuntimeStateKind::WindowProcessor
            | RuntimeStateKind::Inferencer
            | RuntimeStateKind::Reorderer => {
                let lifecycle = placement
                    .branch_lifecycle()
                    .and_then(|entity| self.branch_lifecycle(&entity));
                match lifecycle {
                    Some(lifecycle) => {
                        lifecycle.announce_branch(
                            placement.branch_key.clone(),
                            AnnouncedCheckpoint {
                                state: placement.state,
                                revision: offered.revision(),
                            },
                        );
                        true
                    }
                    None => false,
                }
            }
            RuntimeStateKind::BranchAggregated => {
                self.take_branch_aggregated_offer(&placement, offered)
            }
            RuntimeStateKind::Correlator
            | RuntimeStateKind::KafkaOffset
            | RuntimeStateKind::MaterializedRelay => {
                let mut taken = false;
                self.with_placement_replication(&placement, |replication| {
                    replication.announced();
                    taken = true;
                });
                taken
            }
        };
        if taken {
            return;
        }
        // A materialized relay's replica answers for the whole unit. A branch whose copy is not
        // installed yet is no reason to decline the unit: the copy's replica task fetches the
        // owner's newest revision when it starts.
        if placement.state.kind() == RuntimeStateKind::MaterializedRelay {
            return;
        }
        self.answer_offer_let_go(source, &placement, history);
    }

    /// Act on `source`'s offer of what changed among the branches of a branch-keyed entity this
    /// node replicates: leave it with the entity's lifecycle, which wakes the entity's replica
    /// task, or answer that this node is not ready for the entity's offers.
    pub(crate) fn handle_branch_checkpoints_changed(
        &self,
        source: &ClusterNodeName,
        changed: nervix_interconnect::BranchCheckpointsChanged,
    ) {
        let lifecycle_placement = match RuntimeStatePlacement::from_remote(changed.lifecycle) {
            Ok(placement) => placement,
            Err(error) => {
                warn!(
                    error = %format_args!("{error:#}"),
                    "ignored an invalid offer of changed branch checkpoints"
                );
                return;
            }
        };
        trace!(
            domain = lifecycle_placement.domain.as_str(),
            kind = lifecycle_placement.kind.as_str(),
            name = lifecycle_placement.identifier.as_str(),
            lifecycle = ?changed.lifecycle_lsm,
            catalog = changed.catalog.sequence,
            "the owner offers what changed among an entity's branches"
        );
        let history = changed.lifecycle_lineage;
        if !self.takes_offers_of(&lifecycle_placement, source) {
            self.answer_offer_let_go(source, &lifecycle_placement, history);
            return;
        }
        let Some(lifecycle) = self.branch_lifecycle(&lifecycle_placement) else {
            self.answer_offer_let_go(source, &lifecycle_placement, history);
            return;
        };
        lifecycle.announce_branches_changed(
            changed
                .lifecycle_lsm
                .map(|lsm| nervix_models::CheckpointRevision::new(history, lsm)),
            changed.catalog,
        );
    }

    /// Record what `source`, a replica of a placement this node owns, said about taking the
    /// placement's offers, and offer it the newest checkpoint when it says it is ready again.
    pub(crate) fn handle_state_replica_readiness(
        &self,
        source: &ClusterNodeName,
        said: nervix_interconnect::StateReplicaReadiness,
    ) {
        let placement = match RuntimeStatePlacement::from_remote(said.placement) {
            Ok(placement) => placement,
            Err(error) => {
                warn!(
                    error = %format_args!("{error:#}"),
                    "ignored an invalid replica readiness"
                );
                return;
            }
        };
        let switch = ReadinessSwitch {
            incarnation: said.incarnation,
            counter: said.counter,
        };
        let ready = matches!(said.readiness, nervix_interconnect::ReplicaReadiness::Ready);
        debug!(
            replica = %source,
            domain = placement.domain.as_str(),
            kind = placement.kind.as_str(),
            name = placement.identifier.as_str(),
            ready,
            "a replica switched whether it takes the offers of a runtime state"
        );
        self.switch_replica_readiness(source, said.readiness, switch, &placement);
        self.inner.fault_injection.observe_state_replica_readiness(
            source,
            &placement.unit_ref().entity,
            placement.state.kind(),
            ready,
        );
    }

    /// Apply one replica's readiness switch to the replication of every state it answers for.
    fn switch_replica_readiness(
        &self,
        source: &ClusterNodeName,
        readiness: nervix_interconnect::ReplicaReadiness,
        switch: ReadinessSwitch,
        placement: &RuntimeStatePlacement,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        // A materialized relay's replica answers for the relay unit, so the switch applies to the
        // replication of each of the unit's branch states. The relay's rows begin anew with
        // another schema or start of the domain. An answer about the former ones can arrive after
        // that, and says nothing of the present ones.
        if placement.state.kind() == RuntimeStateKind::MaterializedRelay {
            let Some(published) = self
                .inner
                .state_replication_routing
                .materialized_unit(&placement.unit_ref())
            else {
                return;
            };
            let mut renewed = RenewedOffers::default();
            published.visit_routes(|route| {
                if route.placement().state == placement.state
                    && Self::apply_replica_readiness(&dispatcher, source, readiness, switch, route)
                {
                    renewed.note(route, source);
                }
            });
            self.spawn_renewed_offers(renewed);
            return;
        }
        let Some(route) = self.inner.state_replication_routing.resolve(placement) else {
            return;
        };
        if Self::apply_replica_readiness(&dispatcher, source, readiness, switch, &route) {
            self.offer_newest_to(source, &route);
        }
    }

    /// Apply one replica's readiness switch to the replication of the state `route` installs.
    /// Whether the replica is ready again, so that it has to be offered the newest revision.
    ///
    /// The run that said it is not ready counts only while the member list `dispatcher` reads names
    /// it. A run that ended takes nothing back, and [`Self::follow_replica_runs`] has made or will
    /// make this owner forget what it said.
    fn apply_replica_readiness(
        dispatcher: &RemoteDispatcher,
        source: &ClusterNodeName,
        readiness: nervix_interconnect::ReplicaReadiness,
        switch: ReadinessSwitch,
        route: &routing::StateReplicationRoute,
    ) -> bool {
        let Some(state) = route.state() else {
            return false;
        };
        match readiness {
            nervix_interconnect::ReplicaReadiness::NotReady => {
                state
                    .replication()
                    .replica_not_ready(source, switch, || dispatcher.live_node_incarnation(source));
                false
            }
            nervix_interconnect::ReplicaReadiness::Ready => {
                state.replication().replica_ready(source, switch)
            }
        }
    }
}

#[cfg(test)]
#[path = "checkpoint_announcement_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "checkpoint_announcement_shuttle_tests.rs"]
mod shuttle_tests;
