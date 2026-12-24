//! Layer: data plane.
//! Owns: offering one replica the newest copy of a state once more when nothing else would tell it:
//! it takes offers again, its node runs anew, a schedule names it a replica anew, or membership
//! lists it again after an offer to it ended undelivered.
//! May depend on: the routes of the states this node holds, checkpoint replication, the offers of a
//! branch-keyed entity and the runs the member list names.
//! Must not know: what a checkpoint holds, how a replica fetches or installs it, Plexus parsing,
//! or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

/// The replicas a schedule names for units of this node that the schedule before did not.
#[derive(Default)]
pub(in crate::runtime) struct NamedReplicas(BTreeMap<DomainNodeUnitRef, BTreeSet<ClusterNodeName>>);

impl NamedReplicas {
    /// Note that a schedule names `replicas` for `unit` anew. It may name none.
    pub(super) fn note(&mut self, unit: &DomainNodeUnitRef, replicas: BTreeSet<ClusterNodeName>) {
        if replicas.is_empty() {
            return;
        }
        self.0.insert(unit.clone(), replicas);
    }
}

impl Runtime {
    /// Offer `replica` the newest copy of the state `route` installs once more, while this node
    /// owns the state and its schedule names `replica` one of the state's replicas.
    ///
    /// An owner offers a copy to each replica once, as the state changes. So a replica that could
    /// not take the offer, or that did not hear of it, learns of the copy only from another offer.
    /// A replica that already holds the copy asks for nothing.
    ///
    /// The branches of a branch-keyed entity are covered by the offer of its branch lifecycle, so
    /// nothing is offered for a route of one branch's state.
    pub(super) fn offer_newest_to(
        &self,
        replica: &ClusterNodeName,
        route: &Arc<routing::StateReplicationRoute>,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        if !route.offers_to(dispatcher.local_node_id(), replica) {
            return;
        }
        let Some(state) = route.state() else {
            return;
        };
        let replication = state.replication();
        let announcer = match state.as_ref() {
            ReplicatedState::BranchLru(lifecycle) => {
                let asked = BTreeSet::from([replica.clone()]);
                if !replication.ready_replicas(&asked).is_empty() {
                    self.offer_changed_branches_to(replica, route.placement(), lifecycle);
                }
                return;
            }
            ReplicatedState::Deduplicator(_)
            | ReplicatedState::Inferencer(_)
            | ReplicatedState::Reorderer(_)
            | ReplicatedState::WasmProcessor(_)
            | ReplicatedState::WindowProcessor(_) => return,
            ReplicatedState::KafkaOffset(positions) => {
                // A commit that had to wait for no replica was not offered, so the newest position
                // can be ahead of the newest offer.
                let newest = ReplicatedKafkaOffsetState::read(positions).current_lsm();
                let offered = replication.offer(newest);
                let offered_again = replication.offer_again(replica);
                // The second offer joins the announcer the first one started, if it did.
                offered.or(offered_again)
            }
            ReplicatedState::BranchAggregated(_) | ReplicatedState::MaterializedRelay(_) => {
                replication.offer_again(replica)
            }
        };
        let Some(announcer) = announcer else {
            return;
        };
        let runtime = self.clone();
        let route = route.clone();
        drop(self.inner.state_replication_tasks.spawn(async move {
            runtime.offer_to_lagging_replicas(route, announcer).await;
        }));
    }

    /// Offer the newest copies of this node's states to the replicas `named` holds, which a
    /// schedule this node just installed names anew.
    ///
    /// Such a replica may never have seen the schedule that left it out. For it nothing changed
    /// then, so it goes on with the copy it had and asks its owner for nothing. Only the owner
    /// knows that it made offers in between.
    pub(super) fn offer_newest_to_named_replicas(&self, named: NamedReplicas) {
        if named.0.is_empty() {
            return;
        }
        let runtime = self.clone();
        drop(self.inner.state_replication_tasks.spawn(async move {
            runtime
                .inner
                .state_replication_routing
                .visit_every_route(|route| {
                    let Some(replicas) = named.0.get(&route.placement().unit_ref()) else {
                        return;
                    };
                    for replica in replicas {
                        runtime.offer_newest_to(replica, route);
                    }
                })
                .await;
        }));
    }

    /// Follow the runs the member list names, for as long as this node runs, and forget what a
    /// replica's earlier run refused.
    ///
    /// A replica keeps what it refused in memory only. Once its node runs anew it knows nothing of
    /// it and never takes it back, so its owner would offer it nothing for good. The new run is
    /// offered the newest copy of every state its earlier run refused.
    ///
    /// A refusal of the earlier run that arrives late does no harm either. The owner counts a
    /// refusal only while the member list names the run that made it, and it looks that up while it
    /// holds the replication this pass visits. So the pass finds the refusal, or the refusal finds
    /// the new run in the member list.
    pub(in crate::runtime) fn follow_replica_runs(&self, mut runs: crate::cluster::LiveRunsWatch) {
        let runtime = self.downgrade();
        drop(self.inner.state_replication_tasks.spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let started = runs.started().await;
                let Some(runtime) = runtime.upgrade() else {
                    return;
                };
                runtime.forget_refusals_of_earlier_runs(&started).await;
            }
        }));
    }

    /// Forget what every earlier run of the nodes in `started` refused of this node's states, and
    /// offer the present run the newest copy of each.
    async fn forget_refusals_of_earlier_runs(&self, started: &[ClusterNodeIdentity]) {
        self.inner
            .state_replication_routing
            .visit_every_route(|route| {
                let Some(state) = route.state() else {
                    return;
                };
                for run in started {
                    if state
                        .replication()
                        .replica_runs(run.node_id(), run.incarnation())
                    {
                        self.offer_newest_to(run.node_id(), route);
                    }
                }
            })
            .await;
    }
}
