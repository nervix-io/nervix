//! Layer: data plane.
//! Owns: a replica's answers that it cannot take an owner's offers of a placement yet, the owners it
//! told so, and telling each of them it is ready again once the cause clears.
//! May depend on: the replicated states this node holds, their routes and assignments, and the
//! interconnect dispatcher.
//! Must not know: what a checkpoint holds, how a replica fetches or installs it, Plexus parsing,
//! or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_primitives::sync::atomic::{AtomicU64, Ordering};

use super::*;

/// The owners this replica told it cannot take the offers of a placement, by the placement whose
/// offers it declined, and the numbers this run gives its switches between taking offers and not.
///
/// A placement is the one a replica says it is ready or not for: the branch lifecycle of a
/// branch-keyed entity for all its branch states, so no branch is ever a key here. An entry lives
/// from the first offer the replica declines until it tells that owner it is ready again, or the
/// owner changes, which starts every replica ready.
#[derive(Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a replica records the owners it declined while it cannot take a placement's \
                  offers, which ends when the cause clears; offers it takes never reach it"
    )
)]
pub(in crate::runtime) struct ReplicaReadinessLedger {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one entry per entity-level placement a replica declined offers of, written \
                      when it declines and removed when it is ready again"
        )
    )]
    declined: DashMap<RuntimeStatePlacement, ClusterNodeName, RandomState>,
    /// The number of the last switch this run made, for any placement. Numbers only rise, so the
    /// owner tells a newer switch of this run from an older one that arrives late.
    switches: AtomicU64,
}

impl ReplicaReadinessLedger {
    /// The number of this run's next switch.
    fn next_switch(&self) -> u64 {
        self.switches
            .fetch_add(1, Ordering::Relaxed)
            .checked_add(1)
            .assured("a run makes fewer than 2^64 readiness switches")
    }
}

impl RuntimeStatePlacement {
    /// The placement a replica says it is ready or not for when it takes or declines an offer of
    /// this placement: the entity's branch lifecycle for the state of one of its branches, and
    /// this placement otherwise.
    pub(in crate::runtime) fn readiness_placement(&self) -> RuntimeStatePlacement {
        match self.branch_lifecycle() {
            Some(lifecycle) => lifecycle,
            None => self.clone(),
        }
    }
}

impl Runtime {
    /// Whether this node can take `owner`'s offers of `placement` now: it installed the schedule
    /// that names `owner` the placement's owner and this node one of its replicas, keeps a copy of
    /// the state, and a scenario does not have it decline every offer.
    pub(super) fn takes_offers_of(
        &self,
        placement: &RuntimeStatePlacement,
        owner: &ClusterNodeName,
    ) -> bool {
        if self.inner.fault_injection.state_replicas_decline_offers() {
            return false;
        }
        self.state_replica_assignment_is_current(placement, owner)
    }

    /// Tell `owner` that this node cannot take its offers of `placement`, unless it told it so
    /// already and has not said it is ready since.
    pub(in crate::runtime) fn say_not_ready(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
    ) {
        let placement = placement.readiness_placement();
        let ledger = &self.inner.replica_readiness;
        let previous = ledger.declined.insert(placement.clone(), owner.clone());
        if previous.as_ref() == Some(owner) {
            return;
        }
        self.send_readiness(
            owner,
            &placement,
            nervix_interconnect::ReplicaReadiness::NotReady,
        );
        // A scenario that has every node decline offers lets them take offers again later: this
        // node then tells the owner it is ready.
        if self.inner.fault_injection.state_replicas_decline_offers() {
            let runtime = self.clone();
            let owner = owner.clone();
            drop(self.inner.state_replication_tasks.spawn(async move {
                runtime
                    .inner
                    .fault_injection
                    .state_replica_offer_declines_ended()
                    .await;
                runtime.say_ready_if_declined(&owner, &placement);
            }));
        }
    }

    /// Tell the owner this node declined the offers of `placement` from that it is ready again,
    /// when the owner is still `owner`, the one the installed schedule names, and this node can
    /// take its offers now. An owner this node never declined, or one the schedule no longer
    /// names, has every replica ready already.
    pub(in crate::runtime) fn say_ready_if_declined(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
    ) {
        let placement = placement.readiness_placement();
        let ledger = &self.inner.replica_readiness;
        let Some(declined) = ledger.declined.get(&placement) else {
            return;
        };
        let same_owner = *declined == *owner;
        drop(declined);
        if !same_owner {
            ledger.declined.remove(&placement);
            return;
        }
        if !self.takes_offers_of(&placement, owner) || !self.keeps_replica_copy(&placement) {
            return;
        }
        if ledger
            .declined
            .remove_if(&placement, |_, declined| declined == owner)
            .is_none()
        {
            return;
        }
        self.send_readiness(
            owner,
            &placement,
            nervix_interconnect::ReplicaReadiness::Ready,
        );
    }

    /// Tell every owner this node declined that it is ready again, when it can take that owner's
    /// offers now: once the installed schedule changed, or a scenario stops having it decline.
    pub(in crate::runtime) fn say_ready_where_declined(&self) {
        let declined: Vec<(RuntimeStatePlacement, ClusterNodeName)> = self
            .inner
            .replica_readiness
            .declined
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect();
        for (placement, owner) in declined {
            self.say_ready_if_declined(&owner, &placement);
        }
    }

    /// Whether this node keeps a copy of the state `placement` places to take offers into.
    fn keeps_replica_copy(&self, placement: &RuntimeStatePlacement) -> bool {
        match self.inner.state_replication_routing.resolve(placement) {
            Some(route) => route.state().is_some(),
            None => false,
        }
    }

    fn send_readiness(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        readiness: nervix_interconnect::ReplicaReadiness,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        let said = nervix_interconnect::StateReplicaReadiness {
            placement: placement.to_remote(),
            readiness,
            incarnation: dispatcher.local_node_incarnation(),
            counter: self.inner.replica_readiness.next_switch(),
        };
        let owner = owner.clone();
        // The dispatcher sends it until it is delivered, while the owner stays a member.
        drop(self.inner.state_replication_tasks.spawn(async move {
            if let Err(error) = dispatcher
                .dispatch(
                    &owner,
                    Envelope::Control(nervix_interconnect::ControlEnvelope::StateReplicaReadiness(
                        said,
                    )),
                )
                .await
            {
                warn!(
                    destination = %owner,
                    error = %format_args!("{error:#}"),
                    "failed to tell a runtime state owner whether this replica takes its offers"
                );
            }
        }));
    }
}
