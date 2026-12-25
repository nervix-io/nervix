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

/// What a replica says it is ready or not for: one replicated state of one unit, never a branch.
///
/// A branch-keyed entity's replica answers for the entity's branch lifecycle, which covers every
/// branch's state, and a materialized relay's replica answers for the relay unit as a whole. The
/// type has no branch, so no branch can become a key of the ledger.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct ReadinessScope {
    unit: DomainNodeUnitRef,
    state: RuntimeState,
}

impl ReadinessScope {
    /// The scope a replica answers for when it takes or declines an offer of `placement`.
    fn of(placement: &RuntimeStatePlacement) -> Self {
        let answered = placement.readiness_placement();
        Self {
            unit: answered.unit_ref(),
            state: answered.state,
        }
    }

    /// The unit-level placement this scope names, which the owner resolves.
    fn placement(&self) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: self.unit.entity.domain.clone(),
            state: self.state,
            kind: self.unit.entity.node.kind,
            identifier: self.unit.entity.node.identifier.clone(),
            unit: self.unit.unit,
            branch_key: None,
        }
    }
}

/// One owner this replica told it cannot take the offers of a scope.
struct DeclinedOffers {
    scope: ReadinessScope,
    owner: ClusterNodeName,
}

/// The owners this replica told it cannot take their offers, by the scope it declined, and the
/// numbers this run gives its switches between taking offers and not.
///
/// An entry lives from the first offer the replica declines until it tells that owner it is ready
/// again, or the owner changes, which starts every replica ready.
#[derive(Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a replica records the owner of each replicated unit state it cannot take offers \
                  of, and clears it when it says it is ready again; offers it takes never reach \
                  the ledger",
        key = "one replicated state of one unit this replica holds",
        bound = "one shard operation per decline or readiness switch; no guard is held across an \
                 await"
    )
)]
pub(in crate::runtime) struct ReplicaReadinessLedger {
    declined: DashMap<ReadinessScope, ClusterNodeName, RandomState>,
    /// The number of the last switch this run made, for any scope. Numbers only rise, so the owner
    /// tells a newer switch of this run from an older one that arrives late.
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

    /// Record that this replica declines `owner`'s offers of `scope`. Whether it had not told
    /// `owner` so already.
    fn decline(&self, scope: &ReadinessScope, owner: &ClusterNodeName) -> bool {
        let previous = self.declined.insert(scope.clone(), owner.clone());
        previous.as_ref() != Some(owner)
    }

    /// The owner this replica declined the offers of `scope` from, if any.
    fn declined_owner(&self, scope: &ReadinessScope) -> Option<ClusterNodeName> {
        self.declined.get(scope).map(|owner| owner.value().clone())
    }

    /// Forget a decline whose owner the schedule no longer names.
    fn forget(&self, scope: &ReadinessScope) {
        drop(self.declined.remove(scope));
    }

    /// Clear the decline of `owner`'s offers of `scope`. Whether this call cleared it, so exactly
    /// one caller tells `owner` the replica is ready.
    fn clear(&self, scope: &ReadinessScope, owner: &ClusterNodeName) -> bool {
        self.declined
            .remove_if(scope, |_, declined| declined == owner)
            .is_some()
    }

    /// Every decline this replica holds.
    fn declined(&self) -> Vec<DeclinedOffers> {
        self.declined
            .iter()
            .map(|entry| DeclinedOffers {
                scope: entry.key().clone(),
                owner: entry.value().clone(),
            })
            .collect()
    }
}

impl RuntimeStatePlacement {
    /// The placement a replica says it is ready or not for when it takes or declines an offer of
    /// this placement: the entity's branch lifecycle for the state of one of its branches, and
    /// the unit's placement, without a branch, otherwise.
    pub(in crate::runtime) fn readiness_placement(&self) -> RuntimeStatePlacement {
        match self.branch_lifecycle() {
            Some(lifecycle) => lifecycle,
            None => RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                branch_key: None,
                ..self.clone()
            },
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

    /// Whether this node told the owner that the installed schedule names for `placement` that it
    /// cannot take its offers, and has not said that it is ready since. That owner offers its newest
    /// checkpoint again once it has. A former owner whose late offer this node declined has no part
    /// in what the node copies.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a sync that finds a copy behind asks once whether the copy's owner offers it"
        )
    )]
    pub(in crate::runtime) fn declines_offers_of(&self, placement: &RuntimeStatePlacement) -> bool {
        let scope = ReadinessScope::of(placement);
        let Some(declined) = self.inner.replica_readiness.declined_owner(&scope) else {
            return false;
        };
        self.state_replica_assignment_is_current(&scope.placement(), &declined)
    }

    /// Tell `owner` that this node cannot take its offers of `placement`, unless it told it so
    /// already and has not said it is ready since.
    pub(in crate::runtime) fn say_not_ready(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
    ) {
        let scope = ReadinessScope::of(placement);
        if !self.inner.replica_readiness.decline(&scope, owner) {
            return;
        }
        let placement = scope.placement();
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
        let scope = ReadinessScope::of(placement);
        let ledger = &self.inner.replica_readiness;
        let Some(declined) = ledger.declined_owner(&scope) else {
            return;
        };
        if declined != *owner {
            ledger.forget(&scope);
            return;
        }
        let placement = scope.placement();
        if !self.takes_offers_of(&placement, owner) || !self.keeps_replica_copy(&placement) {
            return;
        }
        if !ledger.clear(&scope, owner) {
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
        for declined in self.inner.replica_readiness.declined() {
            self.say_ready_if_declined(&declined.owner, &declined.scope.placement());
        }
    }

    /// Whether this node keeps a copy of the state `placement` places to take offers into. A
    /// materialized relay unit keeps one once a copy of any of its branches is installed.
    fn keeps_replica_copy(&self, placement: &RuntimeStatePlacement) -> bool {
        if placement.state.kind() == RuntimeStateKind::MaterializedRelay {
            return self
                .inner
                .state_replication_routing
                .materialized_unit(&placement.unit_ref())
                .is_some_and(|published| published.holds_current_state());
        }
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

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests what a replica answers for and its record of declines"
    )
)]
mod tests {
    use nervix_models::{ModelKind, SchemaFingerprint, UnitKind};

    use super::*;
    use crate::runtime::test_fixtures::{domain, named, string_branch_key};

    fn placement(
        kind: ModelKind,
        state: RuntimeState,
        branch_key: Option<BranchKey>,
    ) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("shop"),
            state,
            kind,
            identifier: named("entity"),
            unit: Unit::try_from(UnitKind::Instance(1)).expect("instance 1 is representable"),
            branch_key,
        }
    }

    fn schema() -> SchemaFingerprint {
        SchemaFingerprint::from_digest([1; 32])
    }

    /// A replica answers for a materialized relay unit as a whole, so two branches of one relay
    /// share one scope, and the placement it names carries no branch.
    #[test]
    fn a_relay_replica_answers_for_the_unit_not_the_branch() {
        let relay = RuntimeState::MaterializedRelay { schema: schema() };
        let acme = placement(ModelKind::Relay, relay, string_branch_key("tenant", "acme"));
        let beta = placement(ModelKind::Relay, relay, string_branch_key("tenant", "beta"));

        let scope = ReadinessScope::of(&acme);
        assert!(scope == ReadinessScope::of(&beta));
        assert_eq!(scope.placement(), placement(ModelKind::Relay, relay, None),);
    }

    /// A branch-keyed processor's replica answers for the entity's branch lifecycle.
    #[test]
    fn a_processor_replica_answers_for_the_branch_lifecycle() {
        let branch = placement(
            ModelKind::Deduplicator,
            RuntimeState::Deduplicator { schema: schema() },
            string_branch_key("tenant", "acme"),
        );
        let lifecycle = branch
            .branch_lifecycle()
            .assured("a deduplicator's branch state belongs to a branch lifecycle");

        assert_eq!(ReadinessScope::of(&branch).placement(), lifecycle);
    }

    /// The ledger tells an owner once that the replica declines, and exactly one clear of that
    /// owner's decline succeeds; a decline of another owner replaces it.
    #[test]
    fn the_ledger_declines_each_owner_once_and_clears_once() {
        let ledger = ReplicaReadinessLedger::default();
        let scope = ReadinessScope::of(&placement(
            ModelKind::Ingestor,
            RuntimeState::KafkaOffset,
            None,
        ));
        let owner = named("node-1");
        let next_owner = named("node-2");

        assert!(ledger.decline(&scope, &owner));
        assert!(!ledger.decline(&scope, &owner));
        assert_eq!(ledger.declined_owner(&scope), Some(owner.clone()));
        assert!(ledger.decline(&scope, &next_owner));
        assert!(!ledger.clear(&scope, &owner));
        assert!(ledger.clear(&scope, &next_owner));
        assert!(!ledger.clear(&scope, &next_owner));
        assert!(ledger.declined().is_empty());
        assert!(ledger.next_switch() < ledger.next_switch());
    }
}
