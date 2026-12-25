//! What a message that `REQUIRED WAIT` parks waits for, and the one registration that wakes it.
//!
//! Layer: data plane.
//! - **Owns.** The inputs a read of a message's materialized dependencies consults, the
//!   registration on the announcement of each, and the wait that ends when one of them changes.
//! - **Depends on.** Domain routing, the materialized relay publications and states, the dispatch
//!   gates, the parametrizer partition's views, installed revisions and the remote unit watches.
//! - **Must not know.** Processors, branch tasks, batches or acknowledgements.
//!
//! A read of a dependency consults the units of its relay that may hold the key's row. A unit this
//! node keeps is read from its installed states, so the wait follows the unit's installed states
//! and the branches each of them holds. A unit another node owns is read from that node, so the
//! wait joins this node's question to the owner about the unit. A read that a relay's gate held
//! back waits until the gate lets reads of the state go on, and one whose branch the partition's
//! view on this node did not show waits for the view. Every wait also follows the domain's
//! installed revisions, which change where a key's row lies.
//!
//! The wait registers before the read it waits after: a waiter reads, finds the row absent,
//! registers on the inputs that read consulted, and reads again. Only a read made under a
//! registration that covers what it consulted ends in sleep, so a change between a read and its
//! registration still wakes the waiter. A message whose row is present costs nothing here.
//!
//! The scope is the relay unit, not the key: a branch's first row wakes the messages parked for the
//! unit's other branches, which read again and park again. A newer row of a branch that already
//! holds one wakes nobody, nor does any change of another relay. When each branch keeps its row in
//! its own part, the wake moves there with it: <https://app.clickup.com/t/86bd1z3bd>.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::pin::Pin;

use super::{
    materialized_state::MaterializedRelayStateRead,
    materialized_unit_watch::RemoteMaterializedUnitWait,
    parametrizer_partition::ParametrizerPartitionService, relay_channel::RelayDispatchGate,
    state_replication::routing::MaterializedRelayPublication, *,
};

/// The inputs a read of a message's materialized dependencies consults, each of which can turn a
/// row the read found absent into a present one.
///
/// A scope describes the read of one key, so each list holds at most a few entries for every
/// dependency the reading node declares: one unit, the key's own and the unparametrized states of
/// that unit, the gates that hold its reads back, one partition view and one remote owner. The
/// statement fixes that count, which does not grow with the domain, its graph or the cluster, so
/// the lists are scanned rather than keyed.
#[derive(Default)]
pub(in crate::runtime) struct MaterializedWaitScope {
    /// The relay units this node reads from their installed states.
    units: Vec<MaterializedRelayPublication>,
    /// The installed states of those units the reads consulted for their keys.
    states: Vec<MaterializedRelayStateRead>,
    /// The gates that held a read back when the scope was taken.
    gates: Vec<Arc<RelayDispatchGate>>,
    /// The partition views that decide whether a read key's branch exists on this node.
    views: Vec<Arc<ParametrizerPartitionService>>,
    /// The relay units other nodes own, with the node that owns each.
    remote: Vec<(ClusterNodeName, DomainNodeUnitRef)>,
}

impl MaterializedWaitScope {
    fn add_unit(&mut self, unit: &MaterializedRelayPublication) {
        if !self.units.iter().any(|known| known.is_same_unit(unit)) {
            self.units.push(unit.clone());
        }
    }

    fn add_state(&mut self, state: MaterializedRelayStateRead) {
        if !self.states.iter().any(|known| known.is_same_state(&state)) {
            self.states.push(state);
        }
    }

    fn add_gate(&mut self, gate: Arc<RelayDispatchGate>) {
        if !self.gates.iter().any(|known| Arc::ptr_eq(known, &gate)) {
            self.gates.push(gate);
        }
    }

    fn add_view(&mut self, view: Arc<ParametrizerPartitionService>) {
        if !self.views.iter().any(|known| Arc::ptr_eq(known, &view)) {
            self.views.push(view);
        }
    }

    fn add_remote(&mut self, owner: ClusterNodeName, unit: DomainNodeUnitRef) {
        if !self
            .remote
            .iter()
            .any(|(known, known_unit)| *known == owner && *known_unit == unit)
        {
            self.remote.push((owner, unit));
        }
    }

    /// Whether every input of `other` is one of this scope's.
    fn covers(&self, other: &Self) -> bool {
        other
            .units
            .iter()
            .all(|unit| self.units.iter().any(|known| known.is_same_unit(unit)))
            && other
                .states
                .iter()
                .all(|state| self.states.iter().any(|known| known.is_same_state(state)))
            && other
                .gates
                .iter()
                .all(|gate| self.gates.iter().any(|known| Arc::ptr_eq(known, gate)))
            && other
                .views
                .iter()
                .all(|view| self.views.iter().any(|known| Arc::ptr_eq(known, view)))
            && other.remote.iter().all(|(owner, unit)| {
                self.remote
                    .iter()
                    .any(|(known, known_unit)| known == owner && known_unit == unit)
            })
    }
}

/// One registration on every input of a [`MaterializedWaitScope`], made before the read it waits
/// after. It wakes once one of them changed since it was registered or last armed.
pub(in crate::runtime) struct MaterializedStateWait {
    scope: MaterializedWaitScope,
    /// The domain's installed revisions, which change where a key's row lies.
    revisions: Option<watch::Receiver<u64>>,
    /// The installed states of each local unit and each partition view.
    announcements: Vec<watch::Receiver<u64>>,
    /// The branch generation of each state the reads consulted, in the order of the scope's
    /// states, as the registration last saw it.
    held: Vec<u64>,
    /// This node's question about each unit another node owns.
    remote: Vec<RemoteMaterializedUnitWait>,
    /// Whether an announcement closed with what it announced: the state is gone, so the
    /// registration no longer covers what a read consults.
    stale: bool,
}

impl MaterializedStateWait {
    /// Registers on every input of `scope`, for reads of rows in `domain`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a waiter registers once when a read finds a required row absent, again only \
                      once what its reads consult grows, and keeps the registration while its \
                      messages wait"
        )
    )]
    pub(in crate::runtime) fn register(
        runtime: &Runtime,
        domain: &DomainName,
        scope: MaterializedWaitScope,
    ) -> Self {
        let revisions = runtime.installed_revisions(domain);
        let mut announcements = Vec::new();
        // A state installed in place of one the reads consulted announces itself through its
        // unit's installed states.
        announcements.extend(
            scope
                .units
                .iter()
                .map(|unit| unit.installed_state_changes()),
        );
        announcements.extend(scope.views.iter().map(|view| view.changes()));
        let held = scope
            .states
            .iter()
            .map(MaterializedRelayStateRead::held_branch_changes)
            .collect();
        let remote = scope
            .remote
            .iter()
            .filter_map(|(owner, unit)| runtime.await_remote_materialized_unit(owner, unit))
            .collect();
        Self {
            scope,
            revisions,
            announcements,
            held,
            remote,
            stale: false,
        }
    }

    /// Whether this registration was made on every input of `scope`, so a read that consulted
    /// only those inputs since may wait for them.
    pub(in crate::runtime) fn covers(&self, scope: &MaterializedWaitScope) -> bool {
        !self.stale && self.scope.covers(scope)
    }

    /// The registration in `slot`, when it covers `scope`, the inputs of a read that found a
    /// required row absent, so the waiter may wait on it. Otherwise this registers on `scope` in
    /// `slot` and returns nothing: the waiter reads again under the new registration.
    pub(in crate::runtime) fn covering<'slot>(
        slot: &'slot mut Option<Self>,
        runtime: &Runtime,
        domain: &DomainName,
        scope: MaterializedWaitScope,
    ) -> Option<&'slot mut Self> {
        if slot
            .as_ref()
            .is_some_and(|registered| registered.covers(&scope))
        {
            return slot.as_mut();
        }
        *slot = Some(nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a parked batch registers on what its read consulted once, again only once that grows",
            Self::register(runtime, domain, scope)
        ));
        None
    }

    /// Resolves once an input changed since the registration was made or last armed: an
    /// announcement, an answer of a unit's owner, or a gate that lets reads of its relay's state go
    /// on.
    pub(in crate::runtime) async fn changed(&mut self) {
        let Self {
            scope,
            revisions,
            announcements,
            held,
            remote,
            ..
        } = self;
        let mut waits: Vec<Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>>> = Vec::new();
        if let Some(revisions) = revisions.as_mut() {
            // A closed announcement wakes the waiter once; arming then finds it stale.
            waits.push(Box::pin(async move {
                revisions.changed().await.discarded(
                    "a closed revision announcement wakes the waiter once, and arming then finds \
                     the registration stale",
                );
            }));
        }
        for announced in announcements.iter_mut() {
            waits.push(Box::pin(async move {
                announced.changed().await.discarded(
                    "a closed announcement belongs to a state this node no longer holds; it wakes \
                     the waiter once, and arming then finds the registration stale",
                );
            }));
        }
        for (state, seen) in scope.states.iter().zip(held.iter()) {
            waits.push(Box::pin(state.held_branches_changed_since(*seen)));
        }
        for wait in remote.iter_mut() {
            waits.push(Box::pin(wait.changed()));
        }
        for gate in &scope.gates {
            waits.push(Box::pin(gate.wait_state_reads_open()));
        }
        if waits.is_empty() {
            std::future::pending::<()>().await;
        }
        futures_util::future::select_all(waits).await;
    }

    /// Marks every announcement and answer so far seen, before the waiter reads its inputs
    /// again, and drops the gates that hold no reads back any more: a read that one of them holds
    /// back again takes a registration that waits for it.
    pub(in crate::runtime) fn arm(&mut self) {
        if let Some(revisions) = self.revisions.as_mut() {
            self.stale |= revisions.has_changed().is_err();
            revisions.borrow_and_update();
        }
        for announced in &mut self.announcements {
            self.stale |= announced.has_changed().is_err();
            announced.borrow_and_update();
        }
        for (state, seen) in self.scope.states.iter().zip(self.held.iter_mut()) {
            *seen = state.held_branch_changes();
        }
        for wait in &mut self.remote {
            wait.arm();
        }
        self.scope.gates.retain(|gate| gate.holds_state_reads());
    }
}

impl Runtime {
    /// The inputs a read of `dependencies` for `key` consults in `routing`, as
    /// [`Runtime::resolve_materialized_dependencies`] reads them: for each relay, the units that
    /// may hold the key's row, the gates that hold a read of them back, and where a unit's row
    /// lies only once the partition's view shows the key's branch, that view.
    pub(in crate::runtime) fn materialized_wait_scope(
        &self,
        routing: &DomainRoutingSnapshot,
        domain: &DomainName,
        key: &Option<BranchKey>,
        dependencies: &[nervix_models::MaterializedStateDependency],
    ) -> MaterializedWaitScope {
        let mut scope = MaterializedWaitScope::default();
        for dependency in dependencies {
            let relay = &dependency.relay;
            let Some(spec) = routing.materialized_stream_specs.get(relay) else {
                continue;
            };
            let read_key = if spec.parametrization.is_unparametrized() {
                None
            } else if key.is_some() {
                key.clone()
            } else {
                // A read of the current branch's row without a branch fails; nothing waits on it.
                continue;
            };
            for unit in routing.materialized_read_units(relay, &read_key) {
                if let Some(services) = routing.relay_services.get(relay) {
                    for gate in services.gates_holding_state_reads(unit) {
                        scope.add_gate(gate);
                    }
                }
                let owner = routing.materialized_stream_owner_of(relay, unit);
                if let Some(owner) = owner.as_ref()
                    && !self.is_local_node(owner)
                {
                    scope.add_remote(
                        owner.clone(),
                        DomainNodeUnitRef::new(
                            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay),
                            unit,
                        ),
                    );
                    continue;
                }
                if let Some(publication) = routing
                    .materialized_stream_reads
                    .get(relay)
                    .and_then(|reads| reads.unit(unit))
                {
                    scope.add_unit(publication);
                    for state in publication.key_states(&read_key) {
                        scope.add_state(state);
                    }
                }
                // Only an unplaced relay's row waits for its branch to appear in the view.
                if owner.is_none()
                    && let Some(read_key) = read_key.as_ref()
                    && let Some(parametrizer) = routing
                        .relay_parametrizations
                        .get(relay)
                        .and_then(|parametrization| parametrization.parametrizer())
                    && let Some(view) = self.branch_partition_view(domain, parametrizer, read_key)
                {
                    scope.add_view(view);
                }
            }
        }
        scope
    }
}
