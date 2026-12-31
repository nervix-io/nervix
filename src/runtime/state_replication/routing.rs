//! Resolved state-replication lifetimes published by state installation.
//!
//! Layer: data plane.
//! - **Owns.** Frame routes to installed state, exact route retirement, and retained assignment slots.
//! - **Depends on.** Replicated state handles, typed placements and publication primitives.
//! - **Must not know.** Execution graphs, schedules, transport framing or state decoding.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "frames read published routes and retained assignments"
    )
)]

use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};
use nervix_interconnect::StateSchema;
use nervix_primitives::publication::{ArcSwap, ArcSwapOption};

use super::*;
use crate::runtime::{
    materialized_state::MaterializedRelayStateRead, observability::RuntimeObservationError,
};

/// Deterministic total order over physical state placements (excluding the mutable
/// `checkpoint_lineage` handle), so passes over hash-keyed route tables visit states in the
/// same order across runs.
pub(super) fn canonical_placement_order(
    left: &RuntimeStatePlacement,
    right: &RuntimeStatePlacement,
) -> std::cmp::Ordering {
    fn state_order(left: RuntimeState, right: RuntimeState) -> std::cmp::Ordering {
        u8::from(left.kind())
            .cmp(&u8::from(right.kind()))
            .then_with(|| match (left.schema(), right.schema()) {
                (StateSchema::Independent, StateSchema::Independent) => std::cmp::Ordering::Equal,
                (StateSchema::Independent, StateSchema::Fingerprinted(_)) => {
                    std::cmp::Ordering::Less
                }
                (StateSchema::Fingerprinted(_), StateSchema::Independent) => {
                    std::cmp::Ordering::Greater
                }
                (StateSchema::Fingerprinted(left), StateSchema::Fingerprinted(right)) => {
                    left.as_digest().cmp(right.as_digest())
                }
            })
            .then_with(|| match (left, right) {
                (
                    RuntimeState::Inferencer { model: left, .. },
                    RuntimeState::Inferencer { model: right, .. },
                ) => left.as_digest().cmp(right.as_digest()),
                (
                    RuntimeState::WasmProcessor {
                        generation: left, ..
                    },
                    RuntimeState::WasmProcessor {
                        generation: right, ..
                    },
                ) => left.cmp(&right),
                _ => std::cmp::Ordering::Equal,
            })
    }

    left.domain
        .cmp(&right.domain)
        .then_with(|| left.kind.as_str().cmp(right.kind.as_str()))
        .then_with(|| left.identifier.cmp(&right.identifier))
        .then_with(|| left.unit.cmp(&right.unit))
        .then_with(|| state_order(left.state, right.state))
        .then_with(|| BranchKey::canonical_order(&left.branch_key, &right.branch_key))
}

type Routes = GenericHashMap<
    RuntimeStatePlacement,
    Arc<StateReplicationRoute>,
    ahash::RandomState,
    DefaultSharedPtr,
>;
type Assignments =
    GenericHashMap<DomainNodeUnitRef, SharedStateAssignment, ahash::RandomState, DefaultSharedPtr>;
type MaterializedRelays = GenericHashMap<
    DomainNodeUnitRef,
    MaterializedRelayPublication,
    ahash::RandomState,
    DefaultSharedPtr,
>;
type MaterializedRoutes = GenericHashMap<
    Option<BranchKey>,
    Arc<StateReplicationRoute>,
    ahash::RandomState,
    DefaultSharedPtr,
>;

fn routing_hasher() -> ahash::RandomState {
    #[cfg(any(feature = "shuttle", feature = "turmoil"))]
    {
        ahash::RandomState::with_seeds(0, 0, 0, 0)
    }
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    {
        ahash::RandomState::default()
    }
}

#[derive(Clone)]
struct Routing {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    routes: Routes,
    assignments: Assignments,
    materialized: MaterializedRelays,
}

/// A domain routing revision retains this relay's installed state lifetimes. Branch discovery
/// loads only its immutable index; dependency reads never scan node-wide state registries.
#[derive(Clone)]
pub(in crate::runtime) struct MaterializedRelayPublication {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    current: Arc<ArcSwap<MaterializedRoutes>>,
    /// Announces each change of the states installed for this relay unit, once the change is
    /// published: a state installed, ended or reclaimed. A message that `REQUIRED WAIT` parks for
    /// a row of this unit waits for it beside the announcements of the states it read.
    installed: Arc<nervix_primitives::sync::watch::Sender<u64>>,
}

impl MaterializedRelayPublication {
    fn new() -> Self {
        Self {
            current: Arc::new(ArcSwap::from_pointee(MaterializedRoutes::with_hasher(
                routing_hasher(),
            ))),
            installed: Arc::new(nervix_primitives::sync::watch::Sender::new(0)),
        }
    }

    /// The announcements of each change of the states installed for this relay unit. A waiter
    /// subscribes before it reads them.
    pub(in crate::runtime) fn installed_state_changes(
        &self,
    ) -> nervix_primitives::sync::watch::Receiver<u64> {
        self.installed.subscribe()
    }

    /// Whether `other` publishes the same relay unit's states, as every routing revision that
    /// binds the unit shares one publication.
    pub(in crate::runtime) fn is_same_unit(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.current, &other.current)
    }

    /// Announces a published change of this unit's installed states.
    fn announce_installed(&self) {
        self.installed.send_modify(|announced| {
            *announced = announced
                .checked_add(1)
                .assured("a node installs fewer than 2^64 states of one relay unit");
        });
    }

    pub(in crate::runtime) fn record(
        &self,
        branch: &Option<BranchKey>,
    ) -> Option<MaterializedGenerationRecord> {
        let routes = self.current.load();
        if let Some(route) = routes.get(branch)
            && let Some(state) = route.materialized_read()
        {
            return state.record(branch);
        }
        if branch.is_some()
            && let Some(route) = routes.get(&None)
            && let Some(state) = route.materialized_read()
        {
            return state.record(branch);
        }
        None
    }

    /// The states a read of `branch`'s record consults, as [`Self::record`] reads them: the
    /// branch's own state and the relay-owned one.
    pub(in crate::runtime) fn key_states(
        &self,
        branch: &Option<BranchKey>,
    ) -> impl Iterator<Item = MaterializedRelayStateRead> {
        let routes = self.current.load();
        let own = branch
            .is_some()
            .then(|| {
                routes
                    .get(branch)
                    .and_then(|route| route.materialized_read())
            })
            .flatten();
        let relay = routes
            .get(&None)
            .and_then(|route| route.materialized_read());
        own.into_iter().chain(relay)
    }

    /// Visit one immutable publication without allocating a second list of its routes.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the observer visits materialized read handles from one \
                                   immutable publication; its caller owns bounded capture and \
                                   cancellation")
    )]
    pub(in crate::runtime) fn visit_states<E>(
        &self,
        mut visit: impl FnMut(Option<&BranchKey>, MaterializedRelayStateRead) -> Result<(), E>,
    ) -> Result<(), E> {
        let routes = self.current.load();
        for (branch, route) in routes.iter() {
            if let Some(state) = route.materialized_read() {
                visit(branch.as_ref(), state)?;
            }
        }
        Ok(())
    }

    /// Visit the route of every branch state of this relay unit in one immutable publication, so
    /// the owner applies a replica's readiness for the unit to each branch's replication. The
    /// routes come in the order of a hash map, as in [`StateReplicationRouting::visit_every_route`].
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the owner applies one replica's readiness switch to each \
                                   route of one immutable publication; the visit is synchronous \
                                   and holds no guard")
    )]
    pub(in crate::runtime) fn visit_routes(
        &self,
        mut visit: impl FnMut(&Arc<StateReplicationRoute>),
    ) {
        let routes = self.current.load();
        for route in routes.values() {
            visit(route);
        }
    }

    /// Whether any state of this relay unit is installed, of the whole unit or of one branch.
    pub(in crate::runtime) fn holds_state(&self) -> bool {
        let routes = self.current.load();
        routes
            .values()
            .any(|route| route.materialized_read().is_some())
    }

    /// The state installed for the whole unit, which holds the records of all of its branches.
    pub(in crate::runtime) fn unit_state(&self) -> Option<MaterializedRelayStateRead> {
        self.current.load().get(&None)?.materialized_read()
    }

    /// Whether a copy of any branch state of this relay unit is installed and current.
    pub(in crate::runtime) fn holds_current_state(&self) -> bool {
        self.current.load().values().any(|route| route.is_current())
    }

    pub(in crate::runtime) fn states(&self) -> Vec<MaterializedRelayStateRead> {
        let mut states = Vec::new();
        for route in self.current.load().values() {
            if let Some(state) = route.materialized_read() {
                states.push(state);
            }
        }
        states
    }

    pub(in crate::runtime) fn has_state_for(&self, branch: &Option<BranchKey>) -> bool {
        let routes = self.current.load();
        if let Some(route) = routes.get(branch)
            && route.is_current()
        {
            return true;
        }
        branch.is_some() && routes.get(&None).is_some_and(|route| route.is_current())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state installation publishes the relay's exact installed route"
        )
    )]
    fn install(&self, route: &Arc<StateReplicationRoute>) {
        // RCU may run the update again after another publication wins; the announcement follows
        // the attempt that was stored.
        let installed = std::cell::Cell::new(false);
        self.current.rcu(|current| {
            #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"))]
            let mut next = current.as_ref().clone();
            installed.set(false);
            if !route.is_current() {
                return next;
            }
            if let Some(previous) = next.insert(route.placement.branch_key.clone(), route.clone())
                && !Arc::ptr_eq(&previous, route)
            {
                previous.end();
            }
            installed.set(true);
            next
        });
        if installed.get() {
            self.announce_installed();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state retirement withdraws only the exact ended route"
        )
    )]
    fn retire(&self, ended: &Arc<StateReplicationRoute>) {
        let retired = std::cell::Cell::new(false);
        self.current.rcu(|current| {
            #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"))]
            let mut next = current.as_ref().clone();
            retired.set(false);
            if let Some(route) = next.get(&ended.placement.branch_key)
                && Arc::ptr_eq(route, ended)
            {
                route.end();
                next.remove(&ended.placement.branch_key);
                retired.set(true);
            }
            next
        });
        if retired.get() {
            self.announce_installed();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "assignment reconciliation reclaims ended relay route publications"
        )
    )]
    fn purge_stale(&self) {
        let purged = std::cell::Cell::new(false);
        self.current.rcu(|current| {
            #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"))]
            let mut next = current.as_ref().clone();
            let before = next.len();
            next.retain(|_, route| route.is_current());
            purged.set(next.len() != before);
            next
        });
        if purged.get() {
            self.announce_installed();
        }
    }
}

/// A resolved checkpoint source. Frames select it at admission and keep its state across
/// replacement. Cold recovery uses the same capture operation. Absence selects storage.
pub(crate) struct StateReplicationRequest {
    pub(in crate::runtime) placement: RuntimeStatePlacement,
    pub(in crate::runtime) state: Option<StdArc<ReplicatedState>>,
    pub(in crate::runtime) owner: bool,
    /// The other node that asks. A state that goes on changing keeps the copy it told the node of
    /// until the node has fetched it. Absent when this node reads its own state.
    pub(in crate::runtime) asked_by: Option<ClusterNodeName>,
}

impl StateReplicationRequest {
    /// This request as `node`, another node, sent it.
    pub(crate) fn asked_by(self, node: &ClusterNodeName) -> Self {
        Self {
            asked_by: Some(node.clone()),
            ..self
        }
    }
}

/// The relationship established when a state is installed. Ending it clears its intake and wakes
/// its end waiters before withdrawing the route; a retained route can never attach to a
/// replacement, even at the same key.
pub(in crate::runtime) struct StateReplicationRoute {
    placement: RuntimeStatePlacement,
    assignment: SharedStateAssignment,
    state: ArcSwapOption<ReplicatedState>,
    ended: nervix_primitives::sync::Notify,
}

/// The actual installed state, shared with its executing task rather than looked up in a registry.
pub(in crate::runtime) enum ReplicatedState {
    BranchAggregated(Arc<ReplicatedBranchAggregatedState>),
    BranchLru(Arc<ReplicatedBranchLifecycle>),
    Correlator(Arc<ReplicatedCorrelatorState>),
    Deduplicator(Arc<ReplicatedDeduplicatorState>),
    Inferencer(Arc<ReplicatedInferencerState>),
    KafkaOffset(Arc<ReplicatedKafkaOffsetState>),
    MaterializedRelay(Arc<ReplicatedMaterializedRelayState>),
    Reorderer(Arc<ReplicatedReordererState>),
    WasmProcessor(Arc<ReplicatedWasmProcessorState>),
    WindowProcessor(Arc<ReplicatedWindowProcessorState>),
}

impl ReplicatedState {
    pub(in crate::runtime) fn replication(&self) -> &CheckpointReplication {
        match self {
            Self::BranchAggregated(state) => state.replication(),
            Self::BranchLru(state) => state.replication(),
            Self::Correlator(state) => state.replication(),
            Self::Deduplicator(state) => state.replication(),
            Self::Inferencer(state) => state.replication(),
            Self::KafkaOffset(state) => state.replication(),
            Self::MaterializedRelay(state) => state.replication(),
            Self::Reorderer(state) => state.replication(),
            Self::WasmProcessor(state) => state.replication(),
            Self::WindowProcessor(state) => state.replication(),
        }
    }

    /// Offer the newest state of a guest's branch, for a reader that needs everything the guest
    /// saved and not only what its replicas were last told of. A state of every other kind is
    /// offered as it is published, so it has nothing newer.
    pub(in crate::runtime) fn offer_newest(&self) {
        if let Self::WasmProcessor(state) = self {
            state.offer_newest();
        }
    }
}

impl StateReplicationRoute {
    fn materialized_read(&self) -> Option<MaterializedRelayStateRead> {
        let state = self.current_state()?;
        if let ReplicatedState::MaterializedRelay(state) = state.as_ref() {
            return Some(ReplicatedMaterializedRelayState::read(state));
        }
        None
    }
    pub(in crate::runtime) fn state(&self) -> Option<StdArc<ReplicatedState>> {
        self.state.load_full()
    }

    fn current_state(&self) -> Option<StdArc<ReplicatedState>> {
        let state = self.state.load_full()?;
        let assignment = self.assignment.load();
        let assignment = assignment.as_deref()?;
        if !assignment.names(&self.placement) {
            return None;
        }
        Some(state)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous read of its published assignment"
        )
    )]
    pub(in crate::runtime) fn offer(
        &self,
        replication: &CheckpointReplication,
        lsm: u64,
        replicas: impl FnOnce() -> BTreeSet<ClusterNodeName>,
    ) -> Vec<Announcer> {
        let Some(state) = self.current_state() else {
            return Vec::new();
        };
        if !std::ptr::eq(state.replication(), replication) {
            return Vec::new();
        }
        replication.offer(lsm, replicas)
    }

    pub(in crate::runtime) fn assignment(&self) -> SharedStateAssignment {
        self.assignment.clone()
    }

    pub(in crate::runtime) fn is_ended(&self) -> bool {
        self.state.load().is_none()
    }

    /// Wait until this route ends (its installed state is cleared).
    ///
    /// Registers for the next end signal before checking `state`, so an `end()` racing the wait is
    /// never missed.
    pub(in crate::runtime) async fn until_ended(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut notified = std::pin::pin!(self.ended.notified());
            notified.as_mut().enable();
            if self.state.load().is_none() {
                return;
            }
            notified.await;
        }
    }

    pub(in crate::runtime) fn is_current(&self) -> bool {
        let assignment = self.assignment.load();
        let Some(assignment) = assignment.as_deref() else {
            return false;
        };
        assignment.names(&self.placement) && self.state.load().is_some()
    }

    pub(in crate::runtime) fn owned_replicas(
        &self,
        local: &ClusterNodeName,
    ) -> Option<BTreeSet<ClusterNodeName>> {
        let assignment = self.assignment.load();
        let assignment = assignment.as_deref()?;
        if self.state.load().is_none() {
            return None;
        }
        assignment.owned_replicas(&self.placement, local).cloned()
    }

    /// Whether the node `local` owns the state this route installs, and its schedule names
    /// `replica` one of the state's replicas.
    pub(in crate::runtime) fn offers_to(
        &self,
        local: &ClusterNodeName,
        replica: &ClusterNodeName,
    ) -> bool {
        if self.state.load().is_none() {
            return false;
        }
        let assignment = self.assignment.load();
        let Some(assignment) = assignment.as_deref() else {
            return false;
        };
        match assignment.owned_replicas(&self.placement, local) {
            Some(replicas) => replicas.contains(replica),
            None => false,
        }
    }

    pub(in crate::runtime) fn placement(&self) -> &RuntimeStatePlacement {
        &self.placement
    }

    pub(in crate::runtime) fn checkpoint_lineage(
        &self,
    ) -> Option<nervix_models::CheckpointLineage> {
        let assignment = self.assignment.load();
        let assignment = assignment.as_deref()?;
        if !assignment.names(&self.placement) {
            return None;
        }
        Some(assignment.checkpoint_lineage)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "state ending retires the exact installed route")
    )]
    fn clear_intake(&self) {
        self.state.store(None);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state ending wakes waiters after its intake is cleared"
        )
    )]
    fn notify_ended(&self) {
        self.ended.notify_waiters();
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "state ending retires the exact installed route")
    )]
    fn end(&self) {
        self.clear_intake();
        self.notify_ended();
    }
}

/// Writers install routes at state lifetime boundaries. Readers select already-resolved handles
/// from one immutable publication; they never consult execution, identity or state registries.
pub(in crate::runtime) struct StateReplicationRouting {
    current: ArcSwap<Routing>,
}

impl Default for StateReplicationRouting {
    fn default() -> Self {
        Self {
            current: ArcSwap::from_pointee(Routing::default()),
        }
    }
}

/// What a continuing unit carries into its later owner history: the history itself, and the
/// state identity the schedule gives the unit there when the caller knows it.
pub(super) struct ContinuingUnitHistory {
    pub(super) lineage: nervix_models::CheckpointLineage,
    pub(super) identity: Option<ScheduledStateIdentity>,
}

impl ContinuingUnitHistory {
    /// Whether this continuing unit still names `placement`'s state. A state whose identity ended
    /// (for example after a schema change or domain restart) starts anew instead of continuing.
    pub(super) fn keeps_placement(&self, placement: &RuntimeStatePlacement) -> bool {
        self.identity
            .as_ref()
            .is_none_or(|identity| identity.names(placement.state))
    }
}

/// One continuing route whose owner started an announcer in a later history.
pub(super) struct ContinuingOffer {
    pub(super) route: Arc<StateReplicationRoute>,
    pub(super) announcer: Announcer,
}

impl StateReplicationRouting {
    /// Take the replication of every published route of the units in `units` into the later owner
    /// history each names, which the placements of those routes carry already.
    ///
    /// For Kafka ingestor positions, materialized relay rows and branch-aggregated metric totals
    /// whose state identity continues, this preserves the newest offered (or held) revision and
    /// returns the announcers that offer each once in the later history. Branch lifecycles are
    /// re-offered once their held lists advance; branch-local states follow through their entity's
    /// catalog; and any state whose identity ended starts anew without re-offering earlier
    /// revisions.
    pub(super) fn continue_checkpoint_lineages(
        &self,
        units: &std::collections::BTreeMap<nervix_models::DomainNodeUnitRef, ContinuingUnitHistory>,
        local_node_id: &ClusterNodeName,
    ) -> Vec<ContinuingOffer> {
        self.continue_checkpoint_lineages_for(units, Some(local_node_id))
    }

    fn continue_checkpoint_lineages_for(
        &self,
        units: &std::collections::BTreeMap<nervix_models::DomainNodeUnitRef, ContinuingUnitHistory>,
        local_node_id: Option<&ClusterNodeName>,
    ) -> Vec<ContinuingOffer> {
        // The routes are read by a read-modify-write, which orders this read against every
        // publication of a route. One that this read misses is published after it, and reads the
        // later history from its placement itself ([`Self::install`]).
        let published = self.current.rcu(StdArc::clone);
        // Visit matching routes in canonical placement order rather than hash-map iteration order,
        // so state-specific synchronization (`begin_owner_run`, `continue_lineage`, `set_lineage`)
        // runs in a deterministic order across runs.
        let mut matching = published
            .routes
            .values()
            .filter_map(|route| {
                let continuing = units.get(&route.placement.unit_ref())?;
                Some((route, continuing))
            })
            .collect::<Vec<_>>();
        matching.sort_unstable_by(|(left, _), (right, _)| {
            canonical_placement_order(&left.placement, &right.placement)
        });
        let mut offers = Vec::new();
        for (route, continuing) in matching {
            let Some(state) = route.state.load_full() else {
                continue;
            };
            if !continuing.keeps_placement(&route.placement) {
                state.replication().set_lineage(continuing.lineage);
                continue;
            }
            let replicas = || {
                let Some(local) = local_node_id else {
                    return BTreeSet::new();
                };
                route.owned_replicas(local).unwrap_or_default()
            };
            let announcers = match state.as_ref() {
                ReplicatedState::KafkaOffset(positions) => {
                    let lsm = ReplicatedKafkaOffsetState::read(positions).current_lsm();
                    state.replication().continue_lineage(
                        continuing.lineage,
                        (lsm > 0).then_some(lsm),
                        replicas,
                    )
                }
                ReplicatedState::MaterializedRelay(relay) => {
                    let offered = ReplicatedMaterializedRelayState::read(relay)
                        .offered_lsm()
                        .filter(|&lsm| lsm > 0);
                    state
                        .replication()
                        .continue_lineage(continuing.lineage, offered, replicas)
                }
                ReplicatedState::BranchAggregated(totals) => {
                    totals.begin_owner_run();
                    let lsm = totals.current_lsm.current();
                    state.replication().continue_lineage(
                        continuing.lineage,
                        (lsm > 0).then_some(lsm),
                        replicas,
                    )
                }
                ReplicatedState::BranchLru(_)
                | ReplicatedState::Correlator(_)
                | ReplicatedState::Deduplicator(_)
                | ReplicatedState::Inferencer(_)
                | ReplicatedState::Reorderer(_)
                | ReplicatedState::WasmProcessor(_)
                | ReplicatedState::WindowProcessor(_) => {
                    state.replication().set_lineage(continuing.lineage);
                    Vec::new()
                }
            };
            for announcer in announcers {
                offers.push(ContinuingOffer {
                    route: route.clone(),
                    announcer,
                });
            }
        }
        offers
    }

    /// Take the replication of every published route of the units in `lineages` into the later
    /// owner history each names, which the placements of those routes carry already.
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn set_checkpoint_lineages(
        &self,
        lineages: &std::collections::BTreeMap<
            nervix_models::DomainNodeUnitRef,
            nervix_models::CheckpointLineage,
        >,
    ) -> Vec<ContinuingOffer> {
        let units = lineages
            .iter()
            .map(|(unit, lineage)| {
                (
                    unit.clone(),
                    ContinuingUnitHistory {
                        lineage: *lineage,
                        identity: None,
                    },
                )
            })
            .collect();
        self.continue_checkpoint_lineages_for(&units, None)
    }

    /// Visit the route of every state this node installed, on the caller's task in cooperative
    /// units of routes.
    ///
    /// The routes are read by a read-modify-write, as [`Self::continue_checkpoint_lineages`] reads
    /// them. A route that this read misses is published after it. So whoever resolves that route
    /// sees everything the caller had seen when the visit began.
    ///
    /// The routes come in the order of a hash map, which every process draws anew. A caller that
    /// sends something for some of them puts those in an order of its own first.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a schedule that names a replica anew, or a node that runs anew, is looked \
                      up once in every installed route"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one synchronous look at each route; no \
                                   guard is held across the yields between the units")
    )]
    pub(in crate::runtime) async fn visit_every_route(
        &self,
        mut visit: impl FnMut(&Arc<StateReplicationRoute>),
    ) {
        let published = self.current.rcu(StdArc::clone);
        let mut cooperative = nervix_execution::CooperativeUnits::new();
        for route in published.routes.values() {
            cooperative.item().await;
            visit(route);
        }
    }

    /// Visit scalar facts only, on the caller's charged worker, without retaining a tensor or key.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "counts current published inference state")
    )]
    pub(in crate::runtime) async fn describe_inferencer(
        &self,
        target: &DomainNodeUnitRef,
        expected: Option<nervix_interconnect::RuntimeState>,
        bytes_per_branch: u64,
        sessions: crate::metrics::InferencerSessionTotals,
        replicas: Vec<ClusterNodeName>,
    ) -> Result<nervix_models::InferencerStateSummary, Report<RuntimeObservationError>> {
        use nervix_models::{InferencerReplicaProgress, InferencerStateSummary};
        let mut summary = InferencerStateSummary {
            branches: 0,
            state_bytes: 0,
            sessions: sessions.sessions,
            session_bytes: sessions.bytes,
            run_bytes: sessions.run_bytes,
            published_revision: None,
            persisted_revision: None,
            replicas: replicas
                .into_iter()
                .map(|node| InferencerReplicaProgress {
                    node,
                    replicated_revision: None,
                })
                .collect(),
        };
        // The scan runs on the caller's task in cooperative units of routes over the publication it
        // holds, yielding between units.
        let published = self.current.load_full();
        let mut cooperative = nervix_execution::CooperativeUnits::new();
        for route in published.routes.values() {
            cooperative.item().await;
            let placement = route.placement();
            if placement.domain != target.entity.domain
                || placement.kind != target.entity.node.kind
                || placement.identifier != target.entity.node.identifier
                || placement.unit != target.unit
                || Some(placement.state) != expected
            {
                continue;
            }
            let Some(state) = route.current_state() else {
                continue;
            };
            let ReplicatedState::Inferencer(state) = state.as_ref() else {
                continue;
            };
            // Observe confirmations first. A later publication read can include those revisions;
            // reading progress after a publication could instead report a newer confirmation.
            state.replication().with_progress(|progress| {
                for replica in &mut summary.replicas {
                    if let Some(revision) = progress.held(&replica.node) {
                        replica.replicated_revision =
                            replica.replicated_revision.max(Some(revision));
                    }
                }
            });
            let persisted = state.generations.last_persisted_lsm();
            let generation = state.generations.load();
            summary.published_revision = summary.published_revision.max(Some(generation.revision));
            summary.persisted_revision = summary.persisted_revision.max(Some(persisted));
            if generation.value.is_some() {
                summary.branches = summary
                    .branches
                    .checked_add(1)
                    .ok_or_else(|| Report::new(RuntimeObservationError::InferencerCounts))?;
                summary.state_bytes = summary
                    .state_bytes
                    .checked_add(bytes_per_branch)
                    .ok_or_else(|| Report::new(RuntimeObservationError::InferencerCounts))?;
            }
        }
        Ok(summary)
    }

    /// Retain current inference owners for a lifecycle cut; no route guard escapes this read.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a backup cut freezes current inference owners")
    )]
    pub(in crate::runtime) fn inferencers(&self) -> Vec<Arc<ReplicatedInferencerState>> {
        self.current
            .load()
            .routes
            .values()
            .filter_map(|route| {
                let state = route.current_state()?;
                match state.as_ref() {
                    ReplicatedState::Inferencer(state) => Some(state.clone()),
                    _ => None,
                }
            })
            .collect()
    }

    /// The inference state `placement` names, while its route currently holds one.
    pub(in crate::runtime) fn inferencer(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<Arc<ReplicatedInferencerState>> {
        let route = self.resolve(placement)?;
        let current = route.current_state()?;
        match current.as_ref() {
            ReplicatedState::Inferencer(state) => Some(Arc::clone(state)),
            _ => None,
        }
    }

    /// The waiting records `placement` names while its route currently holds them.
    pub(in crate::runtime) fn correlator(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<Arc<ReplicatedCorrelatorState>> {
        let route = self.resolve(placement)?;
        let current = route.current_state()?;
        match current.as_ref() {
            ReplicatedState::Correlator(state) => Some(Arc::clone(state)),
            _ => None,
        }
    }

    /// The held rows `placement` names while its route currently holds them.
    pub(in crate::runtime) fn reorderer(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<Arc<ReplicatedReordererState>> {
        let route = self.resolve(placement)?;
        let current = route.current_state()?;
        match current.as_ref() {
            ReplicatedState::Reorderer(state) => Some(Arc::clone(state)),
            _ => None,
        }
    }

    pub(in crate::runtime) fn assigned_request(
        &self,
        placement: &RuntimeStatePlacement,
        local: &ClusterNodeName,
    ) -> Option<StateReplicationRequest> {
        let published = self.current.load();
        let slot = published.assignments.get(&placement.unit_ref())?;
        let assignment = slot.load();
        let assignment = assignment.as_deref()?;
        if !assignment.names(placement) || !assignment.assigned_to(local) {
            return None;
        }
        let route = published.routes.get(placement);
        let state = match route {
            Some(route) => Some(route.current_state()?),
            None => None,
        };
        let owner = assignment.checkpoint_owners.as_ref().is_some_and(|owners| {
            owners.primary.as_ref() == Some(local)
                || (owners.primary.is_none() && owners.executors.contains(local))
        });
        let mut placement = placement.clone();
        // A local request may share the live owner's history handle. Describe the actual live
        // history when it has one, and give the request its own handle so an older assignment
        // cannot relabel the owner's state while a schedule is being installed.
        let lineage = if owner {
            match route {
                Some(route) => route.placement.checkpoint_lineage.current(),
                None => assignment.checkpoint_lineage,
            }
        } else {
            assignment.checkpoint_lineage
        };
        placement.checkpoint_lineage = lineage.into();
        Some(StateReplicationRequest {
            placement,
            state,
            owner,
            asked_by: None,
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the action uses the replication of one resolved state")
    )]
    pub(in crate::runtime) fn with_replication(
        &self,
        placement: &RuntimeStatePlacement,
        action: impl FnOnce(&CheckpointReplication),
    ) {
        let published = self.current.load();
        let Some(route) = published.routes.get(placement) else {
            return;
        };
        let state = route.state.load();
        let Some(state) = state.as_deref() else {
            return;
        };
        let assignment = route.assignment.load();
        let Some(assignment) = assignment.as_deref() else {
            return;
        };
        if !assignment.names(placement) {
            return;
        }
        action(state.replication());
    }

    pub(in crate::runtime) fn acknowledge(
        &self,
        placement: &RuntimeStatePlacement,
        node: &ClusterNodeName,
        revision: nervix_models::CheckpointRevision,
    ) {
        let published = self.current.load();
        let Some(route) = published.routes.get(placement) else {
            return;
        };
        let Some(state) = route.state.load_full() else {
            return;
        };
        if route.checkpoint_lineage() != Some(revision.lineage) {
            return;
        }
        state.replication().record_in_line(node, revision);
    }

    pub(in crate::runtime) fn resolve(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<Arc<StateReplicationRoute>> {
        self.current.load().routes.get(placement).cloned()
    }

    pub(in crate::runtime) fn assignment(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<SharedStateAssignment> {
        self.assignment_for_unit(&placement.unit_ref())
    }

    pub(in crate::runtime) fn assignment_for_unit(
        &self,
        unit: &DomainNodeUnitRef,
    ) -> Option<SharedStateAssignment> {
        self.current.load().assignments.get(unit).cloned()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn materialized(
        &self,
        entity: &DomainNodeRef,
    ) -> Option<MaterializedRelayPublication> {
        self.materialized_unit(&DomainNodeUnitRef::single(entity.clone()))
    }

    pub(in crate::runtime) fn materialized_unit(
        &self,
        unit: &DomainNodeUnitRef,
    ) -> Option<MaterializedRelayPublication> {
        self.current.load().materialized.get(unit).cloned()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "assignment registration publishes the existing slot before tasks bind"
        )
    )]
    #[cfg(test)]
    pub(in crate::runtime) fn register_assignment(
        &self,
        entity: &DomainNodeRef,
        assignment: &SharedStateAssignment,
    ) {
        self.register_unit_assignment(&DomainNodeUnitRef::single(entity.clone()), assignment);
    }

    pub(in crate::runtime) fn register_unit_assignment(
        &self,
        unit: &DomainNodeUnitRef,
        assignment: &SharedStateAssignment,
    ) {
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.assignments.insert(unit.clone(), assignment.clone());
            if unit.entity.kind() == ModelKind::Relay && !next.materialized.contains_key(unit) {
                next.materialized
                    .insert(unit.clone(), MaterializedRelayPublication::new());
            }
            next
        });
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state installation publishes its retained handle and retires a replaced \
                      route"
        )
    )]
    pub(in crate::runtime) fn install(
        &self,
        placement: RuntimeStatePlacement,
        assignment: SharedStateAssignment,
        state: ReplicatedState,
    ) {
        let state = StdArc::new(state);
        state
            .replication()
            .set_lineage(placement.checkpoint_lineage.current());
        let materialized = matches!(state.as_ref(), ReplicatedState::MaterializedRelay(_));
        let route = Arc::new(StateReplicationRoute {
            placement: placement.clone(),
            assignment,
            state: ArcSwapOption::from(Some(state.clone())),
            ended: nervix_primitives::sync::Notify::new(),
        });
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            if let Some(previous) = next.routes.insert(placement.clone(), route.clone())
                && !Arc::ptr_eq(&previous, &route)
            {
                previous.end();
            }
            if materialized {
                let unit = placement.unit_ref();
                if !next.materialized.contains_key(&unit) {
                    next.materialized
                        .insert(unit, MaterializedRelayPublication::new());
                }
            }
            next
        });
        // A later history of the owner can begin before the route is there to be taken into it
        // ([`Self::continue_checkpoint_lineages`]), so the history is read once more now that it is.
        state
            .replication()
            .set_lineage(placement.checkpoint_lineage.current());
        if materialized && let Some(published) = self.materialized_unit(&placement.unit_ref()) {
            published.install(&route);
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state retirement ends the route before withdrawing it"
        )
    )]
    pub(in crate::runtime) fn retire(&self, placement: &RuntimeStatePlacement) {
        let preceding = self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            if let Some(previous) = next.routes.remove(placement) {
                previous.end();
            }
            next
        });
        if let Some(ended) = preceding.routes.get(placement)
            && let Some(published) = self.materialized_unit(&placement.unit_ref())
        {
            published.retire(ended);
        }
    }

    /// Candidates for unloading native state. An active domain can unload a former holder's
    /// copy once the installed assignment leaves it with neither execution nor replica duties.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "selects native state after its execution stopped")
    )]
    pub(super) fn unused_graph_states(
        &self,
        domain: &DomainName,
        local: Option<&ClusterNodeName>,
    ) -> Vec<Arc<StateReplicationRoute>> {
        self.current
            .load()
            .routes
            .values()
            .filter(|route| {
                let placement = route.placement();
                &placement.domain == domain
                    && matches!(
                        placement.state,
                        RuntimeState::Correlator { .. }
                            | RuntimeState::Deduplicator { .. }
                            | RuntimeState::Inferencer { .. }
                            | RuntimeState::MaterializedRelay { .. }
                            | RuntimeState::Reorderer { .. }
                            | RuntimeState::WasmProcessor { .. }
                            | RuntimeState::WindowProcessor { .. }
                    )
                    && local.is_none_or(|local| {
                        let assignment = route.assignment.load();
                        assignment.as_ref().is_some_and(|assignment| {
                            assignment.checkpoint_owners.is_some() && !assignment.assigned_to(local)
                        })
                    })
            })
            .cloned()
            .collect()
    }

    /// Retire a stopped carrier by identity, so a later installation at the same key survives.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "unloads one checkpointed native state carrier")
    )]
    pub(super) fn retire_unused_graph_state(&self, route: &Arc<StateReplicationRoute>) {
        let placement = route.placement();
        let preceding = self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            if next
                .routes
                .get(placement)
                .is_some_and(|current| Arc::ptr_eq(current, route))
            {
                route.end();
                next.routes.remove(placement);
            }
            next
        });
        if preceding
            .routes
            .get(placement)
            .is_some_and(|previous| Arc::ptr_eq(previous, route))
            && let Some(published) = self.materialized_unit(&placement.unit_ref())
        {
            published.retire(route);
        }
    }

    /// Retire only the carrier whose final empty checkpoint was just flushed. A replacement
    /// under the same placement is a different lifetime and survives a late eviction cleanup.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "exact branch eviction ends only its retained inference state"
        )
    )]
    pub(in crate::runtime) fn retire_inferencer(&self, expected: &Arc<ReplicatedInferencerState>) {
        self.retire_exact(&expected.placement, |state| {
            matches!(state, ReplicatedState::Inferencer(current) if Arc::ptr_eq(current, expected))
        });
    }

    /// As [`Self::retire_inferencer`], for a correlator branch's waiting records.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "exact branch eviction ends only its retained waiting records"
        )
    )]
    pub(in crate::runtime) fn retire_correlator(&self, expected: &Arc<ReplicatedCorrelatorState>) {
        self.retire_exact(&expected.placement, |state| {
            matches!(state, ReplicatedState::Correlator(current) if Arc::ptr_eq(current, expected))
        });
    }

    /// As [`Self::retire_inferencer`], for a reorderer branch's held rows.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "exact branch eviction ends only its retained held rows"
        )
    )]
    pub(in crate::runtime) fn retire_reorderer(&self, expected: &Arc<ReplicatedReordererState>) {
        self.retire_exact(&expected.placement, |state| {
            matches!(state, ReplicatedState::Reorderer(current) if Arc::ptr_eq(current, expected))
        });
    }

    /// End and remove the route of `placement` only while it leads to the state `is_expected`
    /// recognizes.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "exact branch eviction ends only its retained state"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller compares one retained state handle by identity")
    )]
    fn retire_exact(
        &self,
        placement: &RuntimeStatePlacement,
        is_expected: impl Fn(&ReplicatedState) -> bool,
    ) {
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            let mut held = None;
            if let Some(route) = next.routes.get(placement) {
                held = route.state();
            }
            if let Some(state) = held
                && is_expected(state.as_ref())
                && let Some(route) = next.routes.remove(placement)
            {
                route.end();
            }
            next
        });
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule replacement retires superseded state lifetimes"
        )
    )]
    pub(in crate::runtime) fn purge_stale(&self, domain: &DomainName) {
        let mut ended = Vec::new();
        self.current.rcu(|current| {
            ended.clear();
            let mut next = current.as_ref().clone();
            next.routes.retain(|placement, route| {
                if &placement.domain != domain {
                    return true;
                }
                if let Some(state) = route.state()
                    && let ReplicatedState::BranchLru(lifecycle) = state.as_ref()
                {
                    lifecycle.purge_stale_passive_checkpoints();
                }
                if route.is_current() {
                    return true;
                }
                route.clear_intake();
                ended.push(route.clone());
                false
            });
            for (entity, published) in next.materialized.iter() {
                if &entity.entity.domain == domain {
                    published.purge_stale();
                }
            }
            next
        });
        for route in ended {
            route.notify_ended();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "entity teardown ends every route before withdrawing its assignment"
        )
    )]
    #[cfg(test)]
    pub(in crate::runtime) fn retire_entity(&self, entity: &DomainNodeRef) {
        let mut ended = Vec::new();
        self.current.rcu(|current| {
            ended.clear();
            let mut next = current.as_ref().clone();
            next.routes.retain(|placement, route| {
                if &placement.entity() != entity {
                    return true;
                }
                ended.push(route.clone());
                false
            });
            ended.sort_unstable_by(|left, right| {
                canonical_placement_order(&left.placement, &right.placement)
            });
            for route in &ended {
                route.clear_intake();
            }
            for (unit, published) in next.materialized.iter() {
                if &unit.entity == entity {
                    published.purge_stale();
                }
            }
            next
        });
        for route in ended {
            route.notify_ended();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "unit retirement ends its retained routes before replacing the publication"
        )
    )]
    pub(in crate::runtime) fn retire_unit(&self, unit: &DomainNodeUnitRef) {
        let mut ended = Vec::new();
        self.current.rcu(|current| {
            ended.clear();
            let mut next = current.as_ref().clone();
            next.routes.retain(|placement, route| {
                if &placement.unit_ref() != unit {
                    return true;
                }
                ended.push(route.clone());
                false
            });
            ended.sort_unstable_by(|left, right| {
                canonical_placement_order(&left.placement, &right.placement)
            });
            for route in &ended {
                route.clear_intake();
            }
            if let Some(published) = next.materialized.get(unit) {
                published.purge_stale();
            }
            next
        });
        for route in ended {
            route.notify_ended();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "entity removal withdraws its assignment after retiring its routes"
        )
    )]
    #[cfg(test)]
    pub(in crate::runtime) fn withdraw_entity(&self, entity: &DomainNodeRef) {
        self.retire_entity(entity);
        self.current.rcu(|current| {
            let mut next = current.as_ref().clone();
            next.assignments.retain(|unit, _| &unit.entity != entity);
            next.materialized.retain(|unit, _| &unit.entity != entity);
            next
        });
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "unit withdrawal ends its retained routes and removes its assignment"
        )
    )]
    pub(in crate::runtime) fn withdraw_unit(&self, unit: &DomainNodeUnitRef) {
        let mut ended = Vec::new();
        self.current.rcu(|current| {
            ended.clear();
            let mut next = current.as_ref().clone();
            next.routes.retain(|placement, route| {
                if &placement.unit_ref() != unit {
                    return true;
                }
                ended.push(route.clone());
                false
            });
            ended.sort_unstable_by(|left, right| {
                canonical_placement_order(&left.placement, &right.placement)
            });
            for route in &ended {
                route.clear_intake();
            }
            next.assignments.remove(unit);
            if let Some(published) = next.materialized.remove(unit) {
                published.purge_stale();
            }
            next
        });
        for route in ended {
            route.notify_ended();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "domain teardown ends retained routes and withdraws their publications"
        )
    )]
    pub(in crate::runtime) fn retire_domain(&self, domain: &DomainName) {
        let mut ended = Vec::new();
        self.current.rcu(|current| {
            ended.clear();
            let mut next = current.as_ref().clone();
            next.routes.retain(|placement, route| {
                if &placement.domain != domain {
                    return true;
                }
                ended.push(route.clone());
                false
            });
            ended.sort_unstable_by(|left, right| {
                canonical_placement_order(&left.placement, &right.placement)
            });
            for route in &ended {
                route.clear_intake();
            }
            for (entity, published) in next.materialized.iter() {
                if &entity.entity.domain == domain {
                    published.purge_stale();
                }
            }
            next
        });
        for route in ended {
            route.notify_ended();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "node teardown ends every retained state route")
    )]
    pub(in crate::runtime) fn clear(&self) {
        let mut ended = Vec::new();
        self.current.rcu(|current| {
            ended.clear();
            ended.extend(current.routes.values().cloned());
            ended.sort_unstable_by(|left, right| {
                canonical_placement_order(&left.placement, &right.placement)
            });
            for route in &ended {
                route.clear_intake();
            }
            for published in current.materialized.values() {
                published.purge_stale();
            }
            Routing::default()
        });
        for route in ended {
            route.notify_ended();
        }
    }
}

impl RuntimeStatePlacement {
    pub(in crate::runtime) fn entity(&self) -> DomainNodeRef {
        DomainNodeRef::node_in(self.domain.clone(), self.kind, self.identifier.clone())
    }

    pub(in crate::runtime) fn unit_ref(&self) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(self.entity(), self.unit)
    }
}

impl Runtime {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "state construction binds the existing assignment and actual state once"
        )
    )]
    pub(in crate::runtime) fn publish_state_replication_route(
        &self,
        placement: &RuntimeStatePlacement,
        state: ReplicatedState,
    ) {
        let assignment = self.state_assignment_for_unit(&placement.unit_ref());
        self.inner
            .state_replication_routing
            .install(placement.clone(), assignment, state);
    }
}

impl Default for Routing {
    fn default() -> Self {
        Self {
            routes: Routes::with_hasher(routing_hasher()),
            assignments: Assignments::with_hasher(routing_hasher()),
            materialized: MaterializedRelays::with_hasher(routing_hasher()),
        }
    }
}

#[cfg(test)]
#[path = "routing_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "routing_shuttle_tests.rs"]
mod shuttle_tests;
