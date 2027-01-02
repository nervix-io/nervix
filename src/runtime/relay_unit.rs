//! One unit of a relay on this node: who reads it, who owns it, and the gates before it.
//!
//! Layer: data plane.
//!
//! - **Owns.** The registrations of the runtime readers a relay unit has on this node, the graph
//!   nodes that read the unit on other cluster nodes, the route to the unit's owner, and the order
//!   in which a sender passes the gates before the unit.
//! - **Depends on.** The relay's shared state on this node, dispatch gates and readers' inboxes.
//! - **Must not know.** Which branches the unit has, what their parts hold, how a batch travels
//!   between nodes, or placement policy.
//!
//! Every list here is published whole and changes only when a graph change is installed. A
//! publication reads one version of each, so a batch goes to exactly the readers that were
//! registered when it was stored.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "readers, routes and gates of a relay unit are installed with the graph"
    )
)]

use nervix_primitives::{
    sync::blocking,
    task::{TaskTracker, TaskTrackerToken},
};

use super::{
    relay_binding::UnitBranches,
    relay_branch_readers::{ReaderBranches, RelayBranchReaders},
    relay_channel::RelayDispatchPermit,
    relay_readers::{
        KeptReaders, ReaderEnd, ReaderHold, ReaderRegistration, RelayRuntimeFanIn, UnreadBatch,
    },
    relay_waits::UnitWaits,
    *,
};
use crate::runtime_drain_count::DrainCount;

/// One unit of a relay on this node. It outlives the graph changes that replace its readers and its
/// owner, so what its branches' parts hold is never bound to one version of the graph.
#[derive(Debug)]
pub(in crate::runtime) struct RelayUnit {
    relay: Arc<RelayShared>,
    unit: Unit,
    /// Where the unit's branches keep their parts of the relay. An unparametrized relay has none.
    branches: Option<UnitBranches>,
    /// The gates of this unit alone. A relay that is not divided has none: its gates are the
    /// relay's.
    gates: Option<RelayGates>,
    transit: Arc<RelayTransit>,
    readers: LocalReaders,
    remote: ArcSwap<RemoteReaders>,
    unplaced_changed: watch::Sender<u64>,
    owner: ArcSwap<OwnerRoute>,
    /// Cancelled when a forced schedule swap moves this unit away from its owner on this node, so
    /// deliveries to subscriber nodes give up on unreachable peers while the owner finishes what it
    /// holds. Replaced with a fresh token whenever the owner route changes.
    subscriptions_withdrawn: ArcSwap<CancellationToken>,
    /// Whether another node has gone on from an earlier copy of state that this unit's rows end in.
    tenure: watch::Sender<UnitTenure>,
    tenure_rx: watch::Receiver<UnitTenure>,
    /// The metric series the unit records into while this node owns it.
    owned: ArcSwapOption<OwnedUnitMetrics>,
    /// Where the unit's senders on this node count, whoever owns the unit. The series stay with the
    /// execution when the unit moves, so the waits of the move can still be read here.
    waits: UnitWaits,
}

/// The metric series of a relay unit this node owns, for as long as it owns the unit.
#[derive(Debug)]
pub(super) struct OwnedUnitMetrics {
    pub(super) metrics: RuntimeMetrics,
    pub(super) domain: DomainName,
    pub(super) relay: RelayName,
    pub(super) node: Option<ClusterNodeName>,
    pub(super) unit: RelayMetricsHandle,
    /// The relay unit's executor, bound to its quiesce scope, which deliveries to remote
    /// consumers reserve through.
    pub(super) executor: Executor,
    /// What deliveries to other nodes' sessions reserve through. It counts for the relay unit too,
    /// and is admitted as the node's own work is, also while a quiesce holds the unit.
    pub(super) session_executor: Executor,
}

/// What a hold keeps back while it has a relay closed on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RelayHold {
    /// Batches that are not in the relay yet, and reads of materialized state. What the relay took
    /// goes on to its readers, also from the relay's owner on another node to a reader here, so
    /// the relay can empty while it is closed.
    Entries,
    /// Batches that are not in the relay yet, while leaving reads of materialized state open so
    /// swapped processors can finish reading state before it changes hands.
    SwappedEntries,
    /// Those, and the batches the relay's owner on another node sends to readers here, because this
    /// node is replacing those readers. Reads of materialized state stay open until a state-read
    /// hold closes them.
    #[cfg(test)]
    EntriesAndArrivals,
    /// Only batches the relay's owner on another node sends to readers here.
    Arrivals,
    /// Only reads of materialized state.
    StateReads,
}

/// The gates before a relay, or before one of its units, on this node.
#[derive(Debug)]
pub(super) struct RelayGates {
    /// Every batch that enters the relay here passes it.
    entries: Arc<RelayDispatchGate>,
    /// Every batch that entered the relay at its owner on another node, and is for readers here,
    /// passes it.
    arrivals: Arc<RelayDispatchGate>,
}

impl RelayGates {
    pub(super) fn new() -> Self {
        Self {
            entries: Arc::new(RelayDispatchGate::new()),
            arrivals: Arc::new(RelayDispatchGate::new()),
        }
    }

    pub(super) fn entries(&self) -> &Arc<RelayDispatchGate> {
        &self.entries
    }

    pub(super) fn arrivals(&self) -> &Arc<RelayDispatchGate> {
        &self.arrivals
    }

    /// Closes the gates `hold` names until its leases are dropped or `deadline` passes.
    pub(super) fn engage(
        &self,
        hold: RelayHold,
        deadline: nervix_primitives::time::Instant,
        reason: &str,
    ) -> Vec<RelayDispatchGateLease> {
        match hold {
            RelayHold::Entries => vec![RelayDispatchGateLease::engage_producers(
                self.entries.clone(),
                deadline,
                reason,
            )],
            RelayHold::SwappedEntries => vec![RelayDispatchGateLease::engage_dispatch_only(
                self.entries.clone(),
                deadline,
                reason,
            )],
            #[cfg(test)]
            RelayHold::EntriesAndArrivals => {
                let entries =
                    RelayDispatchGateLease::engage(self.entries.clone(), deadline, reason);
                let arrivals =
                    RelayDispatchGateLease::engage(self.arrivals.clone(), deadline, reason);
                vec![entries, arrivals]
            }
            RelayHold::Arrivals => vec![RelayDispatchGateLease::engage_producers(
                self.arrivals.clone(),
                deadline,
                reason,
            )],
            RelayHold::StateReads => vec![RelayDispatchGateLease::engage_state_reads(
                self.entries.clone(),
                reason,
            )],
        }
    }
}

/// The permits a sender holds while it puts a batch into a part. A fence that closes one of the
/// gates waits for them, so nothing that can wait runs under them.
pub(super) struct GatePermits<'unit> {
    _unit: Option<RelayDispatchPermit<'unit>>,
    _relay: RelayDispatchPermit<'unit>,
    _branches: Vec<OwnedRelayDispatchPermit>,
}

impl RelayUnit {
    pub(super) fn new(
        relay: Arc<RelayShared>,
        unit: Unit,
        branches: Option<UnitBranches>,
    ) -> Arc<Self> {
        let (gates, transit) = if unit == Unit::SINGLE {
            (None, relay.transit().clone())
        } else {
            (
                Some(RelayGates::new()),
                Arc::new(RelayTransit::within(relay.transit().clone())),
            )
        };
        let (tenure, tenure_rx) = watch::channel(UnitTenure::Stays);
        let (unplaced_changed, _) = watch::channel(0u64);
        Arc::new(Self {
            relay,
            unit,
            branches,
            gates,
            transit,
            readers: LocalReaders::default(),
            remote: ArcSwap::from_pointee(RemoteReaders::default()),
            unplaced_changed,
            owner: ArcSwap::from_pointee(OwnerRoute::to(None, None)),
            subscriptions_withdrawn: ArcSwap::from_pointee(CancellationToken::new()),
            tenure,
            tenure_rx,
            owned: ArcSwapOption::empty(),
            waits: UnitWaits::new(),
        })
    }

    pub(super) fn unit(&self) -> Unit {
        self.unit
    }

    pub(super) fn relay(&self) -> &Arc<RelayShared> {
        &self.relay
    }

    pub(super) fn branches(&self) -> Option<&UnitBranches> {
        self.branches.as_ref()
    }

    pub(super) fn gates(&self) -> Option<&RelayGates> {
        self.gates.as_ref()
    }

    /// The tenure handle for this relay unit, updated when a swap leaves behind state that this
    /// unit's rows end in.
    pub(super) fn tenure(&self) -> &watch::Sender<UnitTenure> {
        &self.tenure
    }

    /// Whether another node has gone on from an earlier copy of the state this unit's rows end in.
    pub(super) fn loses_state(&self) -> bool {
        UnitTenure::loses_state(&self.tenure_rx)
    }

    /// Whether any active consumer of this unit is currently assigned to no cluster node.
    pub(super) fn has_unplaced_readers(&self) -> bool {
        matches!(
            &self.remote.load().unplaced,
            UnplacedReaders::Only(unplaced) if !unplaced.is_empty()
        )
    }

    /// Subscribes to updates of this unit's remote/unplaced reader set.
    pub(super) fn subscribe_unplaced_changed(&self) -> watch::Receiver<u64> {
        self.unplaced_changed.subscribe()
    }

    /// Whether an engagement currently holds back reads of this unit's materialized state.
    pub(super) fn holds_state_reads(&self) -> bool {
        self.relay.gates().entries().holds_state_reads()
            || self
                .gates
                .as_ref()
                .is_some_and(|gates| gates.entries().holds_state_reads())
    }

    /// The gates currently holding back reads of this unit's materialized state.
    pub(super) fn gates_holding_state_reads(&self) -> Vec<Arc<RelayDispatchGate>> {
        let mut gates = Vec::new();
        let relay_gate = self.relay.gates().entries();
        if relay_gate.holds_state_reads() {
            gates.push(relay_gate.clone());
        }
        if let Some(unit_gate) = self.gates.as_ref().map(RelayGates::entries)
            && unit_gate.holds_state_reads()
        {
            gates.push(unit_gate.clone());
        }
        gates
    }

    /// Token cancelled when a forced swap withdraws this unit's receivers before its owner leaves.
    pub(super) fn subscription_withdrawn(&self) -> CancellationToken {
        (**self.subscriptions_withdrawn.load()).clone()
    }

    /// Withdraws every consumer and subscriber node of this unit without ending its routes, so
    /// in-flight deliveries give up on unreachable peers while the leaving owner finishes what it
    /// holds.
    pub(super) fn withdraw_receivers(&self) {
        self.owner.load().end.abandoned.cancel();
        self.subscriptions_withdrawn.load().cancel();
        for route in self.remote.load().routes.values() {
            route.way.end.abandoned.cancel();
        }
    }

    pub(super) fn transit(&self) -> &Arc<RelayTransit> {
        &self.transit
    }

    /// The runtime readers registered for this unit. The readers of the whole relay, which read a
    /// unit along with every other, are registered with the relay.
    pub(super) fn readers(&self) -> &LocalReaders {
        &self.readers
    }

    /// Takes a permit of every gate that holds back a batch of the branch `branch` names on its way
    /// into the relay, or gives the closed one to wait at. A caller that finds one closed holds no
    /// permit of the others, so it can wait there without keeping a fence from closing.
    ///
    /// The gates of single branches are read under the relay's permit: whoever publishes one closes
    /// the relay's gate first and waits for the permits taken before.
    pub(super) fn try_pass_gates(
        &self,
        branch: Option<BranchKeyFingerprint>,
    ) -> Result<GatePermits<'_>, Arc<RelayDispatchGate>> {
        let mut permits = Self::try_pass(
            self.gates.as_ref().map(RelayGates::entries),
            self.relay.gates().entries(),
        )?;
        for scoped in self.relay.branch_gates().iter() {
            if !scoped.holds(branch) {
                continue;
            }
            match RelayDispatchGate::try_acquire_owned(scoped.gate()) {
                Some(permit) => permits._branches.push(permit),
                None => return Err(scoped.gate().clone()),
            }
        }
        Ok(permits)
    }

    /// Waits for as long as a gate holds back a batch of the branch `branch` names on its way into
    /// the relay, and keeps no permit. A batch that goes on to the relay's owner on another node
    /// waits there next, and whoever closed a gate here would wait for it with a permit.
    pub(super) async fn wait_for_open_gates(&self, branch: Option<BranchKeyFingerprint>) {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.try_pass_gates(branch) {
                Ok(_) => return,
                Err(closed) => closed.wait_open().await,
            }
        }
    }

    /// Takes a permit of every gate that holds back a batch which entered the relay at its owner on
    /// another node and is for readers here, or gives the closed one to wait at. The relay counts
    /// such a batch as its own until these readers have it, so a hold that empties the relay lets
    /// it pass.
    pub(super) fn try_pass_arrival_gates(&self) -> Result<GatePermits<'_>, Arc<RelayDispatchGate>> {
        Self::try_pass(
            self.gates.as_ref().map(RelayGates::arrivals),
            self.relay.gates().arrivals(),
        )
    }

    fn try_pass<'unit>(
        unit: Option<&'unit Arc<RelayDispatchGate>>,
        relay: &'unit Arc<RelayDispatchGate>,
    ) -> Result<GatePermits<'unit>, Arc<RelayDispatchGate>> {
        let unit = match unit {
            Some(gate) => match gate.try_acquire_dispatch() {
                Some(permit) => Some(permit),
                None => return Err(gate.clone()),
            },
            None => None,
        };
        let Some(relay) = relay.try_acquire_dispatch() else {
            return Err(relay.clone());
        };
        Ok(GatePermits {
            _unit: unit,
            _relay: relay,
            _branches: Vec::new(),
        })
    }

    /// The batches on their way through this unit: those handed to other nodes and not admitted
    /// there yet, and those a reader registered for this unit here has not taken. What a reader of
    /// the whole relay has not taken counts for the relay alone, because its inbox holds every
    /// unit's batches together. The one unit of a relay that is not divided is the whole relay.
    pub(super) fn outstanding_len(&self) -> usize {
        if self.gates.is_none() {
            return self.relay.outstanding_len();
        }
        self.transit
            .held()
            .checked_add(self.readers.unread_len())
            .assured("both counts total batches this node already holds in memory")
    }

    pub(super) fn owner_route(&self) -> StdArc<OwnerRoute> {
        self.owner.load_full()
    }

    /// Whether `route` is still the way to the unit's owner. A revision that keeps the owner keeps
    /// the way.
    pub(super) fn is_current_route(&self, route: &OwnerRoute) -> bool {
        self.owner.load().is_same_way(route)
    }

    /// Whether the unit's owner runs on `local`, the name of this node when it is part of a
    /// cluster.
    pub(super) fn is_owned_by(&self, local: Option<&ClusterNodeName>) -> bool {
        self.owner.load().is_local(local)
    }

    /// Installs `owner` as the unit's owner, as the committed revision `installed_by` places it.
    /// Whoever waits under the route this one replaces, or has a delivery on its way along it, then
    /// follows this one. A revision that keeps the owner keeps the way, and what is on it goes on.
    pub(super) fn replace_owner(
        &self,
        owner: Option<ClusterNodeName>,
        installed_by: Option<u64>,
        change: RouteChange,
    ) {
        let current = self.owner.load_full();
        let goes_on = current.owner == owner && !current.ended().is_cancelled();
        if goes_on && (current.is_installed() || installed_by.is_none()) {
            self.confirm_route(installed_by);
            return;
        }
        // The new route is there before the replaced one ends: a sender that sees its route end and
        // finds it still installed knows that the relay ended here.
        let next = StdArc::new(OwnerRoute::to(owner, installed_by));
        let former = self.owner.rcu(|_| next.clone());
        self.subscriptions_withdrawn
            .store(StdArc::new(CancellationToken::new()));
        former.end.end(change);
        former.replaced.cancel();
    }

    /// Records that the installed route also stands under `revision`: one that kept the unit's owner,
    /// or the newest one this node had applied in full before the call. A revision that leaves a
    /// domain's graph as it is installs no routes, so a route does not learn of it by itself.
    pub(super) fn confirm_route(&self, revision: Option<u64>) {
        let mut confirmed = false;
        let former = self.owner.rcu(|route| {
            confirmed = route.is_installed()
                && !route.ended().is_cancelled()
                && route.installed_by < revision;
            if confirmed {
                StdArc::new(route.confirmed_by(revision))
            } else {
                route.clone()
            }
        });
        if confirmed {
            former.replaced.cancel();
        }
    }

    /// Begins an execution of the unit whose readers on other nodes are `readers`. The execution
    /// before it ended with its routes, so nothing is on its way along one that is still here.
    pub(super) fn begin_execution(&self, readers: ReadersElsewhere) {
        let former = self.owner.load_full();
        if former.ended().is_cancelled() {
            self.owner.store(StdArc::new(OwnerRoute::to(None, None)));
            former.replaced.cancel();
        }
        self.waits.begin();
        for left in self.replace_remote_readers(readers) {
            left.withdraw(RouteChange::Planned);
        }
    }

    /// Ends every wait and delivery that follows the route to the unit's owner, because the relay
    /// ends here. The route stays installed: a sender that sees it end and still finds it knows why.
    pub(super) fn end_owner_route(&self) {
        self.owner.load().end.end(RouteChange::Planned);
    }

    /// Ends the route to the unit's owner and every route to its readers elsewhere, because the
    /// relay ends here.
    pub(super) fn end_routes(&self) {
        self.end_owner_route();
        let ended = self.remote.rcu(|_| RemoteReaders::default());
        for route in ended.routes.values() {
            route.withdraw(RouteChange::Planned);
        }
        self.waits.end();
    }

    /// Where the unit's senders on this node count.
    pub(super) fn waits(&self) -> &UnitWaits {
        &self.waits
    }

    pub(super) fn owned_metrics(&self) -> Option<StdArc<OwnedUnitMetrics>> {
        self.owned.load_full()
    }

    pub(super) fn begin_ownership(&self, metrics: StdArc<OwnedUnitMetrics>) {
        self.owned.store(Some(metrics));
    }

    /// Ends the ownership `metrics` began and says so, unless another one began since.
    pub(super) fn end_ownership(&self, metrics: &StdArc<OwnedUnitMetrics>) -> bool {
        let before = self.owned.rcu(|current| match current {
            Some(current) if !StdArc::ptr_eq(current, metrics) => Some(current.clone()),
            _ => None,
        });
        match before {
            Some(before) => StdArc::ptr_eq(&before, metrics),
            None => false,
        }
    }

    pub(super) fn remote_readers(&self) -> StdArc<RemoteReaders> {
        self.remote.load_full()
    }

    /// Installs `readers` as the graph nodes that read this unit on other cluster nodes, and gives
    /// back the routes that lost a reader. What is still on its way along those has to be settled
    /// before a sender puts in the next batch.
    #[must_use = "a route that lost a reader may still have a batch on its way"]
    pub(super) fn replace_remote_readers(
        &self,
        readers: ReadersElsewhere,
    ) -> Vec<Arc<RemoteRoute>> {
        let ReadersElsewhere { by_node, unplaced } = readers;
        let current = self.remote.load_full();
        let mut routes = BTreeMap::new();
        for (target, readers) in by_node {
            let route = match current.routes.get(&target) {
                Some(route) if *route.readers == readers => route.clone(),
                Some(route) if route.keeps_every_reader_in(&readers) => {
                    Arc::new(route.with_readers(readers))
                }
                _ => Arc::new(RemoteRoute::to(target.clone(), readers)),
            };
            routes.insert(target, route);
        }
        let mut lost = Vec::new();
        for (target, route) in &current.routes {
            let goes_on = match routes.get(target) {
                Some(next) => next.continues(route),
                None => false,
            };
            if !goes_on {
                lost.push(route.clone());
            }
        }
        self.remote
            .store(StdArc::new(RemoteReaders { routes, unplaced }));
        self.unplaced_changed.send_modify(|version| {
            *version = version
                .checked_add(1)
                .assured("a relay unit cannot update remote readers 2^64 times");
        });
        lost
    }

    /// Takes the readers a drop destroyed out of the routes and unplaced set, and leaves every
    /// delivery under way alone: the node it reaches counts the share of a dropped reader as done.
    pub(super) fn withdraw_dropped_remote_readers(&self, dropped: &HashSet<NodeRef>) {
        self.remote.rcu(|current| {
            let mut routes = BTreeMap::new();
            for (target, route) in &current.routes {
                let mut kept = BTreeMap::new();
                for (reader, mode) in route.readers.iter() {
                    if !dropped.contains(reader) {
                        kept.insert(reader.clone(), *mode);
                    }
                }
                if kept.is_empty() {
                    continue;
                }
                let route = if kept.len() == route.readers.len() {
                    route.clone()
                } else {
                    Arc::new(route.with_readers(kept))
                };
                routes.insert(target.clone(), route);
            }
            let unplaced = match &current.unplaced {
                UnplacedReaders::Only(unplaced) => UnplacedReaders::Only(
                    unplaced
                        .iter()
                        .filter(|reader| !dropped.contains(*reader))
                        .cloned()
                        .collect(),
                ),
                UnplacedReaders::All => UnplacedReaders::All,
            };
            RemoteReaders { routes, unplaced }
        });
        self.unplaced_changed.send_modify(|version| {
            *version = version
                .checked_add(1)
                .assured("a relay unit cannot update remote readers 2^64 times");
        });
    }
}

/// The runtime readers registered for one relay, or for one of its units, on this node.
///
/// A reader is known by its graph node. Its registration lives for as long as somebody holds an end
/// of it, so a change that holds it while it replaces the reader's task loses nothing and refuses
/// nothing: what is handed over meanwhile waits for the task that attaches next. A reader that
/// nobody holds any more stays listed until the change that knows about it withdraws it, and refuses
/// what is sent to it until then.
#[derive(Debug)]
pub(super) struct LocalReaders {
    list: ArcSwap<ReaderList>,
    /// Held while the list changes. A change attaches to a registration or ends one, which it must
    /// do once however many changes meet.
    changing: blocking::Mutex<()>,
}

/// One version of the registrations.
#[derive(Debug, Clone, Default)]
pub(super) struct ReaderList {
    readers: BTreeMap<NodeRef, LocalReader>,
    /// The readers a `DROP` destroyed here since the domain's graph was last built. The owner on
    /// another node may send a batch for one until it applies the drop itself, and the share of
    /// that reader counts as done, as its share of every message does.
    dropped: BTreeSet<NodeRef>,
}

#[derive(Debug, Clone)]
pub(super) struct LocalReader {
    pub(super) mode: AckMode,
    pub(super) intake: ReaderIntake,
    pub(super) registration: Arc<ReaderRegistration>,
}

/// Where a reader's share of a batch waits until the reader takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReaderIntake {
    /// With the reader's registration, because one task reads every branch.
    Together,
    /// In the branch's own part of the relay, because each branch has a task that reads it. While a
    /// branch has none, its share waits with the registration.
    EachBranch,
}

impl ReaderList {
    pub(super) fn readers(&self) -> impl Iterator<Item = (&NodeRef, &LocalReader)> {
        self.readers.iter()
    }

    pub(super) fn get(&self, node: &NodeRef) -> Option<&LocalReader> {
        self.readers.get(node)
    }

    pub(super) fn was_dropped(&self, node: &NodeRef) -> bool {
        self.dropped.contains(node)
    }

    /// Whether `node` reads here, or did until a drop destroyed it.
    pub(super) fn knows(&self, node: &NodeRef) -> bool {
        match self.readers.get(node) {
            Some(reader) => !reader.registration.is_gone(),
            None => self.was_dropped(node),
        }
    }

    /// How each reader answers the batches it takes.
    #[cfg(test)]
    pub(super) fn modes(&self) -> BTreeMap<NodeRef, AckMode> {
        self.readers
            .iter()
            .map(|(node, reader)| (node.clone(), reader.mode))
            .collect()
    }
}

impl LocalReaders {
    fn new() -> Self {
        Self {
            list: ArcSwap::from_pointee(ReaderList::default()),
            changing: blocking::Mutex::new(()),
        }
    }

    pub(super) fn load(&self) -> StdArc<ReaderList> {
        self.list.load_full()
    }

    /// Registers `node` as a reader in `mode`, with one task for every branch. A node whose
    /// registration somebody holds keeps it and what is in it, in whichever mode it goes on. One
    /// whose registration ended starts anew.
    pub(super) fn register(
        &self,
        node: &NodeRef,
        mode: AckMode,
        unread: &Arc<DrainCount>,
    ) -> RelayRuntimeFanIn {
        RelayRuntimeFanIn::over(self.hold(node, mode, None, unread))
    }

    /// As [`Self::register`], for a reader whose branches each read for themselves in `branches`.
    pub(super) fn register_branches(
        &self,
        node: &NodeRef,
        mode: AckMode,
        branches: Arc<ReaderBranches>,
        unread: &Arc<DrainCount>,
    ) -> RelayBranchReaders {
        let hold = self.hold(node, mode, Some(branches.clone()), unread);
        RelayBranchReaders::over(hold, branches)
    }

    /// Lists the registration of `node`, a new one unless somebody holds the one it has. A new one
    /// is listed only once the one before it has ended or nobody holds it any more.
    fn hold(
        &self,
        node: &NodeRef,
        mode: AckMode,
        branches: Option<Arc<ReaderBranches>>,
        unread: &Arc<DrainCount>,
    ) -> ReaderHold {
        let intake = match &branches {
            Some(_) => ReaderIntake::EachBranch,
            None => ReaderIntake::Together,
        };
        let _changing = self.changing.lock();
        let mut next = self.load().as_ref().clone();
        let held = match next.readers.get(node) {
            Some(reader) => ReaderHold::join(&reader.registration, branches.clone()),
            None => None,
        };
        let hold = match held {
            Some(hold) => hold,
            None => ReaderHold::first(unread.clone(), branches),
        };
        next.readers.insert(
            node.clone(),
            LocalReader {
                mode,
                intake,
                registration: hold.registration().clone(),
            },
        );
        next.dropped.remove(node);
        self.list.store(StdArc::new(next));
        hold
    }

    /// Withdraws `node`'s registration, which ends as `end` says. When it had not ended before, it
    /// comes back for the caller to answer what the reader has not taken.
    ///
    /// The list without it is published first. A publication that still read the earlier list finds
    /// the registration ended, and answers the reader's share as that end says.
    #[must_use = "what a withdrawn reader has not taken is still to be answered"]
    pub(super) fn withdraw(&self, node: &NodeRef, end: ReaderEnd) -> Option<LocalReader> {
        let _changing = self.changing.lock();
        let mut next = self.load().as_ref().clone();
        let withdrawn = next.readers.remove(node);
        match end {
            ReaderEnd::Gone => {}
            ReaderEnd::Dropped => {
                next.dropped.insert(node.clone());
            }
        }
        self.list.store(StdArc::new(next));
        let reader = withdrawn?;
        // Recorded before anybody can list another registration of the node.
        if reader.registration.record_end(end) {
            Some(reader)
        } else {
            None
        }
    }

    /// Withdraws every registration, for an execution whose parts ended with the readers as `end`
    /// says, and gives back what waits with the registrations.
    pub(super) fn clear(&self, end: ReaderEnd) -> Vec<UnreadBatch> {
        let withdrawn = {
            let _changing = self.changing.lock();
            let withdrawn = self.load();
            self.list.store(StdArc::new(ReaderList::default()));
            withdrawn
        };
        let mut unread = Vec::new();
        for reader in withdrawn.readers.values() {
            if reader.registration.record_end(end) {
                unread.extend(reader.registration.give_back());
            }
        }
        unread
    }

    /// Holds every registration listed here in `kept`, for a change that replaces readers.
    /// `branches_of` says where the branches of a reader are, when each reads for itself.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the relay names the parts its own readers' branches are in")
    )]
    pub(super) fn keep(
        &self,
        kept: &mut KeptReaders,
        branches_of: impl Fn(&NodeRef) -> Arc<ReaderBranches>,
    ) {
        for (node, reader) in self.load().readers() {
            let branches = match reader.intake {
                ReaderIntake::EachBranch => Some(branches_of(node)),
                ReaderIntake::Together => None,
            };
            kept.keep(&reader.registration, branches);
        }
    }

    /// Keeps `wait` from ending until the readers listed here took what waits for them with their
    /// registrations now, or gave it up.
    pub(super) fn hold_up_until_read(&self, wait: &TaskTracker) {
        for (_, reader) in self.load().readers() {
            reader.registration.hold_up(wait);
        }
    }

    pub(super) fn unread_len(&self) -> usize {
        let mut unread = 0_usize;
        for (_, reader) in self.load().readers() {
            unread = unread
                .checked_add(reader.registration.backlog().len())
                .assured("the count totals batches this node already holds in memory");
        }
        unread
    }
}

impl Default for LocalReaders {
    fn default() -> Self {
        Self::new()
    }
}

/// How a route of a relay unit ends for what is on its way along it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RouteChange {
    /// The node the route named goes on, and answers what became of a delivery it was sent.
    Planned,
    /// A forced recovery took the unit from that node, which may never answer. A delivery to it
    /// settles without the answer once this node cannot reach that one.
    Forced,
}

/// The end of one route, which everything that follows the route waits for.
#[derive(Debug)]
struct RouteEnd {
    ended: CancellationToken,
    /// Ends first when the route ends by force.
    abandoned: CancellationToken,
}

impl RouteEnd {
    fn new() -> Self {
        Self {
            ended: CancellationToken::new(),
            abandoned: CancellationToken::new(),
        }
    }

    fn ended(&self) -> &CancellationToken {
        &self.ended
    }

    fn end(&self, change: RouteChange) {
        match change {
            RouteChange::Planned => {}
            RouteChange::Forced => self.abandoned.cancel(),
        }
        self.ended.cancel();
    }

    /// A delivery channel that ends with the route.
    fn slot(&self) -> StdArc<RelayOutboundSlot> {
        StdArc::new(RelayOutboundSlot::with_route_withdrawal(
            self.ended.clone(),
            self.abandoned.clone(),
        ))
    }
}

/// The way to a relay unit's owner, for as long as the installed graph keeps the owner there.
///
/// Every node installs a graph change on its own, so two nodes can follow different routes for a
/// while. The committed revision behind a route tells which of the two is older. A later revision
/// that keeps the owner puts another route in this one's place, which ends when this one would have
/// ended: nobody on the way notices, and whoever reads a route reads its owner and its revision
/// together.
#[derive(Debug)]
pub(super) struct OwnerRoute {
    owner: Option<ClusterNodeName>,
    /// The newest committed runtime revision known to install this route: the one that made it, or a
    /// later one that kept it. Absent for a route no committed revision installed.
    installed_by: Option<u64>,
    /// The end of the way, which the routes of successive revisions share while the owner stays.
    end: Arc<RouteEnd>,
    /// Ends once another route took this one's place, to the same owner or to another one.
    replaced: CancellationToken,
}

impl OwnerRoute {
    fn to(owner: Option<ClusterNodeName>, installed_by: Option<u64>) -> Self {
        Self {
            owner,
            installed_by,
            end: Arc::new(RouteEnd::new()),
            replaced: CancellationToken::new(),
        }
    }

    /// The same way under the later committed revision `installed_by`, which kept the owner.
    fn confirmed_by(&self, installed_by: Option<u64>) -> Self {
        Self {
            owner: self.owner.clone(),
            installed_by,
            end: self.end.clone(),
            replaced: CancellationToken::new(),
        }
    }

    /// Whether both routes are one way to one owner, under whichever revisions.
    pub(super) fn is_same_way(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.end, &other.end)
    }

    /// Whether an installation said where the owner runs, or that it runs nowhere. The route of a
    /// unit whose execution has just begun says neither.
    pub(super) fn is_installed(&self) -> bool {
        self.owner.is_some() || self.installed_by.is_some()
    }

    /// The newest committed revision known to install this route.
    pub(super) fn installed_by(&self) -> Option<u64> {
        self.installed_by
    }

    /// Whether this node has yet to install the change that the route of another node came from, which
    /// names the revision `followed`. A route no committed revision installed is ahead of none.
    ///
    /// `applied` is the newest revision this node had applied in full before this route was read. It
    /// counts because a revision that leaves the domain as it is installs no route. The route's own
    /// revision counts apart from it, because a node installs a relay's routes before it has applied
    /// their revision in full.
    pub(super) fn is_behind(&self, followed: Option<u64>, applied: Option<u64>) -> bool {
        // The absence of a revision orders before every revision.
        self.installed_by.max(applied) < followed
    }

    /// Ends once another route took this one's place, also one that leads to the same owner.
    pub(super) fn replaced(&self) -> &CancellationToken {
        &self.replaced
    }

    /// The node the committed schedule places the owner on, or `None` on a graph no schedule has
    /// placed.
    pub(super) fn owner(&self) -> Option<&ClusterNodeName> {
        self.owner.as_ref()
    }

    /// Whether the owner runs on `local`, the name of this node when it is part of a cluster. Only
    /// a runtime outside any cluster owns a unit no schedule has placed.
    pub(super) fn is_local(&self, local: Option<&ClusterNodeName>) -> bool {
        match (local, &self.owner) {
            (Some(local), Some(owner)) => local == owner,
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        }
    }

    /// Ends with the route. Senders that wait in line and deliveries under way follow it.
    pub(super) fn ended(&self) -> &CancellationToken {
        self.end.ended()
    }

    /// A channel of one branch to the owner this route names.
    pub(super) fn slot(&self) -> StdArc<RelayOutboundSlot> {
        self.end.slot()
    }
}

/// Where one schedule runs the graph nodes that read a relay unit outside this cluster node.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ReadersElsewhere {
    pub(super) by_node: BTreeMap<ClusterNodeName, BTreeMap<NodeRef, AckMode>>,
    pub(super) unplaced: UnplacedReaders,
}

/// The readers of a relay unit that run nowhere at the moment. What waits for one of them when it
/// leaves its node is refused, so that its source sends it again. A reader that runs nowhere and is
/// not among them has left the graph, and its share of every batch counts as done.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum UnplacedReaders {
    Only(BTreeSet<NodeRef>),
    /// The unit belongs to an earlier partition count, and no reader takes it any more.
    All,
}

impl Default for UnplacedReaders {
    fn default() -> Self {
        Self::Only(BTreeSet::new())
    }
}

/// The cluster nodes that run readers of one relay unit, other than this one.
#[derive(Debug, Default)]
pub(super) struct RemoteReaders {
    routes: BTreeMap<ClusterNodeName, Arc<RemoteRoute>>,
    unplaced: UnplacedReaders,
}

impl RemoteReaders {
    pub(super) fn routes(&self) -> impl Iterator<Item = &Arc<RemoteRoute>> {
        self.routes.values()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    pub(super) fn reaches(&self, target: &ClusterNodeName) -> bool {
        self.routes.contains_key(target)
    }

    /// Whether the graph node `reader` still reads the unit although it runs nowhere now.
    pub(super) fn is_unplaced(&self, reader: &NodeRef) -> bool {
        match &self.unplaced {
            UnplacedReaders::Only(unplaced) => unplaced.contains(reader),
            UnplacedReaders::All => true,
        }
    }

    /// Whether the graph node `reader` is an active consumer of this live unit currently assigned
    /// to no cluster node (as opposed to a retired unit from a prior partition count).
    pub(super) fn is_live_unplaced(&self, reader: &NodeRef) -> bool {
        matches!(&self.unplaced, UnplacedReaders::Only(unplaced) if unplaced.contains(reader))
    }

    /// The route of each graph node that reads the unit elsewhere.
    pub(super) fn by_reader(&self) -> BTreeMap<&NodeRef, &Arc<RemoteRoute>> {
        let mut by_reader = BTreeMap::new();
        for route in self.routes.values() {
            for reader in route.readers.keys() {
                by_reader.insert(reader, route);
            }
        }
        by_reader
    }
}

/// One cluster node that runs readers of a relay unit, and which graph nodes those are.
#[derive(Debug)]
pub(super) struct RemoteRoute {
    target: ClusterNodeName,
    /// Shared with every batch on its way there, which names the readers it is for.
    readers: Arc<BTreeMap<NodeRef, AckMode>>,
    way: Arc<RemoteWay>,
}

/// What stays the same while a route only gains readers.
#[derive(Debug)]
struct RemoteWay {
    /// Ends once a reader the route names no longer runs there, which withdraws what is on its way.
    end: RouteEnd,
    /// The deliveries under way along the route.
    deliveries: TaskTracker,
}

impl RemoteRoute {
    fn to(target: ClusterNodeName, readers: BTreeMap<NodeRef, AckMode>) -> Self {
        Self {
            target,
            readers: Arc::new(readers),
            way: Arc::new(RemoteWay {
                end: RouteEnd::new(),
                deliveries: TaskTracker::new(),
            }),
        }
    }

    /// The same way with other readers named.
    fn with_readers(&self, readers: BTreeMap<NodeRef, AckMode>) -> Self {
        Self {
            target: self.target.clone(),
            readers: Arc::new(readers),
            way: self.way.clone(),
        }
    }

    fn keeps_every_reader_in(&self, next: &BTreeMap<NodeRef, AckMode>) -> bool {
        self.readers.keys().all(|reader| next.contains_key(reader))
    }

    /// Whether this route goes on with the deliveries of `earlier`.
    pub(super) fn continues(&self, earlier: &Self) -> bool {
        Arc::ptr_eq(&self.way, &earlier.way)
    }

    pub(super) fn target(&self) -> &ClusterNodeName {
        &self.target
    }

    pub(super) fn readers(&self) -> &Arc<BTreeMap<NodeRef, AckMode>> {
        &self.readers
    }

    /// The strongest mode of the readers there: a delivery that serves an attached reader is
    /// acknowledged.
    pub(super) fn mode(&self) -> AckMode {
        for mode in self.readers.values() {
            if *mode == AckMode::Attached {
                return AckMode::Attached;
            }
        }
        AckMode::Detached
    }

    pub(super) fn withdrawn(&self) -> &CancellationToken {
        self.way.end.ended()
    }

    /// Whether this route was withdrawn by a forced route change (such as a failed consumer node)
    /// rather than a planned move or removal.
    pub(super) fn is_forced_withdrawal(&self) -> bool {
        self.way.end.abandoned.is_cancelled()
    }

    /// A channel of one branch along this route.
    pub(super) fn slot(&self) -> StdArc<RelayOutboundSlot> {
        self.way.end.slot()
    }

    /// Counts one delivery along this route until the returned token is dropped, or gives nothing
    /// once the route was withdrawn. The tracker keeps its count and whether it is closed in one
    /// word, and the delivery counts before it looks. So [`Self::settled`] waits for a delivery, or
    /// the delivery finds the tracker closed and never begins.
    pub(super) fn begin_delivery(&self) -> Option<TaskTrackerToken> {
        let delivery = self.way.deliveries.token();
        if self.way.deliveries.is_closed() {
            return None;
        }
        Some(delivery)
    }

    /// Withdraws what is on its way along this route.
    pub(super) fn withdraw(&self, change: RouteChange) {
        self.way.end.end(change);
        self.way.deliveries.close();
    }

    /// Waits until each delivery of a withdrawn route learned whether the other node admitted it.
    /// That node answers a withdrawal at once or is gone, so this never waits for a reader.
    pub(super) async fn settled(&self) {
        self.way.deliveries.wait().await;
    }
}
