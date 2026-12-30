//! Installed domain execution and lifecycle state.
//!
//! Layer: data plane.
//! - **Owns.** Applying committed domain state to clocks and node-local execution ownership.
//! - **Depends on.** Vocabulary, installed plans and runtime infrastructure.
//! - **Must not know.** Parsing or control-plane placement and transaction decisions.
//!
//! The installed revision owns the planned nodes, placement and executable decisions together.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "domain execution creation and routing publication install retained branch \
                  services"
    )
)]

#[cfg(test)]
use error_stack::ResultExt as _;
use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};
use nervix_execution::{Executor, HeldBytes};
use nervix_models::ScheduledUnit;

#[cfg(test)]
use super::domain_rebuild::ActivatedDomainSurfaces;
use super::{signaling_protocols::DomainSignalingProtocols, state_change::StateChangeCounters, *};
use crate::{
    registry::NodePartitionTransition,
    runtime_schema::{ArrowBackings, HeldArrowPool},
};

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub(super) enum DomainRoutingError {
    #[error("domain '{domain}' is not instantiated")]
    DomainNotInstantiated { domain: DomainName },
    #[error("domain '{domain}' routing was not resolved for this operation")]
    SnapshotNotResolved { domain: DomainName },
    #[error("stream '{relay}' schema is not instantiated in domain '{domain}'")]
    RelaySchemaNotInstantiated {
        domain: DomainName,
        relay: RelayName,
    },
}

/// The immutable routing state one installed domain publishes to its data-plane tasks.
///
/// Hot Path 06 keeps the schemas and placement descriptors beside the services they describe:
/// deriving them used to require several contended execution-map reads for every batch. Every
/// field that can change together during a schedule apply lives in this one value, so readers
/// observe either the preceding revision or its complete replacement.
#[derive(Clone)]
#[cfg_attr(any(test, feature = "benchmarks"), derive(Default))]
pub(crate) struct DomainRoutingSnapshot {
    pub(super) passive_only: bool,
    pub(super) error_arms: Arc<BoundErrorArms>,
    /// The error counters of every node of the revision, resolved when it was installed, which
    /// each binding of its error arms holds beside the arms.
    pub(super) message_errors: MessageErrorCounters,
    /// The counters of the rows statements change in the state the revision's nodes keep, which
    /// last as long as the nodes do here.
    pub(super) state_changes: StateChangeCounters,
    pub(super) relay_schemas: HashMap<RelayName, Arc<CompiledSchema>>,
    pub(super) relay_services: HashMap<RelayName, Arc<RelayBoundaryServices>>,
    pub(super) lookups: HashMap<LookupName, Arc<LookupRuntime>>,
    pub(super) udfs: UdfExecutor,
    pub(super) relay_parametrizations: HashMap<RelayName, ResolvedParametrization>,
    pub(super) materialized_stream_specs: HashMap<RelayName, RuntimeMaterializedRelaySpec>,
    pub(super) materialized_stream_reads:
        HashMap<RelayName, materialized_read::MaterializedRelayReads>,
    pub(super) relay_state_epoch: Arc<AtomicU64>,
    /// Where the owner of each unit of every materialized relay runs, which materialized reads ask
    /// for the state of a key's unit.
    pub(super) materialized_stream_owner_nodes: HashMap<RelayName, RelayOwnerRoutes>,
    /// The partition transitions of relays in this routing revision. A materialized read consults
    /// the previous layout and the epoch of its branch tables when its unit has not claimed a row.
    pub(super) relay_transitions: HashMap<RelayName, NodePartitionTransition>,
    pub(super) codecs: HashMap<CodecName, Arc<CompiledCodec>>,
    pub(super) signaling_protocols: DomainSignalingProtocols,
    pub(super) processor_plans: HashMap<NodeUnitRef, StdArc<PublishedProcessorPlan>>,
}

/// The counters of every error each node of an installed revision handles, resolved once when the
/// revision is installed. Its error arms are bound with them, so that one lookup of a failed row's
/// node finds both.
#[derive(Clone, Default)]
pub(crate) struct MessageErrorCounters {
    nodes: Arc<HashMap<NodeRef, NodeMessageErrors>>,
}

impl MessageErrorCounters {
    /// The counters of every node `revision` declares in `domain`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds every node's retained error counters once")
    )]
    pub(super) fn resolve(
        metrics: &RuntimeMetrics,
        domain: &DomainName,
        revision: &ExecutionRevision,
    ) -> Self {
        let mut nodes = HashMap::default();
        for node in revision.nodes.keys() {
            nodes.insert(node.clone(), metrics.node_message_errors(domain, node));
        }
        Self {
            nodes: Arc::new(nodes),
        }
    }

    /// The counters of each node the installed revision declares.
    pub(super) fn nodes(&self) -> impl Iterator<Item = (&NodeRef, &NodeMessageErrors)> {
        self.nodes.iter()
    }
}

#[cfg(test)]
impl FromIterator<(NodeRef, NodeMessageErrors)> for MessageErrorCounters {
    fn from_iter<Nodes>(nodes: Nodes) -> Self
    where
        Nodes: IntoIterator<Item = (NodeRef, NodeMessageErrors)>,
    {
        Self {
            nodes: Arc::new(nodes.into_iter().collect()),
        }
    }
}

impl DomainRoutingSnapshot {
    /// How the keys of `relay` are divided among its units, as its parametrizer declares.
    pub(super) fn relay_partitioning(&self, relay: &RelayName) -> RelayPartitioning {
        RelayPartitioning::of(self.relay_parametrizations.get(relay))
    }

    /// How the previous partition count placed the keys of `relay`, while its parametrizer is in a
    /// partition transition.
    pub(super) fn relay_previous_partitioning(
        &self,
        relay: &RelayName,
    ) -> Option<RelayPartitioning> {
        self.relay_transitions
            .get(relay)
            .map(|transition| RelayPartitioning::of_partitions(transition.previous))
    }

    /// Where the schedule places the owner of `unit` of the materialized relay `relay`, if it
    /// places one.
    pub(super) fn materialized_stream_owner_of(
        &self,
        relay: &RelayName,
        unit: Unit,
    ) -> Option<ClusterNodeName> {
        let owners = self.materialized_stream_owner_nodes.get(relay)?;
        owners.owner_of(unit).cloned()
    }
}

pub(crate) type SharedDomainRouting = StdArc<ArcSwap<DomainRoutingSnapshot>>;
pub(crate) type DomainRoutingCache = Cache<SharedDomainRouting, StdArc<DomainRoutingSnapshot>>;

type RoutingPublications =
    GenericHashMap<DomainName, SharedDomainRouting, RandomState, DefaultSharedPtr>;

/// The node publishes its domain handles only when domains are installed. A fresh request may
/// select a domain from this immutable table; an executing task retains the selected publication.
pub(super) struct DomainRoutings {
    published: ArcSwap<RoutingPublications>,
    /// Wakes whoever waits for a domain's routing when a publication is inserted or removed.
    changed: Notify,
}

impl Default for DomainRoutings {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(RoutingPublications::default()),
            changed: Notify::new(),
        }
    }
}

impl DomainRoutings {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "intake and branch owners read an immutable table of domain publications"
        )
    )]
    pub(super) fn get(&self, domain: &DomainName) -> Option<SharedDomainRouting> {
        self.published.load().get(domain).cloned()
    }

    pub(super) fn remove(&self, domain: &DomainName) {
        self.published.rcu(|current| {
            let mut next = (**current).clone();
            next.remove(domain);
            next
        });
        self.changed.notify_waiters();
    }

    pub(super) fn clear(&self) {
        self.published
            .store(StdArc::new(RoutingPublications::default()));
        self.changed.notify_waiters();
    }

    pub(super) fn insert(&self, domain: DomainName, routing: SharedDomainRouting) {
        self.published.rcu(|current| {
            let mut next = (**current).clone();
            next.insert(domain.clone(), routing.clone());
            next
        });
        self.changed.notify_waiters();
    }

    /// Resolves once `domain`'s routing is published, with the publication. A waiter registers
    /// for the next change before it looks, so a publication that lands in between wakes it.
    pub(super) async fn published(&self, domain: &DomainName) -> SharedDomainRouting {
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(routing) = self.get(domain) {
                return routing;
            }
            changed.await;
        }
    }
}

type PublishedDomainStatuses =
    GenericHashMap<DomainName, (u64, nervix_models::DomainStatus), RandomState, DefaultSharedPtr>;

/// Lock-free table of each installed domain's committed lifecycle revision and status.
/// `sync_committed_domains` publishes every addition, status update and removal here so recurring
/// data-plane reads can detect a stopped or removed domain without acquiring `RuntimeInner::domains`.
pub(super) struct DomainStatuses {
    published: ArcSwap<PublishedDomainStatuses>,
}

impl Default for DomainStatuses {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(PublishedDomainStatuses::default()),
        }
    }
}

impl DomainStatuses {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "remote materialized readers inspect an immutable table of domain lifecycle \
                      statuses without locking RuntimeInner::domains"
        )
    )]
    pub(super) fn get(&self, domain: &DomainName) -> Option<nervix_models::DomainStatus> {
        self.published
            .load()
            .get(domain)
            .map(|(_, status)| status.clone())
    }

    pub(super) fn apply_revision(
        &self,
        revision: u64,
        removed: &[DomainName],
        updated: &[(DomainName, nervix_models::DomainStatus)],
    ) {
        if removed.is_empty() && updated.is_empty() {
            return;
        }
        self.published.rcu(|current| {
            let mut next = (**current).clone();
            for domain in removed {
                if next
                    .get(domain)
                    .is_some_and(|(current_revision, _)| *current_revision < revision)
                {
                    next.remove(domain);
                }
            }
            for (domain, status) in updated {
                if next
                    .get(domain)
                    .is_some_and(|(current_revision, _)| *current_revision > revision)
                {
                    continue;
                }
                next.insert(domain.clone(), (revision, status.clone()));
            }
            next
        });
    }
}

/// Lifecycle-owned staging and publication for one domain's routing state.
///
/// `current` shares the published allocation until lifecycle code first mutates it. `Arc::make_mut`
/// then creates the next complete revision, which remains private until `publish` replaces the
/// ArcSwap value in one operation.
pub(super) struct DomainRouting {
    current: StdArc<DomainRoutingSnapshot>,
    published: SharedDomainRouting,
}

impl DomainRouting {
    pub(super) fn new(snapshot: DomainRoutingSnapshot) -> Self {
        let current = StdArc::new(snapshot);
        let published = StdArc::new(ArcSwap::from(current.clone()));
        Self { current, published }
    }

    pub(super) fn with_publisher(
        snapshot: DomainRoutingSnapshot,
        published: SharedDomainRouting,
    ) -> Self {
        Self {
            current: StdArc::new(snapshot),
            published,
        }
    }

    pub(super) fn shared(&self) -> SharedDomainRouting {
        self.published.clone()
    }

    /// The revision lifecycle code is staging, which is the published revision until it is first
    /// mutated.
    pub(super) fn staged(&self) -> StdArc<DomainRoutingSnapshot> {
        self.current.clone()
    }

    pub(super) fn activate(&mut self, runtime: &Runtime, domain: &DomainName) {
        if !self.current.passive_only {
            self.current.error_arms.activate(runtime, domain);
        }
    }

    pub(super) fn publish(&mut self) {
        self.published.store(self.current.clone());
    }

    /// The revision readers see, which lifecycle code may since have staged changes against.
    pub(super) fn published_snapshot(&self) -> StdArc<DomainRoutingSnapshot> {
        self.published.load_full()
    }

    /// Drops every change staged since the last publication, as a failed entity swap does: the
    /// staged revision is the published one again.
    pub(super) fn discard_staged(&mut self) {
        self.current = self.published.load_full();
    }

    pub(super) fn deactivate(&mut self) {
        self.passive_only = true;
        self.publish();
    }
}

impl std::ops::Deref for DomainRouting {
    type Target = DomainRoutingSnapshot;

    fn deref(&self) -> &Self::Target {
        &self.current
    }
}

impl std::ops::DerefMut for DomainRouting {
    fn deref_mut(&mut self) -> &mut Self::Target {
        StdArc::make_mut(&mut self.current)
    }
}

pub(super) struct DomainExecution {
    pub(super) mqtt_ingestor_clients:
        HashMap<IngestorName, super::ingestors::mqtt::PreparedMqttIngestorClient>,
    pub(super) revision: Arc<ExecutionRevision>,
    pub(super) start_version: u64,
    pub(super) domain_clock: DomainClock,
    pub(super) shutdown: watch::Sender<bool>,
    pub(super) routing: DomainRouting,
    pub(super) parametrized_entrypoints: HashMap<ModelName, Vec<Arc<IngestorRouteRuntime>>>,
    pub(super) endpoint_routes: HashMap<EndpointName, EndpointRoute>,
    pub(super) node_tasks: HashMap<NodeUnitRef, ScheduledNodeTask>,
    /// The newest committed runtime revision under which this node told the units of `node_tasks` to
    /// run on. A drain question about a pause or stop of that revision or an earlier one is about an
    /// operation that is over.
    pub(super) units_run_on_since: Option<u64>,
    /// The newest committed runtime revision whose stop confirmation put the timed units of
    /// `node_tasks` to rest. Cleared once a revision at or after it lets the domain run on.
    pub(super) units_rest_since: Option<u64>,
    pub(super) emitter_tasks: HashMap<NodeUnitRef, ScheduledEmitterTask>,
    pub(super) generator_tasks: HashMap<NodeUnitRef, GeneratorTask>,
    pub(super) reingestor_tasks: HashMap<NodeRef, Vec<ReingestorTask>>,
    /// Placement-derived tasks grouped by the scheduled node whose assignment owns them, so a
    /// reassignment can replace one node's replication runtime without disturbing its siblings.
    pub(super) placement_tasks: HashMap<NodeUnitRef, PlacementTasks>,
    /// The task maintaining each locally owned unit of a materialized relay, keyed by that unit.
    pub(super) relay_state_tasks: BTreeMap<RelayUnitRef, RelayStateTask>,
    /// The buffer-and-fan-out task of every relay unit this cluster node owns: a relay without
    /// partitions has one, and a partitioned relay one for each partition this node owns.
    pub(super) relay_owner_tasks: BTreeMap<RelayUnitRef, RelayOwnerTask>,
    pub(super) tasks: Vec<JoinHandle<()>>,
}

/// One unit of one relay of a domain execution: the key its owner and state tasks run under.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct RelayUnitRef {
    pub(super) relay: RelayName,
    pub(super) unit: Unit,
}

impl RelayUnitRef {
    pub(super) fn new(relay: RelayName, unit: Unit) -> Self {
        Self { relay, unit }
    }

    /// Every unit of `relay`, as one contiguous range of an ordered map keyed by relay unit.
    fn units_of(relay: &RelayName) -> std::ops::RangeInclusive<Self> {
        Self::new(relay.clone(), Unit::SINGLE)
            ..=Self::new(
                relay.clone(),
                Unit::try_instance(Unit::MAX_INSTANCE_INDEX)
                    .assured("the maximum execution-unit index is representable"),
            )
    }
}

impl DomainExecution {
    /// The units of `relay` whose owner task this execution runs, in unit order.
    pub(super) fn relay_owner_units(&self, relay: &RelayName) -> impl Iterator<Item = Unit> {
        self.relay_owner_tasks
            .range(RelayUnitRef::units_of(relay))
            .map(|(owned, _)| owned.unit)
    }

    /// Keeps every record that fails in an emitter from now on from that emitter's error arms, so
    /// the emitter's answer to the teardown counts it.
    pub(super) fn keep_emitter_failures(&self) {
        for emitter_task in self.emitter_tasks.values() {
            emitter_task.cut_report.keep_failures();
        }
    }

    /// Stops every reingestor of this execution from resuming parked `REQUIRED WAIT` batches once
    /// a stop's teardown or a node's save is about to record what it cuts.
    pub(super) fn freeze_reingestor_required_waits(&self) {
        for tasks in self.reingestor_tasks.values() {
            for task in tasks {
                task.freeze_required_waits();
            }
        }
    }

    /// Removes the owner task of every unit of `relay` this execution runs, in unit order.
    pub(super) fn take_relay_owner_tasks(&mut self, relay: &RelayName) -> Vec<RelayOwnerTask> {
        let units = self
            .relay_owner_tasks
            .range(RelayUnitRef::units_of(relay))
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let mut tasks = Vec::with_capacity(units.len());
        for key in units {
            if let Some(task) = self.relay_owner_tasks.remove(&key) {
                tasks.push(task);
            }
        }
        tasks
    }

    /// Removes the state task of every unit of `relay` this execution runs, in unit order.
    pub(super) fn take_relay_state_tasks(&mut self, relay: &RelayName) -> Vec<RelayStateTask> {
        let units = self
            .relay_state_tasks
            .range(RelayUnitRef::units_of(relay))
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let mut tasks = Vec::with_capacity(units.len());
        for key in units {
            if let Some(task) = self.relay_state_tasks.remove(&key) {
                tasks.push(task);
            }
        }
        tasks
    }
}

impl std::ops::Deref for DomainExecution {
    type Target = DomainRoutingSnapshot;

    fn deref(&self) -> &Self::Target {
        &self.routing
    }
}

impl std::ops::DerefMut for DomainExecution {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.routing
    }
}

#[derive(Debug)]
pub(crate) struct LookupRuntime {
    pub(super) plan: LookupResourcePlan,
    pub(super) schema: Arc<CompiledSchema>,
    pub(super) batch: Arc<RuntimeRecordBatch>,
    pub(super) entries: Arc<HashMap<String, usize>>,
    pub(super) metrics: MessageMetricsHandle,
    _held: HeldBytes,
}

impl LookupRuntime {
    pub(super) fn new(
        executor: &Executor,
        plan: LookupResourcePlan,
        schema: Arc<CompiledSchema>,
        batch: RuntimeRecordBatch,
        entries: HashMap<String, usize>,
        metrics: MessageMetricsHandle,
    ) -> Self {
        let mut backings = ArrowBackings::default();
        backings.include_batch(batch.batch());
        backings.claim(&HeldArrowPool::of(executor));
        // Arrow owns the total's claims. The lookup's guard owns just its state line.
        let held = super::state_memory::line(executor).hold_shared(backings.bytes());
        Self {
            plan,
            schema,
            batch: Arc::new(batch),
            entries: Arc::new(entries),
            metrics,
            _held: held,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct ObservedDomainTick {
    pub(super) generation: u64,
    pub(super) tick_id: u64,
    pub(super) logical_boundary: Timestamp,
    pub(super) authority_utc: Timestamp,
}

#[derive(Debug)]
pub(super) struct RuntimeDomainState {
    pub(super) config: DomainConfig,
    pub(super) status: nervix_models::DomainStatus,
    pub(super) start_version: u64,
    pub(super) last_start: nervix_models::DomainStartPoint,
    /// The committed paced mapping of the installed generation; absent while it has none.
    pub(super) mapping: Option<nervix_models::DomainClockState>,
    pub(super) clock_authority: DomainClockAuthority,
    /// The committed runtime revision whose lifecycle this entry holds. Graph installation and
    /// the domain clock owner each install only a newer revision's lifecycle, so whichever
    /// finishes second never restores what the other superseded.
    pub(super) lifecycle_revision: u64,
    pub(super) clock: DomainClockLifecycle,
    pub(super) progress: watch::Sender<Option<ObservedDomainTick>>,
    /// The committed runtime revision at which the present stop began, while the domain is
    /// stopping.
    pub(super) stopping_began_at: Option<u64>,
    /// How this node tears the domain down for the stop that just ended it, while that stop's
    /// report is not committed.
    pub(super) stop_teardown: Option<super::domain_stop::StopTeardown>,
    /// Whether an enforced stop ended the domain, for as long as the domain stays stopped. A node
    /// that first learns of the stop after its report was committed reads it here too.
    pub(super) stop_enforced: bool,
    /// Announces each execution revision of the domain this node installs, to the waits that read
    /// what the installed revision commits for them, such as the partitions of a unit. It holds
    /// one value, how many revisions it announced, so a burst of installations wakes a waiter once.
    pub(super) installed_revisions: watch::Sender<u64>,
    /// The turn this node's processor units take to offer a key they hold outside its partition, so
    /// that one offer of the domain is under way here at a time.
    pub(super) partition_offer_turn: super::partition_key_offers::PartitionOfferTurn,
}

impl RuntimeDomainState {
    /// The state of `domain` this lifecycle was installed from, without its labels and its stop.
    #[cfg(test)]
    pub(in crate::runtime) fn committed_state(&self, domain: &DomainName) -> DomainState {
        DomainState {
            id: domain.clone(),
            config: self.config.clone(),
            labels: nervix_models::EntityLabels::default(),
            status: self.status.clone(),
            start_version: self.start_version,
            last_start: self.last_start.clone(),
            clock: self.mapping.clone(),
            stop: None,
        }
    }

    /// Whether this installed lifecycle is the committed `state` in everything but the authority
    /// fence.
    fn holds_lifecycle_of(&self, state: &DomainState) -> bool {
        self.config == state.config
            && self.status == state.status
            && self.start_version == state.start_version
            && self.last_start == state.last_start
            && self.mapping == state.clock
            && self.stopping_began_at == Self::stopping_began_at(state)
    }

    fn stopping_began_at(state: &DomainState) -> Option<u64> {
        match &state.stop {
            Some(nervix_models::DomainStop::Stopping(stopping)) => Some(stopping.began_at_revision),
            Some(nervix_models::DomainStop::Ended(_)) | None => None,
        }
    }
}

/// Whether every domain clock a node holds is the committed one of a runtime revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommittedClockInstallation {
    /// Every committed domain clock, authority fence included, is installed on this node.
    Complete,
    /// A domain's generation, status, configuration, start point or mapping changed, or a domain
    /// was added or removed, and only graph installation installs that change.
    AwaitingGraphInstallation,
}

impl Runtime {
    /// Resolves the stable publication handle for a domain. Data-plane tasks call this once when
    /// they are created and retain a `DomainRoutingCache`. Fresh request collectors, lifecycle
    /// and observability callers select it through the immutable domain publication.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    pub(crate) fn domain_routing(&self, domain: &DomainName) -> Option<SharedDomainRouting> {
        self.inner.domain_routings.get(domain)
    }

    pub(super) fn stage_domain_routing(
        &self,
        domain: &DomainName,
        snapshot: DomainRoutingSnapshot,
    ) -> DomainRouting {
        match self.domain_routing(domain) {
            Some(published) => DomainRouting::with_publisher(snapshot, published),
            None => DomainRouting::new(snapshot),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "intake and branch owners retain a cache of the domain routing publication"
        )
    )]
    pub(crate) fn domain_routing_cache(&self, domain: &DomainName) -> Option<DomainRoutingCache> {
        self.domain_routing(domain).map(DomainRoutingCache::new)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "remote materialized readers subscribe to domain lifecycle changes so a stop \
                      ends retries on an unreachable owner"
        )
    )]
    pub(crate) fn subscribe_domain_state(&self) -> watch::Receiver<u64> {
        self.inner.domain_status_changed.subscribe()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "remote materialized readers subscribe to installed routing revisions so a \
                      move away from an unreachable owner ends the stale retry without locking \
                      RuntimeInner::domains"
        )
    )]
    pub(super) fn subscribe_installed_routing_revisions(&self) -> watch::Receiver<u64> {
        self.inner.installed_routing_revisions.subscribe()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "remote materialized readers read published domain lifecycle status without \
                      locking RuntimeInner::domains"
        )
    )]
    pub(super) fn published_domain_status(
        &self,
        domain: &DomainName,
    ) -> Option<nervix_models::DomainStatus> {
        self.inner.domain_statuses.get(domain)
    }

    /// Waits until this node has installed the cluster's committed domains since it started.
    ///
    /// Until then the node holds no domain, so a domain it lacks may still be one the cluster has,
    /// as right after a restart. From then on, a domain the node lacks is one the committed state
    /// it installed does not hold.
    pub(crate) async fn committed_domains_installed(&self) {
        let mut installations = self.inner.domain_status_changed.subscribe();
        let installed = installations
            .wait_for(|installations| *installations > 0)
            .await;
        installed.assured("the runtime holds the sender of its own domain installations");
    }

    pub(crate) fn has_domain_clock_authority(
        &self,
        domain: &DomainName,
        generation: u64,
        authority: &DomainClockAuthority,
    ) -> bool {
        self.inner.domains.get(domain).is_some_and(|state| {
            !matches!(state.status, nervix_models::DomainStatus::Stopped)
                && state.start_version == generation
                && state.clock_authority == *authority
        })
    }

    /// Installs `domains` as a committed revision would, each with the same assigned test clock
    /// authority, for tests of the runtime and of the edges that observe it.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(crate) fn sync_domains(&self, domains: &BTreeMap<DomainName, DomainState>) {
        let authority = DomainClockAuthority::assigned(
            nervix_models::DomainClockAuthorityRevision::INITIAL,
            nervix_models::ClusterNodeIdentity::new(
                ClusterNodeName::parse("test-clock-authority")
                    .assured("the fixed test authority name satisfies the name grammar"),
                nervix_models::ClusterNodeIncarnation::new(1),
            ),
        );
        let authorities = domains
            .keys()
            .map(|domain| (domain.clone(), authority.clone()))
            .collect::<BTreeMap<_, _>>();
        let revision = self.next_test_lifecycle_revision();
        self.sync_committed_domains(revision, domains, &authorities);
    }

    /// The committed revision a test installation stands for: newer than every lifecycle this
    /// runtime holds, as each revision a node installs is newer than the ones it installed before.
    #[cfg(any(test, feature = "benchmarks"))]
    fn next_test_lifecycle_revision(&self) -> u64 {
        let newest = self
            .inner
            .domains
            .iter()
            .map(|entry| entry.lifecycle_revision)
            .max();
        let Some(newest) = newest else {
            return 1;
        };
        newest
            .checked_add(1)
            .assured("a test installs far fewer than u64::MAX revisions")
    }

    /// Installs the committed domain lifecycles of runtime `revision`, as graph installation does
    /// before it installs that revision's work.
    ///
    /// A domain whose lifecycle this node holds from a newer committed revision keeps it: the
    /// domain clock owner installs a reassigned authority fence ahead of graph installation, which
    /// may still be applying an older revision.
    pub(super) fn sync_committed_domains(
        &self,
        revision: u64,
        domains: &BTreeMap<DomainName, DomainState>,
        authorities: &BTreeMap<DomainName, DomainClockAuthority>,
    ) {
        let mut removed_domains = Vec::new();
        for domain in self
            .inner
            .domains
            .iter()
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>()
        {
            if domains.contains_key(&domain) {
                continue;
            }
            // A newer committed revision still holds a domain whose lifecycle comes from it.
            let Some((_, removed)) = self
                .inner
                .domains
                .remove_if(&domain, |_, state| state.lifecycle_revision < revision)
            else {
                continue;
            };
            removed_domains.push(domain.clone());
            removed.clock.mark_missing();
            self.inner.domain_routings.remove(&domain);
            self.inner.domain_instantiation_errors.remove(&domain);
            self.inner.in_flight_by_domain.remove(&domain);
            self.inner
                .frozen_ownership_handoff_entities
                .retain(|key, _| key.entity.domain != domain);
            self.inner
                .in_flight_by_ingestor
                .retain(|key, _| key.entity.domain != domain);
            self.inner.generator_activity_by_domain.remove(&domain);
            if let Some((_, force_flush)) = self.inner.force_flush_by_domain.remove(&domain) {
                force_flush.close();
            }
        }

        // Domains whose clock says something else of where they stop, whose client emitters look at
        // it again once the loop has released every domain entry.
        let mut stopping_changed = std::collections::BTreeSet::new();
        let mut updated_statuses = Vec::new();
        for (domain, state) in domains {
            let authority = authorities
                .get(domain)
                .cloned()
                .unwrap_or_else(DomainClockAuthority::initial);
            let mut entry = self.inner.domains.entry(domain.clone()).or_insert_with(|| {
                let clock = DomainClockLifecycle::new(domain.clone());
                // A saving node marks every clock it already holds. A clock it creates afterwards
                // reads the mark here, while its entry is not yet visible to that pass.
                clock.mark_node_saving(self.inner.node_save.borrow().stopping_of(domain));
                clock.synchronize_at_revision(revision, state, &authority);
                RuntimeDomainState {
                    config: state.config.clone(),
                    status: state.status.clone(),
                    start_version: state.start_version,
                    last_start: state.last_start.clone(),
                    mapping: state.clock.clone(),
                    clock_authority: authority.clone(),
                    lifecycle_revision: revision,
                    clock,
                    progress: watch::channel(None).0,
                    stopping_began_at: RuntimeDomainState::stopping_began_at(state),
                    stop_teardown: super::domain_stop::StopTeardown::of(state),
                    stop_enforced: super::domain_stop::StopTeardown::was_enforced(state),
                    installed_revisions: watch::channel(0).0,
                    partition_offer_turn: Default::default(),
                }
            });
            if entry.lifecycle_revision > revision {
                continue;
            }
            let generation_changed = entry.start_version != state.start_version;
            let stopped_before = entry.clock.stopping();
            entry.config = state.config.clone();
            entry.status = state.status.clone();
            entry.start_version = state.start_version;
            entry.last_start = state.last_start.clone();
            entry.mapping = state.clock.clone();
            entry.clock_authority = authority.clone();
            entry.lifecycle_revision = revision;
            entry.stopping_began_at = RuntimeDomainState::stopping_began_at(state);
            // A branch ends on its own once its clock stops, so how the stop ended is installed
            // before the clock.
            entry.stop_teardown = super::domain_stop::StopTeardown::of(state);
            entry.stop_enforced = super::domain_stop::StopTeardown::was_enforced(state);
            entry
                .clock
                .synchronize_at_revision(revision, state, &authority);
            if entry.clock.stopping() != stopped_before {
                stopping_changed.insert(domain.clone());
            }
            if generation_changed || matches!(state.status, nervix_models::DomainStatus::Stopped) {
                entry.progress.send_replace(None);
            }
            if generation_changed {
                self.forget_stop_ledger(domain, state.start_version);
            }
            updated_statuses.push((domain.clone(), state.status.clone()));
        }
        self.inner
            .domain_statuses
            .apply_revision(revision, &removed_domains, &updated_statuses);
        if !stopping_changed.is_empty() {
            for endpoint in self.inner.client_emitters.iter() {
                if stopping_changed.contains(&endpoint.key().domain) {
                    endpoint.observe_domain_lifecycle();
                }
            }
        }
        self.inner.domain_status_changed.send_modify(|version| {
            *version = version
                .checked_add(1)
                .assured("a node cannot apply 2^64 domain status changes");
        });
    }

    /// Installs the authority fences committed runtime `revision` assigns, ahead of this node's
    /// graph installation of that revision.
    ///
    /// Reassigning an authority keeps the generation and mapping, so the replacement can produce
    /// progress and every receiver can accept it as soon as the reassignment commits, even while
    /// graph installation here waits on a node that left. A domain whose generation, status,
    /// configuration, start point or mapping differs from the committed one, a committed domain
    /// this node does not hold yet, and a domain the revision removed all wait for graph
    /// installation, which installs a revision's lifecycles before its work.
    pub(crate) fn install_committed_clock_authorities(
        &self,
        revision: u64,
        domains: &BTreeMap<DomainName, DomainState>,
        authorities: &BTreeMap<DomainName, DomainClockAuthority>,
    ) -> CommittedClockInstallation {
        let mut installation = CommittedClockInstallation::Complete;
        let mut fences_changed = false;
        for (domain, state) in domains {
            let Some(mut entry) = self.inner.domains.get_mut(domain) else {
                installation = CommittedClockInstallation::AwaitingGraphInstallation;
                continue;
            };
            if entry.lifecycle_revision >= revision {
                continue;
            }
            if !entry.holds_lifecycle_of(state) {
                installation = CommittedClockInstallation::AwaitingGraphInstallation;
                continue;
            }
            let authority = authorities
                .get(domain)
                .cloned()
                .unwrap_or_else(DomainClockAuthority::initial);
            let authority_changed = entry.clock_authority != authority;
            if authority_changed {
                entry.clock_authority = authority.clone();
                fences_changed = true;
            }
            if authority_changed || entry.clock.stop_units_rest().is_some() {
                entry
                    .clock
                    .synchronize_at_revision(revision, state, &authority);
            }
            entry.lifecycle_revision = revision;
        }
        let removed_domain_installed = self
            .inner
            .domains
            .iter()
            .any(|entry| !domains.contains_key(entry.key()));
        if removed_domain_installed {
            installation = CommittedClockInstallation::AwaitingGraphInstallation;
        }
        if fences_changed {
            self.inner.domain_status_changed.send_modify(|version| {
                *version = version
                    .checked_add(1)
                    .assured("a node cannot apply 2^64 domain status changes");
            });
        }
        installation
    }

    /// Whether this node has installed `unit` of `domain` where and as `placed` says the committed
    /// state has it, so that what it keeps of the unit is the unit's state and not a copy from
    /// before the unit moved.
    pub(crate) fn has_installed_unit(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        placed: &ScheduledUnit,
    ) -> bool {
        let Some(execution) = self.inner.executions.get(domain) else {
            return false;
        };
        let Some(node) = execution.revision.nodes.get(&unit.node) else {
            return false;
        };
        match node.units.get(&unit.unit) {
            Some(installed) => installed.is_placed_as(placed),
            None => false,
        }
    }

    /// Whether `domain` is stopped on this node. Its execution runs nothing then, and what the node
    /// last stored is all there is of its state.
    pub(super) fn has_stopped_execution(&self, domain: &DomainName) -> bool {
        self.inner
            .executions
            .get(domain)
            .is_some_and(|execution| execution.passive_only)
    }

    /// Announces that this node installed a new execution revision of `domain`, to every wait that
    /// reads what the installed revision commits for it. Each place that installs a revision calls
    /// it once the revision is installed, never while it holds the domain's execution.
    pub(super) fn announce_installed_revision(&self, domain: &DomainName) {
        let Some(state) = self.inner.domains.get(domain) else {
            // A domain whose lifecycle this node does not hold has no unit, so nothing waits on it.
            return;
        };
        state.installed_revisions.send_modify(|announced| {
            *announced = announced
                .checked_add(1)
                .assured("a node installs fewer than 2^64 revisions of one domain");
        });
        drop(state);
        self.inner
            .installed_routing_revisions
            .send_modify(|announced| {
                *announced = announced
                    .checked_add(1)
                    .assured("a node installs fewer than 2^64 revisions");
            });
    }

    /// The announcements of the execution revisions of `domain` this node installs, absent while
    /// the node holds no lifecycle of the domain. A waiter subscribes before it reads what the
    /// installed revision commits for it.
    pub(super) fn installed_revisions(&self, domain: &DomainName) -> Option<watch::Receiver<u64>> {
        let state = self.inner.domains.get(domain)?;
        Some(state.installed_revisions.subscribe())
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn rebuild_domain_execution(
        &self,
        domain: &DomainName,
        revision: Option<Arc<ExecutionRevision>>,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        if let Some(existing) = self.withdraw_domain_execution(domain, revision.as_deref(), None) {
            self.stop_domain_execution(domain, existing, self.emitter_finish_deadline())
                .await;
        }

        let Some(revision) = revision else {
            self.withdraw_undeclared_relay_subscriptions(domain, |_| false);
            return Ok(());
        };
        let stopped = self
            .inner
            .domains
            .get(domain)
            .is_some_and(|state| matches!(state.status, nervix_models::DomainStatus::Stopped));
        if stopped || !self.inner.domains.contains_key(domain) {
            return Ok(());
        }
        let domain_clock = self
            .bind_domain_clock(domain)
            .change_context(ExecutionBuildError::BindDomainClock)
            .change_context_lazy(build)?;
        self.install_state_identities_from_unplaced_revision(domain, &revision);
        let (shutdown_tx, _) = watch::channel(false);
        let mut relay_builders = HashMap::new();
        let mut relay_parametrizations = HashMap::new();
        let mut relay_schemas = HashMap::new();
        let mut materialized_stream_specs = HashMap::new();
        let mut materialized_stream_owner_nodes = HashMap::new();
        let mut lookup_specs = Vec::new();
        let mut emitter_specs = Vec::new();
        let mut reingestor_inputs = Vec::new();
        let tasks = Vec::new();
        let mut node_tasks = HashMap::new();
        let mut emitter_tasks = HashMap::new();
        let mut generator_tasks = HashMap::new();
        let parametrized_specs = &revision.processors;
        let activation_plan = &revision.activation;
        let resource_plans = &revision.resources;
        let udf_executor = self
            .compile_domain_udfs(domain, resource_plans.udfs.clone())
            .await
            .change_context(ExecutionBuildError::CompileUdfs)
            .change_context_lazy(build)?;
        let entrypoints = &revision.entrypoints;
        let emitter_plans = &revision.emitters;
        let ActivatedDomainSurfaces {
            codecs,
            signaling_protocols,
            endpoint_routes,
        } = self
            .activate_domain_surfaces(domain, activation_plan)
            .await?;

        for relay in activation_plan.relays.values() {
            let partitioning = RelayPartitioning::of(Some(&relay.parametrization));
            let fanout = self
                .relay_boundary_fanout_with_capacity(
                    domain,
                    &relay.name,
                    relay.capacity,
                    RelaySubscriptionDefinition::new(
                        relay.schema.clone(),
                        relay.parametrization.clone(),
                    ),
                )
                .await;
            relay_builders.insert(
                relay.name.clone(),
                RelayBoundaryBuilder {
                    fanout,
                    attached_runtime_consumer_count: 0,
                    detached_runtime_consumer_count: 0,
                    unit_runtime_consumer_counts: BTreeMap::new(),
                    partitioning,
                    remote_runtime_consumers: Vec::new(),
                },
            );
            relay_parametrizations.insert(relay.name.clone(), relay.parametrization.clone());
            relay_schemas.insert(relay.name.clone(), relay.schema.clone());
            if relay.materialized {
                materialized_stream_specs.insert(
                    relay.name.clone(),
                    RuntimeMaterializedRelaySpec::new(
                        relay.schema.arrow_schema(),
                        relay.schema.vm_sensitivity(),
                        relay.parametrization.clone(),
                    ),
                );
                materialized_stream_owner_nodes
                    .insert(relay.name.clone(), RelayOwnerRoutes::default());
            }
        }

        for lookup in resource_plans.lookups.values() {
            let Some(codec) = codecs.get(&lookup.codec).cloned() else {
                return Err(Report::new(ExecutionBuildError::MissingLookupCodec {
                    lookup: lookup.name.clone(),
                    codec: lookup.codec.clone(),
                })
                .change_context(build()));
            };
            let runtime = self
                .load_lookup_runtime(lookup.clone(), codec)
                .await
                .change_context_lazy(|| ExecutionBuildError::LoadLookup {
                    lookup: lookup.name.clone(),
                })
                .change_context_lazy(build)?;
            lookup_specs.push((lookup.name.clone(), Arc::new(runtime)));
        }

        for emitter in emitter_plans.emitters() {
            let units = emitter
                .units
                .units()
                .verified("the plan's units were checked against the emitter's schedule");
            for unit in units {
                if emitter.is_idle(unit) {
                    continue;
                }
                let mut inputs = Vec::new();
                for input in &emitter.inputs {
                    let Some(relay) = relay_builders.get_mut(&input.relay) else {
                        return Err(Report::new(ExecutionBuildError::MissingInputRelay {
                            node: NodeRef::new(ModelKind::Emitter, ModelName::from(&emitter.name)),
                            relay: input.relay.clone(),
                        })
                        .change_context(build()));
                    };
                    match emitter.input_units(unit, input) {
                        crate::emitter_execution_plan::EmitterInputUnits::WholeRelay => {
                            inputs.push(super::emitter_supervision::EmitterInput {
                                relay: input.relay.clone(),
                                relay_unit: None,
                                fan_in: relay.runtime_consumer_fan_in_for_mode(emitter.mode),
                            });
                        }
                        crate::emitter_execution_plan::EmitterInputUnits::Units(relay_units) => {
                            for relay_unit in relay_units {
                                inputs.push(super::emitter_supervision::EmitterInput {
                                    relay: input.relay.clone(),
                                    relay_unit: Some(relay_unit),
                                    fan_in: relay
                                        .runtime_consumer_fan_in_for_unit(emitter.mode, relay_unit),
                                });
                            }
                        }
                    }
                }
                emitter_specs.push((emitter.as_ref().clone(), unit, inputs));
            }
        }
        for plan in entrypoints.reingestors() {
            for input in &plan.inputs {
                let relay = relay_builders.get_mut(&input.relay).verified(
                    "the entrypoint plan resolved every input relay against the activation plan \
                     these relay boundaries were built from",
                );
                reingestor_inputs.push(PlannedReingestorInput {
                    plan: plan.clone(),
                    input: input.clone(),
                    consumer: ReingestorInputConsumer::Registered(
                        relay.runtime_consumer_fan_in_for_mode(plan.mode),
                    ),
                });
            }
        }

        let mut processor_input_specs = Vec::new();
        for node_spec in &parametrized_specs.processors {
            let identity = NodeRef::new(node_spec.spec.kind, node_spec.spec.processor.clone());
            let node = revision
                .nodes
                .get(&identity)
                .verified("processor plans and execution nodes come from one revision");
            for unit in node.units.keys().copied() {
                let mut inputs = Vec::new();
                for input_relay in &node_spec.spec.input_relays {
                    let Some(relay) = relay_builders.get_mut(input_relay) else {
                        return Err(Report::new(ExecutionBuildError::MissingInputRelay {
                            node: NodeRef::new(
                                node_spec.spec.kind,
                                node_spec.spec.processor.clone(),
                            ),
                            relay: input_relay.clone(),
                        })
                        .change_context(build()));
                    };
                    inputs.push((
                        input_relay.clone(),
                        relay.runtime_consumer_fan_in_for_unit(node_spec.spec.mode, unit),
                    ));
                }
                processor_input_specs.push((NodeUnitRef::new(identity.clone(), unit), inputs));
            }
        }

        let relay_services = relay_builders
            .into_iter()
            .map(|(identifier, relay)| {
                (
                    identifier,
                    Arc::new(
                        RelayBoundaryServices::new(
                            relay.fanout,
                            relay.attached_runtime_consumer_count,
                            relay.detached_runtime_consumer_count,
                            relay.remote_runtime_consumers,
                            None,
                            relay.partitioning,
                            self.domain_ack_root_tracker(domain),
                        )
                        .with_unit_runtime_consumer_counts(relay.unit_runtime_consumer_counts)
                        .with_domain_clock(domain_clock.clone()),
                    ),
                )
            })
            .collect::<HashMap<_, _>>();
        // An unplaced graph owns every unit of every relay on this node.
        let mut relay_owner_tasks = BTreeMap::new();
        for (relay, services) in &relay_services {
            let parametrizer = relay_parametrizations
                .get(relay)
                .and_then(|parametrization| parametrization.parametrizer().cloned());
            for unit in services.partitioning.units() {
                let task = self
                    .spawn_relay_owner_task(
                        domain,
                        relay,
                        unit,
                        services.clone(),
                        parametrizer.clone(),
                    )
                    .change_context_lazy(build)?;
                relay_owner_tasks.insert(RelayUnitRef::new(relay.clone(), unit), task);
            }
        }

        let lookup_runtimes = lookup_specs.iter().cloned().collect::<HashMap<_, _>>();
        let previous_processor_plans = HashMap::default();
        let processor_plans = bind_published_processor_plans(
            &parametrized_specs.processors,
            ProcessorPlanBindingContext {
                runtime: self,
                domain,
                local_node_id: None,
                relay_schemas: &relay_schemas,
                relay_services: &relay_services,
                relay_parametrizations: &relay_parametrizations,
                materialized_stream_specs: &materialized_stream_specs,
                lookups: &lookup_runtimes,
                udfs: Some(&udf_executor),
                nodes: &revision.nodes,
                unit: None,
                previous: &previous_processor_plans,
            },
        )
        .await
        .change_context(ExecutionBuildError::BindProcessorPlans)
        .change_context_lazy(build)?;
        let message_errors = MessageErrorCounters::resolve(&self.inner.metrics, domain, &revision);
        let state_changes = StateChangeCounters::resolve(&self.inner.metrics, domain, &revision);
        let error_arms = Arc::new(
            BoundErrorArms::bind(
                revision.message_errors.clone(),
                MessageErrorRouteBindingContext {
                    immediate_minimum: self.data_plane_settings().immediate_flush_minimum(),
                    vm_settings: self.inner.vm_settings,
                    counters: &message_errors,
                    relay_services: &relay_services,
                    materialized_stream_specs: &materialized_stream_specs,
                    lookups: &lookup_runtimes,
                    udfs: &udf_executor,
                },
            )
            .change_context(ExecutionBuildError::BindMessageErrorRoutes)
            .change_context_lazy(build)?,
        );

        for (entity, inputs) in processor_input_specs {
            let template = processor_plans
                .get(&entity)
                .verified("the published plan binder returns every planned processor")
                .template
                .as_ref()
                .clone();
            let course = self.starting_unit_course(domain, entity.node.kind);
            node_tasks.insert(
                entity,
                spawn_processor_node_runtime(
                    ProcessorRuntimeContext::on_course(self.clone(), domain.clone(), course),
                    &shutdown_tx,
                    template,
                    inputs,
                    self.inner.branch_expiration_scan_interval,
                ),
            );
        }

        let execution_build_deps = ExecutionBuildDeps {
            vm_settings: self.inner.vm_settings,
            domain,
            relay_schemas: &relay_schemas,
            relay_parametrizations: &relay_parametrizations,
            materialized_relay_specs: &materialized_stream_specs,
            lookups: &lookup_runtimes,
            udfs: Some(&udf_executor),
        };

        for generator in resource_plans.generators.values() {
            let mut units = generator.assignment.units_executing_on(None).peekable();
            let Some(first) = units.peek().copied() else {
                continue;
            };
            let mut prepared = Some(
                GeneratorTaskSpec::bind(
                    domain,
                    generator,
                    first,
                    &relay_services,
                    &udf_executor,
                    self.inner.vm_settings,
                )
                .change_context_lazy(build)?,
            );
            while let Some(unit) = units.next() {
                let mut spec = if units.peek().is_some() {
                    prepared
                        .as_ref()
                        .verified("the prepared programs are moved only into the final unit")
                        .clone()
                } else {
                    prepared
                        .take()
                        .verified("the final unit consumes the prepared programs once")
                };
                spec.unit = unit;
                let entity =
                    NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &generator.name), unit);
                generator_tasks.insert(
                    entity,
                    self.spawn_generator_task(domain, &shutdown_tx, spec)
                        .change_context_lazy(build)?,
                );
            }
        }

        for (emitter, unit, inputs) in emitter_specs {
            let entity = NodeRef {
                kind: ModelKind::Emitter,
                identifier: ModelName::from(&emitter.name),
            };
            let deps = self
                .emitter_task_deps(execution_build_deps, &emitter)
                .change_context_lazy(build)?;
            let task = self
                .spawn_emitter_task(
                    EmitterTaskBuildDeps {
                        domain,
                        shutdown_tx: &shutdown_tx,
                        codecs: &codecs,
                        endpoint_routes: &endpoint_routes,
                        deps,
                    },
                    emitter,
                    unit,
                    inputs,
                )
                .change_context_lazy(build)?;
            emitter_tasks.insert(NodeUnitRef::new(entity, unit), task);
        }

        let ReingestorRuntimes {
            parametrized_entrypoints,
            tasks: reingestor_tasks,
        } = self
            .start_reingestor_runtimes(
                execution_build_deps,
                &shutdown_tx,
                RelayRuntimeHandles {
                    services: &relay_services,
                },
                reingestor_inputs,
            )
            .change_context(ExecutionBuildError::StartReingestors)
            .change_context_lazy(build)?;

        let start_version = match self.inner.domains.get(domain) {
            Some(state) => state.start_version,
            None => 0,
        };
        self.install_domain_execution(
            domain,
            DomainExecution {
                mqtt_ingestor_clients: HashMap::default(),
                revision,
                start_version,
                domain_clock,
                shutdown: shutdown_tx,
                routing: self.stage_domain_routing(
                    domain,
                    DomainRoutingSnapshot {
                        passive_only: false,
                        error_arms,
                        message_errors,
                        state_changes,
                        relay_schemas,
                        relay_services,
                        lookups: lookup_runtimes,
                        udfs: udf_executor,
                        relay_parametrizations,
                        materialized_stream_reads: self.materialized_relay_publications(
                            domain,
                            &materialized_stream_specs,
                            &materialized_stream_owner_nodes,
                        ),
                        relay_state_epoch: self.relay_state_epoch(domain),
                        materialized_stream_specs,
                        materialized_stream_owner_nodes,
                        // An unplaced graph has no committed schedule, so no partition epoch.
                        relay_transitions: HashMap::default(),
                        codecs,
                        signaling_protocols,
                        processor_plans,
                    },
                ),
                parametrized_entrypoints,
                endpoint_routes,
                node_tasks,
                units_run_on_since: None,
                units_rest_since: self
                    .domain_clock_lifecycle(domain)
                    .ok()
                    .and_then(|clock| clock.stop_units_rest()),
                emitter_tasks,
                generator_tasks,
                reingestor_tasks,
                placement_tasks: HashMap::default(),
                relay_state_tasks: BTreeMap::default(),
                relay_owner_tasks,
                tasks,
            },
        );

        Ok(())
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "domain_routing_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::BTreeMap;

    use nervix_models::{
        AckMode, ClusterNodeIdentity, ClusterNodeIncarnation, CodecWireFormat, CreateCodec,
        CreateEndpoint, CreateGenerator, CreateLookup, CreateParametrizer, CreateReingestor,
        CreateRelay, CreateSchema, CreateSignalingProtocol, CreateVhost, CreateWireSchema,
        DomainClockState, DomainConfig, DomainPace, DomainState, DomainStatus, DomainTick,
        DomainTimeRate, ErrorArms, FlushPolicy, JsonType, MaterializedRelayState, Model,
        NodeParametrization, ParseAsType, ProcessorInputs, ProcessorOutput, ProcessorOutputs,
        RelayParametrization, RouteParametrization, SchemaField, SchemaFingerprint,
        SignalingProtocolOnConnect, SignalingWireFormat, Timestamp, WireSchemaField,
    };
    use nonzero_ext::nonzero;

    use super::*;
    use crate::{registry::HostnameTransfers, runtime::domain_clock::DomainClockAccessError};

    #[test]
    fn routing_cache_observes_only_complete_published_revisions() {
        let relay = named::<RelayName>("state");
        let first_owner = named::<ClusterNodeName>("node-a");
        let second_owner = named::<ClusterNodeName>("node-b");
        let mut routing = DomainRouting::new(DomainRoutingSnapshot {
            passive_only: false,
            materialized_stream_owner_nodes: [(
                relay.clone(),
                RelayOwnerRoutes::new(BTreeMap::from([(Unit::SINGLE, first_owner.clone())])),
            )]
            .into_iter()
            .collect(),
            ..DomainRoutingSnapshot::default()
        });
        let mut cache = DomainRoutingCache::new(routing.shared());
        let first_revision = cache.load().clone();

        routing.passive_only = true;
        routing.materialized_stream_owner_nodes.insert(
            relay.clone(),
            RelayOwnerRoutes::new(BTreeMap::from([(Unit::SINGLE, second_owner.clone())])),
        );

        let staged_revision = cache.load().clone();
        assert!(StdArc::ptr_eq(&first_revision, &staged_revision));
        assert!(!staged_revision.passive_only);
        assert_eq!(
            staged_revision
                .materialized_stream_owner_nodes
                .get(&relay)
                .and_then(|owners| owners.owner_of(Unit::SINGLE)),
            Some(&first_owner)
        );

        routing.publish();

        let second_revision = cache.load().clone();
        assert!(!StdArc::ptr_eq(&first_revision, &second_revision));
        assert!(second_revision.passive_only);
        assert_eq!(
            second_revision
                .materialized_stream_owner_nodes
                .get(&relay)
                .and_then(|owners| owners.owner_of(Unit::SINGLE)),
            Some(&second_owner)
        );
    }

    #[test]
    fn committed_domains_are_installed_once_the_first_committed_state_is_applied() {
        use futures_util::FutureExt as _;

        let runtime = Runtime::new();
        let mut installed = std::pin::pin!(runtime.committed_domains_installed());
        assert!(
            (&mut installed).now_or_never().is_none(),
            "a node that has installed nothing waits"
        );
        runtime.sync_committed_domains(1, &BTreeMap::new(), &BTreeMap::new());
        assert!(
            installed.now_or_never().is_some(),
            "installing the committed state releases the wait, even when it holds no domain"
        );
    }

    fn installed_paced_generation() -> DomainState {
        let mut state = paced_domain_state("paced");
        state.start_version = 1;
        state.clock = Some(DomainClockState::new(
            Timestamp::now(),
            Timestamp::from_unix_nanos(0),
            DomainTimeRate::ONE,
        ));
        state
    }

    fn replacement_of(lost: &DomainClockAuthority) -> DomainClockAuthority {
        lost.checked_reassign(Some(ClusterNodeIdentity::new(
            named::<ClusterNodeName>("replacement"),
            ClusterNodeIncarnation::new(1),
        )))
        .assured("the fixture authority revision is far below its bound")
    }

    #[test]
    fn a_reassigned_authority_installs_ahead_of_graph_installation_and_stays_installed() {
        let runtime = Runtime::new();
        let clock_domain = domain("paced");
        let domains = BTreeMap::from([(clock_domain.clone(), installed_paced_generation())]);
        let lost = test_domain_clock_authority();
        let replacement = replacement_of(&lost);
        let lost_authorities = BTreeMap::from([(clock_domain.clone(), lost.clone())]);
        runtime.sync_committed_domains(1, &domains, &lost_authorities);

        let installation = runtime.install_committed_clock_authorities(
            3,
            &domains,
            &BTreeMap::from([(clock_domain.clone(), replacement.clone())]),
        );

        assert_eq!(installation, CommittedClockInstallation::Complete);
        assert!(runtime.has_domain_clock_authority(&clock_domain, 1, &replacement));
        // A graph installation of an older revision neither restores the superseded authority nor
        // removes a domain the newer revision holds.
        runtime.sync_committed_domains(2, &domains, &lost_authorities);
        assert!(runtime.has_domain_clock_authority(&clock_domain, 1, &replacement));
        runtime.sync_committed_domains(2, &BTreeMap::new(), &BTreeMap::new());
        assert!(runtime.has_domain_clock_authority(&clock_domain, 1, &replacement));
        // A newer graph installation replaces it as usual.
        runtime.sync_committed_domains(4, &domains, &lost_authorities);
        assert!(runtime.has_domain_clock_authority(&clock_domain, 1, &lost));
    }

    #[test]
    fn lifecycle_changes_beside_a_reassignment_wait_for_graph_installation() {
        let runtime = Runtime::new();
        let clock_domain = domain("paced");
        let installed = installed_paced_generation();
        let lost = test_domain_clock_authority();
        let replacement = replacement_of(&lost);
        let replacements = BTreeMap::from([(clock_domain.clone(), replacement.clone())]);
        runtime.sync_committed_domains(
            1,
            &BTreeMap::from([(clock_domain.clone(), installed.clone())]),
            &BTreeMap::from([(clock_domain.clone(), lost.clone())]),
        );

        // A new generation is installed with the graph that executes under it.
        let mut restarted = installed.clone();
        restarted.start_version = 2;
        let installation = runtime.install_committed_clock_authorities(
            2,
            &BTreeMap::from([(clock_domain.clone(), restarted)]),
            &replacements,
        );
        assert_eq!(
            installation,
            CommittedClockInstallation::AwaitingGraphInstallation
        );
        assert!(runtime.has_domain_clock_authority(&clock_domain, 1, &lost));

        // So is a domain this node does not hold yet, while the domain it holds still takes its
        // replacement fence.
        let added = domain("added");
        let with_added = BTreeMap::from([
            (clock_domain.clone(), installed.clone()),
            (added.clone(), paced_domain_state("added")),
        ]);
        let installation =
            runtime.install_committed_clock_authorities(3, &with_added, &replacements);
        assert_eq!(
            installation,
            CommittedClockInstallation::AwaitingGraphInstallation
        );
        assert!(runtime.has_domain_clock_authority(&clock_domain, 1, &replacement));

        // And so is the removal of a domain it holds.
        let installation =
            runtime.install_committed_clock_authorities(4, &BTreeMap::new(), &BTreeMap::new());
        assert_eq!(
            installation,
            CommittedClockInstallation::AwaitingGraphInstallation
        );
        assert!(runtime.has_domain_clock_authority(&clock_domain, 1, &replacement));
    }

    #[test]
    fn sync_domains_stops_ingestion_when_paced_domain_stops() {
        let runtime = Runtime::new();
        let mut domains = BTreeMap::new();
        domains.insert(domain("paced"), paced_domain_state("paced"));
        runtime.sync_domains(&domains);
        runtime
            .handle_domain_tick(
                &domain("paced"),
                &DomainTick {
                    tick_id: 1,
                    logical_timestamp: Timestamp::from_unix_nanos(0),
                    wall_clock: Timestamp::from_unix_nanos(10_000_000_000),
                    period: "1s"
                        .parse()
                        .assured("one second is a positive fixture cadence"),
                },
            )
            .expect("the fixture domain exists");

        domains.insert(
            domain("paced"),
            DomainState {
                labels: nervix_models::EntityLabels::default(),
                id: domain("paced"),
                config: DomainConfig {
                    pace: DomainPace::Paced {
                        period: "1s"
                            .parse()
                            .assured("one second is a positive fixture cadence"),
                        skew: "250ms"
                            .parse()
                            .assured("250 milliseconds fits the fixture skew representation"),
                    },
                },
                status: DomainStatus::Stopped,
                start_version: 0,
                last_start: nervix_models::DomainStartPoint::Resume,
                clock: None,
                stop: None,
            },
        );
        runtime.sync_domains(&domains);

        assert!(
            runtime
                .ingestion_time(&domain("paced"), &named("ing"))
                .is_err()
        );
    }

    #[test]
    fn sync_domains_preserves_clock_state_and_ingestion_time_while_paused() {
        let runtime = Runtime::new();
        let mut running = paced_domain_state("paced");
        running.start_version = 1;
        running.clock = Some(DomainClockState::new(
            Timestamp::now(),
            Timestamp::from_unix_nanos(0),
            DomainTimeRate::ONE,
        ));
        let mut domains = BTreeMap::new();
        domains.insert(domain("paced"), running.clone());
        runtime.sync_domains(&domains);
        runtime
            .handle_domain_tick(
                &domain("paced"),
                &DomainTick {
                    tick_id: 1,
                    logical_timestamp: Timestamp::from_unix_nanos(0),
                    wall_clock: Timestamp::from_unix_nanos(10_000_000_000),
                    period: "1s"
                        .parse()
                        .assured("one second is a positive fixture cadence"),
                },
            )
            .expect("the fixture domain exists");
        let before_pause = runtime
            .ingestion_time(&domain("paced"), &named("ing"))
            .assured("the running domain gives its ingestors their ingestion time")
            .now();

        // An alteration pause commits no mapping of its own and keeps the running generation.
        let mut paused = running;
        paused.status = DomainStatus::Paused;
        paused.clock = None;
        domains.insert(domain("paced"), paused);
        runtime.sync_domains(&domains);

        assert_eq!(
            runtime
                .inner
                .domains
                .get(&domain("paced"))
                .expect("domain should remain")
                .progress
                .borrow()
                .as_ref()
                .map(|progress| progress.tick_id),
            Some(1)
        );
        // A pause holds new intake through the ingestors' quiesce; the work they admitted before
        // it still takes its ingestion time, which goes on from where it was.
        let during_pause = runtime
            .ingestion_time(&domain("paced"), &named("ing"))
            .assured("a paused domain gives the work its ingestors admitted its ingestion time")
            .now();
        assert!(
            during_pause >= before_pause,
            "the ingestion time during the pause, {during_pause:?}, went back from the time \
             before it, {before_pause:?}"
        );
    }

    #[test]
    fn sync_domains_installs_the_committed_generation_before_execution_binds() {
        let runtime = Runtime::new();
        let clock_domain = domain("paced");
        let logical_origin = "2000-01-01T00:00:00Z"
            .parse::<Timestamp>()
            .expect("fixture timestamp is valid");
        let mapping = DomainClockState::new(Timestamp::now(), logical_origin, DomainTimeRate::ONE);
        let mut state = paced_domain_state("paced");
        state.start_version = 9;
        state.clock = Some(mapping);

        runtime.sync_domains(&BTreeMap::from([(clock_domain.clone(), state)]));
        let snapshot = runtime
            .bind_domain_clock(&clock_domain)
            .and_then(|clock| clock.snapshot())
            .expect("the replicated mapping must be installed before execution");

        assert_eq!(snapshot.generation(), 9);
        assert!(
            snapshot.now()
                < "2001-01-01T00:00:00Z"
                    .parse::<Timestamp>()
                    .expect("fixture timestamp is valid")
        );
    }

    #[nervix_primitives::test]
    async fn execution_rejects_an_uninstalled_paced_clock() {
        let runtime = Runtime::new();
        let clock_domain = domain("paced");
        runtime.sync_domains(&BTreeMap::from([(
            clock_domain.clone(),
            paced_domain_state("paced"),
        )]));
        let schedule = ScheduledDomain::new(clock_domain.clone(), Vec::new(), Vec::new());

        let result = runtime
            .build_passive_execution_from_schedule(&clock_domain, &schedule)
            .await;

        let Err(report) = result else {
            panic!("execution must reject a paced domain without an installed mapping");
        };
        let RuntimeError::BuildDomainExecution { domain } = report.current_context() else {
            panic!("clock binding must report the failed domain execution");
        };
        assert_eq!(domain, &clock_domain);
        assert!(
            matches!(
                report.downcast_ref::<ExecutionBuildError>(),
                Some(ExecutionBuildError::BindDomainClock)
            ),
            "{report:?}"
        );
        assert!(
            format!("{report:#}").contains("not installed"),
            "unexpected error: {report:#}"
        );
    }

    #[nervix_primitives::test]
    async fn execution_rejects_a_mapping_without_a_committed_authority() {
        let runtime = Runtime::new();
        let clock_domain = domain("paced");
        let mut state = paced_domain_state("paced");
        state.start_version = 3;
        state.clock = Some(DomainClockState::new(
            Timestamp::now(),
            Timestamp::from_unix_nanos(0),
            DomainTimeRate::ONE,
        ));
        runtime.sync_committed_domains(
            1,
            &BTreeMap::from([(clock_domain.clone(), state)]),
            &BTreeMap::new(),
        );
        let schedule = ScheduledDomain::new(clock_domain.clone(), Vec::new(), Vec::new());

        let result = runtime
            .build_passive_execution_from_schedule(&clock_domain, &schedule)
            .await;

        let Err(report) = result else {
            panic!("execution must reject a paced clock without its committed authority");
        };
        let RuntimeError::BuildDomainExecution { domain } = report.current_context() else {
            panic!("clock binding must report the failed domain execution");
        };
        assert_eq!(domain, &clock_domain);
        assert!(
            matches!(
                report.downcast_ref::<ExecutionBuildError>(),
                Some(ExecutionBuildError::BindDomainClock)
            ),
            "{report:?}"
        );
        assert!(
            format!("{report:#}").contains("not installed"),
            "unexpected error: {report:#}"
        );
    }

    #[nervix_primitives::test]
    async fn passive_execution_keeps_a_stopped_clock_unreadable() {
        let runtime = Runtime::new();
        let clock_domain = domain("stopped");
        let mut stopped = unpaced_domain_state(clock_domain.as_str());
        stopped.status = DomainStatus::Stopped;
        runtime.sync_domains(&BTreeMap::from([(clock_domain.clone(), stopped)]));
        let schedule = ScheduledDomain::new(clock_domain.clone(), Vec::new(), Vec::new());

        let execution = runtime
            .build_passive_execution_from_schedule(&clock_domain, &schedule)
            .await
            .expect("stopped domains retain passive model execution");
        let error = execution
            .domain_clock
            .snapshot()
            .expect_err("passive execution must not make a stopped clock readable");

        assert!(execution.passive_only);
        assert!(matches!(
            error.current_context(),
            DomainClockAccessError::Stopped { domain, generation: 0 }
                if domain == &clock_domain
        ));
    }

    #[nervix_primitives::test]
    async fn passive_execution_installs_planned_surfaces_without_admitting_endpoint_traffic() {
        let runtime = Runtime::new();
        let domain = domain("stopped_surfaces");
        let mut stopped = unpaced_domain_state(domain.as_str());
        stopped.status = DomainStatus::Stopped;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), stopped)]));
        let schedule = ScheduledDomain::new(
            domain.clone(),
            vec![
                scheduled_model(Model::Schema(CreateSchema {
                    labels: Default::default(),
                    name: named("payload"),
                    fields: vec![SchemaField {
                        name: named("value"),
                        ty: ParseAsType::String,
                        optional: false,
                        sensitive: false,
                    }],
                })),
                scheduled_model(Model::WireJsonSchema(CreateWireSchema {
                    labels: Default::default(),
                    name: named("payload_wire"),
                    strictness: Default::default(),
                    fields: vec![WireSchemaField {
                        name: named("value"),
                        ty: JsonType::String,
                        optional: false,
                    }],
                })),
                scheduled_model(Model::Codec(CreateCodec {
                    labels: Default::default(),
                    name: named("payload_codec"),
                    wire_format: CodecWireFormat::Json {
                        wire_schema: named("payload_wire"),
                    },
                    schema: named("payload"),
                    encoding_rules: Vec::new(),
                })),
                scheduled_model(Model::Relay(CreateRelay {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("events"),
                    schema: named("payload"),
                    buffer: nonzero!(7usize),
                    parametrization: RelayParametrization::unparametrized(),
                    materialized_state: Some(MaterializedRelayState::LastByTimestamp),
                })),
                scheduled_model(Model::Vhost(CreateVhost {
                    labels: Default::default(),
                    name: named("edge"),
                    hostnames: vec!["EVENTS.EXAMPLE.COM".to_string()],
                    tls: None,
                })),
                scheduled_model(Model::SignalingProtocol(CreateSignalingProtocol {
                    labels: Default::default(),
                    name: named("handshake"),
                    format: SignalingWireFormat::Json,
                    on_connect: SignalingProtocolOnConnect {
                        accept_data: true,
                        steps: Vec::new(),
                        fail_matchers: Vec::new(),
                        timeout: "1s".to_string(),
                    },
                })),
                scheduled_model(Model::Endpoint(CreateEndpoint {
                    labels: Default::default(),
                    name: named("receive"),
                    on_vhost: named("edge"),
                    path: "/ingest".to_string(),
                    kind: nervix_models::EndpointKind::Websockets {
                        signaling_protocol: Some(named("handshake")),
                    },
                })),
            ],
            Vec::new(),
        );

        let execution = runtime
            .build_passive_execution_from_schedule(&domain, &schedule)
            .await
            .expect("a stopped domain can install its planned surfaces");
        assert!(execution.passive_only);
        assert!(execution.codecs.contains_key("payload_codec"));
        assert!(execution.relay_schemas.contains_key("events"));
        assert!(execution.materialized_stream_specs.contains_key("events"));
        assert!(execution.materialized_stream_reads.contains_key("events"));
        assert!(
            execution
                .signaling_protocols
                .installed(&named("handshake"))
                .is_some()
        );
        assert_eq!(
            execution.endpoint_routes["receive"].hostnames,
            vec!["events.example.com".to_string()]
        );
        let nothing_passes = HostnameTransfers::default();
        runtime.inner.executions.insert(domain.clone(), execution);
        runtime.publish_installed_routes(&nothing_passes);
        assert!(
            runtime
                .resolve_endpoint("events.example.com", "/ingest")
                .into_route()
                .is_none()
        );

        runtime
            .inner
            .executions
            .get_mut(&domain)
            .assured("the execution was just installed")
            .routing
            .passive_only = false;
        runtime.publish_installed_routes(&nothing_passes);
        assert!(
            runtime
                .resolve_endpoint("events.example.com", "/ingest")
                .into_route()
                .is_some()
        );
        let (_, mut execution) = runtime
            .inner
            .executions
            .remove(&domain)
            .assured("the execution was just installed");
        execution.routing.deactivate();
        runtime.publish_installed_routes(&nothing_passes);
        assert!(
            runtime
                .resolve_endpoint("events.example.com", "/ingest")
                .into_route()
                .is_none()
        );
    }

    fn tenant_schema(name: &str) -> CreateSchema {
        CreateSchema {
            labels: Default::default(),
            name: named(name),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        }
    }

    fn tenant_relay(name: &str, parametrization: RelayParametrization) -> Model {
        Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(name),
            schema: named("payload"),
            buffer: nonzero!(4usize),
            parametrization,
            materialized_state: None,
        })
    }

    /// A reingestor copying `incoming` into `outgoing`, whose route leaves its records unparametrized.
    fn repartitioning_reingestor() -> Model {
        Model::Reingestor(CreateReingestor {
            labels: Default::default(),
            memory_request: None,
            name: named("repartition"),
            from: ProcessorInputs::single(named("incoming")),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("outgoing")))
                .with_flush_policy(FlushPolicy::Immediate)
                .with_parametrization(RouteParametrization::Unparametrized),
            mode: AckMode::Attached,
            materialized_state: Vec::new(),
            filter_where: None,
            error_arms: nervix_models::ErrorArms::NONE,
        })
    }

    #[nervix_primitives::test]
    async fn a_graph_build_starts_each_planned_reingestor_input() {
        let runtime = Runtime::new();
        let domain = domain("graph_reingestor");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let models = [
            Model::Schema(tenant_schema("payload")),
            tenant_relay("incoming", RelayParametrization::unparametrized()),
            tenant_relay("outgoing", RelayParametrization::unparametrized()),
            repartitioning_reingestor(),
        ];
        let graph = ActiveGraph::from_scheduled_models(&ScheduledDomain::new(
            domain.clone(),
            models.into_iter().map(scheduled_model),
            Vec::new(),
        ))
        .assured("two relays and the reingestor between them form a graph");

        runtime
            .rebuild_domain_execution(
                &domain,
                Some(
                    ExecutionRevision::from_graph(&domain, &graph)
                        .assured("the fixture graph has complete execution plans"),
                ),
            )
            .await
            .assured("a valid graph builds its domain execution");

        {
            let execution = runtime
                .inner
                .executions
                .get(&domain)
                .assured("the build installs the execution");
            let repartition = named::<ModelName>("repartition");
            assert!(
                execution
                    .revision
                    .entrypoints
                    .reingestor(&named("repartition"))
                    .is_some()
            );
            assert_eq!(execution.parametrized_entrypoints[&repartition].len(), 1);
            assert_eq!(
                execution.reingestor_tasks[&NodeRef::new(ModelKind::Reingestor, repartition)].len(),
                1
            );
        }
        runtime
            .rebuild_domain_execution(&domain, None)
            .await
            .assured("removing the graph stops the execution");
        assert!(!runtime.inner.executions.contains_key(&domain));
    }

    #[nervix_primitives::test]
    async fn an_unplaced_graph_binds_a_generator_from_its_materialized_source_plan() {
        let runtime = Runtime::new();
        let domain = domain("graph_generator");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let Model::Relay(mut source) =
            tenant_relay("notifications", RelayParametrization::unparametrized())
        else {
            unreachable!("the relay fixture returns a relay");
        };
        source.materialized_state = Some(MaterializedRelayState::LastByTimestamp);
        let generator = Model::Generator(CreateGenerator {
            labels: Default::default(),
            memory_request: None,
            name: named("synth"),
            materialized_relay: source.name.clone(),
            parametrized_by: NodeParametrization::unparametrized(),
            each: "100ms".parse().assured("the fixture cadence is positive"),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput {
                relay: named("generated"),
                construction: nervix_plexus::parse_route_construction(
                    "SET tenant = relay_state.notifications.tenant",
                )
                .assured("the fixture route is valid Plexus"),
                flush_policy: Some(FlushPolicy::Immediate),
                error_arms: ErrorArms::NONE,
                parametrization: None,
            }]),
        });
        let graph = ActiveGraph::from_scheduled_models(&ScheduledDomain::new(
            domain.clone(),
            [
                Model::Schema(tenant_schema("payload")),
                Model::Relay(source),
                tenant_relay("generated", RelayParametrization::unparametrized()),
                generator,
            ]
            .into_iter()
            .map(scheduled_model),
            Vec::new(),
        ))
        .assured("the generator references the materialized source and output relay");

        runtime
            .rebuild_domain_execution(
                &domain,
                Some(
                    ExecutionRevision::from_graph(&domain, &graph)
                        .assured("the fixture graph has complete execution plans"),
                ),
            )
            .await
            .assured("the generator route binds from its planned source and output schemas");
        let execution = runtime
            .inner
            .executions
            .get(&domain)
            .assured("the running domain has an execution");
        assert!(execution.generator_tasks.contains_key(&NodeUnitRef::new(
            NodeRef::new(ModelKind::Generator, named::<GeneratorName>("synth")),
            Unit::SINGLE
        )));
        drop(execution);
        runtime
            .rebuild_domain_execution(&domain, None)
            .await
            .assured("removing the graph stops its generator task");
    }

    #[nervix_primitives::test]
    async fn an_unplaced_lookup_graph_reports_a_missing_resource_store_before_activation() {
        let runtime = Runtime::new();
        let domain = domain("graph_lookup");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let graph = ActiveGraph::from_scheduled_models(&ScheduledDomain::new(
            domain.clone(),
            [
                Model::Schema(tenant_schema("payload")),
                Model::WireJsonSchema(CreateWireSchema {
                    labels: Default::default(),
                    name: named("payload_wire"),
                    strictness: Default::default(),
                    fields: vec![WireSchemaField {
                        name: named("tenant"),
                        ty: JsonType::String,
                        optional: false,
                    }],
                }),
                Model::Codec(CreateCodec {
                    labels: Default::default(),
                    name: named("payload_codec"),
                    wire_format: CodecWireFormat::Json {
                        wire_schema: named("payload_wire"),
                    },
                    schema: named("payload"),
                    encoding_rules: Vec::new(),
                }),
                Model::Lookup(CreateLookup {
                    labels: Default::default(),
                    name: named("tenants"),
                    key_field: named("tenant"),
                    resource: named("tenant_bundle"),
                    resource_version: 3,
                    path: "tenants.jsonl".to_string(),
                    decode_using_codec: named("payload_codec"),
                }),
            ]
            .into_iter()
            .map(scheduled_model),
            Vec::new(),
        ))
        .assured("the lookup codec and key are declared");

        let error = runtime
            .rebuild_domain_execution(
                &domain,
                Some(
                    ExecutionRevision::from_graph(&domain, &graph)
                        .assured("the fixture graph has complete execution plans"),
                ),
            )
            .await
            .expect_err("a lookup cannot load before its resource store is attached");
        assert!(
            matches!(
                error.downcast_ref::<ExecutionBuildError>(),
                Some(ExecutionBuildError::LoadLookup { lookup }) if lookup.as_str() == "tenants"
            ),
            "{error:?}"
        );
        assert!(
            format!("{error:#}").contains("resource store is not attached"),
            "{error:#}"
        );
        assert!(!runtime.inner.executions.contains_key(&domain));
    }

    #[nervix_primitives::test]
    async fn a_build_rejects_a_route_its_relay_is_not_parametrized_for() {
        let domain = domain("branch_mismatch");
        let parametrized = NodeSchedule::new(
            tenant_relay(
                "outgoing",
                RelayParametrization::parametrized_by(named("by_tenant")),
            ),
            SchemaFingerprint::from_digest([1; 32]),
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
            named("by_tenant"),
            tenant_schema("tenant_key"),
            nervix_models::ResolvedParametrizerPartitions::ONE,
        )));
        let schedule = ScheduledDomain::new(
            domain.clone(),
            vec![
                scheduled_model(Model::Schema(tenant_schema("payload"))),
                scheduled_model(Model::Schema(tenant_schema("tenant_key"))),
                scheduled_model(Model::Parametrizer(CreateParametrizer {
                    labels: Default::default(),
                    name: named("by_tenant"),
                    schema: named("tenant_key"),
                    ttl: "5m".to_string(),
                    partitions: nervix_models::ParametrizerPartitions::ONE,
                    max_branches: nonzero_ext::nonzero!(1024u64),
                })),
                scheduled_model(tenant_relay(
                    "incoming",
                    RelayParametrization::unparametrized(),
                )),
                parametrized,
                scheduled_model(repartitioning_reingestor()),
            ],
            Vec::new(),
        );

        let error = ExecutionRevision::from_scheduled(&schedule)
            .err()
            .assured("an unparametrized route to a parametrized relay does not plan");

        assert!(matches!(
            error.current_context(),
            crate::registry::ExecutionRevisionError::Entrypoints { domain: failed }
                if failed == &domain
        ));
        assert!(format!("{error:#}").contains("outgoing"));
    }
}
