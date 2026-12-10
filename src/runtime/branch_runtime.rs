//! Ingestor branch lifecycle and branch execution lanes.
//!
//! Layer: data plane.
//!
//! - **Owns.** Route batching, branch instantiation, branch-local FIFO dispatch, and
//!   branch TTL and capacity eviction.
//! - **Depends on.** Validated branch templates, relay boundaries, processors, execution
//!   admission, domain force-flush generations, node quiesce accounting, and runtime state
//!   persistence.
//! - **Must not know.** Plexus text, control-plane transactions, consensus, or connector protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "branch task construction and teardown retain the branch state; admitted \
                  processing declares its own contract"
    )
)]

use error_stack::ResultExt as _;

use super::*;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "branch tasks accept one pending handoff before applying backpressure"
    )
)]
const BRANCH_HANDOFF_CAPACITY: usize = 1;

/// How a parametrized route of an ingestor or a reingestor ends when its owner stops it.
///
/// A route has no time limit of its own: only the operation that stops it does. A planned stop
/// finishes the work in the route's hands however long that takes, and only an enforced operation
/// ends it at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RouteStop {
    /// The route takes its remaining input, waits for every branch's dispatch in hand and every
    /// one queued behind it, then writes its final branch snapshot and removes its branches.
    Finish,
    /// An enforced operation ends the route at once: the delivery of every branch ends, every
    /// batch the route still holds or has not taken yet is refused with a reason, and the route
    /// still writes its final branch snapshot and removes its branches.
    Now,
}

/// Why an enforced stop refuses a batch its parametrized route held or had not taken yet.
pub(super) const ENFORCED_ROUTE_STOP: &str =
    "an enforced stop ended the parametrized route before it delivered this batch";

async fn wait_for_enforced_route_stop(
    receiver: &mut Option<&mut watch::Receiver<Option<RouteStop>>>,
) {
    let Some(receiver) = receiver.as_deref_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        if *receiver.borrow_and_update() == Some(RouteStop::Now) {
            return;
        }
        if receiver.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn wait_for_entrypoint_branch_table_change(receiver: &mut Option<watch::Receiver<u64>>) {
    match receiver {
        Some(receiver) => {
            if receiver.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
        None => std::future::pending::<()>().await,
    }
}

/// Every way a parametrized entrypoint fails to take one input into the branch it belongs to,
/// before the input's routes buffer it. The ingestor or reingestor names itself when it reports
/// the failure, and the acknowledgements of the input fail with it.
#[derive(Debug, thiserror::Error)]
pub(super) enum BranchEntrypointError {
    #[error("could not read the domain time of accepted input")]
    AcceptedInputClock,
    #[error("failed to instantiate the branch runtime ({branch})")]
    Instantiate { branch: BranchScope },
    #[error("the branch dispatch task failed ({branch})")]
    DispatchTask { branch: BranchScope },
    #[error("failed to prepare the route input")]
    PrepareRouteInput,
    #[error("failed to prepare an output branch batch")]
    PrepareBranchBatch,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "branch lanes retain the branch while consuming admitted input and scheduled \
                  ticks"
    )
)]
pub(super) struct BranchRuntime {
    pub(super) key: Option<BranchKey>,
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) routing: Option<DomainRoutingCache>,
    pub(super) routing_snapshot: Option<StdArc<DomainRoutingSnapshot>>,
    pub(super) domain_clock: DomainClock,
    pub(super) owner: NodeUnitRef,
    pub(super) root_relay: RelayName,
    pub(super) general_error_policy: GeneralErrorPolicy,
    pub(super) relays: HashMap<RelayName, ConcreteRelayRuntime>,
    pub(super) materialized_states: HashMap<RelayName, MaterializedRelayStateOriginator>,
    pub(super) relay_state_epoch: Option<u64>,
    pub(super) processors: HashMap<ModelName, RelayProcessorNode>,
    pub(super) metrics: BranchRuntimeMetrics,
    /// The node's installed remote acknowledgement timing, kept from the branch's creation. Work the
    /// branch holds reads its committed alive interval here once it waits.
    pub(super) remote_ack_timing: SharedRemoteAckTiming,
}

pub(super) struct BranchRuntimeMetrics {
    pub(super) source_dirty: BranchMetricsMark,
    pub(super) processor_dirty: HashMap<ModelName, BranchMetricsMark>,
    pub(super) source: BatchMetricsHandle,
    pub(super) source_input: Option<MessageMetricsHandle>,
    pub(super) processor_inputs: HashMap<ModelName, HashMap<RelayName, NodeInputMetricsHandle>>,
    pub(super) processor_outputs: HashMap<ModelName, HashMap<RelayName, BatchMetricsHandle>>,
}

#[derive(Debug)]
pub(super) struct PendingMaterializedBatch {
    pub(super) input_relay: RelayName,
    pub(super) batch: Option<RelayRecordBatch>,
    pub(super) required_wait: Option<AckParkGuard>,
}

pub(super) struct MaterializedBatchWaitContext<'a> {
    pub(super) shutdown_rx: &'a mut watch::Receiver<bool>,
    /// The waiting task's own stop, apart from its domain's shutdown, when it has one. A wait for
    /// required state ends on it as it ends on the shutdown.
    pub(super) stop: Option<&'a CancellationToken>,
    pub(super) wait_for_required_state: bool,
    pub(super) quiesce_work: Option<&'a mut NodeQuiesceWorkGuard>,
}

/// The per-domain handles one batch's materialized-dependency resolution reads.
///
/// Every task that resolves dependencies per batch — emitter, reingestor and branch — binds these
/// once when it starts, so resolution borrows what its caller already holds instead of resolving
/// the domain's routing and clock again for every batch.
pub(super) struct MaterializedDomainHandles<'a> {
    pub(super) routing: &'a mut DomainRoutingCache,
    pub(super) domain_clock: &'a DomainClock,
    pub(super) domain: &'a DomainName,
}

/// A message taken from its processor's `REQUIRED WAIT` queue to be re-evaluated, still holding
/// the park that keeps its acknowledgement out of drains and ownership handoffs.
pub(super) struct ParkedMaterializedBatch {
    pub(super) input_relay: RelayName,
    pub(super) batch: RelayRecordBatch,
    pub(super) required_wait: AckParkGuard,
}

impl PendingMaterializedBatch {
    pub(super) fn new(input_relay: RelayName, batch: RelayRecordBatch) -> Self {
        let required_wait = AckParkGuard::new(batch.acks.iter());
        Self::parked_again(input_relay, batch, required_wait)
    }

    /// Queues `batch` with `required_wait`, the park it already holds, so a message that waits
    /// again keeps its acknowledgement parked from one wait to the next.
    pub(super) fn parked_again(
        input_relay: RelayName,
        batch: RelayRecordBatch,
        required_wait: AckParkGuard,
    ) -> Self {
        Self {
            input_relay,
            batch: Some(batch),
            required_wait: Some(required_wait),
        }
    }

    /// Takes the message out of the queue to be re-evaluated, keeping its park.
    pub(super) fn into_parked(mut self) -> ParkedMaterializedBatch {
        let batch = self
            .batch
            .take()
            .assured("the pending entry holds its batch from construction until this take");
        let required_wait = self
            .required_wait
            .take()
            .assured("the pending entry holds its park from construction until this take");
        ParkedMaterializedBatch {
            input_relay: self.input_relay.clone(),
            batch,
            required_wait,
        }
    }
}

impl Drop for PendingMaterializedBatch {
    fn drop(&mut self) {
        if let Some(batch) = &self.batch {
            let reason = format!(
                "node stopped while waiting for required materialized state at relay '{}'",
                self.input_relay
            );
            for ack in &batch.acks {
                ack.no_ack(reason.clone());
            }
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "branch lanes retain the branch while consuming admitted input and scheduled \
                  ticks"
    )
)]
pub(super) struct BranchExecutionRuntime {
    pub(super) domain: DomainName,
    pub(super) ingestor: IngestorName,
    pub(super) sender: mpsc::Sender<EntrypointInput>,
    pub(super) checkpoints:
        mpsc::Sender<oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>>,
    /// How the branch lifecycle task is asked to end; `None` while it runs.
    stop: watch::Sender<Option<RouteStop>>,
    pub(super) task: nervix_primitives::sync::blocking::Mutex<Option<JoinHandle<()>>>,
}

pub(super) struct IngestorRouteRuntime {
    pub(super) sender: mpsc::Sender<EntrypointInput>,
    /// How the route task is asked to end; `None` while it runs.
    stop: watch::Sender<Option<RouteStop>>,
    pub(super) task: nervix_primitives::sync::blocking::Mutex<Option<JoinHandle<()>>>,
    pub(super) branch_runtime: Arc<BranchExecutionRuntime>,
}

pub(super) struct PendingIngestorRouteBatch {
    pub(super) batches: Vec<RelayRecordBatch>,
    pub(super) estimated_bytes: u64,
    pub(super) flush_timer: BranchBufferTimer,
    /// What `batches` carry, in the node's line for route and collect buffers, until the route
    /// flushes them or drops them.
    pub(super) held: super::held_batches::HeldBatches,
}

pub(super) struct IngestorRouteTask {
    pub(super) runtime_handle: Runtime,
    pub(super) domain: DomainName,
    pub(super) ingestor: IngestorName,
    pub(super) template: IngestorRouteTemplate,
    pub(super) branch_sender: mpsc::Sender<EntrypointInput>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
        )
    )]
    pub(super) pending: HashMap<Option<BranchKey>, PendingIngestorRouteBatch>,
    /// Reports the depth of `pending` to this route's owning node, so a drain sees route output
    /// that has left the ingest group but has not yet reached branch execution.
    pub(super) quiesce: OutputBufferQuiesceGauge,
    /// The node's installed remote acknowledgement timing, kept from the route task's start. Input
    /// the route prepares for its branches reads its committed alive interval here once it waits.
    pub(super) remote_ack_timing: SharedRemoteAckTiming,
    /// The node's line for route and collect buffers, resolved when the route task started.
    pub(super) held: super::held_batches::HeldBatchLine,
}

#[derive(Clone, Copy)]
pub(super) struct BranchExecutionDispatchContext<'a> {
    pub(super) runtime_handle: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) ingestor: &'a IngestorName,
    pub(super) template: &'a BranchTemplate,
    pub(super) domain_clock: &'a DomainClock,
    pub(super) enforced_stop: Option<&'a watch::Receiver<Option<RouteStop>>>,
}

struct BranchDispatchCompletion {
    key: Option<BranchKey>,
    admission: BranchAdmission,
    acks: Vec<AckSet>,
    result: Result<Option<Timestamp>, nervix_primitives::task::JoinError>,
}

type PendingBranchDispatch = BoxFuture<'static, BranchDispatchCompletion>;

/// The place of an accepted hand-over in the entry point's order of admissions, against the
/// checkpoint requests the supervisor holds back for the hand-overs admitted before them.
///
/// Every hand-over admitted before a held request carries an admission no later than the
/// request's, and every later one a later admission. The counter advances once per held request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct BranchAdmission(u64);

/// A hand-over the entry point accepted, with its place in the order of admissions.
struct AdmittedBranchDispatch {
    admission: BranchAdmission,
    batch: EntrypointInput,
    /// While the hand-over queues behind its branch's dispatch in hand, which waits for the relay
    /// to take its batch: what it carries, in the node's line for what waits for room.
    waiting: Option<nervix_execution::HeldBytes>,
}

/// A checkpoint request the supervisor holds until the hand-overs admitted before it have left.
struct HeldBranchCheckpoint {
    reply: oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
    /// The latest admission the request waits for.
    admitted_by: BranchAdmission,
    /// How many hand-overs admitted no later than `admitted_by` are still in hand or queued.
    outstanding: usize,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "branch lanes retain the branch while consuming admitted input and scheduled \
                  ticks"
    )
)]
struct BranchDispatchLanes {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
        )
    )]
    active: HashSet<Option<BranchKey>>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
        )
    )]
    queued: HashMap<Option<BranchKey>, VecDeque<AdmittedBranchDispatch>>,
    pending: FuturesUnordered<PendingBranchDispatch>,
    /// The admission the next accepted hand-over takes.
    admission: BranchAdmission,
    /// The one checkpoint request held for the hand-overs admitted before it.
    held_checkpoint: Option<HeldBranchCheckpoint>,
    /// The node's line for batches that wait for room in a relay, resolved when the lanes were
    /// opened.
    waiting: nervix_execution::HeldLine,
}

/// Lanes whose queued hand-overs count in a line no node shows, for a test that opens them alone.
#[cfg(test)]
impl Default for BranchDispatchLanes {
    fn default() -> Self {
        Self::new(
            nervix_execution::HeldMemory::new()
                .line(nervix_models::HeldMemoryHolder::WaitingForRoom),
        )
    }
}

/// What the supervisor does with a checkpoint request it takes.
enum BranchCheckpointRequest {
    /// Nothing admitted before the request is still in hand or queued, so it is answered now.
    AnswerNow(oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>),
    /// The request waits for the hand-overs admitted before it.
    Held,
}

impl BranchDispatchLanes {
    fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Lanes whose queued hand-overs count in `waiting`, the node's line for what waits for room.
    fn new(waiting: nervix_execution::HeldLine) -> Self {
        Self {
            active: HashSet::default(),
            queued: HashMap::default(),
            pending: FuturesUnordered::new(),
            admission: BranchAdmission::default(),
            held_checkpoint: None,
            waiting,
        }
    }

    /// Gives an accepted hand-over its place in the order of admissions.
    fn admit(&self, batch: EntrypointInput) -> AdmittedBranchDispatch {
        AdmittedBranchDispatch {
            admission: self.admission,
            batch,
            waiting: None,
        }
    }

    /// Whether a checkpoint request is held, so the supervisor takes no other one yet.
    fn holds_checkpoint(&self) -> bool {
        self.held_checkpoint.is_some()
    }

    /// Takes a checkpoint request. It is answered now when nothing is in hand or queued, and held
    /// otherwise until every hand-over admitted before it has left, while later admissions take
    /// a later place that the request does not wait for.
    fn request_checkpoint(
        &mut self,
        reply: oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
    ) -> BranchCheckpointRequest {
        debug_assert!(
            self.held_checkpoint.is_none(),
            "the supervisor takes a checkpoint request only while it holds none"
        );
        let mut outstanding = self.pending.len();
        for queued in self.queued.values() {
            outstanding = outstanding
                .checked_add(queued.len())
                .assured("hand-overs in hand and queued are counted in memory that holds them");
        }
        if outstanding == 0 {
            return BranchCheckpointRequest::AnswerNow(reply);
        }
        self.held_checkpoint = Some(HeldBranchCheckpoint {
            reply,
            admitted_by: self.admission,
            outstanding,
        });
        let next = self
            .admission
            .0
            .checked_add(1)
            .assured("the admission advances once per held checkpoint request");
        self.admission = BranchAdmission(next);
        BranchCheckpointRequest::Held
    }

    /// Records that a hand-over left the supervisor: its dispatch completed, or it was refused
    /// before its dispatch started.
    fn release(&mut self, admission: BranchAdmission) {
        Self::release_held(&mut self.held_checkpoint, admission);
    }

    fn release_held(
        held_checkpoint: &mut Option<HeldBranchCheckpoint>,
        admission: BranchAdmission,
    ) {
        let Some(held) = held_checkpoint.as_mut() else {
            return;
        };
        if admission > held.admitted_by {
            return;
        }
        held.outstanding = held
            .outstanding
            .checked_sub(1)
            .verified("the held request counted every hand-over admitted no later than it");
    }

    /// Takes the held checkpoint request once every hand-over admitted before it has left.
    fn take_released_checkpoint(
        &mut self,
    ) -> Option<oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>> {
        let released = self
            .held_checkpoint
            .as_ref()
            .is_some_and(|held| held.outstanding == 0);
        if !released {
            return None;
        }
        let held = self.held_checkpoint.take()?;
        Some(held.reply)
    }

    fn queue(&mut self, key: Option<BranchKey>, mut dispatch: AdmittedBranchDispatch) {
        dispatch.waiting = Some(self.waiting.hold_shared(dispatch.batch.held_bytes()));
        self.queued.entry(key).or_default().push_back(dispatch);
    }

    fn take_next(&mut self, key: &Option<BranchKey>) -> Option<AdmittedBranchDispatch> {
        let queue = self.queued.get_mut(key)?;
        let next = queue.pop_front();
        let empty = queue.is_empty();
        if empty {
            self.queued.remove(key);
        }
        next
    }

    fn reject_queued(&mut self, key: &Option<BranchKey>, reason: &str) {
        let Some(queued) = self.queued.remove(key) else {
            return;
        };
        for dispatch in queued {
            Self::refuse(&mut self.held_checkpoint, dispatch, reason);
        }
    }

    /// Refuses every batch queued behind a branch's dispatch in hand, for every branch.
    fn reject_all_queued(&mut self, reason: &str) {
        for (_, queued) in self.queued.drain() {
            for dispatch in queued {
                Self::refuse(&mut self.held_checkpoint, dispatch, reason);
            }
        }
    }

    /// Refuses a queued hand-over with `reason`, which releases it from a held checkpoint.
    fn refuse(
        held_checkpoint: &mut Option<HeldBranchCheckpoint>,
        dispatch: AdmittedBranchDispatch,
        reason: &str,
    ) {
        for ack in dispatch.batch.acks.iter() {
            ack.no_ack(reason.to_string());
        }
        Self::release_held(held_checkpoint, dispatch.admission);
    }
}

impl BranchRuntime {
    pub(super) fn refresh_domain_routing(&mut self) -> Result<(), Report<DomainRoutingError>> {
        if self.routing.is_none() {
            self.routing = self.runtime.domain_routing_cache(&self.domain);
        }
        let Some(routing) = self.routing.as_mut() else {
            return Err(Report::new(DomainRoutingError::DomainNotInstantiated {
                domain: self.domain.clone(),
            }));
        };
        let current = routing.load();
        let changed = self
            .routing_snapshot
            .as_ref()
            .is_none_or(|snapshot| !StdArc::ptr_eq(snapshot, current));
        if changed {
            self.routing_snapshot = Some(current.clone());
        }
        Ok(())
    }

    pub(super) fn domain_routing(
        &self,
    ) -> Result<&DomainRoutingSnapshot, Report<DomainRoutingError>> {
        self.routing_snapshot.as_deref().ok_or_else(|| {
            Report::new(DomainRoutingError::SnapshotNotResolved {
                domain: self.domain.clone(),
            })
        })
    }

    pub(super) fn relay_schema(
        &self,
        relay: &RelayName,
    ) -> Result<Arc<CompiledSchema>, Report<DomainRoutingError>> {
        relay_schema_for_routing(self.domain_routing()?, &self.domain, relay)
    }

    pub(super) async fn evict(&mut self) {
        for (relay, state) in &mut self.materialized_states {
            if let Err(error) = self
                .runtime
                .delete_materialized_stream_key(state, &self.key)
            {
                warn!(domain = self.domain.as_str(), relay = relay.as_str(),
                    scope = %BranchScope::from(&self.key), error = %format_args!("{error:#}"),
                    "materialized assignment changed during branch eviction");
            }
        }
        self.materialized_states.clear();
        for relay in self.relays.values_mut() {
            relay.retire();
        }
        for processor in self.processors.values_mut() {
            processor.drop_collected_inputs("processor branch was evicted");
            processor.reset_window_state();
            processor.evict_inferencer_state();
            processor.evict_deduplicator_state();
        }
    }

    pub(super) async fn reconcile_materialized_state_membership(&mut self, relay: &RelayName) {
        let current_epoch = match self.domain_routing() {
            Ok(routing) => routing.relay_state_epoch.load(Ordering::Acquire),
            Err(_) => return,
        };
        if self.relay_state_epoch == Some(current_epoch) {
            if self.materialized_states.contains_key(relay) {
                return;
            }
            if self
                .domain_routing()
                .is_ok_and(|routing| !routing.materialized_stream_specs.contains_key(relay))
            {
                return;
            }
        }
        // A schedule publishes its routing before it advances the epoch, so routing read after the
        // epoch is at least as new as the epoch this reconciliation records. The routing the branch
        // read for an earlier batch may predate it.
        self.refresh_domain_routing().discarded(
            "a domain whose routing is not resolved has no materialized relays to reconcile, \
             which reading the routing below reports",
        );
        let (desired_relays, relay_schema, relay_unit) = match self.domain_routing() {
            Ok(routing) => {
                let desired_relays = routing
                    .materialized_stream_specs
                    .keys()
                    .filter(|relay| {
                        !routing
                            .materialized_stream_owner_nodes
                            .get(*relay)
                            .is_some_and(RelayOwnerRoutes::is_placed)
                    })
                    .cloned()
                    .collect::<HashSet<_>>();
                let relay_schema = routing
                    .materialized_stream_specs
                    .get(relay)
                    .map(|spec| spec.schema.clone());
                let relay_unit = routing.relay_partitioning(relay).unit_of(&self.key);
                (desired_relays, relay_schema, Some(relay_unit))
            }
            Err(_) => (HashSet::default(), None, None),
        };
        self.materialized_states
            .retain(|identifier, _| desired_relays.contains(identifier));
        if desired_relays.contains(relay) && !self.materialized_states.contains_key(relay) {
            let Some(schema) = relay_schema else {
                warn!(
                    domain = self.domain.as_str(),
                    relay = relay.as_str(),
                    "failed to reconcile materialized relay without its schema"
                );
                return;
            };
            // The state of this branch belongs to the unit of the relay that owns its key.
            let unit = match relay_unit {
                Some(Ok(unit)) => unit,
                Some(Err(error)) => {
                    warn!(
                        domain = self.domain.as_str(),
                        relay = relay.as_str(),
                        error = %format_args!("{error:#}"),
                        "failed to place the branch-local materialized relay state"
                    );
                    return;
                }
                None => return,
            };
            let placement = match self.runtime.state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                relay,
                unit,
                self.key.clone(),
            ) {
                Ok(placement) => placement,
                Err(error) => {
                    warn!(
                        domain = self.domain.as_str(),
                        relay = relay.as_str(),
                        error = %format_args!("{error:#}"),
                        "failed to place the branch-local materialized relay state"
                    );
                    return;
                }
            };
            if let Err(error) = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "first installation of this branch restores its materialized placement before \
                 publishing the retained state",
                self.runtime
                    .prepare_materialized_stream_restore(&placement, &schema)
            )
            .await
            {
                warn!(
                    domain = self.domain.as_str(),
                    relay = relay.as_str(),
                    error = format!("{error:#}"),
                    "failed to open the persisted branch-local materialized relay snapshot"
                );
                return;
            }
            let mut assignment = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "first installation of this branch binds its materialized placement and retains \
                 the resulting state",
                self.runtime.replicated_materialized_stream_state(
                    placement,
                    schema,
                    None,
                    Vec::new(),
                    None,
                )
            );
            let Some(state) = assignment.originator.take() else {
                warn!(
                    domain = self.domain.as_str(),
                    relay = relay.as_str(),
                    "branch-local materialized relay lacks authoritative state access"
                );
                return;
            };
            self.materialized_states.insert(relay.clone(), state);
        }
        self.relay_state_epoch = Some(current_epoch);
    }

    pub(super) async fn materialize_stream_batch(
        &mut self,
        relay: &RelayName,
        batch: &RelayRecordBatch,
    ) {
        if self
            .domain_routing()
            .ok()
            .and_then(|routing| routing.materialized_stream_owner_nodes.get(relay))
            .is_some_and(RelayOwnerRoutes::is_placed)
        {
            return;
        }
        self.reconcile_materialized_state_membership(relay).await;
        let Some(state) = self.materialized_states.get_mut(relay) else {
            return;
        };
        let messages = match batch.detached().try_into_messages() {
            Ok(messages) => messages,
            Err(error_and_batch) => {
                let error = error_and_batch.error;
                warn!(
                    domain = self.domain.as_str(),
                    relay = relay.as_str(),
                    scope = %BranchScope::from(&self.key),
                    error = %format_args!("{error:#}"),
                    "failed to decode branch-local materialized state batch"
                );
                return;
            }
        };
        let records = messages.into_iter().map(|message| message.record);
        if let Err(error) = self
            .runtime
            .apply_materialized_stream_records(state, &batch.key, records)
            .await
        {
            warn!(
                domain = self.domain.as_str(),
                relay = relay.as_str(),
                scope = %BranchScope::from(&self.key),
                error = %format_args!("{error:#}"),
                "materialized relay assignment changed while applying a branch-local batch"
            );
        }
    }

    /// Whether `processor_id` still holds output it accepted and has not published: input its
    /// collectors hold, or batches its routes buffer. What it holds back until its time, its
    /// partner or further input, and messages waiting on materialized state, are none of it.
    pub(super) fn processor_holds_unpublished_output(&self, processor_id: &ModelName) -> bool {
        let Some(processor) = self.processors.get(processor_id) else {
            return false;
        };
        let collected = processor
            .input_collectors
            .values()
            .any(|collector| collector.pending_len() != 0);
        let routed = processor
            .operation
            .output_routes()
            .routes
            .iter()
            .any(|output| !output.pending.is_empty());
        collected || routed
    }

    /// Releases as done everything the branch of `processor_id` holds, as the drop that destroys
    /// the processor does, and ends the branch's lanes into the relays it published to. Its
    /// materialized state belongs to the relays it reads, which stay.
    pub(super) fn release_processor_held_work_as_done(
        &mut self,
        processor_id: &ModelName,
        released: &mut entity_drop::DiscardedWorkCounts,
    ) {
        if let Some(processor) = self.processors.get_mut(processor_id) {
            processor.release_held_work_as_done(released);
        }
        for relay in self.relays.values_mut() {
            relay.retire();
        }
    }

    pub(super) fn processor_has_pending_materialized(&self, processor_id: &ModelName) -> bool {
        self.processors
            .get(processor_id)
            .is_some_and(|processor| !processor.pending_materialized.is_empty())
    }

    pub(super) fn snapshot_processor_live_state(
        &mut self,
        processor_id: &ModelName,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        let Some(mut processor) = self.processors.remove(processor_id) else {
            return Ok(());
        };
        let result = processor.snapshot_live_state(self);
        self.processors.insert(processor_id.clone(), processor);
        result
    }

    /// Publish `processor_id`'s live state as the last state before this branch stops.
    pub(super) fn publish_final_processor_state(
        &mut self,
        processor_id: &ModelName,
    ) -> error_stack::Result<(), ProcessorLiveStateError> {
        let Some(mut processor) = self.processors.remove(processor_id) else {
            return Ok(());
        };
        let result = processor.publish_final_live_state(self);
        self.processors.insert(processor_id.clone(), processor);
        result
    }

    /// When `processor_id` is a window that continued from a running copy as this branch was
    /// built, the domain time the copy was published at, taken once.
    pub(super) fn take_window_recovery(&mut self, processor_id: &ModelName) -> Option<Timestamp> {
        let processor = self.processors.get_mut(processor_id)?;
        processor.take_window_recovery()
    }

    /// Retries the messages `processor` parked on materialized state. The caller took `processor`,
    /// the processor this branch holds if it holds one, out of this branch for the event and puts it
    /// back once it ends, so an event the caller drops leaves the processor with the caller.
    pub(super) async fn retry_processor_parked(
        &mut self,
        processor: Option<&mut RelayProcessorNode>,
    ) {
        if let Err(error) = self.refresh_domain_routing() {
            warn!(error = %format_args!("{error:#}"), "failed to refresh routing for pending processor work");
            return;
        }
        let Some(processor) = processor else {
            return;
        };
        processor.retry_parked(self).await;
    }

    pub(super) async fn retry_materialized_waiters(&mut self, updated_relay: &RelayName) {
        if let Err(error) = self.refresh_domain_routing() {
            warn!(error = %format_args!("{error:#}"), "failed to refresh routing for materialized-state waiters");
            return;
        }
        let processor_ids = self
            .processors
            .iter()
            .filter(|(_, processor)| {
                processor
                    .materialized_state
                    .iter()
                    .any(|dependency| &dependency.relay == updated_relay)
                    && !processor.pending_materialized.is_empty()
            })
            .map(|(identifier, _)| identifier.clone())
            .collect::<Vec<_>>();
        for processor_id in processor_ids {
            nervix_primitives::task::consume_budget().await;
            let Some(mut processor) = self.processors.remove(&processor_id) else {
                continue;
            };
            processor.retry_parked(self).await;
            self.processors.insert(processor_id, processor);
        }
    }

    fn rebind_input_origin(&mut self, key: &Option<BranchKey>) {
        if BranchKey::same_origin(&self.key, key) {
            return;
        }
        self.key = key.clone();
        for relay in self.relays.values_mut() {
            if relay.key.is_some() {
                relay.rebind_key(key.clone());
            }
        }
    }

    pub(super) async fn dispatch(&mut self, batch: RelayRecordBatch) {
        self.rebind_input_origin(&batch.key);
        if let Err(error) = self.refresh_domain_routing() {
            for ack in &batch.acks {
                ack.no_ack(error.to_string());
            }
            return;
        }
        let root_relay = self.root_relay.clone();
        if let Some(source_input) = &self.metrics.source_input {
            source_input.observe(
                batch.message_count(),
                batch.estimated_bytes(),
                batch.domain_timestamp(),
            );
        }
        self.metrics.source.observe(
            batch.message_count(),
            batch.estimated_bytes(),
            batch.domain_timestamp(),
        );
        self.metrics.source_dirty.mark();
        if self.dispatch_stream(&root_relay, &batch).await.is_err() {
            let error = Report::new(RouteOutputError::Forward { relay: root_relay });
            if self.owner.node.kind == ModelKind::Ingestor {
                self.runtime.handle_general_error_for_acks(
                    &self.domain,
                    &self.owner.node,
                    &self.general_error_policy,
                    batch.acks.iter(),
                    // The entrypoint's own route machinery failed, as a processor's internal error.
                    MessageErrorClass::INTERNAL,
                    &error,
                );
            } else {
                self.runtime.handle_internal_processor_error_for_acks(
                    &self.domain,
                    self.owner.node.kind,
                    &self.owner.node.identifier,
                    &self.general_error_policy,
                    batch.acks.iter(),
                    &error,
                );
            }
            return;
        }
        for ack in batch.acks.iter() {
            ack.ack_success();
        }
    }

    pub(super) fn dispatch_stream<'a>(
        &'a mut self,
        relay: &'a RelayName,
        batch: &'a RelayRecordBatch,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = RelayDispatchResult> + Send + 'a>> {
        Box::pin(async move {
            let Some(runtime_stream) = self.relays.get_mut(relay) else {
                return Err(Box::new(batch.clone()));
            };
            runtime_stream.dispatch_boundary(batch).await?;
            self.materialize_stream_batch(relay, batch).await;
            self.retry_materialized_waiters(relay).await;

            Ok(())
        })
    }

    pub(super) async fn execute_processor_input(
        &mut self,
        processor_id: &ModelName,
        incoming_relay: &RelayName,
        batch: RelayRecordBatch,
    ) {
        let mut processor = self.processors.remove(processor_id);
        self.accept_processor_input(processor_id, processor.as_mut(), incoming_relay, batch)
            .await;
        if let Some(processor) = processor {
            self.processors.insert(processor_id.clone(), processor);
        }
    }

    /// Hands `batch` to `processor`, as [`Self::execute_processor_input`] does for the processor
    /// this branch holds, and refuses it when the branch holds none. The caller took `processor`,
    /// this branch's `processor_id` if it holds one, out of this branch for the event and puts it
    /// back once it ends, so an event the caller drops leaves the processor with the caller.
    pub(super) async fn accept_processor_input(
        &mut self,
        processor_id: &ModelName,
        processor: Option<&mut RelayProcessorNode>,
        incoming_relay: &RelayName,
        batch: RelayRecordBatch,
    ) {
        self.rebind_input_origin(&batch.key);
        if let Err(error) = self.refresh_domain_routing() {
            for ack in &batch.acks {
                ack.no_ack(error.to_string());
            }
            return;
        }
        let Some(processor) = processor else {
            for ack in batch.acks.iter() {
                ack.no_ack("processor is not instantiated for this branch");
            }
            return;
        };
        // One accepted unit of domain work reads its clock once. Delivery latency compares the
        // batch's domain ingestion watermarks against this same instant, so it stays inside the
        // domain's logical coordinate instead of mixing in wall time.
        let snapshot = match self.domain_clock.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.runtime.handle_internal_processor_error_for_acks(
                    &self.domain,
                    processor.kind,
                    &processor.processor,
                    &processor.general_error_policy,
                    batch.acks.iter(),
                    &error.change_context(RelayProcessorError::ExecutionTime),
                );
                return;
            }
        };
        let input_metrics =
            self.metrics.processor_inputs.get(processor_id).verified(
                "the branch template resolves metrics for every processor before spawning",
            );
        let input_metrics = input_metrics.get(incoming_relay).verified(
            "the branch template resolves every declared processor input before spawning",
        );
        input_metrics.observe_delivery(&batch.delivery_observation(snapshot.now()));
        self.metrics
            .processor_dirty
            .get(processor_id)
            .verified("the branch binds a mark for each processor")
            .mark();
        processor
            .accept_input(self, incoming_relay, batch, &snapshot)
            .await;
    }

    pub(super) async fn flush_processor_collected_inputs(&mut self, processor_id: &ModelName) {
        let Some(mut processor) = self.processors.remove(processor_id) else {
            return;
        };
        processor.flush_all_collected_inputs(self).await;
        self.processors.insert(processor_id.clone(), processor);
    }

    pub(super) async fn dispatch_output(
        &mut self,
        output: &RelayProcessorOutputNode,
        _source_kind: ModelKind,
        source: &ModelName,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        let output_metrics = self.metrics.processor_outputs.get(source).verified(
            "the branch template resolves output metrics for every processor before spawning",
        );
        let output_metrics = output_metrics.get(&output.relay).verified(
            "the branch template resolves every declared processor output before spawning",
        );
        output_metrics.observe(
            batch.message_count(),
            batch.estimated_bytes(),
            batch.domain_timestamp(),
        );
        self.metrics
            .processor_dirty
            .get(source)
            .verified("the branch binds a mark for each processor")
            .mark();
        self.dispatch_stream(&output.relay, batch).await
    }

    pub(super) async fn tick(&mut self, snapshot: &DomainExecutionSnapshot) {
        if let Err(error) = self.refresh_domain_routing() {
            warn!(error = %format_args!("{error:#}"), "failed to refresh routing for processor tick");
            return;
        }
        let processor_ids = self.processors.keys().cloned().collect::<Vec<_>>();
        for processor_id in processor_ids {
            let Some(mut processor) = self.processors.remove(&processor_id) else {
                continue;
            };
            processor.tick(self, snapshot).await;
            self.processors.insert(processor_id, processor);
        }
    }

    /// Runs `processor`'s due work, as [`Self::tick`] does for every processor this branch holds.
    /// The caller took `processor`, the processor this branch holds if it holds one, out of this
    /// branch for the event and puts it back once it ends, so an event the caller drops leaves the
    /// processor with the caller.
    pub(super) async fn tick_processor(
        &mut self,
        processor: Option<&mut RelayProcessorNode>,
        snapshot: &DomainExecutionSnapshot,
    ) {
        if let Err(error) = self.refresh_domain_routing() {
            warn!(error = %format_args!("{error:#}"), "failed to refresh routing for processor tick");
            return;
        }
        let Some(processor) = processor else {
            return;
        };
        processor.tick(self, snapshot).await;
    }

    pub(super) async fn force_flush(&mut self, snapshot: &DomainExecutionSnapshot) {
        if let Err(error) = self.refresh_domain_routing() {
            warn!(error = %format_args!("{error:#}"), "failed to refresh routing for processor flush");
            return;
        }
        let routing =
            self.routing_snapshot.as_ref().cloned().verified(
                "the routing refresh above returned unless it installed a current snapshot",
            );
        let processor_ids = self.processors.keys().cloned().collect::<Vec<_>>();
        for processor_id in processor_ids {
            nervix_primitives::task::consume_budget().await;
            let Some(mut processor) = self.processors.remove(&processor_id) else {
                continue;
            };
            self.flush_processor(&mut processor, &routing, snapshot)
                .await;
            self.processors.insert(processor_id, processor);
        }
    }

    /// Publishes everything `processor` holds back for a force flush, as [`Self::force_flush`]
    /// does for every processor this branch holds, after retrying the messages it parked on
    /// materialized state whose dependency may have arrived since. The caller took `processor`, the
    /// processor this branch holds if it holds one, out of this branch for the event and puts it
    /// back once it ends, so an event the caller drops leaves the processor with the caller.
    pub(super) async fn force_flush_processor(
        &mut self,
        processor: Option<&mut RelayProcessorNode>,
        snapshot: &DomainExecutionSnapshot,
    ) {
        if let Err(error) = self.refresh_domain_routing() {
            warn!(error = %format_args!("{error:#}"), "failed to refresh routing for processor flush");
            return;
        }
        let Some(processor) = processor else {
            return;
        };
        if !processor.pending_materialized.is_empty() {
            processor.retry_parked(self).await;
        }
        let routing =
            self.routing_snapshot.as_ref().cloned().verified(
                "the routing refresh above returned unless it installed a current snapshot",
            );
        self.flush_processor(processor, &routing, snapshot).await;
    }

    async fn flush_processor(
        &mut self,
        processor: &mut RelayProcessorNode,
        routing: &DomainRoutingSnapshot,
        snapshot: &DomainExecutionSnapshot,
    ) {
        let now = snapshot.now();
        processor.flush_all_collected_inputs(self).await;
        processor.flush_guest_buffers(self, now).await;
        processor.refresh(routing);
        processor.flush_route_buffers(self, now).await;
        processor.tick(self, snapshot).await;
    }

    pub(super) fn next_deadline(&self) -> Option<Timestamp> {
        self.processors
            .values()
            .filter_map(RelayProcessorNode::next_deadline)
            .min()
    }

    pub(super) fn buffer_deadlines(&self) -> Vec<BranchBufferDeadline> {
        self.processors
            .values()
            .flat_map(RelayProcessorNode::buffer_deadlines)
            .collect()
    }

    pub(super) fn buffer_deadline_due(
        &self,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        for processor in self.processors.values() {
            if processor.buffer_deadline_due(&self.domain_clock, snapshot)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Leave every later row in the route's existing input while only the current record and its
/// acknowledgement wait for a branch. A batch has one branch key, but can have several rows.
fn split_first_record_for_place(
    batch: &RelayRecordBatch,
) -> Result<
    (RelayRecordBatch, Option<RelayRecordBatch>),
    Report<super::relay_batch::RelayRecordBatchError>,
> {
    let first = batch.slice(0, 1)?;
    let remainder = (batch.record_batch().num_rows() > 1)
        .then(|| batch.slice(1, batch.record_batch().num_rows() - 1))
        .transpose()?;
    Ok((first, remainder))
}

impl IngestorRouteTask {
    /// Routes a failure of the route this task buffers through the entrypoint's own error policy.
    pub(super) fn handle_general_error<C: error_stack::Context>(
        &self,
        acks: &[AckSet],
        error: &Report<C>,
    ) {
        if self.template.branch.owner.node.kind == ModelKind::Ingestor {
            self.runtime_handle.handle_general_error_for_acks(
                &self.domain,
                &NodeRef::new(self.template.branch.owner.node.kind, &self.ingestor),
                &self.template.branch.general_error_policy,
                acks.iter(),
                // The entrypoint's own route machinery failed, as a processor's internal error.
                MessageErrorClass::INTERNAL,
                error,
            );
        } else {
            self.runtime_handle
                .handle_internal_processor_error_for_acks(
                    &self.domain,
                    self.template.branch.owner.node.kind,
                    &self.ingestor,
                    &self.template.branch.general_error_policy,
                    acks.iter(),
                    error,
                );
        }
    }

    pub(super) async fn prepare_input(&self, input: EntrypointInput) -> Vec<RelayRecordBatch> {
        let branches = match prepare_parametrized_entrypoint_input(
            self.runtime_handle.executor(),
            &self.remote_ack_timing,
            input,
            self.template.ack_boundary,
        )
        .await
        {
            Ok(branches) => branches,
            Err(failure) => {
                self.handle_general_error(
                    &failure.preserved,
                    &failure
                        .error
                        .change_context(BranchEntrypointError::PrepareRouteInput),
                );
                return Vec::new();
            }
        };
        let mut prepared = Vec::with_capacity(branches.len());
        for branch in branches {
            nervix_primitives::task::consume_budget().await;
            match branch {
                Ok(batch) => prepared.push(batch),
                Err(failure) => self.handle_general_error(
                    &failure.preserved,
                    &failure
                        .error
                        .change_context(BranchEntrypointError::PrepareBranchBatch),
                ),
            }
        }
        prepared
    }

    pub(super) async fn flush_key(&mut self, key: &Option<BranchKey>) {
        let Some(pending) = self.pending.remove(key) else {
            return;
        };
        self.quiesce.remove_batches(pending.batches.len());
        let acks = pending
            .batches
            .iter()
            .flat_map(|batch| batch.acks.iter().cloned())
            .collect::<Vec<_>>();
        let batch = match RelayRecordBatch::concat(pending.batches) {
            Ok(batch) => batch,
            Err(error) => {
                self.handle_general_error(
                    &acks,
                    &error.change_context(RouteOutputError::Concatenate {
                        relay: self.template.branch.root_relay.clone(),
                    }),
                );
                return;
            }
        };
        if let Err(error) = self.branch_sender.send(batch).await {
            let batch = error.0;
            self.handle_general_error(
                &batch.acks,
                &Report::new(RouteOutputError::Forward {
                    relay: self.template.branch.root_relay.clone(),
                }),
            );
        }
    }

    pub(super) async fn accept(
        &mut self,
        input: EntrypointInput,
        domain_clock: &DomainClock,
        mut stop_rx: Option<&mut watch::Receiver<Option<RouteStop>>>,
    ) -> bool {
        let mut prepared = self.prepare_input(input).await.into_iter();
        'batch: while let Some(batch) = prepared.next() {
            nervix_primitives::task::consume_budget().await;
            let branch_key = batch.key.clone();
            if let (Some(parametrizer), Some(key)) = (
                self.template.branch.parametrizer.as_ref(),
                branch_key.as_ref(),
            ) {
                let accepted_at = match domain_clock.snapshot() {
                    Ok(snapshot) => snapshot.now(),
                    Err(error) => {
                        self.handle_general_error(
                            &batch.acks,
                            &error.change_context(BranchEntrypointError::AcceptedInputClock),
                        );
                        continue;
                    }
                };
                let mut decision = self.runtime_handle.entrypoint_branch_incarnation(
                    &self.domain,
                    parametrizer,
                    key,
                );
                'resolve: loop {
                    match decision {
                        Ok(Some(incarnation)) => {
                            let mut reported = false;
                            let mut changed = false;
                            loop {
                                let result = nervix_primitives::select! {
                                    result = self.runtime_handle.report_branch_activity(
                                        &self.domain, parametrizer, key, incarnation,
                                        nervix_interconnect::BranchActivitySource::EntrypointInput,
                                        accepted_at,
                                    ) => Some(result),
                                    () = wait_for_enforced_route_stop(&mut stop_rx) => None,
                                };
                                match result {
                                    Some(Ok(())) => {
                                        reported = true;
                                        break;
                                    }
                                    Some(Err(error)) => {
                                        if self
                                            .runtime_handle
                                            .refresh_branch_partition_view(
                                                &self.domain,
                                                parametrizer,
                                                key,
                                            )
                                            .await
                                            .is_ok()
                                        {
                                            decision =
                                                self.runtime_handle.entrypoint_branch_incarnation(
                                                    &self.domain,
                                                    parametrizer,
                                                    key,
                                                );
                                            if decision.as_ref().ok().copied().flatten()
                                                != Some(incarnation)
                                            {
                                                changed = true;
                                                break;
                                            }
                                        }
                                        self.runtime_handle.events().report_error(format!(
                                            "branch activity for '{}' in domain '{}' will retry: \
                                             {error:#}",
                                            self.ingestor.as_str(),
                                            self.domain.as_str(),
                                        ));
                                        nervix_primitives::select! {
                                            () = nervix_primitives::time::sleep(
                                                self.runtime_handle.branch_follow_retry_interval()
                                            ) => {},
                                            () = wait_for_enforced_route_stop(&mut stop_rx) => break,
                                        }
                                    }
                                    None => break,
                                }
                            }
                            if changed {
                                continue 'resolve;
                            }
                            if !reported {
                                for ack in &batch.acks {
                                    ack.no_ack(ENFORCED_ROUTE_STOP);
                                }
                                for later in prepared {
                                    for ack in &later.acks {
                                        ack.no_ack(ENFORCED_ROUTE_STOP);
                                    }
                                }
                                return false;
                            }
                            break 'resolve;
                        }
                        Ok(None) | Err(_) => {
                            // The source may have delivered several records in one input. Only the
                            // first record and its acknowledgement enter this wait; the remainder
                            // stays behind it in the input already held by this route.
                            let (first, remainder) = match split_first_record_for_place(&batch) {
                                Ok(parts) => parts,
                                Err(error) => {
                                    self.handle_general_error(
                                        &batch.acks,
                                        &error.change_context(
                                            BranchEntrypointError::PrepareBranchBatch,
                                        ),
                                    );
                                    continue 'batch;
                                }
                            };
                            drop(batch);
                            let request = self.runtime_handle.next_branch_place_request();
                            loop {
                                let result = nervix_primitives::select! {
                                    result = self.runtime_handle.place_entrypoint_branch(
                                        &self.domain, parametrizer, key, accepted_at, request,
                                    ) => Some(result),
                                    () = wait_for_enforced_route_stop(&mut stop_rx) => None,
                                };
                                match result {
                                    Some(Ok(_)) => break,
                                    Some(Err(error)) => {
                                        self.runtime_handle.events().report_error(format!(
                                            "branch place for '{}' in domain '{}' will retry: \
                                             {error:#}",
                                            self.ingestor.as_str(),
                                            self.domain.as_str(),
                                        ));
                                        nervix_primitives::select! {
                                            () = nervix_primitives::time::sleep(
                                                self.runtime_handle.branch_follow_retry_interval()
                                            ) => {},
                                            () = wait_for_enforced_route_stop(&mut stop_rx) => {
                                                break;
                                            }
                                        }
                                    }
                                    None => break,
                                }
                                continue;
                            }
                            if stop_rx
                                .as_ref()
                                .is_some_and(|rx| *rx.borrow() == Some(RouteStop::Now))
                            {
                                if let Err(error) = self
                                    .runtime_handle
                                    .withdraw_entrypoint_branch(
                                        &self.domain,
                                        parametrizer,
                                        key,
                                        request,
                                    )
                                    .await
                                {
                                    self.runtime_handle.events().report_error(format!(
                                        "branch place withdrawal for '{}' in domain '{}' failed: \
                                         {error:#}",
                                        self.ingestor.as_str(),
                                        self.domain.as_str(),
                                    ));
                                }
                                for ack in &first.acks {
                                    ack.no_ack(ENFORCED_ROUTE_STOP);
                                }
                                if let Some(remainder) = &remainder {
                                    for ack in &remainder.acks {
                                        ack.no_ack(ENFORCED_ROUTE_STOP);
                                    }
                                }
                                for batch in prepared {
                                    for ack in &batch.acks {
                                        ack.no_ack(ENFORCED_ROUTE_STOP);
                                    }
                                }
                                return false;
                            }
                            // The owner waited for only the first record. Once it answers, keep
                            // the existing branch batch together so downstream processors and
                            // emitters see the same batch shape they saw before this wait.
                            let resumed = if let Some(remainder) = remainder {
                                let acks = first
                                    .acks
                                    .iter()
                                    .chain(remainder.acks.iter())
                                    .cloned()
                                    .collect::<Vec<_>>();
                                match RelayRecordBatch::concat(vec![first, remainder]) {
                                    Ok(batch) => batch,
                                    Err(error) => {
                                        self.handle_general_error(
                                            &acks,
                                            &error.change_context(
                                                BranchEntrypointError::PrepareBranchBatch,
                                            ),
                                        );
                                        continue 'batch;
                                    }
                                }
                            } else {
                                first
                            };
                            self.accept_prepared(resumed, domain_clock).await;
                            continue 'batch;
                        }
                    }
                }
            }
            self.accept_prepared(batch, domain_clock).await;
        }
        true
    }

    async fn accept_prepared(&mut self, mut batch: RelayRecordBatch, domain_clock: &DomainClock) {
        let key = batch.key.clone();
        let estimated_bytes = batch.estimated_bytes();
        if !self.pending.contains_key(&key) {
            #[cfg(feature = "testing")]
            self.runtime_handle
                .fault_injection()
                .pause_ingestor_branch_buffer_if_armed(
                    &self.domain,
                    &self.template.branch.owner.node,
                    key.as_ref().map(BranchKey::fingerprint),
                )
                .await;
            let snapshot = match domain_clock.snapshot() {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    self.handle_general_error(
                        &batch.acks,
                        &error.change_context(RouteOutputError::BufferClock),
                    );
                    return;
                }
            };
            let mut flush_timer = BranchBufferTimer::default();
            if let Err(error) =
                flush_timer.arm_flush(self.template.flush_policy, domain_clock, &snapshot)
            {
                self.handle_general_error(
                    &batch.acks,
                    &error.change_context(RouteOutputError::StartFlushDeadline {
                        relay: self.template.branch.root_relay.clone(),
                    }),
                );
                return;
            }
            self.pending.insert(
                key.clone(),
                PendingIngestorRouteBatch {
                    batches: Vec::new(),
                    estimated_bytes: 0,
                    flush_timer,
                    held: self.held.buffer(),
                },
            );
        }
        let pending = self
            .pending
            .get_mut(&key)
            .verified("the branch buffer is inserted above when it is absent");
        pending.estimated_bytes = pending
            .estimated_bytes
            .checked_add(estimated_bytes)
            .assured("both counts estimate bytes of batches this node already holds");
        pending.held.take(&mut batch);
        pending.batches.push(batch);
        let buffered_bytes = pending.estimated_bytes;
        self.quiesce.add_batch();
        if self
            .template
            .flush_policy
            .size_boundary_reached(buffered_bytes)
        {
            self.flush_key(&key).await;
        }
    }

    pub(super) async fn flush_due(
        &mut self,
        domain_clock: &DomainClock,
    ) -> BranchBufferTimingResult<()> {
        let snapshot = domain_clock
            .snapshot()
            .map_err(|error| error.change_context(BranchBufferTimingError::LogicalDeadline))?;
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
            )
        )]
        let mut keys = Vec::new();
        for (key, pending) in &self.pending {
            if pending.flush_timer.is_due(domain_clock, &snapshot)? {
                keys.push(key.clone());
            }
        }
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            self.flush_key(&key).await;
        }
        Ok(())
    }

    pub(super) async fn flush_all(&mut self) {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
            )
        )]
        let keys = self.pending.keys().cloned().collect::<Vec<_>>();
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            self.flush_key(&key).await;
        }
    }

    /// Releases every branch buffer for one force-flush generation.
    ///
    /// A generation covers the route input this node already holds, so the messages that are
    /// ready on the channel are accepted into their branch buffers before those buffers are
    /// released. The cut is the count the channel holds when the generation arrives: input that
    /// lands after it belongs to the next generation, so a producing source cannot extend one
    /// flush indefinitely.
    async fn force_flush(
        &mut self,
        input: &mut mpsc::Receiver<EntrypointInput>,
        domain_clock: &DomainClock,
        stop_rx: &mut watch::Receiver<Option<RouteStop>>,
    ) -> bool {
        let ready = input.len();
        for _ in 0..ready {
            nervix_primitives::task::consume_budget().await;
            let Ok(message) = input.try_recv() else {
                break;
            };
            if !self.accept(message, domain_clock, Some(stop_rx)).await {
                return false;
            }
        }
        self.flush_all().await;
        true
    }

    /// Accepts everything the owner already handed this route, then releases every buffer.
    ///
    /// Closing the channel first is what bounds the drain. A source that publishes afterwards
    /// sees a closed route and reports the failure through its own error policy, rather than
    /// adding to a buffer that nothing will publish.
    async fn drain_and_flush(
        &mut self,
        input: &mut mpsc::Receiver<EntrypointInput>,
        domain_clock: &DomainClock,
    ) {
        input.close();
        while let Some(message) = input.recv().await {
            nervix_primitives::task::consume_budget().await;
            self.accept(message, domain_clock, None).await;
        }
        self.flush_all().await;
    }

    /// Refuses, for an enforced stop, every batch this route buffered and every one it has not
    /// taken yet, so nothing it held reaches a branch.
    async fn refuse_held(&mut self, input: &mut mpsc::Receiver<EntrypointInput>) {
        input.close();
        while let Some(message) = input.recv().await {
            nervix_primitives::task::consume_budget().await;
            for ack in message.acks.iter() {
                ack.no_ack(ENFORCED_ROUTE_STOP.to_string());
            }
        }
        for (_, pending) in self.pending.drain() {
            self.quiesce.remove_batches(pending.batches.len());
            for batch in pending.batches {
                for ack in batch.acks.iter() {
                    ack.no_ack(ENFORCED_ROUTE_STOP.to_string());
                }
            }
        }
    }

    /// Ends this route as `stop` asks: a planned stop hands everything it holds and has not taken
    /// yet to its branches, and an enforced stop refuses all of it.
    async fn end(
        &mut self,
        stop: RouteStop,
        input: &mut mpsc::Receiver<EntrypointInput>,
        domain_clock: &DomainClock,
    ) {
        match stop {
            RouteStop::Finish => self.drain_and_flush(input, domain_clock).await,
            RouteStop::Now => self.refuse_held(input).await,
        }
    }

    pub(super) fn flush_deadlines(&self) -> Vec<BranchBufferDeadline> {
        self.pending
            .values()
            .filter_map(|pending| pending.flush_timer.deadline())
            .collect()
    }

    fn pending_acks(&self) -> Vec<AckSet> {
        self.pending
            .values()
            .flat_map(|pending| &pending.batches)
            .flat_map(|batch| batch.acks.iter().cloned())
            .collect()
    }

    pub(super) async fn run(
        mut self,
        mut input: mpsc::Receiver<EntrypointInput>,
        mut stop_rx: watch::Receiver<Option<RouteStop>>,
        mut force_flush: DomainForceFlushParticipant,
    ) {
        let domain_clock = match self.runtime_handle.bind_domain_clock(&self.domain) {
            Ok(clock) => clock,
            Err(error) => {
                self.runtime_handle.events().report_error(format!(
                    "{} '{}' in domain '{}' could not bind its route flush clock: {error:#}",
                    self.template.branch.owner.node.kind.as_str(),
                    self.ingestor.as_str(),
                    self.domain.as_str(),
                ));
                return;
            }
        };
        let ownership_entity = DomainNodeRef::node_in(
            self.domain.clone(),
            self.template.branch.owner.node.kind,
            ModelName::from(&self.template.branch.owner.node.identifier),
        );
        let ownership_freeze = OwnershipHandoffFreezeWatch::for_unit(
            &self.runtime_handle,
            DomainNodeUnitRef::new(ownership_entity, self.template.branch.owner.unit),
        );
        loop {
            nervix_primitives::task::consume_budget().await;
            self.runtime_handle
                .inner
                .fault_injection
                .pause_ingestor_route_poll_if_armed(
                    &self.domain,
                    self.template.branch.owner.node.kind,
                    &RelayName::from(&self.template.branch.owner.node.identifier),
                )
                .await;
            let freeze = ownership_freeze.observe();
            let ownership_frozen = freeze.is_frozen();
            let flush_deadlines = self.flush_deadlines();
            let has_flush_deadlines = !flush_deadlines.is_empty();
            nervix_primitives::select! {
                biased;
                changed = stop_rx.changed() => {
                    let stop = match changed {
                        // The runtime that owned this route is gone without asking for an ending,
                        // so the route finishes what it holds.
                        Err(_) => RouteStop::Finish,
                        Ok(()) => match *stop_rx.borrow_and_update() {
                            Some(stop) => stop,
                            None => continue,
                        },
                    };
                    self.end(stop, &mut input, &domain_clock).await;
                    break;
                }
                completion = force_flush.changed(), if !ownership_frozen => {
                    let Ok(completion) = completion else {
                        // The domain's coordinator is gone, so this domain is being torn down and
                        // no later generation can arrive. Release everything this route holds
                        // rather than leaving it for a generation that cannot be requested.
                        self.drain_and_flush(&mut input, &domain_clock).await;
                        break;
                    };
                    if !self.force_flush(&mut input, &domain_clock, &mut stop_rx).await {
                        self.end(RouteStop::Now, &mut input, &domain_clock).await;
                        break;
                    }
                    completion.complete();
                    let pending_stop = *stop_rx.borrow();
                    if let Some(stop) = pending_stop {
                        self.end(stop, &mut input, &domain_clock).await;
                        break;
                    }
                }
                // A frozen entity keeps its obligation outstanding rather than publishing into a
                // branch runtime whose state is being captured. Waking on the freeze change is
                // what re-enables the arm above.
                _ = freeze.changed(), if ownership_frozen => {}
                result = wait_for_branch_buffer_deadlines(&domain_clock, flush_deadlines),
                    if has_flush_deadlines =>
                {
                    if let Err(error) = result {
                        let acks = self.pending_acks();
                        self.handle_general_error(
                            &acks,
                            &error.change_context(RouteOutputError::WaitFlushDeadline),
                        );
                        self.flush_all().await;
                        break;
                    }
                    if let Err(error) = self.flush_due(&domain_clock).await {
                        let acks = self.pending_acks();
                        let relay = self.template.branch.root_relay.clone();
                        self.handle_general_error(
                            &acks,
                            &error.change_context(RouteOutputError::InspectFlushDeadline { relay }),
                        );
                        self.flush_all().await;
                        break;
                    }
                }
                message = input.recv() => {
                    let Some(message) = message else {
                        self.flush_all().await;
                        break;
                    };
                    if !self.accept(message, &domain_clock, Some(&mut stop_rx)).await {
                        self.end(RouteStop::Now, &mut input, &domain_clock).await;
                        break;
                    }
                    let pending_stop = *stop_rx.borrow();
                    if let Some(stop) = pending_stop {
                        self.end(stop, &mut input, &domain_clock).await;
                        break;
                    }
                }
            }
        }
    }
}

impl IngestorRouteRuntime {
    pub(super) fn new(
        runtime_handle: Runtime,
        domain: DomainName,
        ingestor: IngestorName,
        template: IngestorRouteTemplate,
        expiration_scan_interval: Duration,
    ) -> Arc<Self> {
        let branch_runtime = BranchExecutionRuntime::new(
            runtime_handle.clone(),
            domain.clone(),
            ingestor.clone(),
            template.branch.clone(),
            expiration_scan_interval,
        );
        let (sender, input) = mpsc::channel(BRANCH_HANDOFF_CAPACITY);
        let (stop, stop_rx) = watch::channel(None);
        let runtime = Arc::new(Self {
            sender,
            stop,
            task: nervix_primitives::sync::blocking::Mutex::new(None),
            branch_runtime: branch_runtime.clone(),
        });
        // The obligation is registered before the task starts, so a generation requested between
        // the spawn and the first poll is still owed by this route rather than missed.
        let quiesce = OutputBufferQuiesceGauge::new(
            runtime_handle.unit_quiesce_counters(&domain, template.branch.owner.clone()),
        );
        let force_flush = runtime_handle.force_flush_participant(&domain, quiesce.counters());
        let task = nervix_primitives::task::spawn(
            IngestorRouteTask {
                remote_ack_timing: runtime_handle.remote_ack_timing().clone(),
                held: super::held_batches::HeldBatchLine::of(
                    runtime_handle.executor(),
                    nervix_models::HeldMemoryHolder::Buffers,
                ),
                runtime_handle,
                domain,
                ingestor,
                template,
                branch_sender: branch_runtime.sender(),
                pending: HashMap::default(),
                quiesce,
            }
            .run(input, stop_rx, force_flush),
        );
        *runtime.task.lock() = Some(task);
        runtime
    }

    pub(super) fn sender(&self) -> mpsc::Sender<EntrypointInput> {
        self.sender.clone()
    }

    /// Stops this route as `stop` asks and waits until it and its branches have ended, with no
    /// limit of its own.
    ///
    /// A planned stop hands what the route task buffered to the branches before they finish, so
    /// the route task ends first. An enforced stop tells the branches first, so their deliveries
    /// end while the route task refuses what it held.
    pub(in crate::runtime) async fn stop(&self, stop: RouteStop) {
        if stop == RouteStop::Now {
            self.branch_runtime.request_stop(stop);
        }
        self.stop.send_replace(Some(stop));
        let task = self.task.lock().take();
        if let Some(task) = task {
            task.join_after_shutdown("branch entrypoint").await;
        }
        self.branch_runtime.stop(stop).await;
    }
}

impl BranchExecutionRuntime {
    async fn remove_branches_absent_from_owner(
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &mut EntrypointBranches,
        lanes: &mut BranchDispatchLanes,
    ) {
        let Some(parametrizer) = template.parametrizer.as_ref() else {
            return;
        };
        loop {
            let stale = instances.branches().find_map(|(key, _)| {
                let branch_key = key.as_ref()?;
                let owner = runtime
                    .entrypoint_branch_incarnation(domain, parametrizer, branch_key)
                    .ok()?;
                (owner != instances.incarnation_of(key)).then(|| key.clone())
            });
            let Some(key) = stale else { break };
            let Some(state) = instances.remove(&key) else {
                break;
            };
            lanes.reject_queued(&key, "the parametrizer partition removed this branch");
            state.delivery_lifetime.cancel();
            let mut branch = state.lock().await;
            branch.evict().await;
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the branch lane serializes its own state while consuming admitted input",
            key = "one branch",
            bound = "one admitted batch, expiry, eviction or tick is processed by its retained \
                     branch owner"
        )
    )]
    async fn enqueue_prepared_inputs(
        context: BranchExecutionDispatchContext<'_>,
        instances: &mut EntrypointBranches,
        inputs: Vec<AdmittedBranchDispatch>,
        lanes: &mut BranchDispatchLanes,
    ) {
        let BranchExecutionDispatchContext {
            runtime_handle,
            domain,
            ingestor,
            template,
            domain_clock,
            enforced_stop,
        } = context;
        if inputs.is_empty() {
            return;
        }

        // Branch activity is the domain time at which these inputs were accepted. The supervisor
        // reads it here, after the wait that delivered them, so an idle supervisor never records
        // the activity of a live branch at the instant it started waiting.
        let accepted_at = match domain_clock.snapshot() {
            Ok(snapshot) => snapshot.now(),
            Err(error) => {
                Self::report_dispatch_error(
                    runtime_handle,
                    domain,
                    ingestor,
                    template,
                    inputs.iter().flat_map(|message| message.batch.acks.iter()),
                    &error.change_context(BranchEntrypointError::AcceptedInputClock),
                );
                for message in inputs {
                    lanes.release(message.admission);
                }
                return;
            }
        };

        let mut inputs = inputs.into_iter();
        while let Some(message) = inputs.next() {
            nervix_primitives::task::consume_budget().await;
            let key = message.batch.key.clone();
            let owned_incarnation = match (template.parametrizer.as_ref(), key.as_ref()) {
                (Some(parametrizer), Some(branch_key)) => {
                    match runtime_handle.entrypoint_branch_incarnation(
                        domain,
                        parametrizer,
                        branch_key,
                    ) {
                        Ok(Some(incarnation)) => Some(incarnation),
                        Ok(None) | Err(_) => {
                            // A schedule can replace the owner after the route accepted this
                            // batch but before its branch lane dispatches it. The entry point
                            // still holds the batch and its acknowledgements here. Ask the
                            // current owner to place the key instead of rejecting the batch
                            // solely because the previous owner's view was removed.
                            let request = runtime_handle.next_branch_place_request();
                            let mut stop_rx = enforced_stop.cloned();
                            let mut stop_ref = stop_rx.as_mut();
                            loop {
                                let result = nervix_primitives::select! {
                                    result = runtime_handle.place_entrypoint_branch(
                                        domain,
                                        parametrizer,
                                        branch_key,
                                        accepted_at,
                                        request,
                                    ) => Some(result),
                                    () = wait_for_enforced_route_stop(&mut stop_ref) => None,
                                };
                                match result {
                                    Some(Ok(incarnation))
                                        if !stop_ref.as_deref().is_some_and(|rx| {
                                            *rx.borrow() == Some(RouteStop::Now)
                                        }) =>
                                    {
                                        break Some(incarnation);
                                    }
                                    Some(Err(error)) => {
                                        runtime_handle.events().report_error(format!(
                                            "branch place for '{}' in domain '{}' will retry: \
                                             {error:#}",
                                            ingestor.as_str(),
                                            domain.as_str(),
                                        ));
                                        nervix_primitives::select! {
                                            () = nervix_primitives::time::sleep(
                                                runtime_handle.branch_follow_retry_interval()
                                            ) => {},
                                            () = wait_for_enforced_route_stop(&mut stop_ref) => {},
                                        }
                                    }
                                    Some(Ok(_)) | None => {
                                        if let Err(error) = runtime_handle
                                            .withdraw_entrypoint_branch(
                                                domain,
                                                parametrizer,
                                                branch_key,
                                                request,
                                            )
                                            .await
                                        {
                                            runtime_handle.events().report_error(format!(
                                                "branch place withdrawal for '{}' in domain '{}' \
                                                 failed: {error:#}",
                                                ingestor.as_str(),
                                                domain.as_str(),
                                            ));
                                        }
                                        for ack in &message.batch.acks {
                                            ack.no_ack(ENFORCED_ROUTE_STOP);
                                        }
                                        lanes.release(message.admission);
                                        for pending in inputs {
                                            for ack in &pending.batch.acks {
                                                ack.no_ack(ENFORCED_ROUTE_STOP);
                                            }
                                            lanes.release(pending.admission);
                                        }
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
                _ => None,
            };
            if let Some(incarnation) = owned_incarnation
                && instances
                    .incarnation_of(&key)
                    .is_some_and(|stored| stored != incarnation)
            {
                if let Some(state) = instances.remove(&key) {
                    state.delivery_lifetime.cancel();
                    let mut branch = state.lock().await;
                    branch.evict().await;
                }
                lanes.reject_queued(&key, "the partition owner replaced this branch lifetime");
            }
            if (key
                .as_ref()
                .is_some_and(|key| key.external_partition().is_some())
                || template
                    .partition_transition
                    .as_ref()
                    .is_some_and(|transition| transition.needs_key_lookup()))
                && instances
                    .stored_key(&key)
                    .is_some_and(|stored| !BranchKey::same_origin(stored, &key))
            {
                instances.replace_key(key.clone());
            }
            let instance = if let Some(state) = instances.touch(&key, accepted_at) {
                GetOrCreateBranch {
                    state,
                    created: false,
                }
            } else {
                let incarnation = owned_incarnation.unwrap_or_else(|| instances.next_incarnation());
                let state = match nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the missing branch is installed once under its branch key and incarnation \
                     before batch dispatch",
                    template.instantiate(
                        runtime_handle,
                        domain,
                        key.clone(),
                        incarnation,
                        &RetainedStateOpening::OnNodeExecutor,
                    )
                )
                .await
                {
                    Ok(state) => state,
                    Err(error) => {
                        Self::report_dispatch_error(
                            runtime_handle,
                            domain,
                            ingestor,
                            template,
                            message.batch.acks.iter(),
                            &error.change_context(BranchEntrypointError::Instantiate {
                                branch: BranchScope::from(&key),
                            }),
                        );
                        lanes.release(message.admission);
                        continue;
                    }
                };
                let state = match owned_incarnation {
                    Some(incarnation) => instances.insert_external_changed(
                        key.clone(),
                        accepted_at,
                        incarnation,
                        state,
                    ),
                    None => instances.insert_changed(key.clone(), accepted_at, state),
                };
                GetOrCreateBranch {
                    state,
                    created: true,
                }
            };
            if instance.created && template.parametrizer.is_none() {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "the branch creation transition registers its one metric identity",
                    runtime_handle.observe_branch_created(
                        domain,
                        template.parametrizer.as_ref(),
                        &key,
                    )
                );
                debug!(
                    domain = domain.as_str(),
                    ingestor = ingestor.as_str(),
                    scope = %BranchScope::from(&key),
                    "created branch runtime"
                );
            }
            if template.parametrizer.is_none()
                && let Some(max_branches) = template.branch_max_branches
            {
                let evicted = evict_branch_instance_instances_to_capacity(
                    runtime_handle,
                    domain,
                    ingestor,
                    template,
                    max_branches,
                    instances,
                )
                .await;
                for evicted_key in evicted {
                    lanes.reject_queued(
                        &evicted_key,
                        "branch generation was evicted before queued dispatch",
                    );
                }
            }
            if !lanes.active.insert(key.clone()) {
                lanes.queue(key, message);
                continue;
            }
            let state = instance.state.clone();
            let dispatch_key = key.clone();
            let admission = message.admission;
            let batch = message.batch;
            let dispatch_acks = batch.acks.clone();
            let (started, started_rx) = oneshot::channel();
            let handle = AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
                let mut branch = state.lock().await;
                started
                    .send(())
                    .means_shutdown("branch lifecycle dispatch scheduler");
                branch.dispatch(batch).await;
                branch.next_deadline()
            }));
            started_rx
                .await
                .assured("the spawned dispatch signals after acquiring its infallible branch lock");
            lanes.pending.push(Box::pin(async move {
                BranchDispatchCompletion {
                    key: dispatch_key,
                    admission,
                    acks: dispatch_acks,
                    result: handle.await,
                }
            }));
        }
    }

    async fn finish_dispatch(
        context: BranchExecutionDispatchContext<'_>,
        instances: &mut EntrypointBranches,
        lanes: &mut BranchDispatchLanes,
        next_deadline: &mut Option<Timestamp>,
        completion: BranchDispatchCompletion,
    ) {
        let BranchExecutionDispatchContext {
            runtime_handle,
            domain,
            ingestor,
            template,
            domain_clock,
            enforced_stop,
        } = context;
        let key = completion.key.clone();
        let admission = completion.admission;
        Self::handle_dispatch_completion(
            runtime_handle,
            domain,
            ingestor,
            template,
            next_deadline,
            completion,
        );
        lanes.release(admission);
        let was_active = lanes.active.remove(&key);
        debug_assert!(was_active, "completed branch dispatch must own its lane");
        let Some(next) = lanes.take_next(&key) else {
            return;
        };
        Self::enqueue_prepared_inputs(
            BranchExecutionDispatchContext {
                runtime_handle,
                domain,
                ingestor,
                template,
                domain_clock,
                enforced_stop,
            },
            instances,
            vec![next],
            lanes,
        )
        .await;
    }

    /// Ends the route as `stop` asks, with no limit of its own. Either way the route stops taking
    /// input and every dispatch in hand completes, so the branches it removes afterwards hold
    /// nothing in flight.
    ///
    /// A planned stop dispatches the input it had not taken yet and every batch queued behind a
    /// branch's dispatch in hand, however long their deliveries wait. An enforced stop ends the
    /// delivery of every branch at once and refuses those batches with a reason.
    async fn end_route(
        context: BranchExecutionDispatchContext<'_>,
        stop: RouteStop,
        input: &mut mpsc::Receiver<EntrypointInput>,
        instances: &mut EntrypointBranches,
        lanes: &mut BranchDispatchLanes,
        next_deadline: &mut Option<Timestamp>,
    ) {
        input.close();
        match stop {
            RouteStop::Finish => {
                while let Some(message) = input.recv().await {
                    nervix_primitives::task::consume_budget().await;
                    let admitted = lanes.admit(message);
                    Self::enqueue_prepared_inputs(context, instances, vec![admitted], lanes).await;
                }
            }
            RouteStop::Now => {
                while let Some(message) = input.recv().await {
                    nervix_primitives::task::consume_budget().await;
                    for ack in message.acks.iter() {
                        ack.no_ack(ENFORCED_ROUTE_STOP.to_string());
                    }
                }
                for (_, branch) in instances.branches() {
                    branch.delivery_lifetime.cancel();
                }
                lanes.reject_all_queued(ENFORCED_ROUTE_STOP);
            }
        }
        // A planned stop starts each queued batch as the dispatch ahead of it completes. After an
        // enforced stop nothing is queued, and every dispatch in hand ends with its delivery.
        while let Some(completion) = lanes.pending.next().await {
            nervix_primitives::task::consume_budget().await;
            Self::finish_dispatch(context, instances, lanes, next_deadline, completion).await;
        }
    }

    /// Routes one dispatch failure through the entrypoint's own error policy.
    ///
    /// Ingestors own a general error policy for their own intake, while every other branch
    /// entrypoint reports through the internal processor policy.
    fn report_dispatch_error<'a, C: error_stack::Context>(
        runtime_handle: &Runtime,
        domain: &DomainName,
        ingestor: &IngestorName,
        template: &BranchTemplate,
        acks: impl IntoIterator<Item = &'a AckSet>,
        error: &Report<C>,
    ) {
        if template.owner.node.kind == ModelKind::Ingestor {
            runtime_handle.handle_general_error_for_acks(
                domain,
                &NodeRef::new(template.owner.node.kind, ingestor),
                &template.general_error_policy,
                acks,
                // The entrypoint's own route machinery failed, as a processor's internal error.
                MessageErrorClass::INTERNAL,
                error,
            );
        } else {
            runtime_handle.handle_internal_processor_error_for_acks(
                domain,
                template.owner.node.kind,
                ingestor,
                &template.general_error_policy,
                acks,
                error,
            );
        }
    }

    fn handle_dispatch_completion(
        runtime_handle: &Runtime,
        domain: &DomainName,
        ingestor: &IngestorName,
        template: &BranchTemplate,
        next_deadline: &mut Option<Timestamp>,
        completion: BranchDispatchCompletion,
    ) {
        match completion.result {
            Ok(deadline) => {
                record_next_entrypoint_branch_deadline(next_deadline, deadline);
            }
            Err(error) => {
                runtime_handle.handle_internal_processor_error_for_acks(
                    domain,
                    template.owner.node.kind,
                    ingestor,
                    &template.general_error_policy,
                    completion.acks.iter(),
                    &Report::new(error).change_context(BranchEntrypointError::DispatchTask {
                        branch: BranchScope::from(&completion.key),
                    }),
                );
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn dispatch_prepared_inputs(
        context: BranchExecutionDispatchContext<'_>,
        instances: &mut EntrypointBranches,
        inputs: Vec<EntrypointInput>,
    ) -> Option<Timestamp> {
        let BranchExecutionDispatchContext {
            runtime_handle,
            domain,
            ingestor,
            template,
            domain_clock,
            enforced_stop,
        } = context;
        let mut lanes = BranchDispatchLanes::new(
            runtime_handle
                .executor()
                .held_memory()
                .line(nervix_models::HeldMemoryHolder::WaitingForRoom),
        );
        let admitted = inputs.into_iter().map(|batch| lanes.admit(batch)).collect();
        Self::enqueue_prepared_inputs(
            BranchExecutionDispatchContext {
                runtime_handle,
                domain,
                ingestor,
                template,
                domain_clock,
                enforced_stop,
            },
            instances,
            admitted,
            &mut lanes,
        )
        .await;
        let mut next_deadline = None;
        while let Some(completion) = lanes.pending.next().await {
            nervix_primitives::task::consume_budget().await;
            Self::finish_dispatch(
                BranchExecutionDispatchContext {
                    runtime_handle,
                    domain,
                    ingestor,
                    template,
                    domain_clock,
                    enforced_stop,
                },
                instances,
                &mut lanes,
                &mut next_deadline,
                completion,
            )
            .await;
        }
        next_deadline
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "install or terminate the one branch lifecycle task and its join handle"
        )
    )]
    pub(super) fn new(
        runtime_handle: Runtime,
        domain: DomainName,
        ingestor: IngestorName,
        template: BranchTemplate,
        expiration_scan_interval: Duration,
    ) -> Arc<Self> {
        // input from ingestor/re-ingestor
        let (sender, mut input) = mpsc::channel(BRANCH_HANDOFF_CAPACITY);
        let (checkpoints, mut checkpoint_requests) = mpsc::channel(BRANCH_HANDOFF_CAPACITY);
        let (stop, mut stop_rx) = watch::channel(None);
        let runtime = Arc::new(Self {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
            sender,
            checkpoints,
            stop,
            task: nervix_primitives::sync::blocking::Mutex::new(None),
        });
        if template.parametrizer.is_none() {
            runtime_handle.register_branch_lifecycle_metrics(&domain, None);
        }

        #[cfg_attr(
            nervix_lint,
            nervix::context(
                recurring,
                reason = "the branch lifecycle task dispatches each admitted batch and consumes \
                          maintenance polls"
            )
        )]
        let task = nervix_primitives::task::spawn(async move {
            let stop_observer = stop_rx.clone();
            let domain_clock = match nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "this task or branch transition attaches its retained domain clock before \
                 executing in the selected lifetime",
                runtime_handle.bind_domain_clock(&domain)
            ) {
                Ok(clock) => clock,
                Err(error) => {
                    runtime_handle.events().report_error(format!(
                        "branch runtime for ingestor '{}' in domain '{}' could not bind its \
                         clock: {error:#}",
                        ingestor.as_str(),
                        domain.as_str(),
                    ));
                    return;
                }
            };
            #[cfg_attr(
                nervix_lint,
                expect(
                    nervix::branch_inversion,
                    reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
                )
            )]
            let mut instances = EntrypointBranches::new();
            let mut branch_changes = template.parametrizer.as_ref().and_then(|parametrizer| {
                runtime_handle.branch_partition_changes(&domain, parametrizer, template.owner.unit)
            });
            let mut last_persisted_lru_lsm = match nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "task startup restores one branch lifecycle generation before accepting batches",
                restore_branch_lru_snapshot(&runtime_handle, &domain, &template, &mut instances,)
            )
            .await
            {
                Ok(lsm) => lsm,
                Err(error) => {
                    warn!(
                        domain = domain.as_str(),
                        ingestor = ingestor.as_str(),
                        error = %format_args!("{error:#}"),
                        "failed to restore branch lru snapshot"
                    );
                    0
                }
            };
            if template.parametrizer.is_none()
                && let Some(max_branches) = template.branch_max_branches
            {
                drop(
                    evict_branch_instance_instances_to_capacity(
                        &runtime_handle,
                        &domain,
                        &ingestor,
                        &template,
                        max_branches,
                        &mut instances,
                    )
                    .await,
                );
            }
            let mut next_expiration_scan = Instant::now() + expiration_scan_interval;
            let mut next_lru_snapshot = Instant::now() + runtime_handle.state_snapshot_interval();
            let restored_snapshot = match domain_clock.snapshot() {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    // A stopped domain's clock ends the route with its stop; any other loss of
                    // the clock is a failure.
                    if !error.current_context().is_stopped() {
                        runtime_handle.events().report_error(format!(
                            "branch runtime for ingestor '{}' in domain '{}' lost its clock: \
                             {error:#}",
                            ingestor.as_str(),
                            domain.as_str(),
                        ));
                    }
                    return;
                }
            };
            let mut next_branch_deadline =
                tick_due_entrypoint_branches(&restored_snapshot, &instances).await;
            let ownership_entity = DomainNodeRef::node_in(
                domain.clone(),
                template.owner.node.kind,
                ModelName::from(&template.owner.node.identifier),
            );
            let mut checkpoint_requests_open = true;
            let mut lanes = BranchDispatchLanes::new(
                runtime_handle
                    .executor()
                    .held_memory()
                    .line(nervix_models::HeldMemoryHolder::WaitingForRoom),
            );

            let ownership_freeze = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "this task binds its exact ownership freeze publication before entering its \
                 recurring loop",
                OwnershipHandoffFreezeWatch::for_unit(
                    &runtime_handle,
                    DomainNodeUnitRef::new(ownership_entity, template.owner.unit)
                )
            );
            loop {
                nervix_primitives::task::consume_budget().await;
                if let Some(checkpoint) = lanes.take_released_checkpoint() {
                    Self::answer_checkpoint(
                        &runtime_handle,
                        &domain,
                        &template,
                        &instances,
                        &mut last_persisted_lru_lsm,
                        checkpoint,
                    );
                }
                let freeze = ownership_freeze.observe();
                let ownership_frozen = freeze.is_frozen();
                let snapshot = match domain_clock.snapshot() {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        // A stopped domain's clock ends the route with its stop; any other loss
                        // of the clock is a failure.
                        if !error.current_context().is_stopped() {
                            runtime_handle.events().report_error(format!(
                                "branch runtime for ingestor '{}' in domain '{}' lost its clock: \
                                 {error:#}",
                                ingestor.as_str(),
                                domain.as_str(),
                            ));
                        }
                        break;
                    }
                };
                let now = snapshot.now();
                let mut did_scheduled_work = false;
                if !ownership_frozen && Instant::now() >= next_expiration_scan {
                    if template.parametrizer.is_none()
                        && let Some(branch_ttl) = template.branch_ttl
                    {
                        let expired = expire_branch_instance_instances(
                            &runtime_handle,
                            &domain,
                            &ingestor,
                            &template,
                            now,
                            branch_ttl,
                            &mut instances,
                        )
                        .await;
                        for expired_key in expired {
                            lanes.reject_queued(
                                &expired_key,
                                "branch generation expired before queued dispatch",
                            );
                        }
                    }
                    next_expiration_scan = Instant::now() + expiration_scan_interval;
                    did_scheduled_work = true;
                }
                if template.parametrizer.is_none() && Instant::now() >= next_lru_snapshot {
                    if let Err(error) = nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "explicit checkpoint cadence or terminal teardown captures one branch \
                         lifecycle generation; the record path does not invoke it",
                        persist_branch_lru_snapshot(
                            &runtime_handle,
                            &domain,
                            &template,
                            &instances,
                            &mut last_persisted_lru_lsm,
                        )
                    ) {
                        warn!(
                            domain = domain.as_str(),
                            ingestor = ingestor.as_str(),
                            error = %format_args!("{error:#}"),
                            "failed to persist branch lru snapshot"
                        );
                    }
                    next_lru_snapshot = Instant::now() + runtime_handle.state_snapshot_interval();
                    did_scheduled_work = true;
                }
                if lanes.is_empty()
                    && !ownership_frozen
                    && next_branch_deadline.is_some_and(|deadline| deadline <= now)
                {
                    next_branch_deadline =
                        tick_due_entrypoint_branches(&snapshot, &instances).await;
                    did_scheduled_work = true;
                }
                if did_scheduled_work {
                    continue;
                }

                // Maintenance wakeups are physical, so their interval is a plain monotonic sleep.
                // The branch's own deadline is logical and is awaited on the domain clock below. A
                // frozen route does no maintenance: its freeze's change wakes it to look again.
                let maintenance_sleep = next_expiration_scan
                    .checked_duration_since(Instant::now())
                    .unwrap_or(Duration::ZERO)
                    .min(if template.parametrizer.is_none() {
                        next_lru_snapshot
                            .checked_duration_since(Instant::now())
                            .unwrap_or(Duration::ZERO)
                    } else {
                        Duration::MAX
                    });
                let awaited_branch_deadline = if ownership_frozen {
                    None
                } else {
                    next_branch_deadline.map(|deadline| domain_clock.deadline_at(deadline))
                };
                nervix_primitives::select! {
                    biased;
                    () = wait_for_entrypoint_branch_table_change(&mut branch_changes) => {
                        Self::remove_branches_absent_from_owner(
                            &runtime_handle, &domain, &template, &mut instances, &mut lanes,
                        ).await;
                    }
                    checkpoint = checkpoint_requests.recv(), if checkpoint_requests_open && !lanes.holds_checkpoint() => {
                        let Some(checkpoint) = checkpoint else {
                            checkpoint_requests_open = false;
                            continue;
                        };
                        // A checkpoint waits for the hand-overs admitted before it, never for
                        // input admitted while it waits.
                        if let BranchCheckpointRequest::AnswerNow(checkpoint) =
                            lanes.request_checkpoint(checkpoint)
                        {
                            Self::answer_checkpoint(
                                &runtime_handle,
                                &domain,
                                &template,
                                &instances,
                                &mut last_persisted_lru_lsm,
                                checkpoint,
                            );
                        }
                    }
                    completion = lanes.pending.next(), if !lanes.is_empty() => {
                        let Some(completion) = completion else {
                            continue;
                        };
                        Self::finish_dispatch(
                            BranchExecutionDispatchContext {
                                runtime_handle: &runtime_handle,
                                domain: &domain,
                                ingestor: &ingestor,
                                template: &template,
                                domain_clock: &domain_clock,
                                enforced_stop: Some(&stop_observer),
                            },
                            &mut instances,
                            &mut lanes,
                            &mut next_branch_deadline,
                            completion,
                        )
                        .await;
                    }
                    message = input.recv(), if !ownership_frozen => {
                        let Some(message) = message else {
                            while let Some(completion) = lanes.pending.next().await {
                                nervix_primitives::task::consume_budget().await;
                                Self::finish_dispatch(
                                    BranchExecutionDispatchContext {
                                        runtime_handle: &runtime_handle,
                                        domain: &domain,
                                        ingestor: &ingestor,
                                        template: &template,
                                        domain_clock: &domain_clock,
                                        enforced_stop: Some(&stop_observer),
                                    },
                                    &mut instances,
                                    &mut lanes,
                                    &mut next_branch_deadline,
                                    completion,
                                )
                                .await;
                            }
                            break;
                        };
                        let admitted = lanes.admit(message);
                        Self::enqueue_prepared_inputs(
                            BranchExecutionDispatchContext {
                                runtime_handle: &runtime_handle,
                                domain: &domain,
                                ingestor: &ingestor,
                                template: &template,
                                domain_clock: &domain_clock,
                                enforced_stop: Some(&stop_observer),
                            },
                            &mut instances,
                            vec![admitted],
                            &mut lanes,
                        )
                        .await;
                    }
                    changed = stop_rx.changed() => {
                        let stop = match changed {
                            // The runtime that owned this route is gone without asking for an
                            // ending, so the route finishes what it holds.
                            Err(_) => RouteStop::Finish,
                            Ok(()) => match *stop_rx.borrow_and_update() {
                                Some(stop) => stop,
                                None => continue,
                            },
                        };
                        Self::end_route(
                            BranchExecutionDispatchContext {
                                runtime_handle: &runtime_handle,
                                domain: &domain,
                                ingestor: &ingestor,
                                template: &template,
                                domain_clock: &domain_clock,
                                enforced_stop: Some(&stop_observer),
                            },
                            stop,
                            &mut input,
                            &mut instances,
                            &mut lanes,
                            &mut next_branch_deadline,
                        )
                        .await;
                        break;
                    }
                    _ = freeze.changed(), if ownership_frozen => {}
                    result = wait_for_branch_deadline(
                        &domain_clock,
                        awaited_branch_deadline.clone(),
                    ), if awaited_branch_deadline.is_some() => {
                        if let Err(error) = result {
                            runtime_handle.events().report_error(format!(
                                "branch runtime for ingestor '{}' in domain '{}' could not wait \
                                 for a branch deadline: {error:#}",
                                ingestor.as_str(),
                                domain.as_str(),
                            ));
                            break;
                        }
                    }
                    _ = sleep(maintenance_sleep), if !ownership_frozen => {}
                }
            }

            if template.parametrizer.is_none()
                && let Err(error) = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "explicit checkpoint cadence or terminal teardown captures one branch \
                     lifecycle generation; the record path does not invoke it",
                    persist_branch_lru_snapshot(
                        &runtime_handle,
                        &domain,
                        &template,
                        &instances,
                        &mut last_persisted_lru_lsm,
                    )
                )
            {
                warn!(
                    domain = domain.as_str(),
                    ingestor = ingestor.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to persist final branch lru snapshot"
                );
            }
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "terminal source teardown ends the exact retained branch lifetimes",
                shutdown_all_entrypoint_branches(
                    &runtime_handle,
                    &domain,
                    &ingestor,
                    template.parametrizer.as_ref(),
                    &mut instances,
                )
            )
            .await;
        });
        *runtime.task.lock() = Some(task);
        runtime
    }

    /// Answers one checkpoint request with the branch record as it stands, and remembers the
    /// persisted generation.
    fn answer_checkpoint(
        runtime_handle: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &EntrypointBranches,
        last_persisted_lru_lsm: &mut u64,
        checkpoint: oneshot::Sender<OwnershipHandoffResult<PersistedRuntimeStateEntry>>,
    ) {
        let result = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the admitted checkpoint command captures one branch lifecycle generation",
            checkpoint_branch_lru_snapshot(runtime_handle, domain, template, instances)
        );
        if let Ok(snapshot) = &result {
            *last_persisted_lru_lsm = snapshot.lsm;
        }
        checkpoint
            .send(result)
            .means_peer_left("branch lifecycle checkpoint requester");
    }

    /// Asks the supervisor for a checkpoint of the branch record. It is answered once every
    /// hand-over the entry point accepted before the request has been handed on; hand-overs it
    /// accepts while the request waits do not delay the answer.
    pub(super) async fn checkpoint(&self) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
        let (response, receiver) = oneshot::channel();
        self.checkpoints.send(response).await.map_err(|_| {
            OwnershipHandoffError::checkpoint(format!(
                "{} '{}' branch lifecycle task is unavailable",
                self.domain.as_str(),
                self.ingestor.as_str()
            ))
        })?;
        receiver.await.map_err(|_| {
            OwnershipHandoffError::checkpoint(format!(
                "{} '{}' branch lifecycle task dropped its checkpoint response",
                self.domain.as_str(),
                self.ingestor.as_str()
            ))
        })?
    }

    pub(super) fn sender(&self) -> mpsc::Sender<EntrypointInput> {
        self.sender.clone()
    }

    /// Asks the branch lifecycle task to end as `stop` says, without waiting for it.
    pub(super) fn request_stop(&self, stop: RouteStop) {
        self.stop.send_replace(Some(stop));
    }

    /// Stops the branch lifecycle task as `stop` asks and waits until it has ended, with no limit
    /// of its own: a planned stop finishes the dispatch of every branch, and an enforced one ends
    /// their deliveries at once. Either way the task writes its final branch snapshot and removes
    /// its branches before it ends.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "install or terminate the one branch lifecycle task and its join handle"
        )
    )]
    pub(super) async fn stop(&self, stop: RouteStop) {
        self.request_stop(stop);
        let task = self.task.lock().take();
        let Some(task) = task else {
            return;
        };
        match task.await {
            Ok(()) => {}
            Err(error) if error.is_cancelled() => {
                warn!(
                    domain = self.domain.as_str(),
                    ingestor = self.ingestor.as_str(),
                    "parametrized ingestor task was cancelled"
                );
            }
            Err(error) => {
                warn!(
                    domain = self.domain.as_str(),
                    ingestor = self.ingestor.as_str(),
                    error = %error,
                    "parametrized ingestor task join failed"
                );
            }
        }
    }
}

/// The branch lane can end delivery before it waits to take the branch's state lock.
pub(super) struct BranchLaneRuntime {
    pub(super) delivery_lifetime: CancellationToken,
    pub(super) state: Mutex<BranchRuntime>,
}

impl BranchLaneRuntime {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained branch serializes access to its own execution state",
            key = "one branch",
            bound = "one admitted dispatch, tick, checkpoint or retirement holds the branch state"
        )
    )]
    pub(super) async fn lock(&self) -> nervix_primitives::sync::MutexGuard<'_, BranchRuntime> {
        self.state.lock().await
    }

    pub(super) fn into_inner(self) -> BranchRuntime {
        self.state.into_inner()
    }
}

type EntrypointBranches = BranchRegistry<Option<BranchKey>, BranchLaneRuntime>;

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the branch lane serializes its own state while consuming admitted input",
        key = "one branch",
        bound = "one admitted batch, expiry, eviction or tick is processed by its retained branch \
                 owner"
    )
)]
pub(super) async fn expire_branch_instance_instances(
    runtime: &Runtime,
    domain: &DomainName,
    ingestor: &IngestorName,
    template: &BranchTemplate,
    now: Timestamp,
    expiration_after: Duration,
    instances: &mut EntrypointBranches,
) -> Vec<Option<BranchKey>> {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
        )
    )]
    let mut expired_keys = Vec::new();
    for (key, state) in instances.expire(now, expiration_after) {
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the branch ending or detach transition withdraws its exact metric identity",
            runtime.observe_branch_removed(
                domain,
                template.parametrizer.as_ref(),
                &key,
                Some(BranchEvictionReason::Ttl),
            )
        );
        state.delivery_lifetime.cancel();
        let mut branch = state.lock().await;
        branch.evict().await;
        debug!(
            domain = domain.as_str(),
            ingestor = ingestor.as_str(),
            scope = %BranchScope::from(&key),
            "expired parametrized processor root"
        );
        expired_keys.push(key);
    }
    expired_keys
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the branch lane serializes its own state while consuming admitted input",
        key = "one branch",
        bound = "one admitted batch, expiry, eviction or tick is processed by its retained branch \
                 owner"
    )
)]
pub(super) async fn evict_branch_instance_instances_to_capacity(
    runtime: &Runtime,
    domain: &DomainName,
    ingestor: &IngestorName,
    template: &BranchTemplate,
    max_branches: NonZeroUsize,
    instances: &mut EntrypointBranches,
) -> Vec<Option<BranchKey>> {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
        )
    )]
    let mut evicted_keys = Vec::new();
    for (key, state) in instances.evict_lru_to_capacity(max_branches) {
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the branch ending or detach transition withdraws its exact metric identity",
            runtime.observe_branch_removed(
                domain,
                template.parametrizer.as_ref(),
                &key,
                Some(BranchEvictionReason::Lru),
            )
        );
        state.delivery_lifetime.cancel();
        let mut branch = state.lock().await;
        branch.evict().await;
        debug!(
            domain = domain.as_str(),
            ingestor = ingestor.as_str(),
            scope = %BranchScope::from(&key),
            max_branches,
            "evicted branch runtime by lru"
        );
        evicted_keys.push(key);
    }
    evicted_keys
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "this operation installs, snapshots or retires retained execution state at an \
                  explicit lifetime boundary"
    )
)]
pub(super) async fn shutdown_all_entrypoint_branches(
    runtime: &Runtime,
    domain: &DomainName,
    ingestor: &IngestorName,
    parametrizer: Option<&ParametrizerName>,
    instances: &mut EntrypointBranches,
) {
    for (key, state) in instances.drain() {
        if parametrizer.is_none() {
            runtime.observe_branch_removed(domain, None, &key, None);
        }
        drop(state);
        debug!(
            domain = domain.as_str(),
            ingestor = ingestor.as_str(),
            scope = %BranchScope::from(&key),
            "stopped branch runtime"
        );
    }
}

pub(super) fn branch_lru_placement(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
    runtime.state_placement_for_unit(
        domain,
        RuntimeStateKind::BranchLru,
        template.owner.node.kind,
        &template.owner.node.identifier,
        template.owner.unit,
        None,
    )
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "this operation installs, snapshots or retires retained execution state at an \
                  explicit lifetime boundary"
    )
)]
pub(super) async fn restore_branch_lru_snapshot(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &mut EntrypointBranches,
) -> error_stack::Result<u64, BranchLruSnapshotError> {
    /// One branch the lifecycle names, built and not installed yet.
    struct RestoredBranch {
        lifetime: BranchSnapshotEntry<Option<BranchKey>>,
        state: BranchLaneRuntime,
    }

    let placement = branch_lru_placement(runtime, domain, template)
        .change_context(BranchLruSnapshotError::Unplaced)?;
    let lifecycle = runtime
        .restorable_branch_lru_snapshot(&placement)
        .change_context(BranchLruSnapshotError::Read)?;
    let Some(lifecycle) = lifecycle else {
        return Ok(0);
    };
    // Every branch is built before any is installed, and the lifecycle is released only once all
    // of them are, so a failed restore leaves both as they were.
    let lifetimes = lifecycle.branches()?;
    let mut restored = Vec::with_capacity(lifetimes.len());
    for (entry, lifetime) in lifetimes.into_iter().enumerate() {
        nervix_primitives::task::consume_budget().await;
        let state = template
            .instantiate(
                runtime,
                domain,
                lifetime.key.clone(),
                lifetime.incarnation,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .change_context(BranchLruSnapshotError::Restore { entry })?;
        restored.push(RestoredBranch { lifetime, state });
    }
    for branch in restored {
        let lifetime = branch.lifetime;
        if template.parametrizer.is_none() {
            runtime.observe_branch_created(domain, None, &lifetime.key);
        }
        instances.insert_restored(
            lifetime.key,
            lifetime.last_ingestion,
            lifetime.incarnation,
            branch.state,
        );
    }
    let lsm = lifecycle.lsm();
    instances.set_version(lsm);
    runtime.release_restored_branch_lru_snapshot(lifecycle);
    Ok(lsm)
}

/// Persist the branch lifecycle checkpoint `instances` form now and hand it to the ownership
/// handoff that asked for it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "this operation installs, snapshots or retires retained execution state at an \
                  explicit lifetime boundary"
    )
)]
fn checkpoint_branch_lru_snapshot<V>(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &BranchRegistry<Option<BranchKey>, V>,
) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
    let placement = branch_lru_placement(runtime, domain, template).change_context_lazy(|| {
        OwnershipHandoffError::StatePlacement {
            kind: template.owner.node.kind,
            identifier: ModelName::from(&template.owner.node.identifier),
        }
    })?;
    let _publication = runtime.backup_publication(domain);
    let payload = encode_branch_lru_snapshot(&instances.snapshot_entries())
        .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?;
    let snapshot = PersistedRuntimeStateEntry {
        lsm: instances.version(),
        payload,
    };
    runtime
        .persist_branch_lru_snapshot(placement, snapshot.clone())
        .change_context(OwnershipHandoffError::Persistence)?;
    Ok(snapshot)
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "this operation installs, snapshots or retires retained execution state at an \
                  explicit lifetime boundary"
    )
)]
pub(super) fn persist_branch_lru_snapshot<V>(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &BranchRegistry<Option<BranchKey>, V>,
    last_persisted_lsm: &mut u64,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let lsm = instances.version();
    if lsm <= *last_persisted_lsm {
        return Ok(());
    }
    let placement = branch_lru_placement(runtime, domain, template)
        .change_context(BranchLruSnapshotError::Unplaced)?;
    let _publication = runtime.backup_publication(domain);
    let payload = encode_branch_lru_snapshot(&instances.snapshot_entries())?;
    runtime
        .persist_branch_lru_snapshot(
            placement.clone(),
            PersistedRuntimeStateEntry { lsm, payload },
        )
        .change_context(BranchLruSnapshotError::Persist { lsm })?;
    *last_persisted_lsm = lsm;
    Ok(())
}

/// Offer the branch lifecycle of `instances` to the node's replicas at once, without writing it to
/// storage: the periodic lifecycle snapshot persists it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a branch that appears offers the entity's lifecycle to its replicas once, as \
                  one branch lifetime begins"
    )
)]
pub(super) fn publish_branch_lru_snapshot<V>(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &BranchRegistry<Option<BranchKey>, V>,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let placement = branch_lru_placement(runtime, domain, template)
        .change_context(BranchLruSnapshotError::Unplaced)?;
    let _publication = runtime.backup_publication(domain);
    let payload = encode_branch_lru_snapshot(&instances.snapshot_entries())?;
    let snapshot = PersistedRuntimeStateEntry {
        lsm: instances.version(),
        payload,
    };
    runtime.publish_branch_lru_snapshot(placement, snapshot);
    Ok(())
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the branch lane serializes its own state while consuming admitted input",
        key = "one branch",
        bound = "one admitted batch, expiry, eviction or tick is processed by its retained branch \
                 owner"
    )
)]
pub(super) async fn tick_due_entrypoint_branches(
    snapshot: &DomainExecutionSnapshot,
    instances: &EntrypointBranches,
) -> Option<Timestamp> {
    let mut next = None;
    for instance in instances.states() {
        let mut branch = instance.lock().await;
        if branch
            .next_deadline()
            .is_some_and(|deadline| deadline <= snapshot.now())
        {
            branch.tick(snapshot).await;
        }
        record_next_entrypoint_branch_deadline(&mut next, branch.next_deadline());
    }
    next
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "branch lanes retain the branch while consuming admitted input and scheduled \
                  ticks"
    )
)]
pub(super) fn record_next_entrypoint_branch_deadline(
    next: &mut Option<Timestamp>,
    candidate: Option<Timestamp>,
) {
    if let Some(candidate) = candidate {
        *next = Some(match *next {
            Some(current) => current.min(candidate),
            None => candidate,
        });
    }
}

pub(super) async fn flush_branch_junction(
    context: JunctionFlushContext<'_>,
    forwarded: RelayRecordBatch,
) {
    let JunctionFlushContext {
        branch,
        node_kind,
        processor,
        general_error_policy,
        output_routes,
        materialized_values,
        execution_now,
    } = context;
    if let Some(acks) = dispatch_processor_outputs(
        ProcessorOutputDispatchContext {
            branch,
            node_kind,
            entity_kind: ModelKind::Junction,
            processor,
            general_error_policy,
            materialized_state: ProcessorMaterializedState::Admitted(materialized_values),
            execution_now,
        },
        output_routes,
        forwarded,
    )
    .await
    {
        for ack in acks {
            ack.ack_success();
        }
    }
}

#[cfg(test)]
#[path = "branch_runtime_tests.rs"]
mod tests;
