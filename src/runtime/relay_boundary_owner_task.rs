//! The per-unit relay owner task, its branch-partition following, and its FIFO queue for batches
//! held while a consumer is unplaced during a domain stop.
//!
//! Layer: data plane.
//!
//! - **Owns.** Spawning a relay unit's owner task, coordinating its `RelayOwnerOrder` and
//!   `UnitTenure` watches, draining and replaying or refusing batches held while a consumer is
//!   unplaced during a domain stop, following parametrizer partition updates, and releasing the
//!   owner buffer and unit metrics when the task ends.
//! - **Depends on.** The relay boundary's services, hand-on delivery tasks, owner branch state,
//!   domain-clock stopping state, and acknowledgement keepalives.
//! - **Must not know.** Plexus text, transactions, consensus operations, or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the relay unit owner task and its held-unplaced queue"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "relay membership and channel installation establish retained branch and \
                  delivery handles"
    )
)]

use std::collections::VecDeque;

use nervix_primitives::task::JoinSet;

use super::*;
use crate::runtime::reconnect_backoff::AcknowledgementKeepalive;

impl RelayOwnerBranchState {
    /// Removes every part whose branch the parametrizer partition's table on this node no longer
    /// holds in the incarnation the part follows, and retires that branch's channels here. A
    /// part created while the table could not be read follows the incarnation the table holds
    /// now. A table this node cannot read authorizes no removal.
    pub(super) fn follow_partition(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        services: &RelayBoundaryServices,
    ) {
        let Some(parametrizer) = self.parametrizer.as_ref() else {
            return;
        };
        let Ok(view) = runtime.branch_partition_view_for_unit(domain, parametrizer, unit) else {
            return;
        };
        let physical_node_id = self.physical_node_id.as_ref();
        self.instances.retain(|key, part| {
            let held = view.entry(key).map(|entry| entry.incarnation);
            let keep = match (part.incarnation, held) {
                (_, None) => false,
                (Some(followed), Some(held)) => followed == held,
                (None, Some(held)) => {
                    part.incarnation = Some(held);
                    true
                }
            };
            if !keep {
                services.remove_branch_slots(&Some(key.clone()));
                runtime.inner.metrics.remove_relay_branch(
                    domain,
                    relay,
                    unit,
                    physical_node_id,
                    RELAY_BUFFER_DIRECTION_CONCRETE,
                    key.fingerprint(),
                );
            }
            keep
        });
    }
}

impl RelayOwnerBranchState {
    /// Counts one part this owner keeps for a branch among the memory its unit holds for branches.
    fn hold_branch_part(&self) -> nervix_execution::HeldBytes {
        let held_bytes = std::mem::size_of::<BranchKey>()
            .checked_add(std::mem::size_of::<RelayOwnerBranch>())
            .assured("constant struct sizes of one relay owner branch fit in usize");
        let held_bytes = held_bytes
            .checked_add(std::mem::size_of::<RelayMetricRecorders>())
            .assured("constant struct sizes of one relay owner branch fit in usize");
        let held_bytes = held_bytes
            .checked_add(16)
            .assured("constant struct sizes of one relay owner branch fit in usize");
        self.executor
            .held_memory()
            .line(nervix_models::HeldMemoryHolder::Branches)
            .hold(held_bytes.arch_into())
    }
}

impl Runtime {
    /// Starts the owner task of `unit` of `relay` on this node: its buffer, its metric series, its
    /// fan-out and the parts of the branches it delivers. A partitioned relay has one such task for
    /// each partition this node owns, and each enforces `CAPACITY` on the batches of its own
    /// partition only. Which branches exist is the parametrizer partition's decision alone: the
    /// task follows the partition `parametrizer` names for `unit`, and decides no branch's
    /// lifetime itself.
    pub(in crate::runtime) fn spawn_relay_owner_task(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        services: Arc<RelayBoundaryServices>,
        parametrizer: Option<ParametrizerName>,
    ) -> error_stack::Result<RelayOwnerTask, ExecutionBuildError> {
        if !services.declares_unit(unit) {
            return Err(Report::new(ExecutionBuildError::RelayUnitNotScheduled {
                relay: relay.clone(),
                unit,
            }));
        }
        let (orders, mut followed) = watch::channel(RelayOwnerOrder::Serve);
        let (tenure, tenure_rx) = watch::channel(UnitTenure::Stays);
        let dispatcher = self.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher
            .as_deref()
            .map(RemoteDispatcher::local_node_id)
            .cloned();
        let global_metrics = self.inner.metrics.resolve_relay_metrics(
            domain,
            relay,
            unit,
            physical_node_id.as_ref(),
            RELAY_BUFFER_DIRECTION_CONCRETE,
            None,
        );
        let (mut receiver, owner_buffer) =
            services.activate_owner_buffer(unit, global_metrics.clone());
        // The owner's deliveries are work in motion behind the relay unit's gates: while a quiesce
        // holds the unit, they may go into the Quiesce Extra.
        let executor = self.unit_executor(&self.unit_quiesce_counters(
            domain,
            NodeUnitRef::new(NodeRef::new(ModelKind::Relay, relay), unit),
        ));
        let session_executor = executor.outside_quiesce();
        let runtime = self.clone();
        let domain = domain.clone();
        let relay = relay.clone();
        // The owner subscribes before it reads the table on any batch, so no removal published
        // after that read goes unseen.
        let mut partition_changes = parametrizer
            .as_ref()
            .and_then(|parametrizer| self.branch_partition_changes(&domain, parametrizer, unit));
        let followed_parametrizer = parametrizer.clone();
        let release = RelayOwnerRelease {
            runtime: runtime.clone(),
            domain: domain.clone(),
            relay: relay.clone(),
            unit,
            services: services.clone(),
            owner_buffer: owner_buffer.clone(),
            armed: true,
        };
        let mut domain_stopping = self
            .domain_clock_lifecycle(&domain)
            .ok()
            .map(|clock| clock.follow_stopping());
        let owned = RelayUnitRef::new(relay.clone(), unit);
        let task = nervix_primitives::task::spawn(async move {
            let mut release = release;
            let mut branches = RelayOwnerBranchState {
                instances: HashMap::default(),
                global_metrics,
                physical_node_id,
                parametrizer,
                orders: followed.clone(),
                tenure: tenure_rx,
                executor,
                session_executor,
            };
            let mut held_unplaced =
                VecDeque::<(RelayRecordBatch, RelayOwnerBatchCompletion)>::new();
            let target = OwnerFanoutTarget {
                domain: &domain,
                relay: &relay,
                unit,
            };
            // The order to hand on that this owner has yet to answer in full.
            let mut hand_on = None::<Arc<RelayOwnerHandOn>>;
            // The deliveries to remote consumers still on their way, each on a task of its own, so
            // the owner takes the next batch while earlier ones wait for their consumers. Each
            // holds its batch's delivery channels, so a branch keeps one delivery in order on each
            // channel. Dropping the set with the owner task ends them with it.
            let mut deliveries = JoinSet::new();
            // Following a change of the partition can retire a removed branch's channels, which a
            // delivery on its way must not find ended. The owner follows it once its deliveries
            // ended, as it did when it delivered one batch at a time, and takes no batch meanwhile.
            let mut partition_changed = false;
            loop {
                nervix_primitives::task::consume_budget().await;
                if partition_changed && deliveries.is_empty() {
                    branches.follow_partition(&runtime, &domain, &relay, unit, &services);
                    partition_changed = false;
                }
                // An owner told to hand on holds nothing once its buffer is empty, no batch waits
                // in its held-unplaced queue, and every delivery it began has reached its consumers.
                if let Some(order) = &hand_on
                    && owner_buffer.len() == 0
                    && held_unplaced.is_empty()
                    && deliveries.is_empty()
                {
                    order.emptied(&owned);
                    hand_on = None;
                }
                if !held_unplaced.is_empty() {
                    let mut held_context = HeldUnplacedContext {
                        runtime: &runtime,
                        target,
                        services: &services,
                        branches: &mut branches,
                        followed_parametrizer: followed_parametrizer.as_ref(),
                        partition_changes: &mut partition_changes,
                        partition_changed: &mut partition_changed,
                        followed: &mut followed,
                        hand_on: &mut hand_on,
                        deliveries: &mut deliveries,
                        receiver: &mut receiver,
                        domain_stopping: &mut domain_stopping,
                        held_unplaced: &mut held_unplaced,
                    };
                    if matches!(held_context.step().await, HeldUnplacedLoop::Stop) {
                        break;
                    }
                    continue;
                }
                nervix_primitives::select! {
                    biased;
                    changed = followed.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        match &*followed.borrow_and_update() {
                            RelayOwnerOrder::Serve => hand_on = None,
                            RelayOwnerOrder::HandOn(order) => {
                                // The batch it was handing on when the order came has left it.
                                order.batch_left();
                                hand_on = Some(order.clone());
                            }
                            RelayOwnerOrder::End => break,
                        }
                    }
                    () = until_branch_partition_change(
                        &runtime,
                        &domain,
                        followed_parametrizer.as_ref(),
                        unit,
                        &mut partition_changes,
                    ), if !partition_changed => {
                        partition_changed = true;
                    }
                    Some(delivered) = deliveries.join_next() => {
                        delivered.discarded(
                            "a delivery's panic ends the process, and only the runtime's \
                             shutdown, which ends the owner with it, cancels a delivery",
                        );
                        // Every reader the relay hands that batch to has it now.
                        if let Some(order) = &hand_on {
                            order.batch_left();
                        }
                    }
                    batch = receiver.recv_held(), if !partition_changed => {
                        let Some(batch) = batch else {
                            break;
                        };
                        let completion = services.begin_owner_batch_completion(unit);
                        let handed = runtime
                            .hand_relay_owner_batch_on_with_stopping(
                                target,
                                &services,
                                &mut branches,
                                batch,
                                domain_stopping.as_mut(),
                            )
                            .await;
                        match handed {
                            RelayOwnerBatchHandOn::Done(result) => {
                                result.discarded(
                                    "the batch is acknowledged inside the fanout, and the owner \
                                     task has no second consumer for a rejected copy",
                                );
                                drop(completion);
                                if let Some(order) = &hand_on {
                                    order.batch_left();
                                }
                            }
                            RelayOwnerBatchHandOn::Remote(remote) => {
                                deliveries.spawn(RelayOwnerDelivery::run(
                                    remote,
                                    runtime.clone(),
                                    services.clone(),
                                    completion,
                                ));
                            }
                            RelayOwnerBatchHandOn::HoldWhileStopping(held) => {
                                held_unplaced.push_back((held, completion));
                            }
                        }
                    }
                }
            }

            #[cfg(feature = "testing")]
            runtime
                .inner
                .fault_injection
                .delay_relay_owner_end_if_armed(&domain, &relay)
                .await;
            release_held_unplaced_batches(&services, &mut held_unplaced, &hand_on);
            loop {
                nervix_primitives::task::consume_budget().await;
                let batch = match receiver.receiver.try_recv() {
                    RelayTryRecv::Batch(batch) => batch,
                    RelayTryRecv::Empty | RelayTryRecv::Closed => {
                        break;
                    }
                };
                let completion = services.begin_owner_batch_completion(unit);
                match runtime
                    .hand_relay_owner_batch_on(
                        &domain,
                        &relay,
                        unit,
                        &services,
                        &mut branches,
                        batch,
                    )
                    .await
                {
                    RelayOwnerBatchHandOn::Done(result) => {
                        result.discarded(
                            "the batch is acknowledged inside the fanout, and the owner task has \
                             no second consumer for a rejected copy",
                        );
                        drop(completion);
                        if let Some(order) = &hand_on {
                            order.batch_left();
                        }
                    }
                    RelayOwnerBatchHandOn::Remote(remote) => {
                        deliveries.spawn(RelayOwnerDelivery::run(
                            remote,
                            runtime.clone(),
                            services.clone(),
                            completion,
                        ));
                    }
                    RelayOwnerBatchHandOn::HoldWhileStopping(_) => {
                        unreachable!(
                            "teardown hand-on passes no stopping watcher and never yields to hold"
                        )
                    }
                }
            }
            // The buffer and the unit's metrics end only once every delivery still on its way has
            // reached its consumers.
            while let Some(delivered) = deliveries.join_next().await {
                nervix_primitives::task::consume_budget().await;
                delivered.discarded(
                    "a delivery's panic ends the process, and only the runtime's shutdown, which \
                     ends the owner with it, cancels a delivery",
                );
                if let Some(order) = &hand_on {
                    order.batch_left();
                }
            }
            if let Some(order) = hand_on {
                order.emptied(&owned);
            }
            services.observe_owner_buffer_length(unit, &branches.global_metrics);
            services.deactivate_owner_buffer(unit, &owner_buffer);
            // The parts' metric series end before the unit's metrics are removed.
            drop(branches);
            runtime
                .inner
                .metrics
                .remove_relay_unit(&domain, &relay, unit);
            release.armed = false;
        });
        Ok(RelayOwnerTask {
            orders,
            tenure,
            task,
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn fanout_relay_owner_batch(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        services: &RelayBoundaryServices,
        branches: &mut RelayOwnerBranchState,
        batch: RelayRecordBatch,
    ) -> RelayDispatchResult {
        let hand_on = self
            .hand_relay_owner_batch_on(domain, relay, unit, services, branches, batch)
            .await;
        match hand_on {
            RelayOwnerBatchHandOn::Done(result) => result,
            RelayOwnerBatchHandOn::Remote(remote) => remote.deliver(self, services).await,
            RelayOwnerBatchHandOn::HoldWhileStopping(_) => {
                unreachable!("without a domain stopping watcher, fan-out never yields to hold")
            }
        }
    }

    /// The part of `key`'s branch in this relay owner: the part it holds, or, on the branch's
    /// first batch, a new part for the incarnation the table of the unit's parametrizer partition
    /// on this node holds. Reading that table never waits for the network: a table that does not
    /// hold the key makes the batch one of a removed branch, and a table this node cannot read
    /// leaves the new part to learn its incarnation at the partition's next change.
    pub(in crate::runtime) fn follow_relay_owner_branch(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        branches: &mut RelayOwnerBranchState,
        key: &BranchKey,
    ) -> RelayOwnerBatchBranch {
        if let Some(part) = branches.instances.get(key) {
            return RelayOwnerBatchBranch::Held(part.recorders.clone());
        }
        let incarnation = match branches.parametrizer.as_ref() {
            Some(parametrizer) => {
                match self.branch_partition_view_for_unit(domain, parametrizer, unit) {
                    Ok(view) => match view.entry(key) {
                        Some(entry) => Some(entry.incarnation),
                        None => return RelayOwnerBatchBranch::Removed,
                    },
                    Err(_) => None,
                }
            }
            None => None,
        };
        let recorders = Arc::new(self.inner.metrics.resolve_relay_metric_recorders(
            domain,
            relay,
            unit,
            branches.physical_node_id.as_ref(),
            RELAY_BUFFER_DIRECTION_CONCRETE,
            Some(key.fingerprint()),
        ));
        let held = branches.hold_branch_part();
        branches.instances.insert(
            key.clone(),
            RelayOwnerBranch {
                incarnation,
                recorders: recorders.clone(),
                _held: held,
            },
        );
        RelayOwnerBatchBranch::Held(recorders)
    }
}

#[derive(Clone, Copy)]
pub(in crate::runtime) struct OwnerFanoutTarget<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    pub(super) unit: Unit,
}

#[cfg(test)]
impl<'a> OwnerFanoutTarget<'a> {
    pub(in crate::runtime) const fn new(
        domain: &'a DomainName,
        relay: &'a RelayName,
        unit: Unit,
    ) -> Self {
        Self {
            domain,
            relay,
            unit,
        }
    }
}

#[cfg(test)]
pub(in crate::runtime) enum OwnerFanoutOutcome {
    Completed(RelayDispatchResult),
    /// An active consumer of the unit is unplaced while the domain is stopping on this node, so
    /// the owner task holds the batch (and drains remaining in-flight batches behind its buffer)
    /// so upstream routes rest and teardown can cut them cleanly.
    HoldWhileStopping,
}

pub(in crate::runtime) enum UnplacedWaitOutcome {
    ConsumersChanged,
    OwnerStopped,
    DomainStopping,
}

enum HeldUnplacedLoop {
    Continue,
    Stop,
}

enum HeldUnplacedWait {
    Continue,
    Stop,
    Admit(RelayRecordBatch),
}

struct HeldUnplacedAcks<'a>(&'a VecDeque<(RelayRecordBatch, RelayOwnerBatchCompletion)>);

impl AcknowledgementKeepalive for HeldUnplacedAcks<'_> {
    fn keep_alive(&self) {
        for (batch, _) in self.0 {
            batch.keep_alive();
        }
    }

    fn needs_keepalive(&self) -> bool {
        self.0.iter().any(|(batch, _)| batch.needs_keepalive())
    }
}

fn release_held_unplaced_batches(
    services: &RelayBoundaryServices,
    held: &mut VecDeque<(RelayRecordBatch, RelayOwnerBatchCompletion)>,
    hand_on: &Option<Arc<RelayOwnerHandOn>>,
) {
    while let Some((batch, _completion)) = held.pop_front() {
        if services.is_dropped() {
            batch.ack_success();
        } else {
            RelayRejection::refuse(&batch, RelayRefusal::ConsumerUnplaced).discarded(
                "the batch is acknowledged here, and the owner task has no second consumer for a \
                 rejected copy",
            );
            batch.ack_success();
        }
        if let Some(order) = hand_on {
            order.batch_left();
        }
    }
}

async fn wait_domain_stopping_change(
    domain_stopping: Option<&mut watch::Receiver<DomainStopping>>,
) {
    match domain_stopping {
        Some(stopping) => {
            stopping.changed().await.means_peer_left(
                "the domain clock lifecycle ended while the relay owner held unplaced batches",
            );
        }
        None => std::future::pending::<()>().await,
    }
}

struct HeldUnplacedContext<'a> {
    runtime: &'a Runtime,
    target: OwnerFanoutTarget<'a>,
    services: &'a Arc<RelayBoundaryServices>,
    branches: &'a mut RelayOwnerBranchState,
    followed_parametrizer: Option<&'a ParametrizerName>,
    partition_changes: &'a mut Option<watch::Receiver<u64>>,
    partition_changed: &'a mut bool,
    followed: &'a mut watch::Receiver<RelayOwnerOrder>,
    hand_on: &'a mut Option<Arc<RelayOwnerHandOn>>,
    deliveries: &'a mut JoinSet<()>,
    receiver: &'a mut RelayRuntimeFanIn,
    domain_stopping: &'a mut Option<watch::Receiver<DomainStopping>>,
    held_unplaced: &'a mut VecDeque<(RelayRecordBatch, RelayOwnerBatchCompletion)>,
}

impl HeldUnplacedContext<'_> {
    async fn step(&mut self) -> HeldUnplacedLoop {
        let Self {
            runtime,
            target,
            services,
            branches,
            followed_parametrizer,
            partition_changes,
            partition_changed,
            followed,
            hand_on,
            deliveries,
            receiver,
            domain_stopping,
            held_unplaced,
        } = self;
        let OwnerFanoutTarget { domain, unit, .. } = *target;
        if services.is_dropped() {
            release_held_unplaced_batches(services, held_unplaced, hand_on);
            return HeldUnplacedLoop::Continue;
        }
        if !services.fanout.has_unplaced_consumer(unit) {
            if let Some((batch, completion)) = held_unplaced.pop_front() {
                match runtime
                    .hand_relay_owner_batch_on_with_stopping(
                        *target,
                        services,
                        branches,
                        batch,
                        domain_stopping.as_mut(),
                    )
                    .await
                {
                    RelayOwnerBatchHandOn::Done(result) => {
                        result.discarded(
                            "the batch is acknowledged inside the fanout, and the owner task has \
                             no second consumer for a rejected copy",
                        );
                        drop(completion);
                        if let Some(order) = hand_on.as_ref() {
                            order.batch_left();
                        }
                    }
                    RelayOwnerBatchHandOn::Remote(remote) => {
                        deliveries.spawn(RelayOwnerDelivery::run(
                            remote,
                            (*runtime).clone(),
                            (*services).clone(),
                            completion,
                        ));
                    }
                    RelayOwnerBatchHandOn::HoldWhileStopping(held) => {
                        held_unplaced.push_front((held, completion));
                    }
                }
            }
            return HeldUnplacedLoop::Continue;
        }
        let mut unplaced_changes = services.fanout.subscribe_unplaced_consumers();
        unplaced_changes.mark_unchanged();
        if services.is_dropped() || !services.fanout.has_unplaced_consumer(unit) {
            return HeldUnplacedLoop::Continue;
        }
        if matches!(&*followed.borrow(), RelayOwnerOrder::End) {
            return HeldUnplacedLoop::Stop;
        }
        let is_stopping = domain_stopping
            .as_ref()
            .is_some_and(|stopping| *stopping.borrow() != DomainStopping::Nowhere);
        let step = services
            .remote_ack_timing
            .keep_alive_while_pending(&HeldUnplacedAcks(held_unplaced), async {
                nervix_primitives::select! {
                    biased;
                    changed = followed.changed() => {
                        if changed.is_err() {
                            return HeldUnplacedWait::Stop;
                        }
                        match &*followed.borrow_and_update() {
                            RelayOwnerOrder::Serve => {
                                **hand_on = None;
                                HeldUnplacedWait::Continue
                            }
                            RelayOwnerOrder::HandOn(order) => {
                                order.batch_left();
                                **hand_on = Some(order.clone());
                                HeldUnplacedWait::Continue
                            }
                            RelayOwnerOrder::End => HeldUnplacedWait::Stop,
                        }
                    }
                    changed = unplaced_changes.changed() => {
                        if changed.is_err() {
                            HeldUnplacedWait::Stop
                        } else {
                            HeldUnplacedWait::Continue
                        }
                    }
                    () = until_branch_partition_change(
                        runtime,
                        domain,
                        *followed_parametrizer,
                        unit,
                        partition_changes,
                    ), if !**partition_changed => {
                        **partition_changed = true;
                        HeldUnplacedWait::Continue
                    }
                    Some(delivered) = deliveries.join_next() => {
                        delivered.discarded(
                            "a delivery's panic ends the process, and only the runtime's \
                             shutdown, which ends the owner with it, cancels a delivery",
                        );
                        if let Some(order) = hand_on.as_ref() {
                            order.batch_left();
                        }
                        HeldUnplacedWait::Continue
                    }
                    batch = receiver.recv_held(), if is_stopping && !**partition_changed => match batch {
                        Some(batch) => HeldUnplacedWait::Admit(batch),
                        None => HeldUnplacedWait::Stop,
                    },
                    () = wait_domain_stopping_change(domain_stopping.as_mut()) => {
                        HeldUnplacedWait::Continue
                    }
                }
            })
            .await;
        match step {
            HeldUnplacedWait::Admit(batch) => {
                let completion = services.begin_owner_batch_completion(unit);
                services.observe_owner_buffer_length(unit, &branches.global_metrics);
                held_unplaced.push_back((batch, completion));
                HeldUnplacedLoop::Continue
            }
            HeldUnplacedWait::Continue => HeldUnplacedLoop::Continue,
            HeldUnplacedWait::Stop => HeldUnplacedLoop::Stop,
        }
    }
}

/// Waits for the parametrizer partition of `unit` to publish a removal or a drain, or to replace
/// this node's view of its table. A schedule change can replace the partition's service while the
/// relay unit's task keeps running; the task then follows the service that replaced it, and acts
/// on the replacement as on a change. An unparametrized relay follows nothing.
pub(in crate::runtime) async fn until_branch_partition_change(
    runtime: &Runtime,
    domain: &DomainName,
    parametrizer: Option<&ParametrizerName>,
    unit: Unit,
    changes: &mut Option<watch::Receiver<u64>>,
) {
    let Some(receiver) = changes.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    if receiver.changed().await.is_ok() {
        return;
    }
    *changes = parametrizer
        .and_then(|parametrizer| runtime.branch_partition_changes(domain, parametrizer, unit));
    if changes.is_none() {
        std::future::pending::<()>().await;
    }
}

/// What a relay owner task releases if it ends before the end of its loop, as an enforced stop
/// ends it, at once and wherever it is: the owner buffer it activated and its unit's metrics. A
/// task that reaches the end of its loop releases them there, in order, and disarms this.
struct RelayOwnerRelease {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    unit: Unit,
    services: Arc<RelayBoundaryServices>,
    owner_buffer: StdArc<RelayOwnerBuffer>,
    armed: bool,
}

impl Drop for RelayOwnerRelease {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.services
            .deactivate_owner_buffer(self.unit, &self.owner_buffer);
        self.runtime
            .inner
            .metrics
            .remove_relay_unit(&self.domain, &self.relay, self.unit);
    }
}
