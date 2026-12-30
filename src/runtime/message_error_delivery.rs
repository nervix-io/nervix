//! Buffered delivery and acknowledgement of prepared message-error routes.
//!
//! Layer: data plane.
//! - **Owns.** Each route's branch buffers, flush cadence, relay delivery and source ACK lease.
//! - **Depends on.** Bound route plans, relay services and the domain clock.
//! - **Must not know.** Scheduled Models, error-route selection or VM compilation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "message-error route installation binds its retained execution handle"
    )
)]

use nervix_models::{DomainName, StopCutKind, StopCuts};

use super::{message_error::MessageErrorHandlingError, *};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the error route admits one pending batch before applying backpressure"
    )
)]
const ERROR_DELIVERY_CAPACITY: usize = 1;

#[derive(Clone)]
pub(super) struct MessageErrorRouteTarget {
    pub(super) services: Arc<RelayBoundaryServices>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a routed message error retains and observes its own acknowledgement roots"
    )
)]
pub(super) struct MessageErrorDelivery {
    pub(super) batch: RelayRecordBatch,
    pub(super) source_acks: Vec<AckSet>,
    /// The work of the graph node that raised the error, from when its route buffers the record
    /// until the error relay accepted it. A record published at once is part of its row's work.
    pub(super) work: Option<NodeQuiesceWorkGuard>,
}

struct PendingMessageErrorDelivery {
    deliveries: Vec<MessageErrorDelivery>,
    estimated_bytes: u64,
    flush_timer: BranchBufferTimer,
}

impl PendingMessageErrorDelivery {
    fn ack_source_alive(&self) {
        for delivery in &self.deliveries {
            delivery.ack_source_alive();
        }
    }
}

impl MessageErrorDelivery {
    fn ack_source_alive(&self) {
        for ack in &self.source_acks {
            ack.ack_alive();
        }
    }
}

pub(super) struct MessageErrorRouteRuntime {
    sender: mpsc::Sender<MessageErrorDelivery>,
    shutdown: watch::Sender<bool>,
    /// The work counters of the graph node whose messages failed, from the route's activation on.
    quiesce: nervix_primitives::sync::blocking::OnceLock<Arc<NodeQuiesceCounters>>,
    /// The records the teardown of the domain kept the worker from handing to its relay.
    cut_records: Arc<AtomicU64>,
    task: nervix_primitives::sync::blocking::Mutex<MessageErrorRouteState>,
}

enum MessageErrorRouteState {
    Prepared {
        input: mpsc::Receiver<MessageErrorDelivery>,
        shutdown: watch::Receiver<bool>,
    },
    Running(JoinHandle<()>),
    Ended,
}

struct MessageErrorRouteTask {
    runtime: Runtime,
    /// What the worker's flushes reserve through: it counts for the graph node whose messages
    /// failed, and is admitted as the node's own work is, also while a quiesce holds that graph
    /// node.
    executor: Executor,
    route: MessageErrorRouteKey,
    target: MessageErrorRouteTarget,
    flush_policy: RuntimeFlushPolicy,
    quiesce: Arc<NodeQuiesceCounters>,
    cut_records: Arc<AtomicU64>,
    /// Whether the worker ends, or its domain has stopped, so a record it cannot hand on is cut
    /// with the domain's graph.
    ending: bool,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "error delivery accumulates work by branch; move that work to the branch in https://app.clickup.com/t/86bd1z3eg"
        )
    )]
    pending: HashMap<Option<BranchKey>, PendingMessageErrorDelivery>,
    /// The node's installed remote acknowledgement timing, kept from the task's start. The beat
    /// that keeps buffered errors' source acknowledgements alive reads its committed alive interval
    /// here as the beat is armed.
    remote_ack_timing: SharedRemoteAckTiming,
}

impl MessageErrorRouteRuntime {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "install or terminate the retained message error route task"
        )
    )]
    pub(super) fn prepare() -> Arc<Self> {
        let (sender, input) = mpsc::channel(ERROR_DELIVERY_CAPACITY);
        let (shutdown, shutdown_rx) = watch::channel(false);
        Arc::new(Self {
            sender,
            shutdown,
            quiesce: nervix_primitives::sync::blocking::OnceLock::new(),
            cut_records: Arc::default(),
            task: nervix_primitives::sync::blocking::Mutex::new(MessageErrorRouteState::Prepared {
                input,
                shutdown: shutdown_rx,
            }),
        })
    }

    #[cfg(test)]
    fn new(runtime: Runtime, plan: &BoundMessageErrorRoute) -> Arc<Self> {
        let route = Self::prepare();
        assert!(route.activate(runtime, plan));
        route
    }

    /// Starts only at successful running publication. An unchanged bound handle starts once.
    fn activate(&self, runtime: Runtime, plan: &BoundMessageErrorRoute) -> bool {
        let mut state = self.task.lock();
        if !matches!(*state, MessageErrorRouteState::Prepared { .. }) {
            return false;
        }
        let MessageErrorRouteState::Prepared {
            input,
            shutdown: shutdown_rx,
        } = std::mem::replace(&mut *state, MessageErrorRouteState::Ended)
        else {
            unreachable!("the prepared state was checked while holding its lifecycle lock")
        };
        // A route owes the force-flush generations of the node whose messages failed. The
        // obligation is registered before the task starts, so a generation requested between the
        // spawn and the first poll is still owed by this route rather than missed.
        let quiesce = runtime.node_quiesce_counters(&plan.key.domain, plan.key.node.clone());
        let force_flush = runtime.force_flush_participant(&plan.key.domain, quiesce.clone());
        self.quiesce
            .set(quiesce.clone())
            .assured("only the one activation of a prepared route sets its counters");
        let flush_policy = plan
            .flush_policy
            .assured("only a buffered prepared message-error route creates a delivery task");
        let task = nervix_primitives::task::spawn(
            MessageErrorRouteTask {
                remote_ack_timing: runtime.remote_ack_timing().clone(),
                executor: runtime.unit_executor(&quiesce).outside_quiesce(),
                runtime,
                route: plan.key.clone(),
                target: plan.target.clone(),
                flush_policy,
                quiesce,
                cut_records: self.cut_records.clone(),
                ending: false,
                pending: HashMap::default(),
            }
            .run(input, shutdown_rx, force_flush),
        );
        *state = MessageErrorRouteState::Running(task);
        true
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "install or terminate the retained message error route task"
        )
    )]
    async fn shutdown(&self) {
        self.shutdown.send_replace(true);
        let state = std::mem::replace(&mut *self.task.lock(), MessageErrorRouteState::Ended);
        if let MessageErrorRouteState::Running(task) = state {
            task.join_after_shutdown("message error delivery").await;
        }
    }
}

impl MessageErrorRouteTask {
    /// Reports that the records of `acks`, one for each, did not reach the error relay.
    fn report_failure(&self, acks: &[AckSet], reason: String) {
        if self.ending {
            self.cut_records
                .fetch_add(acks.len().arch_into(), Ordering::AcqRel);
        }
        self.runtime.events().report_error(reason.clone());
        warn!(
            domain = self.route.domain.as_str(),
            node_kind = self.route.node.kind.as_str(),
            node = self.route.node.identifier.as_str(),
            error_relay = self.route.error_relay.as_str(),
            reason = %reason,
            "runtime node failed to flush message errors"
        );
        for ack in acks {
            ack.no_ack(reason.clone());
        }
    }

    fn ack_pending_alive(&self) {
        for pending in self.pending.values() {
            pending.ack_source_alive();
        }
    }

    fn pending_acks(&self) -> AckSet {
        AckSet::merged(
            self.pending
                .values()
                .flat_map(|pending| &pending.deliveries)
                .flat_map(|delivery| delivery.source_acks.iter().cloned()),
        )
    }

    async fn flush_key(&mut self, key: &Option<BranchKey>) {
        let pending_acks = self.pending_acks();
        let Some(pending) = self.pending.remove(key) else {
            return;
        };
        let mut batches = Vec::with_capacity(pending.deliveries.len());
        let mut source_acks = Vec::new();
        // The records stay work of their graph node until the relay accepted or refused them.
        let mut counted = Vec::with_capacity(pending.deliveries.len());
        for delivery in pending.deliveries {
            nervix_primitives::task::consume_budget().await;
            pending_acks.ack_alive();
            batches.push(delivery.batch);
            source_acks.extend(delivery.source_acks);
            counted.push(delivery.work);
        }
        let batch = match RelayRecordBatch::concat(batches) {
            Ok(batch) => batch,
            Err(error) => {
                self.report_failure(
                    &source_acks,
                    format!(
                        "{} '{}' failed to concatenate buffered message errors for relay '{}' in \
                         domain '{}': {}",
                        self.route.node.kind.as_str(),
                        self.route.node.identifier.as_str(),
                        self.route.error_relay.as_str(),
                        self.route.domain.as_str(),
                        error
                    ),
                );
                return;
            }
        };
        let flushed = self
            .remote_ack_timing
            .keep_alive_while(
                &pending_acks,
                std::pin::pin!(self.runtime.ingest_stream_boundary_message(
                    &self.route.domain,
                    &self.route.error_relay,
                    &self.target.services,
                    &batch,
                    &self.executor,
                    OwnerEntry::Produced,
                )),
            )
            .await;
        if let Err(rejected) = flushed {
            // The relay's owner on another node can take the first records before the rest fails.
            let refused = rejected.release_taken(&source_acks);
            self.report_failure(
                refused,
                format!(
                    "{} '{}' failed to flush message errors to relay '{}' in domain '{}'",
                    self.route.node.kind.as_str(),
                    self.route.node.identifier.as_str(),
                    self.route.error_relay.as_str(),
                    self.route.domain.as_str()
                ),
            );
            return;
        }
        for ack in source_acks {
            ack.ack_success();
        }
        drop(counted);
    }

    /// Buffers `delivery` until its route flushes. While a drain waits for this graph node's work
    /// the record leaves at once, since the drain's own flush may have run before the record came.
    async fn accept(&mut self, mut delivery: MessageErrorDelivery, domain_clock: &DomainClock) {
        if delivery.work.is_none() {
            delivery.work = Some(NodeQuiesceWorkGuard::begin(self.quiesce.clone()));
        }
        let key = delivery.batch.key.clone();
        let estimated_bytes = delivery.batch.estimated_bytes();
        if !self.pending.contains_key(&key) {
            let snapshot = match domain_clock.snapshot() {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    self.ending |= domain_clock.is_stopping();
                    self.report_failure(
                        &delivery.source_acks,
                        format!(
                            "message-error route for '{}' in domain '{}' could not read its flush \
                             clock: {error:#}",
                            self.route.node.identifier.as_str(),
                            self.route.domain.as_str(),
                        ),
                    );
                    return;
                }
            };
            let mut flush_timer = BranchBufferTimer::default();
            if let Err(error) = flush_timer.arm_flush(self.flush_policy, domain_clock, &snapshot) {
                self.report_failure(
                    &delivery.source_acks,
                    format!(
                        "message-error route for '{}' in domain '{}' could not start its flush \
                         deadline: {error:#}",
                        self.route.node.identifier.as_str(),
                        self.route.domain.as_str(),
                    ),
                );
                return;
            }
            self.pending.insert(
                key.clone(),
                PendingMessageErrorDelivery {
                    deliveries: Vec::new(),
                    estimated_bytes: 0,
                    flush_timer,
                },
            );
        }
        let pending = self
            .pending
            .get_mut(&key)
            .verified("the message-error buffer is inserted above when it is absent");
        pending.estimated_bytes = pending
            .estimated_bytes
            .checked_add(estimated_bytes)
            .assured("both counts estimate bytes of batches this node already holds in memory");
        pending.deliveries.push(delivery);
        if self
            .flush_policy
            .size_boundary_reached(pending.estimated_bytes)
            || self.quiesce.is_drain_observed()
        {
            self.flush_key(&key).await;
        }
    }

    async fn flush_due(&mut self, domain_clock: &DomainClock) -> BranchBufferTimingResult<()> {
        let snapshot = domain_clock
            .snapshot()
            .map_err(|error| error.change_context(BranchBufferTimingError::LogicalDeadline))?;
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "error delivery accumulates work by branch; move that work to the branch in https://app.clickup.com/t/86bd1z3eg"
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

    async fn flush_all(&mut self) {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "error delivery accumulates work by branch; move that work to the branch in https://app.clickup.com/t/86bd1z3eg"
            )
        )]
        let keys = self.pending.keys().cloned().collect::<Vec<_>>();
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            self.flush_key(&key).await;
        }
    }

    fn flush_deadlines(&self) -> Vec<BranchBufferDeadline> {
        self.pending
            .values()
            .filter_map(|pending| pending.flush_timer.deadline())
            .collect()
    }

    /// Releases every buffered message error for one force-flush generation.
    ///
    /// The generation covers the deliveries the channel holds when it arrives: they are accepted
    /// into their branch buffers before those buffers are released. Deliveries that land later
    /// belong to the next generation, so a failing source cannot extend one flush indefinitely.
    async fn force_flush(
        &mut self,
        input: &mut mpsc::Receiver<MessageErrorDelivery>,
        domain_clock: &DomainClock,
    ) {
        let ready = input.len();
        for _ in 0..ready {
            nervix_primitives::task::consume_budget().await;
            let Ok(delivery) = input.try_recv() else {
                break;
            };
            self.accept(delivery, domain_clock).await;
        }
        self.flush_all().await;
    }

    /// Accepts everything already sent to this route, then releases every buffer.
    ///
    /// Closing the channel first is what bounds the drain. A record still waiting for room goes
    /// back to the row that raised it, which publishes it itself, as a row that fails afterwards
    /// does, rather than joining a buffer that nothing will publish.
    async fn drain_and_flush(
        &mut self,
        input: &mut mpsc::Receiver<MessageErrorDelivery>,
        domain_clock: &DomainClock,
    ) {
        self.ending = true;
        input.close();
        while let Some(delivery) = input.recv().await {
            nervix_primitives::task::consume_budget().await;
            self.accept(delivery, domain_clock).await;
        }
        self.flush_all().await;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the retained message error route processes each admitted error delivery and \
                      flush poll"
        )
    )]
    async fn run(
        mut self,
        mut input: mpsc::Receiver<MessageErrorDelivery>,
        mut shutdown_rx: watch::Receiver<bool>,
        mut force_flush: DomainForceFlushParticipant,
    ) {
        let domain_clock = match nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "this task or branch transition attaches its retained domain clock before executing \
             in the selected lifetime",
            self.runtime.bind_domain_clock(&self.route.domain)
        ) {
            Ok(clock) => clock,
            Err(error) => {
                self.runtime.events().report_error(format!(
                    "message-error route for '{}' in domain '{}' could not bind its flush clock: \
                     {error:#}",
                    self.route.node.identifier.as_str(),
                    self.route.domain.as_str(),
                ));
                return;
            }
        };
        // The alive interval the beat of the buffered errors waits, read when the beat is first
        // armed and read again for the beat after it fires.
        let remote_ack_timing = self.remote_ack_timing.clone();
        let mut beat_interval = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let flush_deadlines = self.flush_deadlines();
            let has_flush_deadlines = !flush_deadlines.is_empty();
            if !has_flush_deadlines {
                beat_interval = None;
            }
            nervix_primitives::select! {
                biased;
                // A signalled stop and a dropped sender both mean the owner is gone, and this
                // arm drains and finishes either way, so the outcome carries nothing to read.
                _ = shutdown_rx.changed() => {
                    self.drain_and_flush(&mut input, &domain_clock).await;
                    break;
                }
                completion = force_flush.changed() => {
                    let Ok(completion) = completion else {
                        // The domain's coordinator is gone, so the domain is being torn down and no
                        // later generation can arrive. Release everything this route holds now.
                        self.drain_and_flush(&mut input, &domain_clock).await;
                        break;
                    };
                    self.force_flush(&mut input, &domain_clock).await;
                    completion.complete();
                }
                result = wait_for_branch_buffer_deadlines(&domain_clock, flush_deadlines),
                    if has_flush_deadlines =>
                {
                    if let Err(error) = result {
                        let acks = self.pending_acks();
                        self.report_failure(
                            &[acks],
                            format!(
                                "message-error route for '{}' in domain '{}' could not wait for \
                                 its flush deadline: {error:#}",
                                self.route.node.identifier.as_str(),
                                self.route.domain.as_str(),
                            ),
                        );
                        self.flush_all().await;
                        break;
                    }
                    if let Err(error) = self.flush_due(&domain_clock).await {
                        let acks = self.pending_acks();
                        self.report_failure(
                            &[acks],
                            format!(
                                "message-error route for '{}' in domain '{}' could not inspect \
                                 its flush deadline: {error:#}",
                                self.route.node.identifier.as_str(),
                                self.route.domain.as_str(),
                            ),
                        );
                        self.flush_all().await;
                        break;
                    }
                }
                _ = remote_ack_timing.ack_alive_beat(&mut beat_interval),
                    if has_flush_deadlines =>
                {
                    self.ack_pending_alive();
                    beat_interval = None;
                }
                delivery = input.recv() => {
                    let Some(delivery) = delivery else {
                        self.flush_all().await;
                        break;
                    };
                    self.accept(delivery, &domain_clock).await;
                }
            }
        }
    }
}

impl Runtime {
    /// Prepared routes bind their worker before the domain publishes the revision. Replacement
    /// ends the exact preceding worker and drains what it already accepted.
    pub(super) fn install_message_error_route(
        &self,
        plan: &BoundMessageErrorRoute,
    ) -> Arc<MessageErrorRouteRuntime> {
        let route = plan
            .delivery
            .as_ref()
            .assured("binding prepared the buffered route handle")
            .clone();
        if !route.activate(self.clone(), plan) {
            return route;
        }
        if let Some(predecessor) = self.inner.message_error_routes.get(&plan.key) {
            predecessor.shutdown.send_replace(true);
        }
        let predecessor = self
            .inner
            .message_error_routes
            .insert(plan.key.clone(), route.clone());
        if let Some(predecessor) = predecessor {
            nervix_primitives::task::spawn(async move {
                predecessor.shutdown().await;
            });
        }
        route
    }

    pub(super) fn retire_unselected_message_error_routes(
        &self,
        domain: &DomainName,
        selected: &HashMap<MessageErrorRouteKey, Arc<BoundMessageErrorRoute>>,
    ) {
        let keys = self
            .inner
            .message_error_routes
            .iter()
            .filter_map(|entry| {
                (&entry.key().domain == domain
                    && selected
                        .get(entry.key())
                        .is_none_or(|plan| plan.flush_policy.is_none()))
                .then_some(entry.key().clone())
            })
            .collect::<Vec<_>>();
        for key in keys {
            if let Some((_, route)) = self.inner.message_error_routes.remove(&key) {
                route.shutdown.send_replace(true);
                nervix_primitives::task::spawn(async move {
                    route.shutdown().await;
                });
            }
        }
    }

    /// Hands `delivery` to the worker that buffers the records of `route` until its flush.
    ///
    /// A worker ends when a later revision replaces its route or no longer holds it, and publishes
    /// every record it took. One it did not take comes back and is published at once, as the
    /// worker's flush would have: the row is already handled by the arm of the revision it failed
    /// in, and a planned change never refuses it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each failed record sends directly to the worker retained by its prepared \
                      route"
        )
    )]
    pub(super) async fn buffer_message_error_delivery(
        &self,
        executor: &Executor,
        route: &BoundMessageErrorRoute,
        worker: &MessageErrorRouteRuntime,
        mut delivery: MessageErrorDelivery,
    ) -> error_stack::Result<(), MessageErrorHandlingError> {
        delivery.ack_source_alive();
        // The failed row still counts as its graph node's work here, so a drain never misses its
        // record on the way to the worker.
        delivery.work = worker
            .quiesce
            .get()
            .map(|counters| NodeQuiesceWorkGuard::begin(counters.clone()));
        let delivery = match worker.sender.try_send(delivery) {
            Ok(()) => return Ok(()),
            Err(mpsc::error::TrySendError::Full(delivery)) => {
                // The record waits for room inside its send, so the row's acknowledgements are
                // renewed through their own handles.
                let waiting = delivery.source_acks.clone();
                let taken = route
                    .target
                    .services
                    .remote_ack_timing
                    .keep_alive_while_pending(waiting.as_slice(), worker.sender.send(delivery))
                    .await;
                match taken {
                    Ok(()) => return Ok(()),
                    Err(mpsc::error::SendError(delivery)) => delivery,
                }
            }
            Err(mpsc::error::TrySendError::Closed(delivery)) => delivery,
        };
        self.publish_message_error_delivery(executor, route, delivery)
            .await
    }

    /// Publishes `delivery` to its relay now, through `executor` of the unit whose message failed,
    /// and resolves the rows it handles once the relay accepted it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each failed record of an unbuffered route publishes through its prepared \
                      relay services"
        )
    )]
    pub(super) async fn publish_message_error_delivery(
        &self,
        executor: &Executor,
        route: &BoundMessageErrorRoute,
        delivery: MessageErrorDelivery,
    ) -> error_stack::Result<(), MessageErrorHandlingError> {
        let services = &route.target.services;
        let published = services
            .remote_ack_timing
            .keep_alive_while_pending(
                delivery.source_acks.as_slice(),
                std::pin::pin!(self.ingest_stream_boundary_message(
                    &route.key.domain,
                    &route.key.error_relay,
                    services,
                    &delivery.batch,
                    executor,
                    OwnerEntry::Produced,
                )),
            )
            .await;
        if published.is_err() {
            return Err(Report::new(MessageErrorHandlingError::RelayRejected {
                domain: route.key.domain.clone(),
                node: route.key.node.clone(),
                relay: route.key.error_relay.clone(),
            }));
        }
        for acks in delivery.source_acks {
            acks.ack_success();
        }
        Ok(())
    }

    /// The nodes of `domain` whose error arms batch records on this node for one of `relays`.
    pub(super) fn nodes_batching_errors_for(
        &self,
        domain: &DomainName,
        relays: &BTreeSet<RelayName>,
    ) -> BTreeSet<NodeRef> {
        let mut nodes = BTreeSet::new();
        for entry in self.inner.message_error_routes.iter() {
            let key = entry.key();
            if &key.domain == domain && relays.contains(&key.error_relay) {
                nodes.insert(key.node.clone());
            }
        }
        nodes
    }

    /// Ends the error routes of `node` in `domain`, which a drop destroyed, as a domain's
    /// teardown ends every route of its own.
    pub(super) async fn stop_message_error_routes_of_node(
        &self,
        domain: &DomainName,
        node: &NodeRef,
    ) {
        let mut keys = Vec::new();
        for entry in self.inner.message_error_routes.iter() {
            let key = entry.key();
            if &key.domain == domain && &key.node == node {
                keys.push(key.clone());
            }
        }
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            if let Some((_, route)) = self.inner.message_error_routes.remove(&key) {
                route.shutdown().await;
            }
        }
    }

    /// Ends every error route of `domain`, and answers the records of its emitters that a route had
    /// taken and could no longer hand to its relay. The teardown's view of the graph leaves the
    /// emitters out, and with them what their routes hold; every other node's entry counts it.
    pub(super) async fn stop_message_error_routes_for_domain(
        &self,
        domain: &DomainName,
    ) -> StopCuts {
        let mut cuts = StopCuts::default();
        let keys = self
            .inner
            .message_error_routes
            .iter()
            .filter_map(|entry| (&entry.key().domain == domain).then_some(entry.key().clone()))
            .collect::<Vec<_>>();
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            if let Some((_, route)) = self.inner.message_error_routes.remove(&key) {
                route.shutdown().await;
                if key.node.kind == ModelKind::Emitter {
                    cuts.add(
                        key.node,
                        StopCutKind::EmitterUndelivered,
                        route.cut_records.load(Ordering::Acquire),
                    );
                }
            }
        }
        cuts
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(super) mod tests {
    use nervix_primitives::time::timeout;

    use super::*;

    fn named<N>(raw: &str) -> N
    where
        N: for<'a> TryFrom<&'a str>,
        for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
    {
        N::try_from(raw).expect("valid name")
    }

    pub(super) fn test_delivery() -> (MessageErrorDelivery, AckCompletion) {
        let schema = Arc::new(compile_schema(&nervix_models::CreateSchema {
            labels: Default::default(),
            name: named("message_error"),
            fields: Vec::new(),
        }));
        let batch = RelayRecordBatch::single(schema, None, test_runtime_row([]), AckSet::empty())
            .expect("message-error batch must build");
        let (source_acks, completion) = AckSet::root();
        (
            MessageErrorDelivery {
                batch,
                source_acks: vec![source_acks],
                work: None,
            },
            completion,
        )
    }

    pub(in crate::runtime) fn test_plan(
        route: MessageErrorRouteKey,
        target: MessageErrorRouteTarget,
        flush_policy: RuntimeFlushPolicy,
    ) -> Arc<BoundMessageErrorRoute> {
        let schema = Arc::new(compile_schema(&nervix_models::CreateSchema {
            labels: Default::default(),
            name: named("message_error"),
            fields: Vec::new(),
        }));
        let materialized = HashMap::default();
        let lookups = HashMap::default();
        let parametrization = ResolvedParametrization::unparametrized();
        let lowered = lower_route_construction(
            &RouteConstruction::default(),
            SemanticScopePolicy::read_write("error_output", "error_output"),
        )
        .expect("the empty test error SET lowers");
        let program = compile_message_error_set_program(
            &route.node.identifier,
            &lowered,
            schema.clone(),
            MessageErrorCompileSchemas::default(),
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &materialized,
                available_lookups: &lookups,
                current_parametrization: &parametrization,
                udfs: None,
            },
        )
        .expect("an empty test error record compiles");
        Arc::new(BoundMessageErrorRoute {
            key: route,
            schema,
            target,
            parametrization,
            program,
            flush_policy: Some(flush_policy),
            delivery: Some(MessageErrorRouteRuntime::prepare()),
        })
    }

    pub(super) fn test_task(
        flush_policy: RuntimeFlushPolicy,
        fanout: RelayBoundaryFanout,
    ) -> (MessageErrorRouteTask, RelayOwnerTask) {
        let runtime = Runtime::default();
        let domain = DomainName::try_from("test").expect("valid domain");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let node = NodeRef::new(ModelKind::Emitter, named::<ModelName>("notifications"));
        let quiesce = runtime.node_quiesce_counters(&domain, node.clone());
        let task = MessageErrorRouteTask {
            remote_ack_timing: runtime.remote_ack_timing().clone(),
            executor: runtime.unit_executor(&quiesce).outside_quiesce(),
            quiesce,
            runtime,
            route: MessageErrorRouteKey {
                domain,
                node,
                site: ErrorArmsSite::Node,
                arm: ErrorArmPosition::of_index(0),
                action: 0,
                error_relay: named("emitter_errors"),
            },
            target: MessageErrorRouteTarget {
                services: Arc::new(RelayBoundaryServices::new(
                    fanout,
                    0,
                    0,
                    Vec::new(),
                    None,
                    RelayPartitioning::Whole,
                    nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
                )),
            },
            flush_policy,
            cut_records: Arc::default(),
            ending: false,
            pending: HashMap::default(),
        };
        let owner_task = task
            .runtime
            .spawn_relay_owner_task(
                &task.route.domain,
                &task.route.error_relay,
                Unit::SINGLE,
                task.target.services.clone(),
                None,
            )
            .expect("a whole relay schedules its single unit");
        (task, owner_task)
    }

    #[nervix_primitives::test]
    async fn prepared_error_workers_activate_once_and_end_when_the_plan_becomes_immediate() {
        let fanout = RelayBoundaryFanout::direct_with_capacity(
            NonZeroUsize::new(1).expect("non-zero test capacity"),
        );
        let (task, owner_task) = test_task(
            RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            },
            fanout,
        );
        let mut plan = test_plan(
            task.route.clone(),
            task.target,
            RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            },
        );
        let worker = plan
            .delivery
            .as_ref()
            .expect("buffered plan owns its worker")
            .clone();
        assert!(matches!(
            *worker.task.lock(),
            MessageErrorRouteState::Prepared { .. }
        ));
        assert!(task.runtime.inner.message_error_routes.is_empty());
        assert!(Arc::ptr_eq(
            &worker,
            &task.runtime.install_message_error_route(&plan)
        ));
        assert!(matches!(
            *worker.task.lock(),
            MessageErrorRouteState::Running(_)
        ));
        assert!(Arc::ptr_eq(
            &worker,
            &task.runtime.install_message_error_route(&plan)
        ));
        assert_eq!(task.runtime.inner.message_error_routes.len(), 1);

        let bound = Arc::get_mut(&mut plan).expect("the fixture exclusively owns its plan");
        bound.flush_policy = None;
        bound.delivery = None;
        let mut selected = HashMap::default();
        selected.insert(task.route.clone(), plan.clone());
        task.runtime
            .retire_unselected_message_error_routes(&task.route.domain, &selected);
        assert!(*worker.shutdown.borrow());
        assert!(task.runtime.inner.message_error_routes.is_empty());
        worker.shutdown().await;
        assert!(matches!(*worker.task.lock(), MessageErrorRouteState::Ended));
        assert!(!worker.activate(task.runtime, &plan));
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner stops");
    }

    /// Every task that can fail a row holds the way of that row's record to its relay, so keeping
    /// the row's sources alive on that way takes no room for a second copy of it.
    #[nervix_primitives::test]
    async fn a_failed_rows_record_is_stored_once_on_its_way_to_its_relay() {
        let immediate = RuntimeFlushPolicy::Immediate {
            minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
        };
        let (mut task, owner_task) = test_task(
            immediate,
            RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        );
        let runtime = task.runtime.clone();
        let services = task.target.services.clone();
        let plan = test_plan(
            task.route.clone(),
            MessageErrorRouteTarget {
                services: services.clone(),
            },
            immediate,
        );
        let (delivery, _completion) = test_delivery();

        let handed_on = size_of_val(&runtime.ingest_stream_boundary_message(
            &plan.key.domain,
            &plan.key.error_relay,
            &services,
            &delivery.batch,
            runtime.executor(),
            OwnerEntry::Produced,
        ));
        let published = size_of_val(&runtime.publish_message_error_delivery(
            runtime.executor(),
            &plan,
            delivery,
        ));
        assert!(
            published < 2 * handed_on,
            "a record whose way to its relay takes {handed_on} bytes is published in {published}"
        );
        let flushed = size_of_val(&task.flush_key(&None));
        assert!(
            flushed < 2 * handed_on,
            "a record whose way to its relay takes {handed_on} bytes is flushed in {flushed}"
        );
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner stops");
    }

    #[nervix_primitives::test]
    async fn runtime_report_chain_error_route_clock_wait() {
        use futures_util::FutureExt as _;

        let (mut task, owner_task) = test_task(
            RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(3600),
                max_batch_size: u64::MAX,
            },
            RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        );
        let runtime = task.runtime.clone();
        let mut events = runtime.subscribe_events();
        let clock = runtime
            .bind_domain_clock(&task.route.domain)
            .assured("the fixture installs its clock before accepting a delivery");
        let (delivery, completion) = test_delivery();
        task.accept(delivery, &clock).await;
        let (_input_tx, input) = mpsc::channel(1);
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let force_flush = runtime.force_flush_participant(
            &task.route.domain,
            runtime.node_quiesce_counters(&task.route.domain, task.route.node.clone()),
        );
        let mut running = Box::pin(task.run(input, shutdown, force_flush));
        assert!(running.as_mut().now_or_never().is_none());
        runtime
            .domain_clock_lifecycle(&domain("test"))
            .assured("the fixture keeps the flush coordinator while withdrawing its clock")
            .mark_missing();
        let Err(stopped) = clock.snapshot() else {
            panic!("withdrawing the clock publication ends the bound clock");
        };
        running.await;
        let expected = format!(
            "message-error route for 'notifications' in domain 'test' could not wait for its \
             flush deadline: the domain clock could not reach a branch-buffer deadline: domain \
             'test' clock became unavailable while waiting for a logical deadline: {stopped:#}"
        );
        assert_eq!(completion.wait().await, AckOutcome::NoAck(expected.clone()));
        let observed = timeout(Duration::from_secs(1), async {
            loop {
                let RuntimeEvent::Error(message) = events
                    .recv()
                    .await
                    .assured("the runtime retains its event bus while the route is observed");
                if message
                    .message
                    .starts_with("message-error route for 'notifications'")
                {
                    break message.message;
                }
            }
        })
        .await
        .assured("the route failure is queued before its observation deadline");
        assert_eq!(observed, expected);
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .assured("the relay owner ends after its domain clock is withdrawn");
    }

    #[nervix_primitives::test]
    async fn buffered_message_error_refreshes_source_ack_before_flush_deadline() {
        let interval = nervix_models::RemoteAckAliveInterval::DEFAULT * 4;
        let fanout = RelayBoundaryFanout::direct_with_capacity(
            NonZeroUsize::new(1).expect("non-zero test capacity"),
        );
        let (task, owner_task) = test_task(
            RuntimeFlushPolicy::Each {
                interval,
                max_batch_size: u64::MAX,
            },
            fanout,
        );
        let (sender, input) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let force_flush = task.runtime.force_flush_participant(
            &task.route.domain,
            task.runtime
                .node_quiesce_counters(&task.route.domain, task.route.node.clone()),
        );
        let task = nervix_primitives::task::spawn(task.run(input, shutdown_rx, force_flush));
        let (delivery, mut completion) = test_delivery();

        sender
            .send(delivery)
            .await
            .expect("message-error task must accept delivery");

        assert_eq!(
            nervix_primitives::time::timeout(
                nervix_models::RemoteAckAliveInterval::DEFAULT * 2,
                completion.wait_for_progress(),
            )
            .await
            .expect("pending message error must refresh its source ACK before flushing"),
            AckProgress::Alive
        );

        shutdown.send_replace(true);
        task.await.expect("message-error task must stop cleanly");
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    /// A buffered message error reports its source acknowledgement alive at the cluster's committed
    /// `REMOTE_ACK_ALIVE_INTERVAL`, not at the parameter's default.
    #[nervix_primitives::test]
    async fn buffered_message_error_refreshes_source_ack_at_the_committed_alive_interval() {
        let committed = Duration::from_millis(300);
        let fanout = RelayBoundaryFanout::direct_with_capacity(
            NonZeroUsize::new(1).expect("non-zero test capacity"),
        );
        // The flush comes long after the beat, so a delayed beat still refreshes the source ACK
        // before the flush acknowledges it.
        let (task, owner_task) = test_task(
            RuntimeFlushPolicy::Each {
                interval: committed * 20,
                max_batch_size: u64::MAX,
            },
            fanout,
        );
        crate::runtime::test_fixtures::commit_remote_ack_alive_interval(&task.runtime, committed);
        let (sender, input) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let force_flush = task.runtime.force_flush_participant(
            &task.route.domain,
            task.runtime
                .node_quiesce_counters(&task.route.domain, task.route.node.clone()),
        );
        let task = nervix_primitives::task::spawn(task.run(input, shutdown_rx, force_flush));
        let (delivery, mut completion) = test_delivery();

        let sent = Instant::now();
        sender
            .send(delivery)
            .await
            .expect("message-error task must accept delivery");
        assert_eq!(
            timeout(committed * 10, completion.wait_for_progress())
                .await
                .expect("pending message error must refresh its source ACK before flushing"),
            AckProgress::Alive
        );
        assert!(
            sent.elapsed() >= committed,
            "the source ACK was refreshed {:?} after the message error was sent, before one \
             committed alive interval of {committed:?}",
            sent.elapsed(),
        );

        shutdown.send_replace(true);
        task.await.expect("message-error task must stop cleanly");
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    #[nervix_primitives::test]
    async fn force_flush_releases_a_buffered_message_error_before_its_cadence() {
        let runtime = Runtime::default();
        let domain = DomainName::try_from("test").expect("valid domain");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let route = MessageErrorRouteKey {
            domain: domain.clone(),
            node: NodeRef::new(ModelKind::Junction, named::<ModelName>("route_orders")),
            site: ErrorArmsSite::Route(0),
            arm: ErrorArmPosition::of_index(0),
            action: 0,
            error_relay: named("route_errors"),
        };
        let target = MessageErrorRouteTarget {
            services: Arc::new(RelayBoundaryServices::new(
                RelayBoundaryFanout::direct_with_capacity(
                    NonZeroUsize::new(1).expect("non-zero test capacity"),
                ),
                0,
                0,
                Vec::new(),
                None,
                RelayPartitioning::Whole,
                nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
            )),
        };
        let owner_task = runtime
            .spawn_relay_owner_task(
                &domain,
                &route.error_relay,
                Unit::SINGLE,
                target.services.clone(),
                None,
            )
            .expect("a whole relay schedules its single unit");
        let plan = test_plan(
            route,
            target,
            RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(3600),
                max_batch_size: u64::MAX,
            },
        );
        let route_runtime = MessageErrorRouteRuntime::new(runtime.clone(), &plan);
        let (delivery, completion) = test_delivery();
        route_runtime
            .sender
            .send(delivery)
            .await
            .expect("message-error route must accept delivery");

        runtime.force_flush_domain(&domain);

        assert_eq!(
            nervix_primitives::time::timeout(Duration::from_secs(2), completion.wait())
                .await
                .expect("a force flush must publish a message error its cadence still holds"),
            AckOutcome::Ack
        );
        route_runtime.shutdown().await;
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    /// A buffered message error is work of the graph node that raised it, so a drain of that node
    /// waits for it. A record that comes while a drain waits leaves at once, with every record its
    /// branch holds: the flush the drain asked for may have run before the record came.
    #[nervix_primitives::test]
    async fn a_buffered_message_error_counts_as_work_and_leaves_at_once_while_a_drain_waits() {
        let cadence = RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3600),
            max_batch_size: u64::MAX,
        };
        let (task, owner_task) = test_task(
            cadence,
            RelayBoundaryFanout::direct_with_capacity(
                NonZeroUsize::new(1).expect("non-zero test capacity"),
            ),
        );
        let runtime = task.runtime.clone();
        let plan = test_plan(task.route.clone(), task.target.clone(), cadence);
        let worker = MessageErrorRouteRuntime::new(runtime.clone(), &plan);
        let counters = task.quiesce.clone();

        let (first, first_row) = test_delivery();
        runtime
            .buffer_message_error_delivery(runtime.executor(), &plan, &worker, first)
            .await
            .expect("the route buffers the record");
        assert_eq!(
            counters.admitted_work(),
            1,
            "the record waits for its flush"
        );

        let drain = counters.admitted_count().observe();
        let (second, second_row) = test_delivery();
        runtime
            .buffer_message_error_delivery(runtime.executor(), &plan, &worker, second)
            .await
            .expect("the route takes the second record");
        for row in [first_row, second_row] {
            let outcome = timeout(Duration::from_secs(60), row.wait())
                .await
                .expect("both records leave while the drain waits");
            assert_eq!(outcome, AckOutcome::Ack);
        }
        drop(drain);
        worker.shutdown().await;
        assert_eq!(counters.admitted_work(), 0);
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    /// A teardown's view of the graph leaves the emitters out, and with them the records their error
    /// routes hold. A route whose relay ended before it could hand such a record on therefore
    /// answers it, and refuses it to its source.
    #[nervix_primitives::test]
    async fn an_ending_route_answers_the_emitter_records_its_relay_no_longer_takes() {
        let cadence = RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3600),
            max_batch_size: u64::MAX,
        };
        let (task, owner_task) = test_task(
            cadence,
            RelayBoundaryFanout::direct_with_capacity(
                NonZeroUsize::new(1).expect("non-zero test capacity"),
            ),
        );
        let runtime = task.runtime.clone();
        let plan = test_plan(task.route.clone(), task.target.clone(), cadence);
        let worker = runtime.install_message_error_route(&plan);
        let (delivery, completion) = test_delivery();
        runtime
            .buffer_message_error_delivery(runtime.executor(), &plan, &worker, delivery)
            .await
            .expect("the route buffers the record");
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");

        let cuts = runtime
            .stop_message_error_routes_for_domain(&task.route.domain)
            .await;

        let mut expected = StopCuts::default();
        expected.add(task.route.node.clone(), StopCutKind::EmitterUndelivered, 1);
        assert_eq!(cuts, expected);
        assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
    }

    #[nervix_primitives::test]
    async fn route_replacement_drains_pending_errors_and_uses_the_new_cadence() {
        let runtime = Runtime::default();
        let domain = DomainName::try_from("test").expect("valid domain");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let route = MessageErrorRouteKey {
            domain: domain.clone(),
            node: NodeRef::new(ModelKind::Junction, named::<ModelName>("route_orders")),
            site: ErrorArmsSite::Route(0),
            arm: ErrorArmPosition::of_index(0),
            action: 0,
            error_relay: named("route_errors"),
        };
        let target = MessageErrorRouteTarget {
            services: Arc::new(RelayBoundaryServices::new(
                RelayBoundaryFanout::direct_with_capacity(
                    NonZeroUsize::new(2).expect("non-zero test capacity"),
                ),
                0,
                0,
                Vec::new(),
                None,
                RelayPartitioning::Whole,
                nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
            )),
        };
        let owner_task = runtime
            .spawn_relay_owner_task(
                &domain,
                &route.error_relay,
                Unit::SINGLE,
                target.services.clone(),
                None,
            )
            .expect("a whole relay schedules its single unit");
        let previous = test_plan(
            route.clone(),
            target.clone(),
            RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(3600),
                max_batch_size: u64::MAX,
            },
        );
        let replacement = test_plan(
            route.clone(),
            target,
            RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            },
        );
        let worker = runtime.install_message_error_route(&previous);
        let (first, first_completion) = test_delivery();
        runtime
            .buffer_message_error_delivery(runtime.executor(), &previous, &worker, first)
            .await
            .expect("the preceding route accepts its error");
        let worker = runtime.install_message_error_route(&replacement);
        let (second, second_completion) = test_delivery();
        runtime
            .buffer_message_error_delivery(runtime.executor(), &replacement, &worker, second)
            .await
            .expect("the replacement route accepts its error");

        assert_eq!(
            nervix_primitives::time::timeout(Duration::from_secs(2), first_completion.wait())
                .await
                .expect("the preceding route drains on replacement"),
            AckOutcome::Ack
        );
        assert_eq!(
            nervix_primitives::time::timeout(Duration::from_secs(2), second_completion.wait())
                .await
                .expect("the replacement applies its immediate cadence"),
            AckOutcome::Ack
        );
        let installed = runtime
            .inner
            .message_error_routes
            .get(&route)
            .expect("the replacement is installed");
        assert!(Arc::ptr_eq(
            installed.value(),
            replacement
                .delivery
                .as_ref()
                .assured("the fixture installed its route")
        ));
        drop(installed);
        runtime.stop_message_error_routes_for_domain(&domain).await;
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    #[nervix_primitives::test]
    async fn blocked_message_error_relay_delivery_refreshes_source_ack() {
        let fanout = RelayBoundaryFanout::direct_with_capacity(
            NonZeroUsize::new(1).expect("non-zero test capacity"),
        );
        let gate = fanout.dispatch_gate();
        let gate_token = gate.engage(
            Instant::now() + Duration::from_secs(2),
            "block message-error relay delivery",
        );
        let (task, owner_task) = test_task(
            RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            },
            fanout,
        );
        let (sender, input) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let force_flush = task.runtime.force_flush_participant(
            &task.route.domain,
            task.runtime
                .node_quiesce_counters(&task.route.domain, task.route.node.clone()),
        );
        let task = nervix_primitives::task::spawn(task.run(input, shutdown_rx, force_flush));
        let (delivery, mut completion) = test_delivery();

        sender
            .send(delivery)
            .await
            .expect("message-error task must accept delivery");

        assert_eq!(
            nervix_primitives::time::timeout(
                nervix_models::RemoteAckAliveInterval::DEFAULT * 2,
                completion.wait_for_progress(),
            )
            .await
            .expect("blocked message-error relay must refresh its source ACK"),
            AckProgress::Alive
        );

        gate.release(gate_token);
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        shutdown.send_replace(true);
        task.await.expect("message-error task must stop cleanly");
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    /// A row that failed under an earlier revision reaches the worker of its route after the next
    /// revision retired it. Its record is published at once, so the planned change that retired the
    /// worker neither refuses the row nor loses its record.
    #[nervix_primitives::test]
    async fn a_record_its_retired_worker_does_not_take_is_published_at_once() {
        let runtime = Runtime::default();
        let domain = DomainName::try_from("test").expect("valid domain");
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        let route = MessageErrorRouteKey {
            domain: domain.clone(),
            node: NodeRef::new(ModelKind::Junction, named::<ModelName>("route_orders")),
            site: ErrorArmsSite::Route(0),
            arm: ErrorArmPosition::of_index(0),
            action: 0,
            error_relay: named("route_errors"),
        };
        let target = MessageErrorRouteTarget {
            services: Arc::new(RelayBoundaryServices::new(
                RelayBoundaryFanout::direct_with_capacity(
                    NonZeroUsize::new(1).expect("non-zero test capacity"),
                ),
                0,
                0,
                Vec::new(),
                None,
                RelayPartitioning::Whole,
                nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
            )),
        };
        let mut published = target.services.subscription_receiver();
        let owner_task = runtime
            .spawn_relay_owner_task(
                &domain,
                &route.error_relay,
                Unit::SINGLE,
                target.services.clone(),
                None,
            )
            .expect("a whole relay schedules its single unit");
        let plan = test_plan(
            route,
            target,
            RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(3600),
                max_batch_size: u64::MAX,
            },
        );
        let worker = MessageErrorRouteRuntime::new(runtime.clone(), &plan);
        worker.shutdown().await;
        let (delivery, completion) = test_delivery();

        runtime
            .buffer_message_error_delivery(runtime.executor(), &plan, &worker, delivery)
            .await
            .expect("a retired worker's record is published");

        assert_eq!(completion.wait().await, AckOutcome::Ack);
        timeout(Duration::from_secs(2), published.recv())
            .await
            .expect("the relay's subscriber sees the record it accepted")
            .expect("the relay keeps its subscribers");
        owner_task
            .stop(crate::runtime::TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "message_error_delivery_shuttle_tests.rs"]
mod shuttle_tests;
