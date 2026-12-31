//! What holds up the wait for everything a node holds, and what does not, one owner at a time.

use nervix_models::{CoordinationIdentity, EmitterName, EntityGateTargets, IngestorName};
use nervix_primitives::sync::atomic::AtomicU64;
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::{
    entity_gate::{EntityGateLease, EntityGateOperationError},
    force_flush::DomainForceFlushParticipant,
    relay_transit::RelayTransitStay,
    test_fixtures::{install_unpaced_test_domain, test_reader, test_services_of, valued_batch},
};

const FLUSHES_OPEN: &str = "the domain's flush coordinator stays open while the test runs";

/// Graph nodes of one running domain on one node. `asked` names those the wait is about.
pub(super) struct RunningNode {
    pub(super) runtime: Runtime,
    domain: DomainName,
    asked: BTreeSet<NodeRef>,
    /// How many planned moves were begun.
    moves: AtomicU64,
}

/// A planned move of one unit, as this node takes part in it.
pub(super) struct PlannedMove {
    runtime: Runtime,
    domain: DomainName,
    coordination: nervix_models::GateOperation,
    unit: NodeUnitRef,
}

impl PlannedMove {
    /// Closes the gate of the move, with `relays` fenced for it.
    async fn engage(
        &self,
        relays: &[RelayName],
        within: Duration,
    ) -> Result<(), Report<EntityGateOperationError>> {
        self.runtime
            .engage_entity_gate_operation(
                &self.coordination,
                &self.domain,
                relays,
                &EntityGateTargets::Units(vec![self.unit.clone()]),
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + within,
                    reason: "a planned move",
                },
            )
            .await
    }

    /// Has the move find its unit drained, which freezes the unit for it.
    fn freeze(&self) {
        let drained = self
            .runtime
            .entity_gate_operation_drain_status(
                &self.coordination,
                &self.domain,
                &[],
                &EntityGateTargets::Units(vec![self.unit.clone()]),
                EntityGatePurpose::OwnershipHandoff,
                nervix_interconnect::EntityDrainStep::Settle,
            )
            .assured("the move holds its gate");
        assert!(drained.is_drained(), "the unit holds nothing");
    }

    pub(super) async fn let_go(self) {
        self.runtime
            .release_entity_gate_operation(&self.coordination, &self.domain)
            .await
            .assured("the node releases the hold while its runtime runs");
    }
}

/// A producer on the node that sends into one relay.
pub(super) struct Producer {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    services: Arc<RelayBoundaryServices>,
}

impl Producer {
    /// Sends one batch, for whose record nobody waits.
    pub(super) async fn send(&self) {
        let batch = valued_batch(None, 1, AckSet::empty());
        self.runtime
            .ingest_stream_boundary_message(&self.domain, &self.relay, &self.services, &batch)
            .await
            .assured("the relay has a place left for the batch");
    }
}

impl RunningNode {
    pub(super) fn new() -> Self {
        Self {
            runtime: Runtime::default(),
            domain: domain("grows"),
            asked: BTreeSet::new(),
            moves: AtomicU64::new(0),
        }
    }

    pub(super) fn ask(&mut self, node: &NodeRef) {
        self.asked.insert(node.clone());
    }

    pub(super) fn unit(&self, node: &NodeRef) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(node.clone().in_domain(&self.domain), Unit::SINGLE)
    }

    /// The trackers a running ingestor's task resolves as it starts.
    pub(super) fn ingestor(&self, name: &str) -> (NodeRef, IngestorAckRootTrackers) {
        let ingestor = named::<IngestorName>(name);
        let roots = self
            .runtime
            .ingestor_ack_root_trackers(&self.domain, &ingestor, Unit::SINGLE);
        let node = NodeRef::new(ModelKind::Ingestor, ModelName::from(&ingestor));
        (node, roots)
    }

    fn tracker(&self, ingestor: &NodeRef) -> Arc<AckRootTracker> {
        self.runtime
            .inner
            .in_flight_by_ingestor
            .get(&self.unit(ingestor))
            .assured("the test resolved this ingestor's trackers")
            .value()
            .clone()
    }

    pub(super) fn relay(&self, name: &str) -> (NodeRef, RelayBoundaryFanout) {
        let node = NodeRef::new(ModelKind::Relay, named::<ModelName>(name));
        let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero!(4_usize));
        self.runtime
            .inner
            .relay_boundary_fanouts
            .insert(node.clone().in_domain(&self.domain), fanout.clone());
        (node, fanout)
    }

    /// Has the domain run a producer that sends into the relay `name`, which `fanout` belongs to.
    pub(super) fn producer(&self, name: &str, fanout: &RelayBoundaryFanout) -> Producer {
        install_unpaced_test_domain(&self.runtime, &self.domain);
        Producer {
            runtime: self.runtime.clone(),
            domain: self.domain.clone(),
            relay: named(name),
            services: test_services_of(fanout.clone()),
        }
    }

    fn junction(&self, name: &str) -> (NodeRef, DomainForceFlushParticipant) {
        let node = NodeRef::new(ModelKind::Junction, named::<ModelName>(name));
        let flushes = self.flushes_of(&node);
        (node, flushes)
    }

    /// The flushes the task that runs `node` is asked for.
    pub(super) fn flushes_of(&self, node: &NodeRef) -> DomainForceFlushParticipant {
        let counters = self
            .runtime
            .node_quiesce_counters(&self.domain, node.clone());
        self.runtime.force_flush_participant(&self.domain, counters)
    }

    /// An emitter that holds `held` messages and has not failed to publish any.
    pub(super) fn emitter(&self, name: &str, held: usize) -> (NodeRef, Arc<EmitterHeldMessages>) {
        let node = NodeRef::new(ModelKind::Emitter, named::<ModelName>(name));
        let messages = Arc::new(EmitterHeldMessages::counting(held, held));
        let unit = self.unit(&node);
        self.runtime
            .inner
            .emitter_buffers
            .insert(unit.clone(), messages.clone());
        self.runtime.emitter_status(&unit);
        (node, messages)
    }

    /// Has the emitter `name` find its destination down, once the answer is called: it keeps its
    /// messages and waits to publish them again.
    pub(super) fn failed_publish(&self, name: &str) -> impl FnOnce() + Send + use<> {
        let runtime = self.runtime.clone();
        let domain = self.domain.clone();
        let emitter = named::<EmitterName>(name);
        move || {
            runtime.record_emitter_transient_error_with_backoff(
                &domain,
                &emitter,
                "the destination is down",
                Duration::from_secs(60),
            );
        }
    }

    /// An emitter that holds `held` messages and waits to try a failed publish again.
    pub(super) fn failing_emitter(
        &self,
        name: &str,
        held: usize,
    ) -> (NodeRef, Arc<EmitterHeldMessages>) {
        let failing = self.emitter(name, held);
        self.failed_publish(name)();
        failing
    }

    fn plan_a_move(&self, node: &NodeRef) -> PlannedMove {
        let operation = self.moves.fetch_add(1, Ordering::Relaxed);
        PlannedMove {
            runtime: self.runtime.clone(),
            domain: self.domain.clone(),
            coordination: nervix_models::GateOperation::Coordination(CoordinationIdentity::new(
                named("coordinator"),
                1,
                operation,
            )),
            unit: NodeUnitRef::new(node.clone(), Unit::SINGLE),
        }
    }

    /// Has a planned move hold the unit of `node`, which it has not found drained yet.
    pub(super) async fn hold_for_a_planned_move(&self, node: &NodeRef) -> PlannedMove {
        let planned = self.plan_a_move(node);
        planned
            .engage(&[], Duration::from_secs(60))
            .await
            .assured("nothing on this node stands against the hold");
        planned
    }

    pub(super) async fn finish(&self) {
        self.finish_with(RehearsedParkedRecords::Awaited).await;
    }

    async fn finish_with(&self, parked: RehearsedParkedRecords) {
        self.runtime
            .finish_what_is_held(&self.domain, &self.asked, parked)
            .await;
    }
}

#[nervix_primitives::test]
async fn a_node_that_holds_nothing_answers_at_once() {
    let mut node = RunningNode::new();
    let (reader, _roots) = node.ingestor("reader");
    let (events, _fanout) = node.relay("events");
    node.ask(&reader);
    node.ask(&events);

    node.finish().await;
}

#[nervix_primitives::test]
async fn a_record_read_since_does_not_hold_the_wait_up() {
    let mut node = RunningNode::new();
    let (reader, roots) = node.ingestor("reader");
    node.ask(&reader);
    let (older, _older_completion) = roots.tracked_root();
    let mut wait = std::pin::pin!(node.finish());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    let (_newer, _newer_completion) = roots.tracked_root();
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the record read before the question is unfinished"
    );
    older.ack_success();
    wait.await;

    assert_eq!(roots.ingestor_outstanding(), 1);
}

#[nervix_primitives::test]
async fn a_batch_a_relay_took_in_since_does_not_hold_the_wait_up() {
    let mut node = RunningNode::new();
    let (events, fanout) = node.relay("events");
    node.ask(&events);
    let older = RelayTransitStay::begin(fanout.transit().clone());
    let mut wait = std::pin::pin!(node.finish());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    let _newer = RelayTransitStay::begin(fanout.transit().clone());
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the relay handed on nothing yet"
    );
    drop(older);
    wait.await;

    assert_eq!(fanout.transit().held(), 1);
}

/// The relay handed the batch to its reader, and the reader has yet to come to it.
#[nervix_primitives::test]
async fn a_batch_a_reader_has_not_taken_holds_the_wait_up_and_a_newer_one_does_not() {
    let mut node = RunningNode::new();
    let (events, fanout) = node.relay("events");
    node.ask(&events);
    let producer = node.producer("events", &fanout);
    let mut reader = fanout.register_reader(&test_reader("collecting"), AckMode::Attached);
    producer.send().await;
    let mut wait = std::pin::pin!(node.finish());
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the reader has not taken the batch"
    );

    producer.send().await;
    reader
        .recv()
        .await
        .assured("the reader is registered")
        .ack_success();
    wait.await;

    assert_eq!(fanout.outstanding_work_len(), 1);
}

/// Nobody comes to read what a reader left that is gone.
#[nervix_primitives::test]
async fn a_reader_that_ends_holds_the_wait_up_no_longer() {
    let mut node = RunningNode::new();
    let (events, fanout) = node.relay("events");
    node.ask(&events);
    let producer = node.producer("events", &fanout);
    let reader = fanout.register_reader(&test_reader("collecting"), AckMode::Attached);
    producer.send().await;
    let mut wait = std::pin::pin!(node.finish());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    drop(reader);
    wait.await;
}

#[nervix_primitives::test]
async fn a_unit_that_is_still_flushing_holds_the_wait_up() {
    let mut node = RunningNode::new();
    let (collecting, mut flushes) = node.junction("collecting");
    node.ask(&collecting);
    let mut wait = std::pin::pin!(node.finish());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    let flush = flushes
        .pending_completion()
        .assured(FLUSHES_OPEN)
        .assured("the wait asks the junction for a flush");
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    assert!(flush.complete());
    wait.await;
}

/// An emitter whose destination is down finishes the flush without publishing. Only the retry it
/// recorded meanwhile tells that it still holds its messages.
#[nervix_primitives::test]
async fn an_emitter_whose_flush_fails_holds_the_wait_up_until_its_destination_is_back() {
    let mut node = RunningNode::new();
    let (out, _messages) = node.emitter("out", 2);
    let mut flushes = node.flushes_of(&out);
    node.ask(&out);
    let mut wait = std::pin::pin!(node.finish());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    let flush = flushes
        .pending_completion()
        .assured(FLUSHES_OPEN)
        .assured("the wait asks the emitter for a flush");
    node.failed_publish("out")();
    assert!(flush.complete());
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the emitter still holds what its destination did not take"
    );

    node.runtime.emitter_status(&node.unit(&out)).clear();
    wait.await;
}

#[nervix_primitives::test]
async fn an_emitter_that_lets_go_of_what_it_holds_ends_the_wait() {
    let mut node = RunningNode::new();
    let (out, messages) = node.failing_emitter("out", 2);
    node.ask(&out);
    let mut wait = std::pin::pin!(node.finish());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    messages.drain_count().subtract(1);
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    messages.drain_count().subtract(1);
    wait.await;
}

/// The drain of a real publication does not wait for such an emitter either.
#[nervix_primitives::test]
async fn an_emitter_whose_destination_is_down_holds_nothing_up_while_it_holds_no_message() {
    let mut node = RunningNode::new();
    let (out, _messages) = node.failing_emitter("out", 0);
    node.ask(&out);

    node.finish().await;
}

/// What the move paused goes on once the move let go, and is finished like the rest.
#[nervix_primitives::test]
async fn a_unit_that_a_planned_move_holds_is_waited_for_until_the_move_lets_go() {
    let mut node = RunningNode::new();
    let (reader, roots) = node.ingestor("reader");
    node.ask(&reader);
    let planned = node.hold_for_a_planned_move(&reader).await;
    let mut wait = std::pin::pin!(node.finish());
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the move is still finding out whether the unit is drained"
    );
    planned.freeze();
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the unit holds nothing, but no other move could take it over"
    );

    let (paused, _completion) = roots.tracked_root();
    planned.let_go().await;
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the record the move paused is unfinished"
    );
    paused.ack_success();
    wait.await;
}

/// A gate closes only once every batch on its way into a fenced relay arrived. One that cannot
/// close in time never held the unit, and nothing releases it later.
#[nervix_primitives::test(start_paused = true)]
async fn a_planned_move_that_never_came_to_hold_its_unit_ends_the_wait() {
    let mut node = RunningNode::new();
    let (reader, _roots) = node.ingestor("reader");
    let (_events, fanout) = node.relay("events");
    node.ask(&reader);
    let gate = fanout.dispatch_gate();
    let entering = gate.acquire_dispatch().await;
    let planned = node.plan_a_move(&reader);
    let events = [named::<RelayName>("events")];
    let mut engaging = std::pin::pin!(planned.engage(&events, Duration::from_secs(10)));
    assert!(futures_util::poll!(engaging.as_mut()).is_pending());
    let mut wait = std::pin::pin!(node.finish());
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the move may still come to hold the unit"
    );

    let refused = engaging
        .await
        .err()
        .assured("a batch still enters the relay at the deadline");
    assert!(matches!(
        refused.current_context(),
        EntityGateOperationError::RelayFenceDeadline { .. }
    ));
    wait.await;
    drop(entering);
}

#[nervix_primitives::test]
async fn a_graph_node_the_question_does_not_name_holds_nothing_up() {
    let mut node = RunningNode::new();
    let (asked, _asked_roots) = node.ingestor("asked");
    node.ask(&asked);
    let (_beside, roots) = node.ingestor("beside");
    let (_record, _completion) = roots.tracked_root();
    let (_stuck, fanout) = node.relay("stuck");
    let _held = RelayTransitStay::begin(fanout.transit().clone());
    let (moving, _moving_roots) = node.ingestor("moving");
    // The gate of a move asks the whole domain for a flush as it closes, so it closes first.
    let _planned = node.hold_for_a_planned_move(&moving).await;
    let (_collecting, mut flushes) = node.junction("collecting");
    let (_down, _messages) = node.failing_emitter("down", 1);

    node.finish().await;

    let owed = flushes.pending_completion().assured(FLUSHES_OPEN);
    assert!(
        owed.is_none(),
        "a graph node the question does not name keeps its cadence"
    );
}

/// A message on `REQUIRED WAIT` can wait for its state for hours. Whether the rehearsed drain waits
/// for it too depends on what the publication changes.
#[nervix_primitives::test]
async fn a_parked_record_holds_the_wait_up_only_when_the_rehearsed_drain_waits_for_it() {
    let mut node = RunningNode::new();
    let (reader, roots) = node.ingestor("reader");
    node.ask(&reader);
    let (record, _completion) = roots.tracked_root();
    let parked = record.park_guard();

    node.finish_with(RehearsedParkedRecords::LeftParked).await;

    let mut wait = std::pin::pin!(node.finish());
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    drop(parked);
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    record.ack_success();
    wait.await;
}

/// Dropping the wait takes back every registration, so what the node does next costs it nothing
/// more.
#[nervix_primitives::test]
async fn a_withdrawn_wait_leaves_no_registration() {
    let mut node = RunningNode::new();
    let (reader, roots) = node.ingestor("reader");
    let (events, fanout) = node.relay("events");
    let (out, messages) = node.failing_emitter("out", 1);
    for asked in [&reader, &events, &out] {
        node.ask(asked);
    }
    let tracker = node.tracker(&reader);
    let (_record, _completion) = roots.tracked_root();
    let _held = RelayTransitStay::begin(fanout.transit().clone());
    {
        let mut wait = std::pin::pin!(node.finish());
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        assert!(tracker.drain_count(false).is_observed());
        assert!(fanout.transit().drain_count().is_observed());
        assert!(messages.drain_count().is_observed());
    }

    assert!(!tracker.drain_count(false).is_observed());
    assert!(!fanout.transit().drain_count().is_observed());
    assert!(!messages.drain_count().is_observed());
}
