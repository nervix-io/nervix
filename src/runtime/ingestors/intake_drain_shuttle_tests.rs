//! A planned operation meeting a composed unit that is reading, under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that every planned operation that holds an ingestor's intake finds the
//!   ingestor in motion for as long as its loop may still hand on what it reads: once the
//!   operation's drain has found nothing, no row reaches a route any more while the operation lasts,
//!   however it interleaves with a read, the read's end and its intake. And the invariants that the
//!   drain learns of the end of that read, never waits for a read that goes on through a pause, and
//!   never misses a row on its way from its read to its ingestor's work; and that a pause which lets
//!   its unit read on decides on every payload it did not find in the host's hands.
//! - **Depends on.** The production composition path, broker and paced loops, ingestor host, quiesce
//!   control, domain cadence, entity gate and drain questions, the composing-node fixture, the
//!   scripted connectors and Shuttle.
//! - **Must not know.** Broker drivers, relays, an operation's coordinator or a cluster.
//!
//! What follows a drain is what loses a late row: a stop ends its domain's clock, a rebuild, an
//! alteration and a move replace what the row would pass through, and a backup has taken its cut.
//! These checks call the operation off instead, so a payload the unit left on its transport can
//! still arrive and is counted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{
    IngestMetadataRow, IngestorIntakeMessage, IngestorLoopServices as _, NoIngestHeaders,
    NoIngestMetadata,
};
use nervix_connector_fake::{
    FakeHttpRequest, FakeIngestor, FakeIngestorEntity, FakeKafkaTopic, FakeMessage, FakeMqttTopic,
    FakeNatsSubject, IngestorObservations,
};
use nervix_interconnect::{
    EntityDrainRequest, EntityDrainStep, EntityGatePurpose, PausedDrainStep,
};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{
    CoordinationIdentity, DomainClockPeriod, EntityGateTargets, GateOperation, IngestQuiesceMode,
    IngestQuiesceOverflow, NodeUnitRef,
};
use nervix_primitives::sync::blocking::{self, Mutex};

use super::{
    super::*,
    composition::{BrokerLoop, IngestorComposition, PacedLoop},
    composition_fixture::{
        ComposingNode, FakeMode, FakeStartPlan, HostedUnit, byte_allowance,
        counting_skip_allowance, message, payload,
    },
    composition_shuttle_tests::unit_work,
    connector::RuntimeIngestorHost,
};
use crate::runtime::{
    ingestor_quiesce::IngestorLoopRead,
    test_fixtures::{let_the_raced_work_go_on, picked},
};

const JOIN: &str = "the unit runs until the check stops it";

/// How many schedules of each strategy explore one kind of unit. Each schedule picks the operation
/// that meets the unit, and when the payload the unit read reaches its host.
const SCHEDULES: usize = 200;

/// How many turns the check gives the node to reach what the check waits for.
const TURNS: usize = 256;

/// How many schedules of each strategy explore one narrow moment, which only a schedule that lets one
/// task run through between two adjacent steps of another can tell.
const NARROW_SCHEDULES: usize = 100;

/// How many rows meet that moment in one schedule, one after another. Composing the node takes most
/// of a schedule, so this reaches the moment far sooner than as many schedules of one row each.
const ROWS: u64 = 8;

/// The cadence of a polled unit. Shuttle completes a sleep of less than a year at once, so a unit
/// that waits for a beat this far away waits until the check holds the domain's clock at that beat.
const EVERY: &str = "2years";

/// The runtime revision that pauses the domain.
const PAUSING_REVISION: u64 = 7;

/// A planned operation that holds the unit's intake, and then waits until this node holds nothing
/// that the operation would cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    /// The domain stops.
    Stop,
    /// The node shuts down and saves what it holds.
    Shutdown,
    /// A change replaces the whole domain while it is paused.
    Rebuild,
    /// A backup cuts the domain while it is paused.
    Backup,
    /// A change replaces the ingestor.
    Alteration,
    /// The unit moves to another node.
    Move,
}

impl Operation {
    const ALL: [Self; 6] = [
        Self::Stop,
        Self::Shutdown,
        Self::Rebuild,
        Self::Backup,
        Self::Alteration,
        Self::Move,
    ];

    /// The purpose of the entity gate the operation holds, if it holds one.
    fn gate_purpose(self) -> Option<EntityGatePurpose> {
        match self {
            Self::Alteration => Some(EntityGatePurpose::ModelAlteration),
            Self::Move => Some(EntityGatePurpose::OwnershipHandoff),
            Self::Stop | Self::Shutdown | Self::Rebuild | Self::Backup => None,
        }
    }
}

/// An operation on the node that runs the unit.
#[derive(Clone)]
struct PlannedOperation {
    operation: Operation,
    runtime: Runtime,
    unit: DomainNodeUnitRef,
    coordination: CoordinationIdentity,
    held_for: GateOperation,
}

impl PlannedOperation {
    fn on(node: &ComposingNode, operation: Operation) -> Self {
        let coordination = CoordinationIdentity::new(named("coordinator"), 7, 11);
        Self {
            operation,
            runtime: node.runtime.clone(),
            unit: node.ingestor().runtime_key(),
            held_for: GateOperation::Coordination(coordination.clone()),
            coordination,
        }
    }

    fn domain(&self) -> &DomainName {
        &self.unit.entity.domain
    }

    /// The purpose of the gate the operation holds.
    fn held_gate_purpose(&self) -> EntityGatePurpose {
        self.operation
            .gate_purpose()
            .verified("the caller matched the operations that hold a gate")
    }

    /// The one unit an entity gate of the operation holds.
    fn held_unit(&self) -> EntityGateTargets {
        EntityGateTargets::Units(vec![NodeUnitRef::new(
            self.unit.entity.node.clone(),
            self.unit.unit,
        )])
    }

    /// Holds the unit's intake.
    async fn begin(&self) {
        match self.operation {
            Operation::Stop => self.runtime.engage_domain_stop_intake(self.domain()),
            Operation::Shutdown => self.runtime.close_local_intake(),
            Operation::Rebuild | Operation::Backup => {
                self.runtime.engage_domain_ingestor_quiesce(self.domain());
                self.runtime
                    .record_applied_runtime_revision(PAUSING_REVISION, []);
            }
            Operation::Alteration | Operation::Move => self.hold_gate().await,
        }
    }

    async fn hold_gate(&self) {
        let every: DomainClockPeriod = EVERY.parse().assured("a positive fixture duration");
        let deadline = Instant::now()
            .checked_add(every.as_duration())
            .assured("the monotonic clock represents the fixture's instants");
        let held = self
            .runtime
            .engage_entity_gate_operation(
                &self.held_for,
                self.domain(),
                &[],
                &self.held_unit(),
                self.held_gate_purpose(),
                EntityGateLease {
                    deadline,
                    reason: "the check holds the unit",
                },
            )
            .await;
        if let Err(report) = held {
            panic!("the node holds the gate: {report:#}");
        }
    }

    /// Asks the node what the operation's coordinator asks it about the work it still holds, and
    /// tells `unit` each answer as the node gives it.
    async fn drain(&self, unit: &ReadingUnit) {
        let domain = self.domain();
        match self.operation {
            Operation::Stop => {
                match self
                    .runtime
                    .release_stopping_domain(domain, |view| unit.drain_answered(!view.moving()))
                    .await {}
            }
            Operation::Shutdown => {
                self.runtime
                    .read_domains_until(
                        |_runtime| vec![domain.clone()],
                        |runtime, _domains, _run| {
                            let found_nothing = !runtime.observe_stopping_domain(domain).moving();
                            unit.drain_answered(found_nothing);
                            found_nothing.then_some(())
                        },
                    )
                    .await;
            }
            Operation::Rebuild => {
                match self
                    .runtime
                    .drain_paused_domain(
                        domain,
                        PAUSING_REVISION,
                        PausedDrainStep::Release,
                        &[],
                        |status| {
                            unit.drain_answered(status.is_drained());
                        },
                    )
                    .await {}
            }
            Operation::Backup => {
                match self
                    .runtime
                    .drain_domain_for_cut(domain, |status| {
                        unit.drain_answered(!status.holds_admitted_work());
                    })
                    .await {}
            }
            Operation::Alteration | Operation::Move => {
                let held = self
                    .runtime
                    .entity_drain(&EntityDrainRequest {
                        coordination: self.coordination.clone(),
                        operation: self.held_for.clone(),
                        domain: domain.clone(),
                        step: EntityDrainStep::Settle,
                    })
                    .assured("the check holds the gate it asks about");
                let settled = self
                    .runtime
                    .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| unit.drain_answered(false))
                    .await
                    .assured("the check holds the gate until its drain ended");
                unit.drain_answered(settled.is_drained());
            }
        }
    }

    /// Whether one look at the node finds nothing the operation's drain waits for. The drain above
    /// takes this look each time something of what it waits for changed.
    fn finds_nothing(&self) -> bool {
        let domain = self.domain();
        match self.operation {
            Operation::Stop | Operation::Shutdown => {
                !self.runtime.observe_stopping_domain(domain).moving()
            }
            Operation::Rebuild => self.runtime.domain_drain_status(domain).is_drained(),
            Operation::Backup => {
                let status = self.runtime.local_domain_drain_status(domain);
                !status.holds_admitted_work()
            }
            Operation::Alteration | Operation::Move => {
                let purpose = self.held_gate_purpose();
                let status =
                    self.runtime
                        .entity_drain_status(domain, &[], &self.held_unit(), purpose);
                status.is_drained()
            }
        }
    }

    /// Calls the operation off, so the unit takes in again. Nothing calls off a node's shutdown.
    async fn call_off(&self) {
        match self.operation {
            Operation::Stop => self.runtime.release_domain_stop_intake(self.domain()),
            Operation::Shutdown => {}
            Operation::Rebuild | Operation::Backup => {
                self.runtime.release_domain_ingestor_quiesce(self.domain());
            }
            Operation::Alteration | Operation::Move => {
                let released = self
                    .runtime
                    .release_entity_gate_operation(&self.held_for, self.domain())
                    .await;
                if let Err(report) = released {
                    panic!("the node releases the gate: {report:#}");
                }
            }
        }
    }
}

/// What a pause does to the unit, and whether one already holds its intake when the operation meets
/// it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Intake {
    /// The unit takes in what it reads, and a pause suspends it.
    Suspending,
    /// The unit takes in what it reads. A pause retains what the unit reads meanwhile, so the unit
    /// reads on.
    Retaining,
    /// Such a pause already holds the unit.
    Retained,
}

impl Intake {
    fn quiesce_mode(self) -> IngestQuiesceMode {
        match self {
            Self::Suspending => IngestQuiesceMode::Suspend,
            Self::Retaining | Self::Retained => IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
        }
    }
}

/// When the unit's host sees the payload the unit took off its transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HandOver {
    /// In the turn in which the unit took it.
    AtOnce,
    /// Once the operation's drain has looked at the node. Until then the connector decodes the
    /// payload on the unit's own task, so the unit notices nothing of the operation, and the drain
    /// meets a payload that is neither on the transport nor in the host's hands.
    OnceTheDrainLooked,
}

impl HandOver {
    const ALL: [Self; 2] = [Self::AtOnce, Self::OnceTheDrainLooked];
}

/// A unit that reads one payload its transport presents once. The check and the drain of the
/// operation the unit meets both watch where the payload is.
struct ReadingUnit {
    quiesce: Arc<IngestorQuiesceControl>,
    observations: Arc<Mutex<IngestorObservations>>,
    /// Holds the payload until the unit takes it. It stays open until the check ends, so only the
    /// operation or the unit's stop ends a read that finds nothing on it.
    transport: mpsc::Sender<FakeMessage>,
    /// Ends the decoding of the payload, where the unit's connector waits for that.
    decoding: Mutex<Option<blocking::mpsc::Sender<()>>>,
    route: Mutex<UnitRoute>,
}

/// The unit's one route, and what reached it.
struct UnitRoute {
    node: ComposingNode,
    /// The instant the domain's clock is held at.
    clock: Timestamp,
    delivered: Vec<i64>,
    /// How many rows had reached the route when the operation's drain first found nothing.
    delivered_at_drain_end: Option<usize>,
}

impl UnitRoute {
    /// Takes the rows that reached the route since the last look, and acknowledges them.
    fn look(&mut self) {
        self.delivered.extend(self.node.delivered_now());
    }

    /// Moves the domain's clock on to the unit's next beat if the unit waits for one, as time would.
    /// A pause or a stop ends a poll underway, and the next one waits for the beat after it.
    fn reach_the_next_beat(&mut self) {
        let clock = self
            .node
            .runtime
            .domain_clock_lifecycle(&self.node.domain)
            .assured("the fixture installs its domain");
        if clock.notification_receivers() == 0 {
            return;
        }
        let every: DomainClockPeriod = EVERY.parse().assured("a positive fixture cadence");
        self.clock = self
            .clock
            .checked_add(every.as_duration())
            .assured("the few beats of one schedule fit a timestamp");
        self.node.hold_clock_at(self.clock);
    }
}

impl ReadingUnit {
    /// Whether the unit has asked its transport for input, through a broker read or a poll.
    fn has_read(&self) -> bool {
        let observations = self.observations.lock();
        !observations.requests.is_empty() || !observations.paced_polls.is_empty()
    }

    /// The rows that reached the unit's route.
    fn delivered(&self) -> Vec<i64> {
        let mut route = self.route.lock();
        route.look();
        route.delivered.clone()
    }

    /// The payloads the unit's pause retains.
    fn retained(&self) -> usize {
        self.quiesce.counters().buffered_records
    }

    /// Hears one answer of the operation's drain. What had reached the route by the first that found
    /// nothing is noted here, because the unit may hand on more before the check looks again. A unit
    /// that decodes its payload until the drain looked goes on from here.
    fn drain_answered(&self, found_nothing: bool) {
        if found_nothing {
            let mut route = self.route.lock();
            if route.delivered_at_drain_end.is_none() {
                route.look();
                route.delivered_at_drain_end = Some(route.delivered.len());
            }
        }
        if let Some(decoding) = self.decoding.lock().take() {
            decoding
                .send(())
                .assured("the unit runs until the check stops it, after the drain answered");
        }
    }

    /// How many rows had reached the route when the operation's drain found nothing, once it did.
    fn delivered_at_drain_end(&self) -> Option<usize> {
        self.route.lock().delivered_at_drain_end
    }

    /// Whether the unit has nothing in hand and reads nothing more while its intake is held: the
    /// payload reached its route, the pause retains it, or it stays on the transport of a unit that
    /// suspended.
    fn has_come_to_rest(&self) -> bool {
        if !self.delivered().is_empty() || self.retained() > 0 {
            return true;
        }
        self.transport.capacity() == 0 && self.observations.lock().suspends > 0
    }

    /// Gives the node turns, acknowledging what the unit delivers and letting its domain's clock go
    /// on, until `reached` holds.
    async fn until(&self, what: &str, reached: impl Fn(&Self) -> bool) {
        for _ in 0..TURNS {
            nervix_primitives::task::consume_budget().await;
            self.route.lock().reach_the_next_beat();
            self.delivered();
            if reached(self) {
                return;
            }
            nervix_primitives::task::yield_now().await;
        }
        let observations = self.observations.lock();
        panic!(
            "{what}, but the unit delivered {:?}, retains {}, has {} payloads on its transport, \
             polled {} times, suspended {} times and did {:?}",
            self.delivered(),
            self.retained(),
            self.transport
                .max_capacity()
                .saturating_sub(self.transport.capacity()),
            observations.paced_polls.len(),
            observations.suspends,
            observations.sequence,
        );
    }
}

/// A unit composed through the production path meets `operation` while its transport hands it one
/// payload it never presents again, which reaches the unit's host as `hand_over` says.
///
/// The operation's drain ends as soon as it finds nothing the node still holds. By then the payload
/// has reached its route, a pause retains it, or it is still on its transport, and it stays there
/// while the operation lasts: no row reaches the route any more. Once the operation is called off,
/// the payload arrives, exactly once.
///
/// The payload arrives and the operation begins in tasks of their own, so either can come first and
/// the unit's loop can lag behind both.
fn a_drain_meets_a_reading_unit<P>(
    operation: Operation,
    hand_over: HandOver,
    intake: Intake,
    plan: fn(FakeIngestor) -> P,
) where
    P: IngestorComposition,
{
    shuttle::future::block_on(async move {
        let node = ComposingNode::resolving().await;
        let clock = node.hold_clock();
        let quiesce = node.quiesce(intake.quiesce_mode());
        let (transport, receiver) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let mut connector = FakeIngestor::new(receiver);
        let decoding = match hand_over {
            HandOver::AtOnce => None,
            HandOver::OnceTheDrainLooked => {
                let (ends, decoding) = blocking::mpsc::channel();
                connector.decoding = Some(decoding);
                Some(ends)
            }
        };
        let observations = connector.observations.clone();
        let start = node.compose(plan(connector)).await;
        node.run(&start);
        node.register_quiesce(&quiesce);
        let HostedUnit { instance, host } =
            node.host::<P>(start, quiesce.clone(), shutdown_rx.clone());
        if intake == Intake::Retained {
            quiesce.engage(IngestorQuiesceCause::EntityHold);
        }
        let running = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);
        let planned = PlannedOperation::on(&node, operation);
        let unit = Arc::new(ReadingUnit {
            quiesce: quiesce.clone(),
            observations,
            transport,
            decoding: Mutex::new(decoding),
            route: Mutex::new(UnitRoute {
                node,
                clock,
                delivered: Vec::new(),
                delivered_at_drain_end: None,
            }),
        });
        unit.until("the unit reads", ReadingUnit::has_read).await;

        let meeting = nervix_primitives::task::spawn({
            let planned = planned.clone();
            let unit = unit.clone();
            async move {
                let presenting = nervix_primitives::task::spawn(present(unit.transport.clone()));
                planned.begin().await;
                planned.drain(&unit).await;
                presenting.await.assured(JOIN);
            }
        });
        unit.until("the drain ends", |unit| {
            unit.delivered_at_drain_end().is_some()
        })
        .await;
        unit.until("the payload comes to rest", ReadingUnit::has_come_to_rest)
            .await;
        let drained = unit
            .delivered_at_drain_end()
            .verified("the check waited for the end of the drain above");
        assert_eq!(
            unit.delivered().len(),
            drained,
            "a row that reached the host {hand_over:?} reached its route after the drain of the \
             {operation:?} found nothing"
        );
        meeting.abort();

        if operation == Operation::Shutdown {
            shutdown.send_replace(true);
            running.await.assured(JOIN);
            assert_eq!(
                unit.delivered().len(),
                drained,
                "a unit that ended after its drain found nothing hands on nothing more"
            );
            return;
        }
        planned.call_off().await;
        if intake == Intake::Retained {
            quiesce.release(IngestorQuiesceCause::EntityHold);
        }
        unit.until("the payload arrives", |unit| !unit.delivered().is_empty())
            .await;
        shutdown.send_replace(true);
        running.await.assured(JOIN);
        assert_eq!(unit.delivered(), [1], "the payload arrives exactly once");
        assert_eq!(unit.retained(), 0, "nothing of the payload stays retained");
    });
}

/// Rows leave their reads for their ingestor's work while `operation` looks at the node, again and
/// again.
///
/// The production loops count a row among their unit's work before they end the read that returned
/// it. So the row always shows in one of the two, and a look that finds neither asked for the work
/// before it asked for the reads.
fn an_operation_looks_for_rows_leaving_their_reads(operation: Operation) {
    shuttle::future::block_on(async move {
        let node = ComposingNode::resolving().await;
        let quiesce = node.quiesce(IngestQuiesceMode::Suspend);
        let (_transport, receiver) = mpsc::channel(1);
        let plan = broker_unit::<FakeKafkaTopic>(FakeIngestor::new(receiver));
        let start = node.compose(plan).await;
        node.run(&start);
        node.register_quiesce(&quiesce);
        let work = unit_work(&node);
        let planned = PlannedOperation::on(&node, operation);
        planned.begin().await;

        let mut read = IngestorLoopRead::none_underway(quiesce);
        for _ in 0..ROWS {
            nervix_primitives::task::consume_budget().await;
            // The read began before the operation did, which the read's count alone can tell.
            read.count();
            let work = work.clone();
            let leaving = nervix_primitives::task::spawn(async move {
                let in_hand = NodeQuiesceWorkGuard::begin(work);
                read.end();
                (read, in_hand)
            });
            while !leaving.is_finished() {
                nervix_primitives::task::consume_budget().await;
                assert!(
                    !planned.finds_nothing(),
                    "the {operation:?} missed a row on its way from its read to its ingestor's \
                     work"
                );
            }
            let (ended, in_hand) = leaving.await.assured("the row only leaves its read");
            read = ended;
            drop(in_hand);
        }
        assert!(
            planned.finds_nothing(),
            "nothing of the {ROWS} rows is left once the ingestor is done with them"
        );
    });
}

/// Payloads enter the host of a unit that reads on through its pauses, each while a pause begins.
///
/// No drain waits for what such a unit reads, so only the count of what its host has in hand can
/// keep a drain of the pause waiting for a payload the host took in before it. The host counts a
/// payload before it looks at the decision it takes the payload in under. So once a look at the
/// paused unit has found nothing in hand, the pause decides on the payload, and no row of it
/// reaches the route. The order of those two steps cannot fail here: Shuttle yields at every
/// cooperative budget check, so the host always sees a newer decision before it sends the
/// payload on.
fn a_pause_meets_payloads_entering_the_host<P>(mode: FakeMode, plan: fn(FakeIngestor) -> P)
where
    P: IngestorComposition,
{
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        let quiesce = node.quiesce(Intake::Retaining.quiesce_mode());
        let (_transport, receiver) = mpsc::channel(1);
        let (_shutdown, shutdown_rx) = watch::channel(false);
        let start = node.compose(plan(FakeIngestor::new(receiver))).await;
        let HostedUnit { mut host, .. } = node.host::<P>(start, quiesce.clone(), shutdown_rx);
        let work = unit_work(&node);

        let mut delivered = Vec::new();
        for value in 1..=ROWS {
            nervix_primitives::task::consume_budget().await;
            let entering = nervix_primitives::task::spawn(async move {
                take_in(&mut host, mode, value).await;
                host
            });
            let_the_raced_work_go_on().await;
            quiesce.engage(IngestorQuiesceCause::EntityHold);
            let found_nothing = work.admitted_work_after_quiesce() == 0;
            delivered.extend(node.delivered_now());
            host = entering.await.assured("the host takes the payload in");
            let late = node.delivered_now();
            assert!(
                late.is_empty() || !found_nothing,
                "the row {late:?} reached its route after the pause had found nothing in hand"
            );
            delivered.extend(late);
            quiesce.release(IngestorQuiesceCause::EntityHold);
        }
        let retained = quiesce.counters().buffered_records;
        let rows: usize = ROWS.arch_into();
        assert_eq!(
            delivered.len() + retained,
            rows,
            "each payload reached the route or stays retained: {delivered:?}, {retained} retained"
        );
    });
}

/// Hands `host` the payload of `value` as its loop does in `mode`, and hands on what the payload
/// left in an ingest group.
async fn take_in(host: &mut RuntimeIngestorHost, mode: FakeMode, value: u64) {
    let payload = payload(value);
    let batch = vec![IngestorIntakeMessage {
        payload: &payload,
        metadata: IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(0)),
    }];
    let taken = match mode {
        FakeMode::NoAck => host.intake_unacknowledged(batch, None).await,
        FakeMode::AckSequential | FakeMode::AckParallel { .. } => {
            host.intake_acknowledged(batch, None).await.map(drop)
        }
    };
    taken.assured("the host takes the payload in");
    host.flush()
        .await
        .assured("the host hands the payload's row to its route");
}

/// Presents the unit's one payload on its transport.
async fn present(transport: mpsc::Sender<FakeMessage>) {
    transport.send(message(1)).await.assured(JOIN);
}

fn explore<P>(intake: Intake, plan: fn(FakeIngestor) -> P)
where
    P: IngestorComposition + 'static,
{
    let meeting = move || {
        a_drain_meets_a_reading_unit(
            picked(&Operation::ALL),
            picked(&HandOver::ALL),
            intake,
            plan,
        );
    };
    check_random(meeting, SCHEDULES);
    check_pct(meeting, SCHEDULES, 3);
}

fn broker_unit<E>(connector: FakeIngestor) -> FakeStartPlan<E, BrokerLoop> {
    FakeStartPlan::opening(connector)
}

fn acknowledging_broker_unit<E: FakeIngestorEntity>(
    connector: FakeIngestor,
) -> FakeStartPlan<E, BrokerLoop> {
    broker_unit(connector).in_mode(FakeMode::AckSequential)
}

/// The first payload spends most of the allowance. The operation then finds the second payload
/// on its way out of the transport, where intake still owes it a decision and settlement.
fn an_operation_finishes_a_read_that_exceeds_its_allowance(operation: Operation) {
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        let burst = payload(1)
            .len()
            .checked_add(1)
            .assured("the fixture's one-digit payload plus a byte fits usize");
        node.rate_limit = Some(byte_allowance(burst));
        let clock = node.hold_clock();
        let quiesce = node.quiesce(IngestQuiesceMode::Suspend);
        node.register_quiesce(&quiesce);
        let counters = node.runtime.inner.metrics.ingestor_rate_limit_counters(
            &node.domain,
            &node.ingestor().name,
            node.ingestor().unit,
            None,
            nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic),
        );
        let (transport, receiver) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (end_decoding, decoding) = blocking::mpsc::channel();
        let mut connector = FakeIngestor::new(receiver);
        connector.decoding = Some(decoding);
        let observations = connector.observations.clone();
        let start = node
            .compose(acknowledging_broker_unit::<FakeKafkaTopic>(connector))
            .await;
        node.run(&start);
        let HostedUnit { instance, host } = node.host::<FakeStartPlan<FakeKafkaTopic, BrokerLoop>>(
            start,
            quiesce.clone(),
            shutdown_rx.clone(),
        );
        let planned = PlannedOperation::on(&node, operation);
        let running = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);
        let unit = Arc::new(ReadingUnit {
            quiesce,
            observations: observations.clone(),
            transport,
            decoding: Mutex::new(None),
            route: Mutex::new(UnitRoute {
                node,
                clock,
                delivered: Vec::new(),
                delivered_at_drain_end: None,
            }),
        });
        unit.transport.send(message(1)).await.assured(JOIN);
        end_decoding.send(()).assured(JOIN);
        unit.until("the broker confirmed the first payload", |_| {
            observations.lock().acknowledged.len() == 1
        })
        .await;
        unit.transport.send(message(2)).await.assured(JOIN);
        unit.until("the transport took the second payload", |unit| {
            unit.transport.capacity() == 1
        })
        .await;
        *unit.decoding.lock() = Some(end_decoding);

        let meeting = nervix_primitives::task::spawn({
            let unit = unit.clone();
            async move {
                planned.begin().await;
                planned.drain(&unit).await;
            }
        });
        unit.until("the operation finishes its drain", |unit| {
            unit.delivered_at_drain_end().is_some()
        })
        .await;
        assert_eq!(
            counters.throttled.get(),
            1,
            "{operation:?} missed a refusal from its last read"
        );
        unit.until("the broker confirmed the refused payload", |_| {
            observations.lock().acknowledged.len() == 2
        })
        .await;
        shutdown.send_replace(true);
        running.await.assured(JOIN);
        meeting.abort();
        assert_eq!(unit.delivered(), [1]);
        assert_eq!(observations.lock().acknowledged, [vec![1], vec![2]]);
    });
}

/// Explore each planned operation while it meets a read whose payload cannot pay the allowance.
#[test]
fn shuttle_planned_operations_settle_an_excess_payload_once() {
    for operation in Operation::ALL {
        check_pct(
            move || an_operation_finishes_a_read_that_exceeds_its_allowance(operation),
            12,
            3,
        );
    }
}

/// An acknowledged parallel batch of four messages meets `operation` under a counting `SKIP`
/// allowance of burst two: messages 1 and 2 are accepted and dispatched exactly once, messages 3
/// and 4 are skipped as `THROTTLED`, and the whole batch `[1, 2, 3, 4]` is settled once.
fn an_acknowledged_batch_with_skipped_messages_meets(operation: Operation) {
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        node.rate_limit = Some(counting_skip_allowance(2));
        let clock = node.hold_clock();
        let quiesce = node.quiesce(IngestQuiesceMode::Suspend);
        node.register_quiesce(&quiesce);
        let counters = node.runtime.inner.metrics.ingestor_rate_limit_counters(
            &node.domain,
            &node.ingestor().name,
            node.ingestor().unit,
            None,
            nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic),
        );
        let (transport, receiver) = mpsc::channel(4);
        for value in 1..=4 {
            transport.send(message(value)).await.assured(JOIN);
        }
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (end_decoding, decoding) = blocking::mpsc::channel();
        let mut connector = FakeIngestor::new(receiver);
        connector.decoding = Some(decoding);
        let observations = connector.observations.clone();
        let batch_size = NonZeroUsize::new(4).assured("four is positive");
        let start = node
            .compose(
                broker_unit::<FakeKafkaTopic>(connector)
                    .in_mode(FakeMode::AckParallel { max: batch_size }),
            )
            .await;
        node.run(&start);
        let HostedUnit { instance, host } = node.host::<FakeStartPlan<FakeKafkaTopic, BrokerLoop>>(
            start,
            quiesce.clone(),
            shutdown_rx.clone(),
        );
        let planned = PlannedOperation::on(&node, operation);
        let running = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);
        let unit = Arc::new(ReadingUnit {
            quiesce,
            observations: observations.clone(),
            transport,
            decoding: Mutex::new(None),
            route: Mutex::new(UnitRoute {
                node,
                clock,
                delivered: Vec::new(),
                delivered_at_drain_end: None,
            }),
        });
        unit.until(
            "the transport gathered all four messages into one batch",
            |unit| unit.transport.capacity() == 4,
        )
        .await;
        *unit.decoding.lock() = Some(end_decoding);

        let meeting = nervix_primitives::task::spawn({
            let unit = unit.clone();
            async move {
                planned.begin().await;
                planned.drain(&unit).await;
            }
        });
        unit.until("the operation finishes its drain", |unit| {
            unit.delivered_at_drain_end().is_some()
        })
        .await;
        unit.until("the broker confirmed the acknowledged batch once", |_| {
            observations.lock().acknowledged.len() == 1
        })
        .await;
        shutdown.send_replace(true);
        running.await.assured(JOIN);
        meeting.abort();
        assert_eq!(
            counters.throttled.get(),
            2,
            "{operation:?} must count both excess messages as throttled"
        );
        assert_eq!(
            unit.delivered(),
            [1, 2],
            "{operation:?} must dispatch every accepted message exactly once"
        );
        assert_eq!(
            observations.lock().acknowledged,
            [vec![1, 2, 3, 4]],
            "{operation:?} must settle every skipped message once with its batch"
        );
    });
}

/// An acknowledged batch carrying both accepted and `SKIP`-throttled messages meets a stop, a
/// quiesce (rebuild) and an alteration: every accepted message is dispatched exactly once and
/// every skipped message is settled once with its batch.
#[test]
fn shuttle_an_acknowledged_batch_with_skipped_messages_settles_every_message_once() {
    for operation in [Operation::Stop, Operation::Rebuild, Operation::Alteration] {
        check_pct(
            move || an_acknowledged_batch_with_skipped_messages_meets(operation),
            12,
            3,
        );
    }
}

fn polled_unit<E>(connector: FakeIngestor) -> FakeStartPlan<E, PacedLoop> {
    FakeStartPlan::opening(connector)
        .polled_every(EVERY.parse().assured("a positive fixture cadence"))
}

/// What a broker unit is reading when the operation holds its intake, whether its entity only
/// suspends or also decides on what keeps arriving.
#[test]
fn shuttle_a_drain_waits_for_what_a_broker_unit_is_reading() {
    explore(Intake::Suspending, broker_unit::<FakeKafkaTopic>);
    explore(Intake::Suspending, broker_unit::<FakeNatsSubject>);
}

/// What a broker unit that waits for the acknowledgement of each payload is reading. A pause that
/// lets the unit read on decides on each payload the unit takes in, so its drain waits for a
/// payload the unit decided on before the pause.
#[test]
fn shuttle_a_drain_waits_for_what_an_acknowledging_unit_is_reading() {
    explore(
        Intake::Suspending,
        acknowledging_broker_unit::<FakeKafkaTopic>,
    );
    explore(
        Intake::Retaining,
        acknowledging_broker_unit::<FakeMqttTopic>,
    );
}

/// What a polled unit is reading when the operation holds its intake.
#[test]
fn shuttle_a_drain_waits_for_what_a_polled_unit_is_reading() {
    explore(Intake::Suspending, polled_unit::<FakeHttpRequest>);
}

/// The row a read returned, between the read and its ingestor's work, for every operation that asks
/// for both.
#[test]
fn shuttle_an_operation_finds_a_row_on_its_way_out_of_a_read() {
    let looking = || an_operation_looks_for_rows_leaving_their_reads(picked(&Operation::ALL));
    check_random(looking, NARROW_SCHEDULES);
    check_pct(looking, NARROW_SCHEDULES, 3);
}

/// The payload a paused unit's host takes in, whether the graph acknowledges it or not.
#[test]
fn shuttle_a_pause_finds_a_payload_in_hand_or_decides_on_it() {
    let unacknowledged = || {
        a_pause_meets_payloads_entering_the_host(FakeMode::NoAck, broker_unit::<FakeNatsSubject>)
    };
    let acknowledged = || {
        a_pause_meets_payloads_entering_the_host(
            FakeMode::AckSequential,
            acknowledging_broker_unit::<FakeMqttTopic>,
        );
    };
    check_random(unacknowledged, NARROW_SCHEDULES);
    check_pct(unacknowledged, NARROW_SCHEDULES, 3);
    check_random(acknowledged, NARROW_SCHEDULES);
    check_pct(acknowledged, NARROW_SCHEDULES, 3);
}

/// A unit whose pause retains what arrives reads on while it is paused. An operation that stops
/// intake whatever the pause declares dispatches what the unit takes in from then on, so its drain
/// waits for the read the pause left underway. An operation that only pauses the unit once more
/// waits for none, since the unit goes on reading for as long as the pause lasts.
#[test]
fn shuttle_a_drain_meets_a_unit_that_reads_through_its_pause() {
    explore(Intake::Retained, broker_unit::<FakeNatsSubject>);
    explore(Intake::Retained, polled_unit::<FakeHttpRequest>);
}
