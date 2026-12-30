//! The end of a pause meeting what its unit reads next, and the stop of the copy it paused and the
//! start of the next one, under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that everything a pause kept for a unit is delivered exactly once, in
//!   the order it arrived and before what the unit reads after it, however the end of the pause
//!   interleaves with what the running copy still reads, with the stop of that copy, with what the
//!   copy still replays and with the start of the next copy. Nothing of it is dropped, and nothing
//!   stays behind. The same holds of what a copy had read without delivering it when it stopped,
//!   where the source does not deliver it again.
//! - **Depends on.** The production start and stop of a unit, its quiesce, broker loop and ingestor
//!   host, the holds of the entity gate, the composing-node fixture, the scripted connectors and
//!   Shuttle.
//! - **Must not know.** Broker drivers, relays, the change that restarts an ingestor or a cluster.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{
    IngestMetadataRow, IngestorIntakeMessage, IngestorLoopServices as _, NoIngestHeaders,
    NoIngestMetadata,
};
use nervix_connector_fake::{
    FakeIngestor, FakeIngestorEntity, FakeMessage, FakeMqttTopic, FakeNatsStream, FakeNatsSubject,
    IngestorObservations,
};
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};
use nervix_primitives::sync::blocking::Mutex;

use super::{
    super::*,
    composition::BrokerLoop,
    composition_fixture::{
        ComposingNode, FakeMode, FakeStartPlan, HostedUnit, UNTIL_RELEASED, UnitHold, message,
        payload,
    },
};
use crate::runtime::{
    ingestor_quiesce::IngestorQuiesceCounters, test_fixtures::let_the_raced_work_go_on,
};

const JOIN: &str = "the unit runs until the check stops it";

/// How many turns a check gives the unit to reach what the check waits for.
const TURNS: usize = 1024;

/// The payloads that arrive during the pause.
const KEPT: std::ops::RangeInclusive<u64> = 1..=3;

/// The payload that reaches the paused copy as the pause ends.
const LATE: u64 = 4;

/// The payload the next copy reads.
const NEXT: u64 = 5;

/// Where a copy decodes the payloads it takes in.
#[derive(Clone, Copy, Debug)]
enum Decoding {
    /// In the loop of the copy. Its stop then finds the replay between two payloads.
    InTheLoop,
    /// In a job of its own, for which the loop waits. Its stop then also finds the replay within
    /// one payload.
    InAJob,
}

/// A paused copy of a unit of `E`, and the node that runs it.
struct PausedUnit<E> {
    node: ComposingNode,
    quiesce: Arc<IngestorQuiesceControl>,
    transport: mpsc::Sender<FakeMessage>,
    observations: Arc<Mutex<IngestorObservations>>,
    delivered: Vec<i64>,
    unit: std::marker::PhantomData<E>,
}

impl<E: FakeIngestorEntity> PausedUnit<E> {
    /// Starts a copy that acknowledges as `mode` says, pauses it and has the pause keep [`KEPT`].
    /// Returns it with the hold whose end is the end of the pause.
    async fn keeping(mode: FakeMode, decoding: Decoding) -> (Self, UnitHold) {
        let mut node = ComposingNode::buffering(Executor::default()).await;
        if let Decoding::InAJob = decoding {
            node = node.unfolding();
        }
        let (transport, delivered) = mpsc::channel(4);
        let connector = FakeIngestor::new(delivered);
        let observations = connector.observations.clone();
        let plan = FakeStartPlan::<E, BrokerLoop>::opening(connector).in_mode(mode);
        let quiesce = node.start_copy(plan).await;
        let hold = node.hold(UNTIL_RELEASED).await;
        for value in KEPT {
            nervix_primitives::task::consume_budget().await;
            transport.send(message(value)).await.assured(JOIN);
        }
        let mut paused = Self {
            node,
            quiesce,
            transport,
            observations,
            delivered: Vec::new(),
            unit: std::marker::PhantomData,
        };
        paused
            .until("the pause keeps what arrives", |unit| {
                unit.quiesce.counters().buffered_records == KEPT.count()
            })
            .await;
        (paused, hold)
    }

    /// Starts the next copy of the unit, which reads [`NEXT`].
    async fn start_the_next_copy(&mut self, mode: FakeMode) {
        let (transport, delivered) = mpsc::channel(4);
        transport
            .send(message(NEXT))
            .await
            .assured("the plan keeps the transport its copy opens");
        let plan = FakeStartPlan::<E, BrokerLoop>::opening(FakeIngestor::new(delivered));
        self.node.start_copy(plan.in_mode(mode)).await;
        self.transport = transport;
    }

    /// Whether the first copy took [`LATE`] off its transport.
    fn has_read_the_late_payload(&self) -> bool {
        self.observations.lock().read.contains(&LATE)
    }

    /// Gives the unit turns, acknowledging what it delivers, until `reached` holds.
    async fn until(&mut self, what: &str, reached: impl Fn(&Self) -> bool) {
        let mut turns = 0;
        loop {
            nervix_primitives::task::consume_budget().await;
            self.delivered.extend(self.node.delivered_now());
            if reached(self) {
                return;
            }
            turns += 1;
            assert!(
                turns < TURNS,
                "{what}: {:?} delivered, {:?}",
                self.delivered,
                self.quiesce.counters()
            );
            nervix_primitives::task::yield_now().await;
        }
    }

    /// Waits until as many rows as `expected` holds arrived, stops the running copy, and checks that
    /// exactly these rows arrived in this order and that the quiesce kept and dropped nothing.
    async fn delivers(mut self, expected: &[u64]) {
        let mut rows = Vec::with_capacity(expected.len());
        for value in expected {
            rows.push(i64::try_from(*value).assured("the payloads of the check are small numbers"));
        }
        self.until("the unit delivers everything it read", |unit| {
            unit.delivered.len() >= rows.len()
        })
        .await;
        self.node.stop_copy().await;
        self.delivered.extend(self.node.delivered_now());
        assert_eq!(self.delivered, rows);
        assert_eq!(
            self.quiesce.counters(),
            IngestorQuiesceCounters::default(),
            "nothing was dropped, and nothing stays behind"
        );
    }
}

/// While the pause of a unit of `E` ends, as a change's hold does at its deadline, one more payload
/// reaches the copy it paused. The copy runs on.
fn the_end_of_a_pause_meets_a_payload<E: FakeIngestorEntity>(mode: FakeMode, decoding: Decoding) {
    shuttle::future::block_on(async move {
        let (paused, hold) = PausedUnit::<E>::keeping(mode, decoding).await;
        let transport = paused.transport.clone();
        let arriving = nervix_primitives::task::spawn(async move {
            let_the_raced_work_go_on().await;
            transport.send(message(LATE)).await.assured(JOIN);
        });
        let_the_raced_work_go_on().await;
        hold.end().await;
        arriving.await.assured(JOIN);
        paused.delivers(&[1, 2, 3, LATE]).await;
    });
}

/// While the pause of a unit of `E` ends, the copy it paused stops and the next one starts.
///
/// The source of a unit that acknowledges nothing never delivers again what the first copy took off
/// its transport, so in that mode one more payload reaches the first copy, and it is delivered too
/// if the copy has read it.
fn the_end_of_a_pause_meets_a_restart<E: FakeIngestorEntity>(mode: FakeMode, decoding: Decoding) {
    shuttle::future::block_on(async move {
        let (mut paused, hold) = PausedUnit::<E>::keeping(mode, decoding).await;
        let ending = nervix_primitives::task::spawn(hold.end());
        let transport = paused.transport.clone();
        let arriving = nervix_primitives::task::spawn(async move {
            match mode {
                FakeMode::NoAck => transport.send(message(LATE)).await.is_ok(),
                FakeMode::AckSequential | FakeMode::AckParallel { .. } => false,
            }
        });
        let_the_raced_work_go_on().await;
        paused.node.stop_copy().await;
        let_the_raced_work_go_on().await;
        paused.start_the_next_copy(mode).await;
        ending
            .await
            .assured("nothing cancels the end of the change's hold");
        let reached_the_first_copy = arriving.await.assured("the source delivers its payload");

        if paused.has_read_the_late_payload() {
            assert!(reached_the_first_copy);
            paused.delivers(&[1, 2, 3, LATE, NEXT]).await;
        } else {
            paused.delivers(&[1, 2, 3, NEXT]).await;
        }
    });
}

/// The pause of a unit of `E` ends while its host takes in a batch of [`KEPT`] that the unit read
/// during the pause.
fn the_end_of_a_pause_meets_a_batch<E: FakeIngestorEntity>() {
    type Plan<E> = FakeStartPlan<E, BrokerLoop>;
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        let quiesce = node.quiesce(IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        });
        let (_transport, receiver) = mpsc::channel(1);
        let (_running, shutdown) = watch::channel(false);
        let plan = Plan::<E>::opening(FakeIngestor::new(receiver)).in_mode(FakeMode::AckSequential);
        let start = node.compose(plan).await;
        let HostedUnit { mut host, .. } = node.host::<Plan<E>>(start, quiesce.clone(), shutdown);
        quiesce.engage(IngestorQuiesceCause::EntityHold);

        let ending = nervix_primitives::task::spawn({
            let quiesce = quiesce.clone();
            async move { quiesce.release(IngestorQuiesceCause::EntityHold) }
        });
        let mut payloads = Vec::new();
        for value in KEPT {
            payloads.push(payload(value));
        }
        let mut batch = Vec::with_capacity(payloads.len());
        for payload in &payloads {
            batch.push(IngestorIntakeMessage {
                payload,
                metadata: IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(0)),
            });
        }
        host.intake_acknowledged(batch, None)
            .await
            .assured("the host takes the batch in");
        assert!(ending.await.assured("nothing cancels the end of the pause"));
        while host
            .replay_buffered()
            .await
            .assured("nothing cuts the delivery of what the pause kept")
        {
            nervix_primitives::task::consume_budget().await;
        }
        host.flush()
            .await
            .assured("the host hands the replayed rows to their route");
        assert_eq!(node.delivered_now(), [1, 2, 3]);
        assert_eq!(quiesce.counters(), IngestorQuiesceCounters::default());
    });
}

/// Explores `check` for a unit that acknowledges as `mode` says, wherever its copies decode.
fn explore(check: fn(FakeMode, Decoding), mode: FakeMode) {
    for decoding in [Decoding::InTheLoop, Decoding::InAJob] {
        check_random_and_pct(move || check(mode, decoding));
    }
}

/// A unit whose source keeps nothing it has delivered, so only this node has the payloads.
#[test]
fn shuttle_what_a_pause_kept_for_a_unit_reaches_its_next_copy() {
    explore(
        the_end_of_a_pause_meets_a_restart::<FakeNatsSubject>,
        FakeMode::NoAck,
    );
}

/// Races the final read of the stand-in with the start of the graph copy that takes its listener.
#[test]
fn shuttle_a_listener_keeps_reading_between_copies_and_hands_on_in_order() {
    for terminate in [false, true] {
        check_random_and_pct(move || {
            parked_listener_handoff::<FakeNatsSubject>(FakeMode::NoAck, terminate);
        });
    }
    check_random_and_pct(|| {
        parked_listener_handoff::<FakeMqttTopic>(FakeMode::AckSequential, false);
    });
}

fn parked_listener_handoff<E: FakeIngestorEntity>(mode: FakeMode, terminate: bool) {
    shuttle::future::block_on(async {
        let node = ComposingNode::buffering(Executor::default())
            .await
            .retaining_listener();
        let (transport, incoming) = mpsc::channel(4);
        let connector = FakeIngestor::new(incoming);
        let observations = connector.observations.clone();
        let plan = FakeStartPlan::<E, BrokerLoop>::opening(connector);
        let quiesce = node.start_copy(plan.in_mode(mode)).await;
        let hold = node.hold(UNTIL_RELEASED).await;
        let mut paused = PausedUnit::<E> {
            node,
            quiesce,
            transport,
            observations,
            delivered: Vec::new(),
            unit: std::marker::PhantomData,
        };
        paused.transport.send(message(1)).await.assured(JOIN);
        paused
            .until("the first copy retains the first message", |unit| {
                unit.quiesce.counters().buffered_records == 1
            })
            .await;
        let pause_mode = paused
            .quiesce
            .listener_replacement_mode()
            .assured("the hold buffers input");
        paused.quiesce.listener_replacement.request(pause_mode);
        paused.node.stop_copy().await;
        assert_eq!(paused.observations.lock().closes, 0);
        hold.end().await;
        paused.transport.send(message(2)).await.assured(JOIN);
        paused
            .until(
                "the stand-in retains the second message after the pause ended",
                |unit| unit.quiesce.counters().buffered_records == 2,
            )
            .await;

        if terminate {
            let (discarded, close) = paused
                .quiesce
                .terminate_and_take_listener(IngestorQuiesceEnd::Stopped);
            assert_eq!(discarded, 2);
            close.await;
            assert_eq!(paused.observations.lock().closes, 1);
            assert!(paused.delivered.is_empty());
            assert_eq!(paused.quiesce.counters().dropped_total, 2);
            return;
        }

        let transport = paused.transport.clone();
        let sending = nervix_primitives::task::spawn(async move {
            let_the_raced_work_go_on().await;
            transport.send(message(3)).await.assured(JOIN);
        });
        let (_unused_sender, unused_transport) = mpsc::channel(1);
        let unused = FakeIngestor::new(unused_transport);
        let next_plan = FakeStartPlan::<E, BrokerLoop>::opening(unused);
        paused.node.start_copy(next_plan.in_mode(mode)).await;
        sending.await.assured(JOIN);
        if let FakeMode::AckSequential = mode {
            // Receiving a row confirms it in the graph. The live loop still has to observe that
            // confirmation and acknowledge its transport position before the fixture stops it.
            paused
                .until("the listener acknowledges all three messages", |unit| {
                    unit.observations.lock().acknowledged.len() >= 3
                })
                .await;
        }
        let observations = paused.observations.clone();
        paused.delivers(&[1, 2, 3]).await;
        let observations = observations.lock();
        assert_eq!(observations.closes, 1);
        if let FakeMode::AckSequential = mode {
            assert_eq!(observations.acknowledged, [vec![1], vec![2], vec![3]]);
        }
    });
}

/// Units whose source has their acknowledgement of every payload the pause kept, so it delivers
/// none of them again. One hands on each payload it replays at once, and the other leaves what it
/// replays in its open ingest group.
#[test]
fn shuttle_what_a_pause_kept_for_a_unit_that_acknowledges_reaches_its_next_copy() {
    explore(
        the_end_of_a_pause_meets_a_restart::<FakeMqttTopic>,
        FakeMode::AckSequential,
    );
    explore(
        the_end_of_a_pause_meets_a_restart::<FakeNatsStream>,
        FakeMode::AckSequential,
    );
}

/// What the copy a pause kept something for reads as the pause ends goes behind all of it.
#[test]
fn shuttle_what_a_pause_kept_goes_ahead_of_what_its_unit_reads_as_the_pause_ends() {
    explore(
        the_end_of_a_pause_meets_a_payload::<FakeNatsSubject>,
        FakeMode::NoAck,
    );
    explore(
        the_end_of_a_pause_meets_a_payload::<FakeMqttTopic>,
        FakeMode::AckSequential,
    );
    explore(
        the_end_of_a_pause_meets_a_payload::<FakeNatsStream>,
        FakeMode::AckSequential,
    );
}

/// The quiesce decides on each payload of an acknowledged batch on its own, because each of them is
/// acknowledged on its own. A pause that ends in the middle of the batch still lets none of them
/// pass one that arrived before it.
#[test]
fn shuttle_a_batch_that_meets_the_end_of_its_pause_keeps_its_order() {
    check_random_and_pct(the_end_of_a_pause_meets_a_batch::<FakeMqttTopic>);
    check_random_and_pct(the_end_of_a_pause_meets_a_batch::<FakeNatsStream>);
}

/// Races old-layout retirement against new-layout start during an `INSTANCES` change:
/// - A surviving unit keeps its live listener across the layout swap under `EntityHold` while new
///   messages arrive and the pause releases, delivering every message exactly once in order.
/// - A departing unit that still retained earlier buffered payloads receives `DepartingUnit`,
///   replays its kept payloads ahead of arriving input while routes are open, and retires with
///   zero dropped or remaining buffered records.
#[test]
fn shuttle_old_layout_retirement_racing_new_layout_start_loses_and_repeats_nothing() {
    check_random_and_pct(|| {
        old_layout_retirement_races_new_layout_start::<FakeNatsSubject>(FakeMode::NoAck);
    });
    check_random_and_pct(|| {
        old_layout_retirement_races_new_layout_start::<FakeMqttTopic>(FakeMode::AckSequential);
    });
}

fn old_layout_retirement_races_new_layout_start<E: FakeIngestorEntity>(mode: FakeMode) {
    shuttle::future::block_on(async {
        // 1. Departing unit: retained payloads 1..=3 from an earlier pause, then receives
        // DepartingUnit while payload 4 races on its transport and the earlier hold ends.
        // Every retained payload replays ahead of payload 4 before intake and replay drain finish.
        let (mut departing, hold) = PausedUnit::<E>::keeping(mode, Decoding::InTheLoop).await;
        let departing_transport = departing.transport.clone();
        let late_departing = nervix_primitives::task::spawn(async move {
            let_the_raced_work_go_on().await;
            departing_transport.send(message(LATE)).await.discarded(
                "the departing unit may close its transport before the late send arrives",
            );
        });
        let drain_departing = nervix_primitives::task::spawn({
            let quiesce = departing.quiesce.clone();
            async move {
                let_the_raced_work_go_on().await;
                quiesce.engage(IngestorQuiesceCause::DepartingUnit);
                let_the_raced_work_go_on().await;
                hold.end().await;
            }
        });
        departing
            .until(
                "departing unit replays all kept records and suspends",
                |unit| {
                    let observations = unit.observations.lock();
                    let expected = if observations.read.contains(&LATE) {
                        4
                    } else {
                        3
                    };
                    unit.quiesce.counters().buffered_records == 0
                        && observations.suspends >= 1
                        && unit.delivered.len() >= expected
                },
            )
            .await;
        drain_departing.await.assured(JOIN);
        late_departing.await.assured(JOIN);
        departing.node.stop_copy().await;
        departing.delivered.extend(departing.node.delivered_now());
        if departing.has_read_the_late_payload() {
            assert_eq!(departing.delivered, [1, 2, 3, 4]);
        } else {
            assert_eq!(departing.delivered, [1, 2, 3]);
        }
        assert_eq!(
            departing.quiesce.counters(),
            IngestorQuiesceCounters::default(),
            "departing unit leaves nothing buffered or dropped on retirement"
        );

        // 2. Surviving unit: holds EntityHold (not OwnershipHandoff), requests listener retention,
        // stops old layout copy while racing new arrivals + pause release + new layout copy start.
        let node = ComposingNode::buffering(Executor::default())
            .await
            .retaining_listener();
        let (transport, incoming) = mpsc::channel(8);
        let connector = FakeIngestor::new(incoming);
        let observations = connector.observations.clone();
        let plan = FakeStartPlan::<E, BrokerLoop>::opening(connector);
        let quiesce = node.start_copy(plan.in_mode(mode)).await;
        let hold = node.hold(UNTIL_RELEASED).await;
        let mut surviving = PausedUnit::<E> {
            node,
            quiesce,
            transport,
            observations,
            delivered: Vec::new(),
            unit: std::marker::PhantomData,
        };
        surviving.transport.send(message(1)).await.assured(JOIN);
        surviving
            .until(
                "surviving unit retains first payload under EntityHold",
                |unit| unit.quiesce.counters().buffered_records == 1,
            )
            .await;
        let pause_mode = surviving
            .quiesce
            .listener_replacement_mode()
            .assured("surviving unit keeps listener replacement under IngestorLayoutChange");
        surviving.quiesce.listener_replacement.request(pause_mode);
        let stream = surviving.transport.clone();
        let publisher = nervix_primitives::task::spawn(async move {
            let_the_raced_work_go_on().await;
            stream.send(message(2)).await.assured(JOIN);
            let_the_raced_work_go_on().await;
            stream.send(message(3)).await.assured(JOIN);
        });
        surviving.node.stop_copy().await;
        let (_unused_tx, unused_rx) = mpsc::channel(1);
        let next_plan = FakeStartPlan::<E, BrokerLoop>::opening(FakeIngestor::new(unused_rx));
        surviving.node.start_copy(next_plan.in_mode(mode)).await;
        let ending = nervix_primitives::task::spawn(hold.end());
        publisher.await.assured(JOIN);
        ending.await.assured("layout change hold releases");
        if let FakeMode::AckSequential = mode {
            surviving
                .until(
                    "the surviving listener acknowledges all three messages",
                    |unit| unit.observations.lock().acknowledged.len() >= 3,
                )
                .await;
        }
        surviving.delivers(&[1, 2, 3]).await;
    });
}
