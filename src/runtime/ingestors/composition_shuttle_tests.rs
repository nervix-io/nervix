//! A pause, or a rebind of its domain offsets, meeting a composed unit under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a unit the composition path composed takes in what its connector
//!   read around a pause as its entity declares, however the pause's engagement and release
//!   interleave with the read, the dispatch and the replay. And the invariant that a unit that keeps
//!   its positions in its domain commits each record it acknowledges, however the rebinds that keep
//!   it running interleave with its commits.
//! - **Depends on.** The production composition path, broker loop, ingestor host, quiesce control,
//!   domain-offset provider and replicated offset state, the composing-node fixture, the scripted
//!   connectors and Shuttle.
//! - **Must not know.** Broker drivers, relays or a cluster.
//!
//! Shuttle's sleeps take no time, so an ingest group's idle flush follows its intake at once in
//! every execution. When an intake leaves its group is therefore not among what these checks hold;
//! the unit tests of the same path hold it on a paused clock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector_fake::{
    FakeIngestor, FakeIngestorEntity, FakeKafkaTopic, FakeMqttTopic, FakeNatsSubject,
    FakeOffsetPartition, FakeWebsocketsConnection, IngestorObservations,
};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};
use nervix_primitives::sync::blocking::Mutex;

use super::{
    super::*,
    composition::BrokerLoop,
    composition_fixture::{
        ComposingNode, FakeMode, FakeStartPlan, HostedUnit, LOCAL_NODE, OFFSET_TOPIC, message,
    },
};

const JOIN: &str = "the unit runs until the check stops it";

/// How many turns the check gives the unit to reach what the check waits for.
const ACCOUNTING_TURNS: usize = 1024;

/// What a pause does with a payload the unit reads while the pause is in force.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Takes {
    /// A buffer retains it, and it is delivered once the pause is released.
    Retains,
    /// The drop policy drops and counts it.
    Drops,
    /// A payload it had read is dispatched, because nothing of the entity's pauses drops input.
    Dispatches,
}

/// When a pause engages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Engages {
    /// As the unit starts.
    AtStart,
    /// Once the unit reads its transport, so it meets what the unit has read and not taken in.
    OnceReading,
}

/// The delivery mode of one unit and the pause that meets it.
#[derive(Clone, Copy, Debug)]
struct Pause {
    mode: FakeMode,
    takes: Takes,
    engages: Engages,
    cause: IngestorQuiesceCause,
}

impl Pause {
    /// The quiesce mode the unit's statement declares for this pause.
    fn quiesce_mode(self) -> IngestQuiesceMode {
        match self.takes {
            Takes::Retains => IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
            Takes::Drops => IngestQuiesceMode::Drop,
            Takes::Dispatches => IngestQuiesceMode::Suspend,
        }
    }
}

/// What the unit has accounted for of the two payloads so far.
struct Accounting {
    node: ComposingNode,
    quiesce: Arc<IngestorQuiesceControl>,
    observations: Arc<Mutex<IngestorObservations>>,
    pause: Pause,
    delivered: Vec<i64>,
}

impl Accounting {
    /// The payloads the pause counted as dropped.
    fn dropped(&self) -> usize {
        self.quiesce.counters().dropped_total.arch_into()
    }

    /// Whether the unit has asked its transport for input.
    fn has_read(&self) -> bool {
        !self.observations.lock().requests.is_empty()
    }

    /// Whether the unit has suspended its transport.
    fn has_suspended(&self) -> bool {
        self.observations.lock().suspends > 0
    }

    /// Gives the unit turns, acknowledging what it delivers, until `reached` holds.
    async fn until(&mut self, reached: impl Fn(&Self) -> bool) {
        let mut turns = 0;
        loop {
            nervix_primitives::task::consume_budget().await;
            self.delivered.extend(self.node.delivered_now());
            if reached(self) {
                return;
            }
            turns += 1;
            assert!(
                turns < ACCOUNTING_TURNS,
                "the unit did not reach what the check waits for: {:?}, {:?}, {:?}",
                self.pause,
                self.delivered,
                self.quiesce.counters()
            );
            nervix_primitives::task::yield_now().await;
        }
    }
}

/// A unit of `E`, composed through the production path. Its transport delivers one payload while a
/// pause engages, and a second one once the pause is in force. The pause lasts until the unit has
/// met it: until it has accounted for both payloads or, where the entity only suspends, until it
/// has suspended its transport.
///
/// The pause meets the second payload as the entity declares: nothing of it reaches the graph until
/// the pause is released, if it ever does, unless the entity only suspends. Every payload is
/// delivered exactly once and in order or, under a pause that drops, counted as dropped, and nothing
/// stays retained.
fn a_pause_meets_a_composed_unit<E: FakeIngestorEntity>(pause: Pause) {
    shuttle::future::block_on(async move {
        let node = ComposingNode::resolving().await;
        let quiesce = node.quiesce(pause.quiesce_mode());
        let (messages, receiver) = mpsc::channel(2);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let connector = FakeIngestor::new(receiver);
        let observations = connector.observations.clone();
        let plan = FakeStartPlan::<E, BrokerLoop>::opening(connector).in_mode(pause.mode);
        let start = node.compose(plan).await;
        let HostedUnit { instance, host } =
            node.host::<FakeStartPlan<E, BrokerLoop>>(start, quiesce.clone(), shutdown_rx.clone());
        let unit = nervix_primitives::task::spawn(instance.start(host, shutdown_rx));
        let mut accounting = Accounting {
            node,
            quiesce: quiesce.clone(),
            observations,
            pause,
            delivered: Vec::new(),
        };

        match pause.engages {
            Engages::AtStart => {}
            Engages::OnceReading => accounting.until(Accounting::has_read).await,
        }
        let delivering = nervix_primitives::task::spawn(async move {
            messages
                .send(message(1))
                .await
                .assured("the unit keeps its transport until the check stops it");
            messages
        });
        let engaging = nervix_primitives::task::spawn({
            let quiesce = quiesce.clone();
            async move { quiesce.engage(pause.cause) }
        });
        engaging.await.assured(JOIN);
        // The transport stays open, so only the stop ends the unit's last read.
        let messages = delivering.await.assured(JOIN);
        messages
            .send(message(2))
            .await
            .assured("the unit keeps its transport until the check stops it");
        match pause.takes {
            Takes::Retains => {
                accounting
                    .until(|unit| {
                        unit.delivered.len() + unit.quiesce.counters().buffered_records == 2
                    })
                    .await;
                assert!(!accounting.delivered.contains(&2), "{pause:?}");
            }
            Takes::Drops => {
                accounting
                    .until(|unit| unit.delivered.len() + unit.dropped() == 2)
                    .await;
                assert!(!accounting.delivered.contains(&2), "{pause:?}");
            }
            Takes::Dispatches => accounting.until(Accounting::has_suspended).await,
        }
        quiesce.release(pause.cause);
        accounting
            .until(|unit| unit.delivered.len() + unit.dropped() == 2)
            .await;
        shutdown.send_replace(true);
        unit.await.assured(JOIN);
        drop(messages);

        accounting.delivered.extend(accounting.node.delivered_now());
        let counters = quiesce.counters();
        assert_eq!(counters.buffered_records, 0, "{pause:?}");
        match pause.takes {
            Takes::Retains | Takes::Dispatches => {
                assert_eq!(accounting.delivered, [1, 2], "{pause:?}");
                assert_eq!(counters.dropped_total, 0, "{pause:?}");
            }
            Takes::Drops => {
                let delivered = accounting.delivered.len() + accounting.dropped();
                assert_eq!(delivered, 2, "{pause:?}: {:?}", accounting.delivered);
            }
        }
    });
}

fn explore<E: FakeIngestorEntity>(pauses: &[Pause]) {
    for pause in pauses.iter().copied() {
        check_random(move || a_pause_meets_a_composed_unit::<E>(pause), 100);
        check_pct(move || a_pause_meets_a_composed_unit::<E>(pause), 100, 3);
    }
}

/// The pauses of an entity whose quiesce buffers or drops what keeps arriving, in `mode`.
fn deciding_pauses(mode: FakeMode) -> Vec<Pause> {
    let mut pauses = Vec::new();
    for takes in [Takes::Retains, Takes::Drops] {
        for engages in [Engages::AtStart, Engages::OnceReading] {
            pauses.push(Pause {
                mode,
                takes,
                engages,
                cause: IngestorQuiesceCause::EntityHold,
            });
        }
    }
    pauses
}

/// An entity whose quiesce buffers or drops what keeps arriving, and whose intake waits in its
/// ingest group.
#[test]
fn shuttle_a_pause_decides_on_what_a_composed_unit_of_a_buffering_entity_read() {
    explore::<FakeNatsSubject>(&deciding_pauses(FakeMode::NoAck));
}

/// An entity that also flushes after every intake.
#[test]
fn shuttle_a_pause_decides_on_what_a_composed_unit_that_flushes_each_intake_read() {
    explore::<FakeWebsocketsConnection>(&deciding_pauses(FakeMode::NoAck));
}

/// An entity that flushes after every intake of an acknowledging mode alone, in both its modes.
#[test]
fn shuttle_a_pause_decides_on_what_a_composed_unit_of_an_acknowledging_entity_read() {
    for mode in [FakeMode::NoAck, FakeMode::AckSequential] {
        explore::<FakeMqttTopic>(&deciding_pauses(mode));
    }
}

/// A unit that keeps its positions in its domain, composed through the production path, delivers
/// and acknowledges two records while the node that keeps running it binds its offsets to one
/// replica after another.
///
/// A rebind that keeps the unit running refuses none of its commits, so no record is rejected, which
/// would have the transport deliver it again, each is delivered exactly once, and the domain ends
/// with the position after the last one. A refused commit ends the execution where the host reports
/// it, because Shuttle does not model the runtime's event channel.
fn rebinds_meet_a_composed_unit_that_keeps_its_positions_in_its_domain() {
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        let offsets = node.offsets();
        let originator = offsets
            .bind(LOCAL_NODE, "node-2")
            .assured("the node originates the offsets it is bound as the primary of");
        let (messages, receiver) = mpsc::channel(2);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let mut connector = FakeIngestor::new(receiver);
        connector.offset_partition = Some(FakeOffsetPartition {
            topic: OFFSET_TOPIC.to_owned(),
            partition: 0,
        });
        let observations = connector.observations.clone();
        let plan = FakeStartPlan::<FakeKafkaTopic, BrokerLoop>::opening(connector)
            .in_mode(FakeMode::AckSequential)
            .committing_through(originator);
        let start = node.compose(plan).await;
        node.run(&start);
        let quiesce = node.quiesce(IngestQuiesceMode::Suspend);
        let HostedUnit { instance, host } = node.host::<FakeStartPlan<FakeKafkaTopic, BrokerLoop>>(
            start,
            quiesce,
            shutdown_rx.clone(),
        );
        let unit = nervix_primitives::task::spawn(instance.start(host, shutdown_rx));
        for value in [1, 2] {
            messages
                .send(message(value))
                .await
                .assured("the unit keeps its transport until the check stops it");
        }
        let rebinding = nervix_primitives::task::spawn({
            let offsets = offsets.clone();
            async move {
                for replica in ["node-3", "node-2"] {
                    nervix_primitives::task::yield_now().await;
                    let bound = offsets.bind(LOCAL_NODE, replica);
                    assert!(bound.is_some(), "the node keeps originating the offsets");
                }
            }
        });

        let mut delivered = Vec::new();
        let mut turns = 0;
        while offsets.recorded() != Some(3) {
            nervix_primitives::task::consume_budget().await;
            delivered.extend(node.delivered_now());
            turns += 1;
            assert!(
                turns < ACCOUNTING_TURNS && observations.lock().rejected.is_empty(),
                "the unit did not commit both records: {delivered:?}, {:?}, {:?}",
                observations.lock().rejected,
                offsets.recorded()
            );
            nervix_primitives::task::yield_now().await;
        }
        rebinding.await.assured(JOIN);
        shutdown.send_replace(true);
        unit.await.assured(JOIN);
        drop(messages);

        delivered.extend(node.delivered_now());
        assert_eq!(delivered, [1, 2]);
        let observations = observations.lock();
        assert_eq!(observations.acknowledged, [[1], [2]]);
        assert!(observations.rejected.is_empty());
        assert_eq!(offsets.recorded(), Some(3));
    });
}

/// The offsets of a unit that keeps its positions in its domain, which its connector reaches only
/// through its host handle, follow every rebind of their replica.
#[test]
fn shuttle_a_composed_unit_commits_its_domain_offsets_through_every_rebind() {
    check_random(
        rebinds_meet_a_composed_unit_that_keeps_its_positions_in_its_domain,
        100,
    );
    check_pct(
        rebinds_meet_a_composed_unit_that_keeps_its_positions_in_its_domain,
        100,
        3,
    );
}

/// An entity that only suspends loses nothing it had read, not even to memory pressure, whose
/// decision drops what reaches the quiesce control.
#[test]
fn shuttle_a_pause_dispatches_what_a_composed_unit_of_a_suspending_entity_read() {
    let mut pauses = Vec::new();
    for mode in [FakeMode::NoAck, FakeMode::AckSequential] {
        for cause in [
            IngestorQuiesceCause::EntityHold,
            IngestorQuiesceCause::MemoryPressure,
        ] {
            pauses.push(Pause {
                mode,
                takes: Takes::Dispatches,
                engages: Engages::OnceReading,
                cause,
            });
        }
    }
    explore::<FakeKafkaTopic>(&pauses);
}
