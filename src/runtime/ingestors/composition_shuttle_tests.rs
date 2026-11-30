//! A pause meeting a composed unit under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a unit the composition path composed takes in what its connector
//!   read around a pause as its entity declares, however the pause's engagement and release
//!   interleave with the read, the dispatch and the replay.
//! - **Depends on.** The production composition path, broker loop, ingestor host and quiesce
//!   control, the composing-node fixture, the scripted connectors and Shuttle.
//! - **Must not know.** Broker drivers, relays or a cluster.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector_fake::{
    FakeIngestor, FakeIngestorEntity, FakeKafkaTopic, FakeMqttTopic, FakeNatsSubject,
    FakeWebsocketsConnection,
};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};
use nervix_primitives::time::{clear_triggers, trigger_timeouts};

use super::{
    super::*,
    composition::BrokerLoop,
    composition_fixture::{ComposingNode, FakeMode, FakeStartPlan, HostedUnit, message},
};

const JOIN: &str = "the unit runs until the check stops it";

/// How many turns the check gives the unit to account for what its connector read.
const ACCOUNTING_TURNS: usize = 1024;

/// The label of the task whose open ingest group the check's clock flushes once it is idle.
#[derive(Clone, Debug)]
struct ComposedUnit;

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

/// One declared policy and the pause that meets it.
#[derive(Clone, Copy, Debug)]
struct Pause {
    mode: FakeMode,
    takes: Takes,
    cause: IngestorQuiesceCause,
    /// Whether an intake nothing is acknowledged for leaves its ingest group at once, so nothing the
    /// unit took in waits for the group's idle flush.
    flushes_each: bool,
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
    pause: Pause,
    delivered: Vec<i64>,
}

impl Accounting {
    /// The payloads the pause counted as dropped.
    fn dropped(&self) -> usize {
        self.quiesce.counters().dropped_total.arch_into()
    }

    /// Gives the unit turns, acknowledging what it delivers, until `accounted` holds.
    async fn until(&mut self, accounted: impl Fn(&Self) -> bool) {
        let mut turns = 0;
        loop {
            nervix_primitives::task::consume_budget().await;
            self.delivered.extend(self.node.delivered_now());
            if accounted(self) {
                return;
            }
            turns += 1;
            assert!(
                turns < ACCOUNTING_TURNS,
                "the unit did not account for what its connector read: {:?}, {:?}, {:?}",
                self.pause,
                self.delivered,
                self.quiesce.counters()
            );
            if self.pause.mode == FakeMode::NoAck && !self.pause.flushes_each {
                // The group's idle flush is the only timer a unit that acknowledges nothing runs.
                trigger_timeouts(|labels| labels.get::<ComposedUnit>().is_some());
            }
            nervix_primitives::task::yield_now().await;
        }
    }
}

/// A unit of `E`, composed through the production path. Its transport delivers one payload while a
/// pause engages at any point, and a second one once the pause is in force.
///
/// The pause meets the second payload as the entity declares: nothing of it reaches the graph until
/// the pause is released, if it ever does, unless the entity only suspends. Every payload is
/// delivered exactly once and in order or, under a pause that drops, counted as dropped, and nothing
/// stays retained.
fn a_pause_meets_a_composed_unit<E: FakeIngestorEntity>(pause: Pause) {
    // Timeout triggers are thread-local rather than per execution, so every execution starts
    // without the trigger an earlier one registered.
    clear_triggers();
    shuttle::future::block_on(async move {
        let node = ComposingNode::resolving().await;
        let quiesce = node.quiesce(pause.quiesce_mode());
        let (messages, receiver) = mpsc::channel(2);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let plan = FakeStartPlan::<E, BrokerLoop>::opening(FakeIngestor::new(receiver))
            .in_mode(pause.mode);
        let start = node.compose(plan).await;
        let HostedUnit { instance, host } =
            node.host::<FakeStartPlan<E, BrokerLoop>>(start, quiesce.clone(), shutdown_rx.clone());
        let unit = nervix_primitives::task::spawn(async move {
            shuttle::current::set_label_for_task(shuttle::current::me(), ComposedUnit);
            instance.start(host, shutdown_rx).await;
        });
        let mut accounting = Accounting {
            node,
            quiesce: quiesce.clone(),
            pause,
            delivered: Vec::new(),
        };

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
            Takes::Dispatches => {}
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
fn deciding_pauses(mode: FakeMode, flushes_each: bool) -> Vec<Pause> {
    let mut pauses = Vec::new();
    for takes in [Takes::Retains, Takes::Drops] {
        pauses.push(Pause {
            mode,
            takes,
            cause: IngestorQuiesceCause::EntityHold,
            flushes_each,
        });
    }
    pauses
}

/// An entity whose quiesce buffers or drops what keeps arriving, and whose intake waits in its
/// ingest group.
#[test]
fn shuttle_a_pause_decides_on_what_a_composed_unit_of_a_buffering_entity_read() {
    explore::<FakeNatsSubject>(&deciding_pauses(FakeMode::NoAck, false));
}

/// An entity that also flushes after every intake.
#[test]
fn shuttle_a_pause_decides_on_what_a_composed_unit_that_flushes_each_intake_read() {
    explore::<FakeWebsocketsConnection>(&deciding_pauses(FakeMode::NoAck, true));
}

/// An entity that flushes after every intake of an acknowledging mode alone, in both its modes.
#[test]
fn shuttle_a_pause_decides_on_what_a_composed_unit_of_an_acknowledging_entity_read() {
    explore::<FakeMqttTopic>(&deciding_pauses(FakeMode::NoAck, false));
    explore::<FakeMqttTopic>(&deciding_pauses(FakeMode::AckSequential, true));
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
                cause,
                flushes_each: false,
            });
        }
    }
    explore::<FakeKafkaTopic>(&pauses);
}
