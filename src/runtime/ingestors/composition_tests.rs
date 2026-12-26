//! What the one composition path makes of the policy each ingestor entity declares.
//!
//! Layer: test harness.
//! - **Owns.** The checks that a composed unit opens its own instance, takes in what its connector
//!   reads, is refused by a node without its resolver and is first polled, each as its entity
//!   declares, and that a pause costs a polled unit no beat that is still due when it ends.
//! - **Depends on.** The production composition path and host, the scripted connectors of each
//!   declared entity, and the composing-node fixture.
//! - **Must not know.** Broker drivers or how a host loop drives an instance.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{
    IngestMetadataRow, IngestorAcknowledgementOutcome, IngestorIntakeMessage,
    IngestorLoopServices as _, NoIngestHeaders, NoIngestMetadata,
};
use nervix_connector_fake::*;
use nervix_models::{DomainClockPeriod, IngestQuiesceMode, IngestQuiesceOverflow, QuiescedIntake};
use nervix_primitives::sync::blocking::Mutex;
use nonzero_ext::nonzero;

use super::{
    super::*,
    IngestorConnectorStartError, IngestorStartError,
    composition::{BrokerLoop, PacedLoop},
    composition_fixture::{ComposingNode, FakeMode, FakeStartPlan, HostedUnit, message, payload},
    connector::IngestorIntakePolicy,
};

/// A scripted ingestor whose transport delivers nothing until its sender does, and the sender.
fn channel() -> (mpsc::Sender<FakeMessage>, FakeIngestor) {
    let (messages, receiver) = mpsc::channel(4);
    (messages, FakeIngestor::new(receiver))
}

/// Hands `host` the payload of `value` as a batch nothing acknowledges, as its loop does.
async fn take_in(unit: &mut HostedUnit, value: u64) {
    let payload = payload(value);
    unit.host
        .intake_unacknowledged(
            vec![IngestorIntakeMessage {
                payload: &payload,
                metadata: IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(0)),
            }],
            None,
        )
        .await
        .expect("the host takes the batch in");
}

/// A composed unit of `$entity` and the host it runs under, whose quiesce control declares `$mode`.
macro_rules! hosted {
    ($node:expr, $entity:ty, $acknowledgement:expr, $quiesce:expr) => {{
        type Plan = FakeStartPlan<$entity, BrokerLoop>;
        let (messages, ingestor) = channel();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let start = $node
            .compose(Plan::opening(ingestor).in_mode($acknowledgement))
            .await;
        let unit = $node.host::<Plan>(start, $quiesce, shutdown_rx);
        (unit, (messages, shutdown))
    }};
}

/// Asserts the intake of every entity the host's broker loop drives in a mode that acknowledges
/// nothing.
macro_rules! for_every_read_entity {
    ($assert_entity:ident) => {
        $assert_entity!(FakeKafkaTopic, Dispatched, false);
        $assert_entity!(FakePulsarTopic, Dispatched, false);
        $assert_entity!(FakeRabbitMqQueue, Dispatched, false);
        $assert_entity!(FakeSqsQueue, Dispatched, false);
        $assert_entity!(FakeMqttTopic, Decided, false);
        $assert_entity!(FakeNatsSubject, Decided, false);
        $assert_entity!(FakeNatsStream, Decided, false);
        $assert_entity!(FakeRedisPubSub, Decided, false);
        $assert_entity!(FakeZeroMqPull, Decided, false);
        $assert_entity!(FakeSyslogListener, Decided, false);
        $assert_entity!(FakeWebsocketsConnection, Decided, true);
    };
}

/// A unit takes in what its entity declares, and nothing a start plan says changes it.
#[nervix_primitives::test]
async fn a_composed_unit_has_the_intake_its_entity_declares() {
    let node = ComposingNode::resolving().await;
    macro_rules! check {
        ($entity:ident, $quiesced:ident, $flushes_each:literal) => {{
            type Plan = FakeStartPlan<$entity, BrokerLoop>;
            let (_messages, ingestor) = channel();
            let start = node.compose(Plan::opening(ingestor)).await;
            assert_eq!(
                start.intake,
                IngestorIntakePolicy {
                    quiesced: QuiescedIntake::$quiesced,
                    flushes_each: $flushes_each,
                    flushes_each_replay: $flushes_each,
                    value_limit: None,
                },
                "{}",
                $entity::KIND
            );
        }};
    }
    for_every_read_entity!(check);

    for (mode, flushes_each) in [(FakeMode::NoAck, false), (FakeMode::AckSequential, true)] {
        type Mqtt = FakeStartPlan<FakeMqttTopic, BrokerLoop>;
        type Kafka = FakeStartPlan<FakeKafkaTopic, BrokerLoop>;
        let (_messages, ingestor) = channel();
        let mqtt = node.compose(Mqtt::opening(ingestor).in_mode(mode)).await;
        assert_eq!(
            mqtt.intake.flushes_each, flushes_each,
            "only an acknowledging MQTT mode flushes each intake: {mode:?}"
        );
        let (_messages, ingestor) = channel();
        let kafka = node.compose(Kafka::opening(ingestor).in_mode(mode)).await;
        assert!(
            !kafka.intake.flushes_each,
            "no Kafka mode flushes each intake: {mode:?}"
        );
    }

    macro_rules! check_polled {
        ($entity:ident) => {{
            type Plan = FakeStartPlan<$entity, PacedLoop>;
            let (_messages, ingestor) = channel();
            let start = node.compose(Plan::opening(ingestor)).await;
            assert_eq!(
                start.intake,
                IngestorIntakePolicy {
                    quiesced: QuiescedIntake::Decided,
                    flushes_each: false,
                    flushes_each_replay: true,
                    value_limit: None,
                },
                "{}",
                $entity::KIND
            );
        }};
    }
    check_polled!(FakeHttpRequest);
    check_polled!(FakePrometheusQuery);
}

/// An entity whose quiesce buffers has what it reads while paused retained and delivered once the
/// pause is released. An entity that only suspends has what it had read dispatched at once, even
/// under memory pressure, whose decision would drop it, because no pause of its drops input.
#[nervix_primitives::test]
async fn what_a_paused_unit_had_read_is_retained_or_dispatched_as_its_entity_declares() {
    macro_rules! check {
        ($entity:ident, $quiesced:ident, $flushes_each:literal) => {{
            let mut node = ComposingNode::resolving().await;
            match QuiescedIntake::$quiesced {
                QuiescedIntake::Decided => {
                    let quiesce = node.quiesce(IngestQuiesceMode::Buffer {
                        max_size: "1MiB".to_string(),
                        overflow: IngestQuiesceOverflow::DropOldest,
                    });
                    quiesce.engage(IngestorQuiesceCause::EntityHold);
                    let (mut unit, _open) =
                        hosted!(node, $entity, FakeMode::NoAck, quiesce.clone());
                    take_in(&mut unit, 7).await;
                    assert_eq!(quiesce.counters().buffered_records, 1, "{}", $entity::KIND);
                    unit.host.flush().await.expect("an empty group flushes");
                    assert!(node.delivered_now().is_empty(), "{}", $entity::KIND);

                    quiesce.release(IngestorQuiesceCause::EntityHold);
                    let replayed = unit.host.replay_buffered().await;
                    assert!(matches!(replayed, Ok(true)), "{replayed:?}");
                    unit.host.flush().await.expect("the replayed group flushes");
                    assert_eq!(node.delivered(1).await, [7], "{}", $entity::KIND);
                }
                QuiescedIntake::Dispatched => {
                    let quiesce = node.quiesce(IngestQuiesceMode::Suspend);
                    quiesce.engage(IngestorQuiesceCause::MemoryPressure);
                    let (mut unit, _open) =
                        hosted!(node, $entity, FakeMode::NoAck, quiesce.clone());
                    take_in(&mut unit, 7).await;
                    unit.host
                        .flush()
                        .await
                        .expect("the dispatched group flushes");
                    assert_eq!(node.delivered(1).await, [7], "{}", $entity::KIND);
                    let counters = quiesce.counters();
                    assert_eq!(counters.buffered_records, 0, "{}", $entity::KIND);
                    assert_eq!(counters.dropped_total, 0, "{}", $entity::KIND);
                }
            }
        }};
    }
    for_every_read_entity!(check);
}

/// An intake nothing is acknowledged for leaves its ingest group at once only where its entity
/// declares it; every other entity's waits in the group for its flush.
#[nervix_primitives::test]
async fn an_unacknowledged_intake_flushes_at_once_only_where_its_entity_declares_it() {
    macro_rules! check {
        ($entity:ident, $quiesced:ident, $flushes_each:literal) => {{
            let mut node = ComposingNode::resolving().await;
            let quiesce = node.quiesce(IngestQuiesceMode::Suspend);
            let (mut unit, _open) = hosted!(node, $entity, FakeMode::NoAck, quiesce);
            take_in(&mut unit, 7).await;
            if !$flushes_each {
                assert!(node.delivered_now().is_empty(), "{}", $entity::KIND);
                unit.host.flush().await.expect("the open group flushes");
            }
            assert_eq!(node.delivered_now(), [7], "{}", $entity::KIND);
        }};
    }
    for_every_read_entity!(check);
}

/// In an acknowledging mode an MQTT unit's buffer takes over what a pause meets, acknowledging it,
/// and each retained publish replays as an ingest group of its own.
#[nervix_primitives::test]
async fn an_acknowledging_mqtt_unit_replays_each_retained_publish_as_a_group_of_its_own() {
    let mut node = ComposingNode::resolving().await;
    let quiesce = node.quiesce(IngestQuiesceMode::Buffer {
        max_size: "1MiB".to_string(),
        overflow: IngestQuiesceOverflow::DropOldest,
    });
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let (mut unit, _open) = hosted!(
        node,
        FakeMqttTopic,
        FakeMode::AckSequential,
        quiesce.clone()
    );
    for value in [1, 2] {
        let payload = payload(value);
        let mut acknowledgement = unit
            .host
            .intake_acknowledged(
                vec![IngestorIntakeMessage {
                    payload: &payload,
                    metadata: IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(0)),
                }],
                None,
            )
            .await
            .expect("the buffer takes the publish over");
        assert_eq!(
            acknowledgement.wait(Duration::from_secs(10)).await,
            IngestorAcknowledgementOutcome::Acknowledged
        );
    }
    assert_eq!(quiesce.counters().buffered_records, 2);

    quiesce.release(IngestorQuiesceCause::EntityHold);
    for value in [1, 2] {
        let replayed = unit.host.replay_buffered().await;
        assert!(matches!(replayed, Ok(true)), "{replayed:?}");
        assert_eq!(
            node.delivered_now(),
            [value],
            "the publish left its group without a flush"
        );
    }
}

/// A node without its resolver refuses a unit whose entity declares that its connector dials
/// through one, before anything of the connector opens, and starts every other unit.
#[nervix_primitives::test]
async fn a_node_without_its_resolver_refuses_exactly_the_entities_that_declare_they_need_it() {
    let node = ComposingNode::without_resolver();
    macro_rules! assert_declared_resolver {
        ($entity:ident, $loop:ident) => {{
            type Plan = FakeStartPlan<$entity, $loop>;
            let (_messages, ingestor) = channel();
            let observations = ingestor.observations.clone();
            let composed = node
                .runtime
                .compose_ingestor(Plan::opening(ingestor), node.ingestor())
                .await;
            let required = nervix_models::IngestorEntityCapabilities::of($entity::KIND)
                .host
                .resolver
                .is_required();
            match composed {
                Ok(_start) => assert!(!required, "{}", $entity::KIND),
                Err(report) => {
                    assert!(required, "{}: {report:#}", $entity::KIND);
                    assert!(
                        matches!(
                            report.current_context(),
                            IngestorStartError::Initialize { .. }
                        ),
                        "{report:#}"
                    );
                    assert!(
                        matches!(
                            report.downcast_ref::<IngestorConnectorStartError>(),
                            Some(IngestorConnectorStartError::NodeDnsUnavailable)
                        ),
                        "{report:#}"
                    );
                }
            }
            assert_eq!(observations.lock().resumes, 0, "{}", $entity::KIND);
        }};
    }
    assert_declared_resolver!(FakeHttpRequest, PacedLoop);
    assert_declared_resolver!(FakePrometheusQuery, PacedLoop);
    assert_declared_resolver!(FakeKafkaTopic, BrokerLoop);
    assert_declared_resolver!(FakePulsarTopic, BrokerLoop);
    assert_declared_resolver!(FakeMqttTopic, BrokerLoop);
    assert_declared_resolver!(FakeNatsSubject, BrokerLoop);
    assert_declared_resolver!(FakeNatsStream, BrokerLoop);
    assert_declared_resolver!(FakeRabbitMqQueue, BrokerLoop);
    assert_declared_resolver!(FakeRedisPubSub, BrokerLoop);
    assert_declared_resolver!(FakeZeroMqPull, BrokerLoop);
    assert_declared_resolver!(FakeSqsQueue, BrokerLoop);
    assert_declared_resolver!(FakeWebsocketsConnection, BrokerLoop);
    assert_declared_resolver!(FakeSyslogListener, BrokerLoop);
}

/// An entity declares whether its first poll is due when its cadence binds or one period later, and
/// the composed unit's first poll is due exactly then.
///
/// The check holds its domain's clock, so the cadence binds at the instant the check holds it at,
/// and the clock reaches a later beat only when the check moves it there, once the loop waits for
/// that beat. A busy host can delay the loop, but never the instant one of its polls falls due.
#[nervix_primitives::test]
async fn the_first_poll_is_due_when_the_entity_declares_it() {
    let every: DomainClockPeriod = "200ms".parse().assured("a positive fixture cadence");
    macro_rules! assert_first_poll_due {
        ($entity:ident, $after:expr) => {{
            type Plan = FakeStartPlan<$entity, PacedLoop>;
            let mut node = ComposingNode::resolving().await;
            let (messages, ingestor) = channel();
            let observations = ingestor.observations.clone();
            let (shutdown, shutdown_rx) = watch::channel(false);
            let quiesce = node.quiesce(IngestQuiesceMode::Suspend);

            let bound = node.hold_clock();
            let start = node
                .compose(Plan::opening(ingestor).polled_every(every))
                .await;
            let HostedUnit { instance, host } =
                node.host::<Plan>(start, quiesce, shutdown_rx.clone());
            messages
                .send(message(7))
                .await
                .expect("the unit's connector keeps its transport");
            let running = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);
            // The loop waits for a beat the held clock has not reached: the one after its first
            // poll when that poll was due at once, and its first one otherwise.
            node.clock_waiter().await;
            let due = bound
                .checked_add($after)
                .assured("the fixture's instants fit a timestamp");
            node.hold_clock_at(due);
            assert_eq!(
                nervix_primitives::time::timeout(Duration::from_secs(10), node.delivered(1))
                    .await
                    .expect("the first poll is delivered"),
                [7]
            );
            shutdown.send_replace(true);
            running.await.expect("the loop ends when its unit stops");
            // The input ends only now: a poll the loop started before it saw the shutdown reads
            // the sender until the loop ends.
            drop(messages);

            let polled: Vec<Timestamp> = observations
                .lock()
                .paced_polls
                .iter()
                .map(|(due_at, _)| *due_at)
                .collect();
            assert_eq!(polled, [due], "{}", $entity::KIND);
        }};
    }
    assert_first_poll_due!(FakeHttpRequest, Duration::ZERO);
    assert_first_poll_due!(FakePrometheusQuery, every.as_duration());
}

/// A beat that falls due during a pause is still due when the pause ends, and the unit polls for it
/// then. Its loop finds the beat and the end of the pause at the same time, and whichever it looks
/// at first, the end of the pause interrupts no poll that starts after it.
#[nervix_primitives::test]
async fn a_poll_that_fell_due_during_a_pause_runs_once_the_pause_ends() {
    const PAUSES: usize = 16;
    type Plan = FakeStartPlan<FakeHttpRequest, PacedLoop>;

    /// Waits until the unit has started `polls` polls.
    async fn polled(observations: &Mutex<IngestorObservations>, polls: usize) {
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            while observations.lock().paced_polls.len() < polls {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the unit polls for the beat its clock has reached");
    }

    let every: DomainClockPeriod = "200ms".parse().assured("a positive fixture cadence");
    let mut node = ComposingNode::resolving().await;
    let (messages, ingestor) = channel();
    let observations = ingestor.observations.clone();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let quiesce = node.quiesce(IngestQuiesceMode::Suspend);
    let mut beat = node.hold_clock();
    let mut beats = vec![beat];
    let start = node
        .compose(Plan::opening(ingestor).polled_every(every))
        .await;
    let HostedUnit { instance, host } =
        node.host::<Plan>(start, quiesce.clone(), shutdown_rx.clone());
    let running = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);

    for pause in 0..=PAUSES {
        if pause > 0 {
            node.clock_waiter().await;
            quiesce.engage(IngestorQuiesceCause::EntityHold);
            beat = beat
                .checked_add(every.as_duration())
                .assured("the fixture's instants fit a timestamp");
            beats.push(beat);
            node.hold_clock_at(beat);
            quiesce.release(IngestorQuiesceCause::EntityHold);
        }
        polled(&observations, beats.len()).await;
        messages
            .send(message(7))
            .await
            .expect("the unit's connector keeps its transport");
        assert_eq!(
            nervix_primitives::time::timeout(Duration::from_secs(10), node.delivered(1))
                .await
                .expect("nothing interrupts the poll that started after the pause"),
            [7],
            "after {pause} pauses"
        );
    }

    shutdown.send_replace(true);
    running.await.expect("the loop ends when its unit stops");
    drop(messages);
    let polled: Vec<Timestamp> = observations
        .lock()
        .paced_polls
        .iter()
        .map(|(due_at, _)| *due_at)
        .collect();
    assert_eq!(polled, beats);
}

/// Only the unit's own instance exists, so each unit opens the one its global index selects.
#[nervix_primitives::test]
async fn a_broker_unit_opens_its_global_index_independently() {
    let domain = named("instances");
    let plans = planned_entrypoints_for_test(
        &domain,
        super::tests::transport_ingestor_models(
            IngestorEntity::Kafka(nervix_models::KafkaIngestor::Topic(
                nervix_models::KafkaTopicIngestor {
                    client: named("broker"),
                    topic: named("events"),
                    offset_mode: nervix_models::KafkaOffsetMode::Domain,
                    instances: nervix_models::IngestorInstances::Count(nonzero!(3u64)),
                    mode: nervix_models::KafkaIngestMode::NoAck,
                    rate_limits: nervix_models::RateLimits::NONE,
                    quiesce: IngestQuiesceMode::Suspend,
                },
            )),
            Model::ClientKafka(nervix_models::CreateClientKafka {
                labels: Default::default(),
                name: named("broker"),
                mount: None,
                config: vec![].into(),
            }),
        ),
    );
    let runtime = Runtime::with_executor(Executor::default());
    for index in [2, 0] {
        type Plan = FakeStartPlan<FakeKafkaTopic, BrokerLoop>;
        let ingestor = FakeIngestor::empty(Arc::new(Mutex::new(IngestorObservations::default())));
        let plan = plans
            .ingestor(
                &named("orders_ingestor"),
                Unit::try_instance(index)
                    .assured("the fixture index fits the execution-unit range"),
            )
            .expect("each global unit has its plan");
        // Only the selected global slot exists, even when index 2 is the first local unit.
        let composed = runtime
            .compose_ingestor(
                Plan::opening_instance(index, nonzero!(3u64), ingestor),
                &plan.ingestor,
            )
            .await;
        if let Err(report) = composed {
            panic!("only the selected global index opens: {report:#}");
        }
    }
}
