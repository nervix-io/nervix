//! A pause, a domain stop, a takeover by another node, a rebind of its domain offsets, or the
//! installation of its partitions, meeting a composed unit under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that a unit the composition path composed takes in what its connector
//!   read around a pause as its entity declares, however the pause's engagement and release
//!   interleave with the read, the dispatch and the replay. The invariant that a payload nothing
//!   presents again counts in its unit's admitted work from its intake, or from the turn it leaves
//!   a pause's buffer, until its route holds its row, however a domain stop interleaves with its
//!   intake, its replay and its flush. The invariant that a unit that keeps its positions in its
//!   domain commits each record it acknowledges, however the rebinds that keep it running
//!   interleave with its commits. The invariant that a stop ends such a unit once another node took
//!   it over, once the unit is dropped, or once an enforced stop ended its domain, wherever the
//!   stop finds it, and that the unit reads nothing after a position it gave up. And the invariant
//!   that a unit waiting for the partitions its domain commits is told of the
//!   installation that commits them, however that installation interleaves with its registration and
//!   its read, and that a burst of installations costs it one more read.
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

use nervix_connector::{
    IngestMetadataRow, IngestorConnector, IngestorHost, IngestorResult, NoIngestHeaders,
    NoIngestMetadata,
};
use nervix_connector_fake::{
    FakeIngestor, FakeIngestorEntity, FakeKafkaTopic, FakeMqttTopic, FakeNatsSubject,
    FakeOffsetPartition, FakeWebsocketsConnection, IngestorInput, IngestorObservations,
};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{CheckpointLineage, IngestQuiesceMode, IngestQuiesceOverflow};
use nervix_primitives::sync::blocking::Mutex;
use shuttle::rand::{Rng as _, thread_rng};

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition, NoClient, RequestLoop},
    composition_fixture::{
        ComposingNode, FakeMode, FakeStartPlan, HostedUnit, LOCAL_NODE, OFFSET_TOPIC, UnitOffsets,
        message, payload,
    },
    connector::{IngestorInstance, RuntimeIngestorHost, StartedIngestor},
};

const JOIN: &str = "the unit runs until the check stops it";

/// How many turns the check gives the unit to reach what the check waits for.
const ACCOUNTING_TURNS: usize = 1024;

struct FakeRequestConnector(oneshot::Sender<EndpointIngestBinding>);

impl nervix_connector::ConnectorDeclarations for FakeRequestConnector {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_models::defined_names(Self::KIND.connector());
}

impl IngestorConnector for FakeRequestConnector {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint);
    type Plan = Self;

    async fn open(
        plan: Self::Plan,
        _host: &IngestorHost,
        _instance_index: u64,
    ) -> IngestorResult<Self> {
        Ok(plan)
    }
}

impl IngestorComposition for FakeRequestConnector {
    type Connector = Self;
    type Loop = RequestLoop;
    type Client = NoClient;

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        _client: NoClient,
        _host: &IngestorHost,
    ) -> error_stack::Result<Self, IngestorStartError> {
        Ok(self)
    }
}

impl IngestorInstance for FakeRequestConnector {
    fn start(
        self: Box<Self>,
        host: RuntimeIngestorHost,
        mut shutdown: watch::Receiver<bool>,
    ) -> StartedIngestor {
        let binding = host.request_intake(&EndpointRequestPlan::NoAck);
        assert!(self.0.send(binding).is_ok(), "the test awaits the intake");
        StartedIngestor {
            run: Box::pin(async move {
                let _host = host;
                shutdown.changed().await.assured("the test stops the host");
            }),
            endpoint_intake: None,
        }
    }
}

async fn codec_request(runtime: &Runtime, binding: &EndpointIngestBinding) -> AckOutcome {
    let graph = binding
        .graph
        .as_ref()
        .assured("a running endpoint ingestor binds the intake of its graph");
    let intake = &graph.intake;
    let payload = payload(1);
    let body_size = NoIngestMetadata(payload.len());
    let metadata = IngestMetadataRow::headers(&NoIngestHeaders, &body_size);
    let (root, completion) = intake.context.handles.tracked_root();
    let mut collector = intake.collector(runtime, intake.context.output_routes.metadata.clone(), 1);
    let mut decoding = BatchDecoding::new(
        &graph.codec,
        [BatchPayload::Lent(&payload)],
        64,
        RefusedPayloadBytes::Discard,
    );
    let mut runs = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        match decoding
            .next(runtime, intake.context.handles.executor(), &mut collector)
            .await
        {
            Ok(DecodeEvent::Run { messages, .. }) => runs.push(IngestRun {
                metadata,
                acks: root.attached(),
                messages,
            }),
            Ok(DecodeEvent::Ended { .. }) => {}
            Ok(DecodeEvent::Finished) => break,
            _ => panic!("the one valid JSON row fits in the request's ingest group"),
        }
    }
    intake
        .dispatch_runs(runtime, &mut collector, runs, Timestamp::from_unix_nanos(1))
        .await
        .assured("the fixture dispatches the HTTP row");
    root.ack_success();
    completion.wait().await
}

async fn batch_request(runtime: &Runtime, intake: &RequestIntake) -> AckOutcome {
    let (root, completion) = intake.context.handles.tracked_root();
    let user = nervix_models::UserName::parse("writer").assured("the literal user is valid");
    let row =
        crate::runtime_schema::test_runtime_row([("value".to_string(), RuntimeValue::I64(2))]);
    intake
        .dispatch_client_batch(
            runtime,
            ClientBatchDispatch {
                user: &user,
                batch: row.one_row_batch(),
                payload_bytes: 8,
                acks: root
                    .attach_client_batch(std::num::NonZeroU32::MIN)
                    .row_sets(),
                ingested_at: Timestamp::from_unix_nanos(1),
            },
        )
        .await
        .assured("the fixture dispatches the client row");
    root.ack_success();
    completion.wait().await
}

#[test]
fn shuttle_each_request_gets_its_own_acknowledgement_through_the_shared_intake() {
    let run = || {
        shuttle::future::block_on(async {
            let mut node = ComposingNode::resolving().await;
            let (publish, bound) = oneshot::channel();
            let (shutdown, signal) = watch::channel(false);
            let quiesce = node.quiesce(IngestQuiesceMode::Reject {
                retry_after: "1s".to_string(),
            });
            let composed = node.compose(FakeRequestConnector(publish)).await;
            let HostedUnit { instance, host } =
                node.host::<FakeRequestConnector>(composed, quiesce, signal.clone());
            let connector = nervix_primitives::task::spawn(instance.start(host, signal).run);
            let binding = Arc::new(bound.await.assured("the connector binds when it starts"));
            let web = nervix_primitives::task::spawn({
                let binding = binding.clone();
                let runtime = node.runtime.clone();
                async move { codec_request(&runtime, &binding).await }
            });
            let client = nervix_primitives::task::spawn({
                let runtime = node.runtime.clone();
                async move {
                    let graph = binding
                        .graph
                        .as_ref()
                        .assured("a running endpoint ingestor binds the intake of its graph");
                    batch_request(&runtime, &graph.intake).await
                }
            });
            let mut rows = Vec::new();
            for _ in 0..2 {
                let delivery = node.next_delivery().await;
                let value = delivery
                    .batch
                    .value(0, "value")
                    .assured("a delivered row reads its own field");
                let Some(RuntimeValue::I64(value)) = value else {
                    panic!("the relay's value is a required I64");
                };
                rows.push(value);
                for acknowledgement in &delivery.acks {
                    if value == 1 {
                        acknowledgement.no_ack("web order rejected");
                    } else {
                        acknowledgement.ack_success();
                    }
                }
            }
            rows.sort_unstable();
            assert_eq!(rows, [1, 2]);
            assert_eq!(
                web.await.assured("the HTTP payload is answered"),
                AckOutcome::NoAck("web order rejected".to_string()),
            );
            assert_eq!(
                client.await.assured("the batch is answered"),
                AckOutcome::Ack
            );
            shutdown.send_replace(true);
            connector.await.assured(JOIN);
        });
    };
    check_random(run, 100);
    check_pct(run, 100, 3);
}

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
        let unit = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);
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
/// replica after another. The unit acknowledges a record right before it commits its position, so
/// each rebind waits for an acknowledgement and can overtake the commit behind it.
///
/// A rebind that keeps the unit running refuses none of its commits, so no record is rejected, which
/// would have the transport deliver it again, each is delivered exactly once, and the domain ends
/// with the position after the last one.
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
        let unit = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);
        for value in [1, 2] {
            messages
                .send(message(value))
                .await
                .assured("the unit keeps its transport until the check stops it");
        }
        let rebinding = nervix_primitives::task::spawn({
            let offsets = offsets.clone();
            let observations = observations.clone();
            async move {
                for (acknowledged, replica) in [(1, "node-3"), (2, "node-2")] {
                    while observations.lock().acknowledged.len() < acknowledged {
                        nervix_primitives::task::consume_budget().await;
                        nervix_primitives::task::yield_now().await;
                    }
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

/// How far a unit whose commit needs a replica has come when its node pauses it and then stops it,
/// because another node took it over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TakenOver {
    /// It starts, so the stop can precede its read.
    Starting,
    /// It read its record and is on the way to its commit.
    Read,
    /// It recorded the position after the record, and waits for the replica or is about to. The
    /// replica follows the new owner by now and reports nothing.
    Recorded,
    /// The same, and the replica reports the position after all, because it was offered it before.
    Confirming,
}

impl TakenOver {
    const ALL: [Self; 4] = [Self::Starting, Self::Read, Self::Recorded, Self::Confirming];

    /// Whether the unit has come this far.
    fn has_come(self, offsets: &UnitOffsets, observations: &Mutex<IngestorObservations>) -> bool {
        match self {
            Self::Starting => true,
            Self::Read => !observations.lock().read.is_empty(),
            Self::Recorded | Self::Confirming => offsets.recorded().is_some(),
        }
    }

    /// Gives the unit turns until it has come this far. Without this the stop would precede the
    /// commit in nearly every schedule, and nothing would wait for the replica when it arrives.
    async fn reached(self, offsets: &UnitOffsets, observations: &Mutex<IngestorObservations>) {
        let mut turns = 0;
        while !self.has_come(offsets, observations) {
            nervix_primitives::task::consume_budget().await;
            turns += 1;
            assert!(
                turns < ACCOUNTING_TURNS,
                "the unit did not come as far as {self:?}"
            );
            nervix_primitives::task::yield_now().await;
        }
    }
}

/// A unit that keeps its positions in its domain, composed and hosted through the production path,
/// reads one record and commits the position after it, which one replica has to confirm. Once the
/// unit has come as far as `TakenOver` says, its node learns that another node took it over, and
/// stops it.
///
/// The stop ends wherever it finds the unit, although nothing else ends a wait for that replica. A
/// position the replica does not hold is given up and never taken for confirmed. The transport
/// presents it again, and the unit reads nothing more, even when a pause ended while it waited.
///
/// The explored schedule picks the mode and how far the unit has come, so one that fails replays
/// with both.
fn a_stop_meets_a_composed_unit_another_node_took_over() {
    let mode = if thread_rng().gen_bool(0.5) {
        FakeMode::NoAck
    } else {
        FakeMode::AckSequential
    };
    let taken_over = TakenOver::ALL[thread_rng().gen_range(0..TakenOver::ALL.len())];
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        let offsets = node.offsets();
        offsets.learn_history(CheckpointLineage::new(10));
        let originator = offsets.bind_confirmed_by("node-2");
        let observations = Arc::new(Mutex::new(IngestorObservations::default()));
        let mut connector = FakeIngestor::empty(observations.clone());
        connector.input = IngestorInput::Queued(VecDeque::from([message(1)]));
        connector.replay_rejected = true;
        connector.offset_partition = Some(FakeOffsetPartition {
            topic: OFFSET_TOPIC.to_owned(),
            partition: 0,
        });
        let plan = FakeStartPlan::<FakeKafkaTopic, BrokerLoop>::opening(connector)
            .in_mode(mode)
            .committing_through(originator);
        let quiesce = node.start_copy(plan).await;
        let mut stopping = nervix_primitives::task::spawn({
            let observations = observations.clone();
            let runtime = node.runtime.clone();
            let domain = node.domain.clone();
            let ingestor = node.ingestor().name.clone();
            let unit = node.ingestor().unit;
            async move {
                taken_over.reached(&offsets, &observations).await;
                let reporting = nervix_primitives::task::spawn({
                    let offsets = offsets.clone();
                    async move {
                        if taken_over == TakenOver::Confirming {
                            offsets.confirm("node-2", 1);
                        }
                    }
                });
                quiesce.engage(IngestorQuiesceCause::EntityHold);
                nervix_primitives::task::yield_now().await;
                quiesce.release(IngestorQuiesceCause::EntityHold);
                offsets.learn_history(CheckpointLineage::new(11));
                let stopped = runtime
                    .stop_ingestor_unit(&domain, &ingestor, unit, RouteStop::Finish)
                    .await;
                if let Err(report) = stopped {
                    panic!("the unit runs until this stop: {report:#}");
                }
                reporting.await.assured(JOIN);
            }
        });

        let mut delivered = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                values = node.delivered(1) => delivered.extend(values),
                stopped = &mut stopping => {
                    stopped.assured(JOIN);
                    break;
                }
            }
        }

        delivered.extend(node.delivered_now());
        let observations = observations.lock();
        assert_eq!(
            observations.closes, 1,
            "the stopped unit closed its connector"
        );
        assert!(observations.read.len() <= 1, "read {:?}", observations.read);
        assert!(delivered.len() <= 1, "delivered {delivered:?}");
        assert!(observations.acknowledged.len() <= 1);
        if taken_over != TakenOver::Confirming {
            assert_eq!(
                observations.rejected, observations.acknowledged,
                "a position nobody confirmed passed for confirmed"
            );
        }
    });
}

/// Nothing a former owner of a unit waits for holds the unit's stop back.
#[test]
fn shuttle_a_stop_ends_a_composed_unit_another_node_took_over() {
    check_random(a_stop_meets_a_composed_unit_another_node_took_over, 800);
    check_pct(a_stop_meets_a_composed_unit_another_node_took_over, 800, 3);
}

/// Which owned-unit stop cause meets a composed unit waiting on a domain-offset replica commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OwnedStopCause {
    /// `DROP INGESTOR` ends the unit while its replica withdrew its copy (with or without the
    /// unit's checkpoint lineage entry already removed).
    Drop,
    /// `STOP ENFORCE AFTER` reaches its deadline while the unit's replica is gone.
    EnforcedStop,
}

/// A unit that keeps its positions in its domain, composed and hosted through the production path,
/// reads one record and commits the position after it, which one replica has to confirm. While
/// this node still owns the unit, either `DROP INGESTOR` or an enforced `STOP` arrives once the
/// unit has come as far as `TakenOver` says.
///
/// The stop ends wherever it finds the unit, although the replica never answers when not in
/// `Confirming`. A position nobody confirmed is rejected and never passes for confirmed, the unit
/// closes its connector once, and it reads nothing again.
fn a_drop_or_enforced_stop_meets_a_composed_unit_waiting_for_its_replica(cause: OwnedStopCause) {
    let mode = if thread_rng().gen_bool(0.5) {
        FakeMode::NoAck
    } else {
        FakeMode::AckSequential
    };
    let progress = TakenOver::ALL[thread_rng().gen_range(0..TakenOver::ALL.len())];
    let forget_lineage = cause == OwnedStopCause::Drop && thread_rng().gen_bool(0.5);
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        let offsets = node.offsets();
        offsets.learn_history(CheckpointLineage::new(10));
        let originator = offsets.bind_confirmed_by("node-2");
        let observations = Arc::new(Mutex::new(IngestorObservations::default()));
        let mut connector = FakeIngestor::empty(observations.clone());
        connector.input = IngestorInput::Queued(VecDeque::from([message(1)]));
        connector.replay_rejected = true;
        connector.offset_partition = Some(FakeOffsetPartition {
            topic: OFFSET_TOPIC.to_owned(),
            partition: 0,
        });
        let plan = FakeStartPlan::<FakeKafkaTopic, BrokerLoop>::opening(connector)
            .in_mode(mode)
            .committing_through(originator);
        let quiesce = node.start_copy(plan).await;
        let mut stopping = nervix_primitives::task::spawn({
            let observations = observations.clone();
            let runtime = node.runtime.clone();
            let domain = node.domain.clone();
            let ingestor = node.ingestor().name.clone();
            async move {
                progress.reached(&offsets, &observations).await;
                let reporting = nervix_primitives::task::spawn({
                    let offsets = offsets.clone();
                    async move {
                        if progress == TakenOver::Confirming {
                            offsets.confirm("node-2", 1);
                        }
                    }
                });
                match cause {
                    OwnedStopCause::Drop => {
                        quiesce.engage(IngestorQuiesceCause::EntityHold);
                        nervix_primitives::task::yield_now().await;
                        quiesce.release(IngestorQuiesceCause::EntityHold);
                        if forget_lineage {
                            offsets.forget_history();
                        }
                        runtime.end_dropped_ingestor(&domain, &ingestor).await;
                    }
                    OwnedStopCause::EnforcedStop => {
                        let mut domain_entry = runtime
                            .inner
                            .domains
                            .get_mut(&domain)
                            .assured("the fixture installs its domain");
                        domain_entry.stop_teardown =
                            Some(super::super::domain_stop::StopTeardown {
                                start_version: domain_entry.start_version,
                                enforced: true,
                            });
                        domain_entry.stop_enforced = true;
                        drop(domain_entry);
                        runtime
                            .stop_domain_ingestors(
                                &domain,
                                RouteStop::Now,
                                runtime.graceful_task_stop(),
                            )
                            .await;
                    }
                }
                reporting.await.assured(JOIN);
            }
        });

        let mut delivered = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                values = node.delivered(1) => delivered.extend(values),
                stopped = &mut stopping => {
                    stopped.assured(JOIN);
                    break;
                }
            }
        }

        delivered.extend(node.delivered_now());
        let observations = observations.lock();
        assert_eq!(
            observations.closes, 1,
            "the stopped unit closed its connector"
        );
        assert!(observations.read.len() <= 1, "read {:?}", observations.read);
        assert!(delivered.len() <= 1, "delivered {delivered:?}");
        assert!(observations.acknowledged.len() <= 1);
        if progress != TakenOver::Confirming {
            assert_eq!(
                observations.rejected, observations.acknowledged,
                "a position nobody confirmed passed for confirmed"
            );
        }
    });
}

/// Dropping an ingestor ends a composed unit waiting on a Kafka domain-offset replica commit
/// without waiting for a replica that already withdrew its copy.
#[test]
fn shuttle_a_drop_ends_a_composed_unit_waiting_for_its_replica() {
    check_random(
        || {
            a_drop_or_enforced_stop_meets_a_composed_unit_waiting_for_its_replica(
                OwnedStopCause::Drop,
            )
        },
        400,
    );
    check_pct(
        || {
            a_drop_or_enforced_stop_meets_a_composed_unit_waiting_for_its_replica(
                OwnedStopCause::Drop,
            )
        },
        400,
        3,
    );
}

/// An enforced stop ends a composed unit waiting on a Kafka domain-offset replica commit once its
/// deadline passes, even while this node still owns the unit.
#[test]
fn shuttle_an_enforced_stop_ends_a_composed_unit_waiting_for_its_replica() {
    check_random(
        || {
            a_drop_or_enforced_stop_meets_a_composed_unit_waiting_for_its_replica(
                OwnedStopCause::EnforcedStop,
            )
        },
        400,
    );
    check_pct(
        || {
            a_drop_or_enforced_stop_meets_a_composed_unit_waiting_for_its_replica(
                OwnedStopCause::EnforcedStop,
            )
        },
        400,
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

/// The work counters of the unit `node` composes, which a graceful stop, a drain and an ownership
/// handoff read.
pub(super) fn unit_work(node: &ComposingNode) -> Arc<NodeQuiesceCounters> {
    let ingestor = node.ingestor();
    node.runtime.unit_quiesce_counters(
        &node.domain,
        NodeUnitRef::new(
            NodeRef::new(ModelKind::Ingestor, &ingestor.name),
            ingestor.unit,
        ),
    )
}

/// A unit of `E`, composed through the production path, reads one payload its transport never
/// presents again, while a stop of its domain engages and is called off.
///
/// Once a look at the unit's admitted work has found the payload, every later look finds it until
/// its route holds its row. A graceful stop, a drain and an ownership handoff end once they find
/// nothing, so a gap would let them end the domain's clock, or replace the unit's graph, under a
/// row still on its way.
fn a_payload_a_unit_read_stays_in_hand_until_its_route_holds_it<E: FakeIngestorEntity>() {
    shuttle::future::block_on(async move {
        let mut node = ComposingNode::resolving().await;
        let quiesce = node.quiesce(IngestQuiesceMode::Suspend);
        let work = unit_work(&node);
        let (messages, receiver) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let plan = FakeStartPlan::<E, BrokerLoop>::opening(FakeIngestor::new(receiver));
        let start = node.compose(plan).await;
        let HostedUnit { instance, host } =
            node.host::<FakeStartPlan<E, BrokerLoop>>(start, quiesce.clone(), shutdown_rx.clone());
        let unit = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);
        messages
            .send(message(1))
            .await
            .assured("the unit keeps its transport until the check stops it");
        let stopping = nervix_primitives::task::spawn(async move {
            quiesce.engage(IngestorQuiesceCause::DomainStop);
            nervix_primitives::task::yield_now().await;
            // The stop is called off, so a payload it met before its intake still arrives.
            quiesce.release(IngestorQuiesceCause::DomainStop);
        });

        let mut found = false;
        let mut turns = 0;
        let delivered = loop {
            nervix_primitives::task::consume_budget().await;
            // Read in the order the payload moves, so its move to the route hides it from neither.
            let in_hand = work.admitted_work() != 0;
            let delivered = node.delivered_now();
            if !delivered.is_empty() {
                break delivered;
            }
            assert!(
                in_hand || !found,
                "the unit's admitted work lost a payload whose row no route holds"
            );
            found |= in_hand;
            turns += 1;
            assert!(turns < ACCOUNTING_TURNS, "the payload reaches its route");
            nervix_primitives::task::yield_now().await;
        };
        assert_eq!(delivered, [1]);
        stopping.await.assured(JOIN);
        shutdown.send_replace(true);
        unit.await.assured(JOIN);
        drop(messages);

        assert!(node.delivered_now().is_empty(), "the payload arrives once");
        assert_eq!(work.admitted_work(), 0);
    });
}

/// What a unit read from a transport that never presents it again, whether its entity's quiesce
/// only suspends or also decides on what keeps arriving.
#[test]
fn shuttle_a_payload_a_composed_unit_read_stays_in_hand_until_its_route_holds_it() {
    check_random(
        a_payload_a_unit_read_stays_in_hand_until_its_route_holds_it::<FakeKafkaTopic>,
        100,
    );
    check_pct(
        a_payload_a_unit_read_stays_in_hand_until_its_route_holds_it::<FakeKafkaTopic>,
        100,
        3,
    );
    check_random(
        a_payload_a_unit_read_stays_in_hand_until_its_route_holds_it::<FakeNatsSubject>,
        100,
    );
    check_pct(
        a_payload_a_unit_read_stays_in_hand_until_its_route_holds_it::<FakeNatsSubject>,
        100,
        3,
    );
}

/// When a stop of its domain engages around the replay of a payload a pause retained.
#[derive(Clone, Copy, Debug)]
enum StopEngages {
    /// As the pause ends, so the replay may still leave the payload retained.
    AsThePauseEnds,
    /// Once the payload left the pause's buffer, so its row is on the way to its route.
    OnceThePayloadLeftTheBuffer,
}

/// A unit, composed through the production path, retains one payload under a pause, and a stop of
/// its domain engages around the replay the pause's release starts.
///
/// The stop's drain ends at the first look, after the stop engaged, that finds nothing in the
/// unit's admitted work. By then the payload has reached its route or is still retained, and no row
/// reaches the route while the stop lasts: a replay the drain did not find reads the stop's
/// decision once it is counted, and leaves the payload retained. Once the stop is called off, the
/// payload arrives, exactly once.
fn a_stop_meets_the_replay_of_a_retained_payload(engages: StopEngages) {
    shuttle::future::block_on(async move {
        let pause = Pause {
            mode: FakeMode::NoAck,
            takes: Takes::Retains,
            engages: Engages::AtStart,
            cause: IngestorQuiesceCause::EntityHold,
        };
        let node = ComposingNode::resolving().await;
        let quiesce = node.quiesce(pause.quiesce_mode());
        let work = unit_work(&node);
        let (messages, receiver) = mpsc::channel(1);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let connector = FakeIngestor::new(receiver);
        let observations = connector.observations.clone();
        let plan = FakeStartPlan::<FakeNatsSubject, BrokerLoop>::opening(connector);
        let start = node.compose(plan).await;
        let HostedUnit { instance, host } = node
            .host::<FakeStartPlan<FakeNatsSubject, BrokerLoop>>(
                start,
                quiesce.clone(),
                shutdown_rx.clone(),
            );
        quiesce.engage(pause.cause);
        let unit = nervix_primitives::task::spawn(instance.start(host, shutdown_rx).run);
        messages
            .send(message(1))
            .await
            .assured("the unit keeps its transport until the check stops it");
        let mut accounting = Accounting {
            node,
            quiesce: quiesce.clone(),
            observations,
            pause,
            delivered: Vec::new(),
        };
        accounting
            .until(|unit| unit.quiesce.counters().buffered_records == 1)
            .await;

        quiesce.release(pause.cause);
        match engages {
            StopEngages::AsThePauseEnds => nervix_primitives::task::yield_now().await,
            StopEngages::OnceThePayloadLeftTheBuffer => {
                accounting
                    .until(|unit| unit.quiesce.counters().buffered_records == 0)
                    .await;
            }
        }
        quiesce.engage(IngestorQuiesceCause::DomainStop);
        accounting.until(|_| work.admitted_work() == 0).await;
        // The drain ends here. What the unit had in hand has reached its route.
        accounting.delivered.extend(accounting.node.delivered_now());
        let drained = accounting.delivered.len();
        assert_eq!(
            drained + quiesce.counters().buffered_records,
            1,
            "the drain ended while the payload was neither retained nor on its route: {engages:?}"
        );
        accounting.until(Accounting::has_suspended).await;
        assert_eq!(
            accounting.delivered.len(),
            drained,
            "a row reached its route after the drain found nothing in hand: {engages:?}"
        );

        quiesce.release(IngestorQuiesceCause::DomainStop);
        accounting.until(|unit| !unit.delivered.is_empty()).await;
        shutdown.send_replace(true);
        unit.await.assured(JOIN);
        drop(messages);

        accounting.delivered.extend(accounting.node.delivered_now());
        assert_eq!(accounting.delivered, [1]);
        assert_eq!(quiesce.counters().buffered_records, 0);
        assert_eq!(work.admitted_work(), 0);
    });
}

#[test]
fn shuttle_a_stops_drain_finds_a_replayed_payload_or_leaves_it_retained() {
    for engages in [
        StopEngages::AsThePauseEnds,
        StopEngages::OnceThePayloadLeftTheBuffer,
    ] {
        check_random(
            move || a_stop_meets_the_replay_of_a_retained_payload(engages),
            100,
        );
        check_pct(
            move || a_stop_meets_the_replay_of_a_retained_payload(engages),
            100,
            3,
        );
    }
}

/// The partitions the cluster commits for the fixture's ingestor: two, at the first epoch.
fn two_committed_partitions() -> nervix_models::PartitionTopology {
    let mut topology = nervix_models::PartitionTopology::default();
    topology.sources.insert(
        named("source"),
        nervix_models::SourcePartitionObservation {
            configuration: nervix_models::PartitionSourceFingerprint::from_digest([1; 32]),
            partitions: Some(nervix_models::ExternalPartitionSet::Partitioned(
                std::num::NonZeroU32::new(2).assured("two is positive"),
            )),
            epoch: 1,
        },
    );
    topology
}

/// A unit that registers for the next change of its partitions, reads them, and waits on the
/// registration while the cluster has committed none, as a Kafka unit that keeps its positions in
/// its domain does, while the node installs a burst of revisions: two that commit nothing for the
/// unit, then two that commit its partitions.
fn an_installation_meets_a_unit_waiting_for_its_partitions() {
    shuttle::future::block_on(async move {
        let node = ComposingNode::resolving().await;
        let originator = node
            .offsets()
            .bind(LOCAL_NODE, "node-2")
            .assured("the node originates the offsets it is bound as the primary of");
        let plan = FakeStartPlan::<FakeKafkaTopic, BrokerLoop>::opening(FakeIngestor::empty(
            Arc::new(Mutex::new(IngestorObservations::default())),
        ))
        .committing_through(originator);
        let start = node.compose(plan).await;
        let offsets = start
            .connector_host
            .handle()
            .domain_offsets()
            .assured("the unit's plan keeps its positions in its domain");
        let installing = nervix_primitives::task::spawn({
            let runtime = node.runtime.clone();
            let domain = node.domain.clone();
            async move {
                for topology in [
                    nervix_models::PartitionTopology::default(),
                    nervix_models::PartitionTopology::default(),
                    two_committed_partitions(),
                    two_committed_partitions(),
                ] {
                    nervix_primitives::task::yield_now().await;
                    install_test_domain_revision(
                        &runtime,
                        &domain,
                        test_topology_revision(&domain, topology),
                        DomainRoutingSnapshot::default(),
                    );
                }
            }
        });

        // A wait the installations do not end leaves no task able to run, which Shuttle reports.
        let mut reads = 0_usize;
        let assignment = loop {
            let registration = offsets.assignment_change();
            let read = offsets
                .initialization(&[0, 1])
                .await
                .assured("a domain that resumes reads what it recorded");
            reads += 1;
            if let Some(assignment) = read.assignment {
                break assignment;
            }
            registration.arrived().await;
        };
        installing.await.assured(JOIN);

        // The revisions that commit nothing for the unit end no wait, and the two that commit its
        // partitions end one: the unit reads once more at most, however the burst meets it.
        assert!(reads <= 2, "the burst cost the unit {reads} reads");

        assert_eq!(
            assignment,
            nervix_models::ExternalPartitionAssignment {
                partitions: nervix_models::ExternalPartitionSet::Partitioned(
                    std::num::NonZeroU32::new(2).assured("two is positive"),
                ),
                readers: std::num::NonZeroU64::MIN,
                epoch: 1,
            }
        );
    });
}

/// A unit waiting for the partitions its domain commits learns of the installation that commits
/// them, whether that installation lands before its registration, between its registration and its
/// read, or after its read, and a burst of installations costs it one more read at most.
#[test]
fn shuttle_a_unit_waiting_for_its_partitions_is_told_of_the_installation_that_commits_them() {
    check_random(an_installation_meets_a_unit_waiting_for_its_partitions, 100);
    check_pct(
        an_installation_meets_a_unit_waiting_for_its_partitions,
        100,
        3,
    );
}
