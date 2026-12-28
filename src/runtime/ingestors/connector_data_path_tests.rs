//! Payloads whose `ON INGESTION` unfolding finds every data-path permit held, which wait for a
//! permit whatever their source.
//!
//! Layer: test harness.
//! - **Owns.** Driving the production ingestor host's poll and batch intake into a fully held
//!   data-path semaphore, and the delivery, quiesce decisions, stop, transport service and work
//!   accounting of a payload that waits.
//! - **Depends on.** The production ingestor host and composition path, the endpoint ingestor
//!   fixture that installs the domain, the scripted connector of each entity, and a single-permit
//!   executor.
//! - **Must not know.** Broker drivers or the ingestor loops that call the host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use nervix_connector::{IngestorPollMessage, NoIngestHeaders, RetainedIngestHeaders};
use nervix_connector_fake::{
    FakeIngestor, FakeIngestorEntity as _, FakeKafkaTopic, FakeMessage, FakeMqttTopic,
    FakeNatsStream, FakeNatsSubject, FakePulsarTopic, FakeRabbitMqQueue, FakeRedisPubSub,
    FakeSqsQueue, FakeSyslogListener, FakeWebsocketsConnection, FakeZeroMqPull,
};
use nervix_execution::CpuSemaphore;
use nervix_models::{
    CreateSchema, IngestQuiesceMode, IngestQuiesceOverflow, ParseAsType, SchemaField,
};

use super::*;
use crate::runtime::ingestors::{
    composition::BrokerLoop,
    composition_fixture::{ComposingNode, FakeStartPlan},
    endpoint::tests::{start_endpoint_ingestor, unfolding_wire_format},
};

/// The intake of an ingestor whose input passes through its quiesce control, which flushes the
/// ingest group after each payload, as a WebSocket connection declares.
pub(super) const WAITING_INTAKE: IngestorIntakePolicy = IngestorIntakePolicy::declared(
    nervix_models::IngestorEntityCapabilities::of(nervix_models::IngestorEntityKind::Websockets(
        nervix_models::WebsocketsIngestorEntity::Connection,
    )),
    IngestorAckPolicy::None,
);

/// The intake a paced ingestor's host has: its loop, not each intake, flushes the ingest group, and
/// each payload it replays is a group of its own.
pub(super) const PACED_INTAKE: IngestorIntakePolicy = IngestorIntakePolicy::declared(
    nervix_models::IngestorEntityCapabilities::of(nervix_models::IngestorEntityKind::Prometheus(
        nervix_models::PrometheusIngestorEntity::Query,
    )),
    IngestorAckPolicy::None,
);

/// The intake of a broker ingestor nothing acknowledges, as a NATS subject declares it: its input
/// passes through its quiesce control, and its rows wait in the open ingest group until the group is
/// full or its idle close is due.
pub(super) const GROUPED_INTAKE: IngestorIntakePolicy = IngestorIntakePolicy::declared(
    nervix_models::IngestorEntityCapabilities::of(nervix_models::IngestorEntityKind::Nats(
        nervix_models::NatsIngestorEntity::Subject,
    )),
    IngestorAckPolicy::None,
);

/// The policy the fixture's hosts service a held transport again by, whose every wait is shorter
/// than a tenth of a second.
const HELD_TRANSPORT_POLICY: ParsedRetryPolicy = ParsedRetryPolicy {
    backoff: Duration::from_millis(10),
    max_backoff: Duration::from_millis(40),
};

/// A running domain whose endpoint ingestor `event_source` unfolds every payload behind the
/// data-path semaphore of a single-permit executor, and a subscriber to the relay `events` it
/// feeds.
pub(super) struct UnfoldingDomain {
    pub(super) runtime: Runtime,
    pub(super) executor: Executor,
    pub(super) domain: DomainName,
    pub(super) ingestor: IngestorName,
    delivered: RelaySubscriptionReceiver<RelayRecordBatch>,
    /// The parametrized entrypoints the hosts this fixture made feed.
    entrypoints: Vec<Arc<IngestorRouteRuntime>>,
    /// The `RATE LIMIT` clauses of the units the next hosts run, in place of the fixture's own
    /// ingestor's, which declares none.
    pub(super) rate_limit: Option<Arc<BoundRateLimit>>,
    /// Ends what the hosts this fixture made have in hand, as an enforced stop of the unit does.
    cut: CancellationToken,
}

impl UnfoldingDomain {
    pub(super) async fn start() -> Self {
        Self::start_with_format(unfolding_wire_format()).await
    }

    pub(super) async fn start_with_format(wire_format: nervix_models::CodecWireFormat) -> Self {
        Self::start_with_executor(single_worker_executor(), wire_format).await
    }

    pub(super) async fn start_with_executor(
        executor: Executor,
        wire_format: nervix_models::CodecWireFormat,
    ) -> Self {
        let domain = domain("default");
        let ingestor = named::<IngestorName>("event_source");
        let runtime = Runtime::with_executor(executor.clone());
        // The fixture places its relay on node-1, so the runtime joins as node-1 to own it and
        // hand what a host delivers to the relay's subscribers.
        attach_loopback_cluster(
            &runtime,
            &ClusterNodeName::parse("node-1").expect("valid name"),
        )
        .await;
        let runtime = start_endpoint_ingestor(runtime, &domain, &ingestor, wire_format).await;
        let subscriber = RelaySubscriptionDefinition::new(
            Arc::new(compile_schema(&CreateSchema {
                labels: Default::default(),
                name: named("event"),
                fields: vec![SchemaField {
                    name: named("user_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            ResolvedParametrization::unparametrized(),
        );
        let delivered = runtime
            .subscribe_stream(&domain, &named("events"), &subscriber)
            .await
            .expect("the fixture's relay accepts a subscriber that describes its rows");
        Self {
            runtime,
            executor,
            domain,
            ingestor,
            delivered,
            entrypoints: Vec::new(),
            rate_limit: None,
            cut: CancellationToken::new(),
        }
    }

    /// Stops every entrypoint the fixture's hosts fed, then the runtime.
    pub(super) async fn finish(self) {
        for entrypoint in &self.entrypoints {
            entrypoint.stop(RouteStop::Finish).await;
        }
        self.runtime.shutdown().await;
    }

    /// A second host for the fixture's ingestor, beside the endpoint ingestor the fixture runs, which
    /// takes in what an ingestor hands it through `quiesce` as `intake` says, and stops when
    /// `shutdown` turns true.
    pub(super) async fn host(
        &mut self,
        quiesce: Arc<IngestorQuiesceControl>,
        shutdown: watch::Receiver<bool>,
        intake: IngestorIntakePolicy,
    ) -> RuntimeIngestorHost {
        let connector_host = self.connector_host(
            crate::runtime::ingestors::connector_host::IngestorEntityServices::default(),
        );
        self.host_driving(quiesce, shutdown, intake, connector_host)
            .await
    }

    /// The handle the fixture's ingestor unit hands its connector, with what `entity` prepared
    /// for it, as its composer builds it before the connector opens.
    pub(super) fn connector_host(
        &self,
        entity: crate::runtime::ingestors::connector_host::IngestorEntityServices,
    ) -> IngestorConnectorHost {
        self.runtime
            .ingestor_connector_host(&self.planned_ingestor().ingestor, entity)
    }

    /// The start plan the fixture's execution holds for its one ingestor.
    fn planned_ingestor(&self) -> Arc<IngestorStartPlan> {
        self.runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the fixture installs its domain's execution")
            .revision
            .entrypoints
            .ingestors()
            .find(|plan| plan.ingestor.name == self.ingestor)
            .cloned()
            .assured("the fixture's execution plans its one ingestor")
    }

    /// A second host for the fixture's ingestor that drives its connector with `connector_host`.
    pub(super) async fn host_driving(
        &mut self,
        quiesce: Arc<IngestorQuiesceControl>,
        shutdown: watch::Receiver<bool>,
        intake: IngestorIntakePolicy,
        connector_host: IngestorConnectorHost,
    ) -> RuntimeIngestorHost {
        let plan = self.planned_ingestor();
        let BoundIngestor {
            input,
            dependencies,
        } = self
            .runtime
            .ingestor_dependencies(&plan.ingestor, &plan.input)
            .await
            .expect("the fixture's ingestor binds its dependencies");
        let BoundIngestorInput::Transport { codec, .. } = input else {
            panic!("the fixture's ingestor reads a transport");
        };
        let IngestorDependencies {
            routing,
            handles,
            output_routes,
            filter_where,
            rate_limit,
            parametrized_templates,
            metrics,
        } = dependencies;
        let entrypoints = self.runtime.start_parametrized_entrypoint_runtimes(
            &self.domain,
            &ModelName::from(&self.ingestor),
            parametrized_templates,
        );
        self.entrypoints.extend(entrypoints.runtimes);
        let spec = RuntimeIngestorHostSpec {
            kind: plan.ingestor.declared_input.entity_kind(),
            routing,
            handles,
            runtime: self.runtime.clone(),
            domain: self.domain.clone(),
            ingestor: self.ingestor.clone(),
            timestamp_source: plan.ingestor.timestamp_source.clone(),
            output_routes,
            filter_where,
            metrics,
            parametrized_senders: entrypoints.senders,
            quiesce,
            shutdown,
            shutdown_sender: nervix_primitives::sync::StdWeak::new(),
            cut: self.cut.clone(),
            unit: Unit::SINGLE,
            readiness: self.runtime.prepare_ingestor_readiness(
                &self.domain,
                &self.ingestor,
                Unit::SINGLE,
            ),
            intake,
            retry: super::tests::cadence_of(HELD_TRANSPORT_POLICY),
            rate_limit: self.rate_limit.clone().or(rate_limit),
            connector_host,
        };
        RuntimeIngestorHost::new(spec, codec)
    }

    /// The work the fixture's ingestor unit has admitted in the node's quiesce accounting, which
    /// a drain, an ownership handoff and a graceful stop wait for.
    pub(super) fn admitted_work(&self) -> usize {
        self.runtime
            .unit_quiesce_counters(
                &self.domain,
                NodeUnitRef::new(
                    NodeRef::new(ModelKind::Ingestor, &self.ingestor),
                    Unit::SINGLE,
                ),
            )
            .admitted_work()
    }

    /// The work in hand the view a graceful stop drains by names for the fixture's ingestor.
    fn stop_waits_for(&self) -> u64 {
        let ingestor = NodeRef::new(ModelKind::Ingestor, &self.ingestor);
        let view = self.runtime.observe_stopping_domain(&self.domain);
        let mut items = 0;
        for entry in view.entries {
            if entry.entity.as_ref() == Some(&ingestor)
                && entry.kind == nervix_interconnect::domain_stop::StopWaitKind::NodeWork
            {
                items += entry.items;
            }
        }
        items
    }

    /// The quiesce control the fixture's running ingestor holds.
    pub(super) fn quiesce(&self) -> Arc<IngestorQuiesceControl> {
        self.runtime
            .ingestor_quiesce_control(&self.domain, &self.ingestor, nervix_models::Unit::SINGLE)
            .assured("a running ingestor holds its quiesce control")
    }

    /// Waits until a payload's unfolding reaches the fully held data-path semaphore. It charges the
    /// payload's memory before it asks the semaphore for a permit, and the fill charges none.
    pub(super) async fn reach_unfolding(&self) {
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            loop {
                let snapshot = self.executor.snapshot();
                if snapshot.semaphore(CpuSemaphore::DataPath).waiting > 1 {
                    return;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the payload's unfolding reaches the fully held data-path semaphore");
    }

    /// The `user_id` of every row the relay delivers until `rows` have arrived.
    pub(super) async fn delivered_user_ids(&mut self, rows: usize) -> Vec<Option<RuntimeValue>> {
        let mut user_ids = Vec::with_capacity(rows);
        while user_ids.len() < rows {
            nervix_primitives::task::consume_budget().await;
            let batch =
                nervix_primitives::time::timeout(Duration::from_secs(10), self.delivered.recv())
                    .await
                    .expect("the payload is delivered once a data-path permit frees")
                    .expect("the relay keeps its subscriber while the ingestor runs");
            for row in 0..batch.batch.batch().num_rows() {
                user_ids.push(
                    batch
                        .batch
                        .value(row, "user_id")
                        .expect("a delivered row reads its own field"),
                );
            }
        }
        user_ids
    }
}

/// One poll that returned `{"user_id":<user_id>}`. The fixture's domain is unpaced, so the
/// instant the poll was observed at decides nothing here.
fn poll_of(user_id: i64) -> IngestorPoll {
    IngestorPoll {
        answer: nervix_connector::IngestorPollAnswer::Messages(vec![IngestorPollMessage {
            payload: format!(r#"{{"user_id":{user_id}}}"#).into_bytes(),
            headers: RetainedIngestHeaders::none(),
            metadata: nervix_connector::RetainedIngestMetadata::none(0),
        }]),
        undecodable: Vec::new(),
        dropped_header_values: 0,
        observed_at: Timestamp::from_unix_nanos(1),
    }
}

/// A paced ingestor has already moved past the poll it hands the host, so when every data-path
/// permit is held, the poll's unfolding waits for one instead of the poll being refused and lost.
/// Once a permit frees, it is delivered.
#[nervix_primitives::test]
async fn a_poll_waits_for_a_data_path_permit_when_the_node_cannot_unfold_it() {
    let mut fixture = UnfoldingDomain::start().await;
    let mut errors = fixture.runtime.events().subscribe();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let polled = nervix_primitives::task::spawn(async move {
        let intake = host.intake_poll(poll_of(7), NonZeroUsize::MIN).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    let source = fixture
        .runtime
        .describe_local_ingestor(
            &fixture.domain,
            &fixture.ingestor,
            Unit::SINGLE,
            nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
        )
        .expect("the fixture's endpoint is running");
    assert!(source.source_metrics.iter().any(|line| {
        line.starts_with("nervix_ingestor_read_payloads_total{") && line.contains(" total=1 ")
    }));
    assert!(
        source
            .source_metrics
            .iter()
            .any(|line| line.starts_with("nervix_ingestor_read_bytes_total{")
                && line.contains(" total=13 "))
    );
    assert!(
        errors.recv().now_or_never().is_none(),
        "a poll waiting for a data-path permit is not reported as an ingestor error"
    );

    filled.release().await;
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), polled)
        .await
        .expect("the poll is unfolded once a data-path permit frees")
        .expect("the polling task does not panic");
    assert!(
        matches!(intake, Ok(PollIntake { entered: true, .. })),
        "the poll's messages enter the ingest group: {intake:?}"
    );
    host.flush()
        .await
        .expect("the group holding the poll flushes");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    fixture.finish().await;
}

/// A poll's payloads count in the node's line for ingest, as the node's own bytes, while they wait
/// undecoded for a data-path permit, and leave it once the poll is taken in and its rows delivered.
#[nervix_primitives::test]
async fn a_polls_payloads_count_in_the_ingest_line_until_they_are_taken_in() {
    let mut fixture = UnfoldingDomain::start().await;
    let memory = fixture.executor.held_memory().clone();
    let ingest = move || {
        memory
            .report()
            .bytes_of(nervix_models::HeldMemoryHolder::Ingest)
            .assured("a report lists every kind of holder")
    };
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;
    assert_eq!(ingest(), 0);

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let polled = nervix_primitives::task::spawn(async move {
        let intake = host.intake_poll(poll_of(7), NonZeroUsize::MIN).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    assert_eq!(
        ingest(),
        13,
        "the poll's 13 undecoded bytes count while they wait for a permit"
    );

    filled.release().await;
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), polled)
        .await
        .expect("the poll is unfolded once a data-path permit frees")
        .expect("the polling task does not panic");
    assert!(
        matches!(intake, Ok(PollIntake { entered: true, .. })),
        "the poll's messages enter the ingest group: {intake:?}"
    );
    host.flush()
        .await
        .expect("the group holding the poll flushes");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(
        ingest(),
        0,
        "the poll's payloads, and the rows decoded from them, leave the line once delivered"
    );
    fixture.finish().await;
}

/// A poll admits one batch at a time into Data: while the first batch waits for a data-path
/// permit, only that admitted batch's bytes count in the ingest line and node total, never the
/// unadmitted batches waiting behind it.
#[nervix_primitives::test]
async fn a_polls_line_counts_only_the_admitted_batch_in_flight() {
    let mut fixture = UnfoldingDomain::start().await;
    let memory = fixture.executor.held_memory().clone();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;
    let mut messages = Vec::new();
    for user_id in [7, 8] {
        messages.push(IngestorPollMessage {
            payload: format!(r#"{{"user_id":{user_id}}}"#).into_bytes(),
            headers: RetainedIngestHeaders::none(),
            metadata: nervix_connector::RetainedIngestMetadata::none(0),
        });
    }
    let poll = IngestorPoll {
        answer: nervix_connector::IngestorPollAnswer::Messages(messages),
        undecodable: Vec::new(),
        dropped_header_values: 0,
        observed_at: Timestamp::from_unix_nanos(1),
    };

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let polled = nervix_primitives::task::spawn(async move {
        let intake = host.intake_poll(poll, NonZeroUsize::MIN).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    eventually("the first batch waits for the data-path permit", || {
        fixture
            .executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .waiting
            == 2
    })
    .await;
    assert_eq!(
        ingest_bytes(&memory),
        13,
        "only the admitted first batch's 13 bytes count while it waits for a permit"
    );
    assert_eq!(
        memory.report().total_bytes,
        13,
        "the admitted batch counts once in the node total"
    );

    // A job queued behind the first batch takes the permit once that batch is decoded, so the
    // second batch waits behind it.
    let (release_second, second_held) = nervix_primitives::sync::blocking::mpsc::channel::<()>();
    let executor = fixture.executor.clone();
    let holder = nervix_primitives::task::spawn(async move {
        let reservation = executor
            .try_reserve(nervix_execution::DataKind::Completion, 0)
            .expect("an empty charge fits");
        executor
            .run_behind(
                CpuSemaphore::DataPath,
                reservation,
                move |_charge, _cancellation| match second_held.recv() {
                    Ok(()) | Err(nervix_primitives::sync::blocking::mpsc::RecvError) => {}
                },
            )
            .await
            .expect("the holding job runs once the first batch is decoded");
    });
    eventually("the holding job queues behind the first batch", || {
        fixture
            .executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .waiting
            == 3
    })
    .await;
    filled.release().await;
    eventually(
        "the poll's line counts only the second batch's 13 bytes once the first is taken in",
        || ingest_bytes(&memory) == 13,
    )
    .await;

    drop(release_second);
    holder.await.expect("the holding job's task does not panic");
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), polled)
        .await
        .expect("the second batch is unfolded once the permit frees")
        .expect("the polling task does not panic");
    assert!(
        matches!(intake, Ok(PollIntake { entered: true, .. })),
        "the poll's messages enter their groups: {intake:?}"
    );
    host.flush()
        .await
        .expect("the group holding the second batch flushes");
    assert_eq!(
        fixture.delivered_user_ids(2).await,
        vec![Some(RuntimeValue::I64(7)), Some(RuntimeValue::I64(8))]
    );
    eventually(
        "the line gives back everything once both batches are delivered",
        || ingest_bytes(&memory) == 0,
    )
    .await;
    fixture.finish().await;
}

/// An ingestor hands the host an unacknowledged batch it cannot present again, so when every
/// data-path permit is held, the batch's unfolding waits for one instead of the batch being refused
/// and lost, and the batch counts meanwhile as work its unit admitted.
#[nervix_primitives::test]
async fn an_unacknowledged_batch_waits_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let mut errors = fixture.runtime.events().subscribe();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let payload = br#"{"user_id":7}"#.to_vec();
        let intake = host
            .intake_unacknowledged(
                vec![IngestorIntakeMessage {
                    payload: &payload,
                    metadata: IngestMetadataRow::headers(
                        &NoIngestHeaders,
                        &nervix_connector::NoIngestMetadata(0),
                    ),
                }],
                None,
            )
            .await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    assert!(
        errors.recv().now_or_never().is_none(),
        "a batch waiting for a data-path permit is not reported as an ingestor error"
    );
    assert_eq!(
        fixture.admitted_work(),
        1,
        "the waiting batch is work its unit admitted, which a drain waits for"
    );

    filled.release().await;
    let (host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the batch is unfolded once a data-path permit frees")
        .expect("the intake task does not panic");
    assert!(
        matches!(intake, Ok(())),
        "the unacknowledged batch is taken in: {intake:?}"
    );
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(fixture.admitted_work(), 0);
    assert_eq!(host.interactions.unfolding_refused.get(), 0);
    fixture.finish().await;
}

/// The rows unacknowledged batches left in the open ingest group are work their unit admitted until
/// the group's routes hold them. Their transport presents none of them again, so a graceful stop, a
/// drain and a handoff wait for them.
#[nervix_primitives::test]
async fn the_rows_of_an_open_group_are_admitted_work_until_their_routes_hold_them() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, GROUPED_INTAKE).await;
    assert_eq!(fixture.admitted_work(), 0);

    for user_id in [7, 8] {
        take_in_unacknowledged(&mut host, user_id)
            .await
            .expect("a data-path permit is free for the batch");
        assert_eq!(
            fixture.admitted_work(),
            1,
            "the open group is one piece of admitted work, however many batches it holds"
        );
    }
    assert_eq!(host.collector.len(), 2, "both rows wait in the open group");
    assert_eq!(
        fixture.stop_waits_for(),
        1,
        "a graceful stop sees that the ingestor still holds rows"
    );

    host.flush().await.expect("the open group flushes");
    assert_eq!(fixture.admitted_work(), 0);
    assert_eq!(
        fixture.delivered_user_ids(2).await,
        vec![Some(RuntimeValue::I64(7)), Some(RuntimeValue::I64(8))]
    );
    assert_eq!(fixture.stop_waits_for(), 0);
    fixture.finish().await;
}

/// A paced ingestor's loop flushes a poll's last group only after the intake returned, so the rows
/// of that group count as admitted work from the poll until their routes hold them.
#[nervix_primitives::test]
async fn a_polls_rows_are_admitted_work_until_their_routes_hold_them() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, PACED_INTAKE).await;

    let intake = host.intake_poll(poll_of(7), NonZeroUsize::MIN).await;
    assert!(
        matches!(intake, Ok(PollIntake { entered: true, .. })),
        "{intake:?}"
    );
    assert_eq!(
        fixture.admitted_work(),
        1,
        "the poll's row still waits in its open group"
    );

    host.flush()
        .await
        .expect("the group holding the poll flushes");
    assert_eq!(fixture.admitted_work(), 0);
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    fixture.finish().await;
}

/// A payload a pause retained is the pause buffer's until it drains. Once its messages left the
/// buffer they are work in motion like any other input, which counts until their routes hold them.
#[nervix_primitives::test]
async fn a_replayed_payload_is_admitted_work_once_it_left_the_pause_buffer() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        },
    );
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, GROUPED_INTAKE)
        .await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    take_in_unacknowledged(&mut host, 7)
        .await
        .expect("the pause buffer retains the batch");
    assert_eq!(quiesce.counters().buffered_records, 1);
    assert_eq!(
        fixture.admitted_work(),
        0,
        "what a pause retains is no work a stop waits for"
    );

    quiesce.release(IngestorQuiesceCause::EntityHold);
    let drained = host.replay_buffered().await;
    assert!(matches!(drained, Ok(true)), "{drained:?}");
    assert_eq!(quiesce.counters().buffered_records, 0);
    assert_eq!(
        fixture.admitted_work(),
        1,
        "the replayed row left the buffer and waits in the open group"
    );

    host.flush().await.expect("the replayed group flushes");
    assert_eq!(fixture.admitted_work(), 0);
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    fixture.finish().await;
}

/// What quiesces a unit waits for the rows its open group holds, so the group is due at once: it
/// waits neither for its idle close nor for more input.
#[nervix_primitives::test]
async fn a_quiesce_makes_the_open_group_due_at_once() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(&fixture, IngestQuiesceMode::Suspend);
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, GROUPED_INTAKE)
        .await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    assert_eq!(host.next_flush(), None, "a group without rows is never due");
    quiesce.release(IngestorQuiesceCause::EntityHold);

    take_in_unacknowledged(&mut host, 7)
        .await
        .expect("a data-path permit is free for the batch");
    let idle_close = Instant::now() + Duration::from_secs(3_600);
    host.collector.flush_at = Some(idle_close);
    assert_eq!(host.next_flush(), Some(idle_close));

    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let due = host
        .next_flush()
        .expect("the open group still holds its row");
    assert!(due <= Instant::now(), "the group waits for its idle close");
    fixture.finish().await;
}

/// The rows a unit took in before its transport failed do not wait for the transport: the loop sends
/// them on before it waits to try the transport again, however long that wait is.
#[nervix_primitives::test]
async fn rows_taken_in_before_a_transport_failure_do_not_wait_for_the_retry() {
    let mut fixture = UnfoldingDomain::start().await;
    let (shutdown, shutdown_rx) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let host = fixture
        .host(quiesce, shutdown_rx.clone(), GROUPED_INTAKE)
        .await;
    let mut connector = FakeIngestor::empty(Arc::default());
    connector
        .queued()
        .push_back(FakeMessage::new(0, br#"{"user_id":7}"#.to_vec()));
    connector
        .acknowledge_results
        .push_back(Err(Report::new(IngestorError::Acknowledge {
            connector: "fake",
        })));
    let retry = Duration::from_secs(3_600);
    let policy = BrokerIngestorPolicy::new(
        IngestorAckPolicy::None,
        PositionClass::None,
        nervix_models::DataPlaneSettings::resolve(nervix_models::DataPlaneSettingOverrides {
            reconnect_initial: Some(retry),
            reconnect_max: Some(retry),
            ..Default::default()
        })
        .expect("the reconnect policy starts at its maximum"),
    );
    let running = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(host),
        policy,
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    ));

    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert!(
        !running.is_finished(),
        "the loop waits to try the transport again"
    );
    shutdown.send_replace(true);
    running.await.expect("the loop ends without a panic");
    assert_eq!(fixture.admitted_work(), 0);
    fixture.finish().await;
}

/// Session control of a transport the host keeps serviced while a payload waits. Each service the
/// host starts publishes its deadline, then services until the host stops polling it.
pub(super) struct RecordingHold {
    pub(super) services: watch::Sender<Vec<Option<Instant>>>,
}

#[async_trait]
impl IngestorReadHold for RecordingHold {
    async fn maintain(&mut self, until: Option<Instant>) -> Report<IngestorError> {
        self.services.send_modify(|services| services.push(until));
        std::future::pending().await
    }
}

/// A batch waiting for a data-path permit holds its ingestor's loop, so the host keeps the
/// transport's session serviced for as long as the batch waits, with no deadline, and takes the
/// batch in once a data-path permit frees.
#[nervix_primitives::test]
async fn the_host_services_the_transport_while_a_batch_waits_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;
    let (services, mut serviced) = watch::channel(Vec::new());

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let mut hold = RecordingHold { services };
        let payload = br#"{"user_id":7}"#.to_vec();
        let intake = host
            .intake_unacknowledged(
                vec![IngestorIntakeMessage {
                    payload: &payload,
                    metadata: IngestMetadataRow::headers(
                        &NoIngestHeaders,
                        &nervix_connector::NoIngestMetadata(0),
                    ),
                }],
                Some(&mut hold),
            )
            .await;
        (host, intake)
    });
    nervix_primitives::time::timeout(
        Duration::from_secs(10),
        serviced.wait_for(|services| !services.is_empty()),
    )
    .await
    .expect("the host services the transport while the batch waits")
    .expect("the hold publishes its services while the intake runs");
    assert_eq!(
        *serviced.borrow(),
        vec![None],
        "a batch waiting for a data-path permit holds the transport with no deadline"
    );

    filled.release().await;
    let (_host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the batch is unfolded once a data-path permit frees")
        .expect("the intake task does not panic");
    assert!(matches!(intake, Ok(())), "{intake:?}");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    fixture.finish().await;
}

/// Hands `host` one unacknowledged batch carrying `{"user_id":<user_id>}`.
pub(super) async fn take_in_unacknowledged(
    host: &mut RuntimeIngestorHost,
    user_id: i64,
) -> IngestorIntakeResult<()> {
    let payload = format!(r#"{{"user_id":{user_id}}}"#).into_bytes();
    host.intake_unacknowledged(
        vec![IngestorIntakeMessage {
            payload: &payload,
            metadata: IngestMetadataRow::headers(
                &NoIngestHeaders,
                &nervix_connector::NoIngestMetadata(0),
            ),
        }],
        None,
    )
    .await
}

/// A quiesce control for the fixture's ingestor, outside the runtime, that `mode` governs.
pub(super) fn quiesce_control(
    fixture: &UnfoldingDomain,
    mode: IngestQuiesceMode,
) -> Arc<IngestorQuiesceControl> {
    let metrics = RuntimeMetrics::default();
    let labels = quiesce_labels(fixture, &metrics);
    Arc::new(IngestorQuiesceControl::new(mode, metrics, labels))
}

/// A quiesce control like [`quiesce_control`] whose pause buffer counts what it retains in the
/// fixture node's line for ingest, as a running ingestor's does.
pub(super) fn held_quiesce_control(
    fixture: &UnfoldingDomain,
    mode: IngestQuiesceMode,
) -> Arc<IngestorQuiesceControl> {
    let metrics = RuntimeMetrics::default();
    let labels = quiesce_labels(fixture, &metrics);
    let line = fixture
        .executor
        .held_memory()
        .line(nervix_models::HeldMemoryHolder::Ingest);
    Arc::new(IngestorQuiesceControl::held(
        mode,
        metrics,
        labels,
        Some(&line),
    ))
}

/// The metric labels of the fixture ingestor's quiesce control.
fn quiesce_labels(fixture: &UnfoldingDomain, metrics: &RuntimeMetrics) -> IngestorQuiesceMetrics {
    metrics.register_ingestor_quiesce(
        &fixture.domain,
        &fixture.ingestor,
        Unit::SINGLE,
        None,
        nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
    )
}

/// The bytes the fixture node's line for ingest counts now.
pub(super) fn ingest_bytes(memory: &nervix_execution::HeldMemory) -> u64 {
    memory
        .report()
        .bytes_of(nervix_models::HeldMemoryHolder::Ingest)
        .assured("a report lists every kind of holder")
}

/// Waits, for at most ten seconds, until `reached` holds; `what` says what was awaited.
pub(super) async fn eventually(what: &str, reached: impl Fn() -> bool) {
    let waited = nervix_primitives::time::timeout(Duration::from_secs(10), async {
        while !reached() {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await;
    assert!(waited.is_ok(), "{what} within ten seconds");
}

/// The ingestor stopping ends a batch's wait for a data-path permit at once, and the intake ends as
/// stopped, so its loop leaves the batch's positions unconfirmed for a transport that keeps them to
/// present again. Nothing of the batch stays behind.
#[nervix_primitives::test]
async fn the_ingestor_stopping_ends_a_batch_waiting_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let (shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let intake = take_in_unacknowledged(&mut host, 7).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    shutdown_tx.send_replace(true);
    let (host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the stop ends the wait while every data-path permit is still held")
        .expect("the intake task does not panic");
    let stopped = intake.expect_err("the stop ends the intake");
    assert!(stopped.current_context().stopped(), "{stopped:#}");
    assert_eq!(
        host.collector.len(),
        0,
        "the undelivered batch leaves no row behind"
    );
    assert_eq!(host.interactions.unfolding_refused.get(), 0);
    assert_eq!(fixture.admitted_work(), 0);
    filled.release().await;
    fixture.finish().await;
}

/// A poll waits for a data-path permit the same way, and the ingestor stopping ends that wait, and
/// the intake, at once.
#[nervix_primitives::test]
async fn the_ingestor_stopping_ends_a_poll_waiting_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let (shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let polled = nervix_primitives::task::spawn(async move {
        let intake = host.intake_poll(poll_of(7), NonZeroUsize::MIN).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    shutdown_tx.send_replace(true);
    let (host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), polled)
        .await
        .expect("the stop ends the wait while every data-path permit is still held")
        .expect("the polling task does not panic");
    let stopped = intake.expect_err("the stop ends the intake");
    assert!(stopped.current_context().stopped(), "{stopped:#}");
    assert_eq!(
        host.collector.len(),
        0,
        "the undelivered poll leaves no row behind"
    );
    filled.release().await;
    fixture.finish().await;
}

/// What a loop has under way at its host.
#[cfg(feature = "testing")]
#[derive(Clone, Copy, Debug)]
enum UnderWay {
    UnacknowledgedIntake,
    AcknowledgedIntake,
    PollIntake,
    /// The delivery of a payload a pause retained.
    Replay,
}

/// The unit's cut, which an enforced stop gives, ends whatever a loop has under way at its host,
/// and what the loop begins at its host afterwards. All of it ends as stopped, so the loop takes it
/// for its stop and not for a failure, and nothing of it stays counted as the unit's work.
///
/// The source itself is not stopped here, and the rows wait on the way to their routes, where its
/// stop alone would let them finish.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn an_enforced_stops_cut_ends_whatever_a_loop_has_under_way() {
    for work in [
        UnderWay::UnacknowledgedIntake,
        UnderWay::AcknowledgedIntake,
        UnderWay::PollIntake,
        UnderWay::Replay,
    ] {
        let mut fixture = UnfoldingDomain::start().await;
        let quiesce = quiesce_control(
            &fixture,
            IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
        );
        let (_running, shutdown) = watch::channel(false);
        let mut host = fixture
            .host(quiesce.clone(), shutdown, WAITING_INTAKE)
            .await;
        if let UnderWay::Replay = work {
            quiesce.engage(IngestorQuiesceCause::EntityHold);
            take_in_unacknowledged(&mut host, 7)
                .await
                .expect("the pause buffer retains the batch");
            quiesce.release(IngestorQuiesceCause::EntityHold);
        }
        let ingestor = DomainNodeRef::node_in(
            fixture.domain.clone(),
            ModelKind::Ingestor,
            fixture.ingestor.clone(),
        );
        let faults = &fixture.runtime.inner.fault_injection;
        faults.pause_ingestor_dispatch(ingestor.clone());

        let payload = br#"{"user_id":7}"#;
        let looped = nervix_primitives::task::spawn(async move {
            let messages = vec![IngestorIntakeMessage {
                payload,
                metadata: IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
            }];
            let ended = match work {
                UnderWay::UnacknowledgedIntake => {
                    IngestorLoopServices::intake_unacknowledged(&mut host, messages, None).await
                }
                UnderWay::AcknowledgedIntake => {
                    IngestorLoopServices::intake_acknowledged(&mut host, messages, None)
                        .await
                        .map(drop)
                }
                UnderWay::PollIntake => {
                    PacedIngestorLoopServices::intake_poll(&mut host, poll_of(7), NonZeroUsize::MIN)
                        .await
                        .map(drop)
                }
                UnderWay::Replay => IngestorLoopServices::replay_buffered(&mut host)
                    .await
                    .map(drop),
            };
            let begun_later = IngestorLoopServices::flush(&mut host).await;
            [ended, begun_later]
        });
        nervix_primitives::time::timeout(
            Duration::from_secs(10),
            faults.wait_for_ingestor_dispatch_pause(&ingestor),
        )
        .await
        .expect("the row reaches the way to its routes");
        assert_eq!(fixture.admitted_work(), 1, "{work:?}");
        fixture.cut.cancel();

        let ended = nervix_primitives::time::timeout(Duration::from_secs(10), looped)
            .await
            .expect("the cut ends the work while its rows still wait")
            .expect("the loop's task does not panic");
        for ended in ended {
            let stopped = ended.expect_err("the cut ends the work before it completes");
            assert!(stopped.current_context().stopped(), "{work:?}: {stopped:#}");
        }
        assert_eq!(fixture.admitted_work(), 0, "{work:?}");
        assert_eq!(quiesce.counters().buffered_records, 0, "{work:?}");
        fixture.finish().await;
    }
}

/// A loop allocates the future of every intake, delivery and flush it begins at its host. The cut
/// that can end one holds it in place, so it never stores the work a second time.
#[nervix_primitives::test]
async fn the_cut_stores_none_of_the_work_it_can_end_again() {
    fn assert_stored_once(work: &str, own: usize, entered: usize) {
        // The cut's token and its wait, and what the loop hands its host.
        const ENTRY_BYTES: usize = 512;
        assert!(
            entered <= own + ENTRY_BYTES,
            "{work} of {own} bytes takes {entered} bytes where the loop enters it"
        );
    }

    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(&fixture, IngestQuiesceMode::Suspend);
    let (_running, shutdown) = watch::channel(false);
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let own = size_of_val(&host.admit_and_take_in_unacknowledged(Vec::new(), None));
    let entered = size_of_val(&*host.intake_unacknowledged(Vec::new(), None));
    assert_stored_once("an unacknowledged intake", own, entered);

    let own = size_of_val(&host.admit_and_take_in_acknowledged(Vec::new(), None));
    let entered = size_of_val(&*host.intake_acknowledged(Vec::new(), None));
    assert_stored_once("an acknowledged intake", own, entered);

    let own = size_of_val(&host.intake_poll(poll_of(7), NonZeroUsize::MIN));
    let entered = size_of_val(&*PacedIngestorLoopServices::intake_poll(
        &mut host,
        poll_of(7),
        NonZeroUsize::MIN,
    ));
    assert_stored_once("the intake of a poll", own, entered);

    let own = size_of_val(&host.deliver_retained());
    let entered = size_of_val(&*host.replay_buffered());
    assert_stored_once("the delivery of a retained payload", own, entered);

    let own = size_of_val(&host.flush_open_group());
    let entered = size_of_val(&*IngestorLoopServices::flush(&mut host));
    assert_stored_once("a flush", own, entered);

    fixture.finish().await;
}

/// A new quiesce whose mode buffers what arrives takes over a batch waiting for a data-path permit:
/// the buffer retains it, counted with its bytes, and it is delivered when the buffer drains after
/// resume.
#[nervix_primitives::test]
async fn a_new_buffering_quiesce_retains_a_batch_waiting_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        },
    );
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, WAITING_INTAKE)
        .await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let intake = take_in_unacknowledged(&mut host, 7).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the new quiesce ends the wait while every data-path permit is still held")
        .expect("the intake task does not panic");
    assert!(matches!(intake, Ok(())), "{intake:?}");
    assert_eq!(quiesce.counters().buffered_records, 1);
    assert_eq!(quiesce.counters().buffered_bytes, br#"{"user_id":7}"#.len());

    quiesce.release(IngestorQuiesceCause::EntityHold);
    filled.release().await;
    let drained = host.replay_buffered().await;
    assert!(matches!(drained, Ok(true)), "{drained:?}");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(quiesce.counters().buffered_records, 0);
    fixture.finish().await;
}

/// A new quiesce whose mode drops what arrives drops a batch waiting for a data-path permit, and
/// counts it as that mode counts every payload it drops.
#[nervix_primitives::test]
async fn a_new_dropping_quiesce_drops_a_batch_waiting_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(&fixture, IngestQuiesceMode::Drop);
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, WAITING_INTAKE)
        .await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let intake = take_in_unacknowledged(&mut host, 7).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let (host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the new quiesce ends the wait while every data-path permit is still held")
        .expect("the intake task does not panic");
    assert!(matches!(intake, Ok(())), "{intake:?}");
    assert_eq!(quiesce.counters().dropped_total, 1);
    assert_eq!(
        host.collector.len(),
        0,
        "the dropped batch leaves no row behind"
    );
    assert_eq!(host.interactions.unfolding_refused.get(), 0);
    filled.release().await;
    fixture.finish().await;
}

/// A new quiesce that suspends the ingestor still lets a payload it already handed over dispatch,
/// so a poll waiting for a data-path permit waits on through it and is delivered once a permit
/// frees.
#[nervix_primitives::test]
async fn a_poll_waiting_for_a_data_path_permit_waits_on_through_a_suspending_quiesce() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(&fixture, IngestQuiesceMode::Suspend);
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, WAITING_INTAKE)
        .await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let polled = nervix_primitives::task::spawn(async move {
        let intake = host.intake_poll(poll_of(7), NonZeroUsize::MIN).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    filled.release().await;
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), polled)
        .await
        .expect("the poll is unfolded once a data-path permit frees")
        .expect("the polling task does not panic");
    assert!(
        matches!(intake, Ok(PollIntake { entered: true, .. })),
        "{intake:?}"
    );
    host.flush()
        .await
        .expect("the group holding the poll flushes");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(quiesce.counters(), IngestorQuiesceCounters::default());
    fixture.finish().await;
}

/// A new quiesce whose mode buffers what arrives takes over a poll waiting for a data-path permit,
/// and the poll drains from the buffer once a data-path permit frees.
#[nervix_primitives::test]
async fn a_new_buffering_quiesce_retains_a_poll_waiting_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        },
    );
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, WAITING_INTAKE)
        .await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let polled = nervix_primitives::task::spawn(async move {
        let intake = host.intake_poll(poll_of(7), NonZeroUsize::MIN).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), polled)
        .await
        .expect("the new quiesce ends the wait while every data-path permit is still held")
        .expect("the polling task does not panic");
    assert!(
        matches!(intake, Ok(PollIntake { entered: false, .. })),
        "{intake:?}"
    );
    assert_eq!(quiesce.counters().buffered_records, 1);

    quiesce.release(IngestorQuiesceCause::EntityHold);
    filled.release().await;
    let drained = host.replay_buffered().await;
    assert!(matches!(drained, Ok(true)), "{drained:?}");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(quiesce.counters().buffered_records, 0);
    fixture.finish().await;
}

/// An ingestor whose input bypasses the quiesce control dispatches what it already read whatever
/// the quiesce decides, so a batch waiting for a data-path permit waits again through a new quiesce
/// and is delivered once a permit frees.
#[nervix_primitives::test]
async fn a_batch_whose_ingestor_bypasses_the_quiesce_control_waits_on_through_a_new_quiesce() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(&fixture, IngestQuiesceMode::Suspend);
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(
            quiesce.clone(),
            shutdown,
            IngestorIntakePolicy {
                quiesced: QuiescedIntake::Dispatched,
                flushes_each: true,
                flushes_each_replay: true,
                value_limit: None,
            },
        )
        .await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let intake = take_in_unacknowledged(&mut host, 7).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    filled.release().await;
    let (_host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the batch is unfolded once a data-path permit frees")
        .expect("the intake task does not panic");
    assert!(matches!(intake, Ok(())), "{intake:?}");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(quiesce.counters(), IngestorQuiesceCounters::default());
    fixture.finish().await;
}

/// Hands `host` one acknowledged batch carrying `{"user_id":<user_id>}`, and returns the
/// acknowledgement the intake answered with.
pub(super) async fn take_in_acknowledged(
    host: &mut RuntimeIngestorHost,
    user_id: i64,
) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
    let payload = format!(r#"{{"user_id":{user_id}}}"#).into_bytes();
    host.intake_acknowledged(
        vec![IngestorIntakeMessage {
            payload: &payload,
            metadata: IngestMetadataRow::headers(
                &NoIngestHeaders,
                &nervix_connector::NoIngestMetadata(0),
            ),
        }],
        None,
    )
    .await
}

/// An acknowledged batch whose unfolding finds every data-path permit held waits for one, counting
/// meanwhile as work its unit admitted, and is delivered and acknowledged once a permit frees.
#[nervix_primitives::test]
async fn an_acknowledged_batch_waits_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = fixture.quiesce();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let intake = take_in_acknowledged(&mut host, 7).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    assert_eq!(fixture.admitted_work(), 1);

    filled.release().await;
    let (host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the batch is unfolded once a data-path permit frees")
        .expect("the intake task does not panic");
    let mut acknowledgement = intake.expect("the acknowledged batch is taken in");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(
        acknowledgement.wait(Duration::from_secs(10)).await,
        IngestorAcknowledgementOutcome::Acknowledged
    );
    assert_eq!(host.interactions.unfolding_refused.get(), 0);
    assert_eq!(fixture.admitted_work(), 0);
    fixture.finish().await;
}

/// The ingestor stopping ends an acknowledged batch's wait for a data-path permit at once, and the
/// intake ends as stopped, so its loop leaves the batch's positions unconfirmed for its transport
/// to present again.
#[nervix_primitives::test]
async fn the_ingestor_stopping_ends_an_acknowledged_batch_waiting_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = fixture.quiesce();
    let (shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let intake = take_in_acknowledged(&mut host, 7).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    shutdown_tx.send_replace(true);
    let (host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the stop ends the wait while every data-path permit is still held")
        .expect("the intake task does not panic");
    let stopped = match intake {
        Ok(_) => panic!("the stop ends the intake before the batch is dispatched"),
        Err(stopped) => stopped,
    };
    assert!(stopped.current_context().stopped(), "{stopped:#}");
    assert_eq!(host.interactions.unfolding_refused.get(), 0);
    assert_eq!(fixture.admitted_work(), 0);
    filled.release().await;
    fixture.finish().await;
}

/// A new quiesce whose mode buffers what arrives takes over an acknowledged batch waiting for a
/// data-path permit: the buffer retains its message, which leaves the batch nothing to wait on, and
/// the message is delivered when the buffer drains after resume.
#[nervix_primitives::test]
async fn a_new_buffering_quiesce_takes_over_an_acknowledged_batch_waiting_for_a_data_path_permit() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        },
    );
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, WAITING_INTAKE)
        .await;

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let intake = take_in_acknowledged(&mut host, 7).await;
        (host, intake)
    });
    fixture.reach_unfolding().await;
    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let (mut host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the new quiesce ends the wait while every data-path permit is still held")
        .expect("the intake task does not panic");
    let mut acknowledgement = intake.expect("the buffer takes the batch's message over");
    assert_eq!(
        acknowledgement.wait(Duration::from_secs(10)).await,
        IngestorAcknowledgementOutcome::Acknowledged
    );
    assert_eq!(quiesce.counters().buffered_records, 1);

    quiesce.release(IngestorQuiesceCause::EntityHold);
    filled.release().await;
    let drained = host.replay_buffered().await;
    assert!(matches!(drained, Ok(true)), "{drained:?}");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(quiesce.counters().buffered_records, 0);
    fixture.finish().await;
}

/// A suspension lets an acknowledged batch the ingestor already read dispatch, with its
/// acknowledgement, as it would unquiesced.
#[nervix_primitives::test]
async fn an_acknowledged_batch_read_while_suspended_dispatches_with_its_acknowledgement() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = quiesce_control(&fixture, IngestQuiesceMode::Suspend);
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture
        .host(quiesce.clone(), shutdown, WAITING_INTAKE)
        .await;

    quiesce.engage(IngestorQuiesceCause::EntityHold);
    let mut acknowledgement = take_in_acknowledged(&mut host, 7)
        .await
        .expect("a suspension lets the batch dispatch");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(
        acknowledgement.wait(Duration::from_secs(10)).await,
        IngestorAcknowledgementOutcome::Acknowledged
    );
    assert_eq!(quiesce.counters(), IngestorQuiesceCounters::default());
    quiesce.release(IngestorQuiesceCause::EntityHold);
    fixture.finish().await;
}

/// An acknowledged batch the graph acknowledged stays outstanding work of its ingestor until its
/// ingestor drops the batch acknowledgement, which the loop does once the transport has confirmed
/// the batch's positions, so a drain or an ownership handoff that waits for the ingestor's roots
/// also waits for that confirmation.
#[nervix_primitives::test]
async fn an_acknowledged_batch_stays_outstanding_until_its_ingestor_settles_it() {
    let mut fixture = UnfoldingDomain::start().await;
    let quiesce = fixture.quiesce();
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let mut acknowledgement = take_in_acknowledged(&mut host, 7)
        .await
        .expect("a data-path permit have room for the batch");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    assert_eq!(
        acknowledgement.wait(Duration::from_secs(10)).await,
        IngestorAcknowledgementOutcome::Acknowledged
    );
    assert_eq!(
        host.ack_root_trackers
            .ingestor_outstanding_for_ownership_handoff(),
        1,
        "the acknowledged batch is outstanding until its ingestor has settled it"
    );

    drop(acknowledgement);
    assert_eq!(
        host.ack_root_trackers
            .ingestor_outstanding_for_ownership_handoff(),
        0
    );
    fixture.finish().await;
}

/// Runs `$check` with the intake of a unit composed for each entity the host's broker loop reads.
macro_rules! for_every_composed_intake {
    ($check:ident) => {{
        let composing = ComposingNode::resolving().await;
        macro_rules! composed {
            ($entity:ident) => {{
                let (_messages, receiver) = mpsc::channel(1);
                let plan =
                    FakeStartPlan::<$entity, BrokerLoop>::opening(FakeIngestor::new(receiver));
                let start = composing.compose(plan).await;
                $check($entity::KIND, start.intake).await;
            }};
        }
        composed!(FakeKafkaTopic);
        composed!(FakePulsarTopic);
        composed!(FakeRabbitMqQueue);
        composed!(FakeSqsQueue);
        composed!(FakeMqttTopic);
        composed!(FakeNatsSubject);
        composed!(FakeNatsStream);
        composed!(FakeRedisPubSub);
        composed!(FakeZeroMqPull);
        composed!(FakeSyslogListener);
        composed!(FakeWebsocketsConnection);
    }};
}

/// Whatever an entity declares of its intake, what its unit reads waits for a data-path permit when
/// every permit is held, counting meanwhile as work its unit admitted, and is delivered once a
/// permit frees.
#[nervix_primitives::test]
async fn what_a_composed_unit_reads_waits_for_a_data_path_permit_whatever_its_entity_declares() {
    async fn check(entity: nervix_models::IngestorEntityKind, intake: IngestorIntakePolicy) {
        let mut fixture = UnfoldingDomain::start().await;
        let mut errors = fixture.runtime.events().subscribe();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let quiesce = fixture.quiesce();
        let mut host = fixture.host(quiesce, shutdown, intake).await;

        let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
        let taken_in = nervix_primitives::task::spawn(async move {
            let intake = take_in_unacknowledged(&mut host, 7).await;
            (host, intake)
        });
        fixture.reach_unfolding().await;
        assert_eq!(fixture.admitted_work(), 1, "{entity}");
        assert!(errors.recv().now_or_never().is_none(), "{entity}");

        filled.release().await;
        let (mut host, intake) =
            nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
                .await
                .expect("the batch is unfolded once a data-path permit frees")
                .expect("the intake task does not panic");
        assert!(matches!(intake, Ok(())), "{entity}: {intake:?}");
        host.flush().await.expect("the open group flushes");
        assert_eq!(
            fixture.delivered_user_ids(1).await,
            vec![Some(RuntimeValue::I64(7))],
            "{entity}"
        );
        assert_eq!(fixture.admitted_work(), 0, "{entity}");
        assert_eq!(host.interactions.unfolding_refused.get(), 0, "{entity}");
        fixture.finish().await;
    }
    for_every_composed_intake!(check);
}

/// A pause that meets what a unit reads while it waits for a data-path permit ends the wait of an
/// entity that declares a buffering mode, whose buffer retains it, and never that of an entity that
/// only suspends, not even under memory pressure.
#[nervix_primitives::test]
async fn a_pause_meets_a_composed_units_waiting_intake_as_its_entity_declares() {
    async fn check(entity: nervix_models::IngestorEntityKind, intake: IngestorIntakePolicy) {
        let mut fixture = UnfoldingDomain::start().await;
        let retains = intake.quiesced.is_decided();
        let (mode, cause) = if retains {
            (
                IngestQuiesceMode::Buffer {
                    max_size: "1MiB".to_string(),
                    overflow: IngestQuiesceOverflow::DropOldest,
                },
                IngestorQuiesceCause::EntityHold,
            )
        } else {
            (
                IngestQuiesceMode::Suspend,
                IngestorQuiesceCause::MemoryPressure,
            )
        };
        let quiesce = quiesce_control(&fixture, mode);
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let mut host = fixture.host(quiesce.clone(), shutdown, intake).await;

        let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
        let taken_in = nervix_primitives::task::spawn(async move {
            let intake = take_in_unacknowledged(&mut host, 7).await;
            (host, intake)
        });
        fixture.reach_unfolding().await;
        quiesce.engage(cause);
        if retains {
            let (mut host, intake) =
                nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
                    .await
                    .expect("the pause ends the wait while every data-path permit is still held")
                    .expect("the intake task does not panic");
            assert!(matches!(intake, Ok(())), "{entity}: {intake:?}");
            assert_eq!(quiesce.counters().buffered_records, 1, "{entity}");
            quiesce.release(cause);
            filled.release().await;
            let drained = host.replay_buffered().await;
            assert!(matches!(drained, Ok(true)), "{entity}: {drained:?}");
            host.flush().await.expect("the replayed group flushes");
        } else {
            filled.release().await;
            let (mut host, intake) =
                nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
                    .await
                    .expect("the batch is unfolded once a data-path permit frees")
                    .expect("the intake task does not panic");
            assert!(matches!(intake, Ok(())), "{entity}: {intake:?}");
            host.flush().await.expect("the open group flushes");
        }
        assert_eq!(
            fixture.delivered_user_ids(1).await,
            vec![Some(RuntimeValue::I64(7))],
            "{entity}"
        );
        assert_eq!(
            quiesce.counters(),
            IngestorQuiesceCounters::default(),
            "{entity}"
        );
        fixture.finish().await;
    }
    for_every_composed_intake!(check);
}

/// Session control of a transport whose every service fails, which records when each started.
pub(super) struct FailingHold {
    pub(super) services: watch::Sender<Vec<Instant>>,
}

#[async_trait]
impl IngestorReadHold for FailingHold {
    async fn maintain(&mut self, _until: Option<Instant>) -> Report<IngestorError> {
        self.services
            .send_modify(|services| services.push(Instant::now()));
        Report::new(IngestorError::Read { connector: "fake" })
    }
}

/// Asserts that the services of a failing hold waited on the fixture's policy, and that `status`
/// shows the failure with the policy's longest wait.
fn assert_serviced_on_the_cadence(services: &[Instant], status: &IngestorStatus) {
    for (pair, wait) in services.windows(2).zip([10, 20, 40, 40]) {
        let waited = pair[1].duration_since(pair[0]);
        assert!(
            waited >= Duration::from_millis(wait),
            "a service started {waited:?} after the failed one before it, below {wait} ms"
        );
    }
    let shown = status
        .connection
        .snapshot()
        .assured("a failed service is shown until a batch is confirmed");
    assert_eq!(shown.error, "failed to read from fake ingestor");
    let retry = shown
        .retry
        .as_ref()
        .assured("a failed service is shown with the wait before the next one");
    assert_eq!(retry.reconnect.backoff, HELD_TRANSPORT_POLICY.max_backoff);
    assert_eq!(retry.outcome, ConnectorOutcome::Transient);
}

/// A failed service of the transport judged nothing of the batch that waits for a data-path permit,
/// so the batch waits on and the host services the transport again on the ingestor's retry cadence,
/// showing each failure with the wait before the next service.
#[nervix_primitives::test]
async fn a_failed_service_beside_a_waiting_batch_is_tried_again_on_the_cadence_and_shown() {
    let mut fixture = UnfoldingDomain::start().await;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let quiesce = fixture.quiesce();
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;
    let status = host.status.clone();
    let (services, mut serviced) = watch::channel(Vec::new());

    let filled = FilledCpuPlace::fill(&fixture.executor, CpuSemaphore::DataPath).await;
    let taken_in = nervix_primitives::task::spawn(async move {
        let mut hold = FailingHold { services };
        let payload = br#"{"user_id":7}"#.to_vec();
        let intake = host
            .intake_unacknowledged(
                vec![IngestorIntakeMessage {
                    payload: &payload,
                    metadata: IngestMetadataRow::headers(
                        &NoIngestHeaders,
                        &nervix_connector::NoIngestMetadata(0),
                    ),
                }],
                Some(&mut hold),
            )
            .await;
        (host, intake)
    });
    let services = nervix_primitives::time::timeout(
        Duration::from_secs(10),
        serviced.wait_for(|services| services.len() >= 5),
    )
    .await
    .expect("the host services the transport again after each failure")
    .expect("the hold publishes its services while the intake runs")
    .clone();
    assert_serviced_on_the_cadence(&services, &status);

    filled.release().await;
    let (_host, intake) = nervix_primitives::time::timeout(Duration::from_secs(10), taken_in)
        .await
        .expect("the batch is unfolded once a data-path permit frees")
        .expect("the intake task does not panic");
    assert!(
        matches!(intake, Ok(())),
        "a failed service fails nothing of the batch: {intake:?}"
    );
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(7))]
    );
    fixture.finish().await;
}

fn small_data_single_worker_executor(data_kib: u64) -> Executor {
    let one = std::num::NonZeroUsize::MIN;
    Executor::new(nervix_execution::ExecutionConfig {
        data: nervix_execution::DataLimits {
            data: ubyte::ByteUnit::Kibibyte(data_kib),
            ..nervix_execution::ExecutionConfig::default().data
        },
        limits: nervix_execution::OperationLimits {
            relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(4),
            relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(4),
            relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(4),
            ..nervix_execution::OperationLimits::default()
        },
        permits: nervix_execution::CpuPermitCounts {
            data_path: one,
            password: one,
            control: one,
        },
        connector_blocking_permits: Some(one),
        ..nervix_execution::ExecutionConfig::default()
    })
    .assured("a single-worker executor with 64 KiB Data and 4 KiB relay bounds is consistent")
}

/// A pause buffer retains a payload larger than half of Data while counting it once in the node's
/// held memory, and replays it after the pause ends without reserving its raw bytes a second time.
#[nervix_primitives::test]
async fn a_pause_buffer_replays_a_retained_payload_above_half_of_data_without_self_wait() {
    let mut fixture = UnfoldingDomain::start_with_executor(
        small_data_single_worker_executor(64),
        unfolding_wire_format(),
    )
    .await;
    let memory = fixture.executor.held_memory().clone();
    let quiesce = held_quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "128KiB".to_string(),
            overflow: IngestQuiesceOverflow::DropNewest,
        },
    );
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture.host(quiesce.clone(), shutdown, WAITING_INTAKE).await;

    let mut payload = br#"{"user_id":19}"#.to_vec();
    payload.resize(40 * 1024, b' ');
    let payload_bytes: u64 = payload.len().arch_into();

    quiesce.engage(IngestorQuiesceCause::EntityHold);
    host.intake_unacknowledged(
        vec![IngestorIntakeMessage {
            payload: &payload,
            metadata: IngestMetadataRow::headers(
                &NoIngestHeaders,
                &nervix_connector::NoIngestMetadata(payload.len()),
            ),
        }],
        None,
    )
    .await
    .expect("the pause buffer retains the payload");
    assert_eq!(quiesce.counters().buffered_records, 1);
    assert_eq!(
        memory
            .report()
            .bytes_of(nervix_models::HeldMemoryHolder::Ingest),
        Some(payload_bytes),
        "the retained payload counts once in the ingest line while buffered"
    );

    quiesce.release(IngestorQuiesceCause::EntityHold);
    let replayed = nervix_primitives::time::timeout(Duration::from_secs(5), host.replay_buffered())
        .await
        .expect("replaying a retained payload above half of Data never waits for itself")
        .expect("replaying succeeds");
    assert!(replayed);
    host.flush().await.expect("flushing replayed rows succeeds");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(19))]
    );
    assert_eq!(fixture.executor.data_memory().refused, 0);
    assert_eq!(
        memory
            .report()
            .bytes_of(nervix_models::HeldMemoryHolder::Ingest),
        Some(0),
        "held memory returns to zero once the replayed payload is delivered"
    );
    fixture.finish().await;
}

/// An arriving answer read whole for a pause carries a held-memory count into
/// `intake_unacknowledged_payload`. If the pause ended while the answer was read, that count is
/// released before decoding admits the payload into Data, so a payload above half of Data never
/// waits for itself.
#[nervix_primitives::test]
async fn a_retained_arriving_answer_dispatched_after_pause_ends_releases_its_pre_admission_hold() {
    let mut fixture = UnfoldingDomain::start_with_executor(
        small_data_single_worker_executor(64),
        unfolding_wire_format(),
    )
    .await;
    let memory = fixture.executor.held_memory().clone();
    let quiesce = held_quiesce_control(
        &fixture,
        IngestQuiesceMode::Buffer {
            max_size: "128KiB".to_string(),
            overflow: IngestQuiesceOverflow::DropNewest,
        },
    );
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let mut host = fixture.host(quiesce, shutdown, WAITING_INTAKE).await;

    let mut payload_bytes = br#"{"user_id":23}"#.to_vec();
    payload_bytes.resize(40 * 1024, b' ');
    let count = host.held_payloads.hold(payload_bytes.len().arch_into());
    let payload = BufferedIngestPayload::batch(
        vec![(
            payload_bytes,
            BufferedIngestMetadata::without_headers(),
        )],
        actual_utc_now(),
    )
    .counted_by(count);

    let entered = nervix_primitives::time::timeout(
        Duration::from_secs(5),
        host.intake_unacknowledged_payload(payload, None),
    )
    .await
    .expect("dispatching a pre-counted payload above half of Data never waits for itself")
    .expect("intake succeeds");
    assert!(entered);
    host.flush().await.expect("flush succeeds");
    assert_eq!(
        fixture.delivered_user_ids(1).await,
        vec![Some(RuntimeValue::I64(23))]
    );
    assert_eq!(fixture.executor.data_memory().refused, 0);
    assert_eq!(
        memory
            .report()
            .bytes_of(nervix_models::HeldMemoryHolder::Ingest),
        Some(0)
    );
    fixture.finish().await;
}
