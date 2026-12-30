//! Client ingestor endpoint tests.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that opens are checked against the installed execution, that every
//!   producer shares the execution's one acknowledgement window in turn, that every batch has
//!   exactly one outcome, and that closes, lifecycle changes and credit violations end producers
//!   with the outcome and reason that apply.
//! - **Depends on.** The endpoint task, its admission-worker protocol, and ACK roots.
//! - **Must not know.** Sessions, the interconnect, or the graph behind the admission worker.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests client endpoint execution and admission")
)]

use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

use nervix_execution::CpuSemaphore;
use nervix_models::{
    AckWindow, ClientEndpointContract, ClientProcessingFailure, ClientProducerAdmission,
    ClientProducerEndReason, ClientProducerLimits, ClientProducerPolicy, ClientProducerRefusal,
    ClientRowResult, ClientSubmissionOutcome, ClientSubmissionRefusal, FieldName, ParseAsType,
    SchemaField,
};
use nervix_primitives::{sync::mpsc, time::timeout};

use super::*;
use crate::{
    runtime::test_fixtures::{CpuPlace, FilledCpuPlace, single_worker_executor},
    runtime_ack::AckSet,
};

/// Generously longer than any step here takes, so only a hang reaches it.
const WAIT: Duration = Duration::from_secs(30);

fn row_outcome(result: ClientRowResult) -> ClientSubmissionOutcome {
    ClientSubmissionOutcome::from_row_results(std::iter::once(Some(result)))
}

/// The admission worker of the client ingestor `ingestor` of `domain`, which `runtime` runs. Its one
/// route copies each row's `id` into the relay `orders`, whose branch entrypoint `senders` names.
pub(super) fn admission_worker(
    runtime: &Runtime,
    domain: &DomainName,
    ingestor: &IngestorName,
    senders: HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
) -> ClientIntake {
    let handles = runtime
        .ingest_task_handles(domain, ingestor, nervix_models::Unit::SINGLE)
        .assured("the fixture ingestor attaches before its domain ends");
    let schema = test_schema(&[("id", ParseAsType::U64)]);
    let route = bind_ingestor_route_for_test(
        &ModelName::from(ingestor),
        IngestorMetadataDeclaration::NONE,
        false,
        &nervix_plexus::parse_route_construction("SET id = input.id")
            .assured("the fixture route assigns its declared field"),
        RuntimeVmSchemaPair {
            input: schema.arrow_schema(),
            input_sensitivity: schema.vm_sensitivity(),
            output: schema.arrow_schema(),
            output_sensitivity: schema.vm_sensitivity(),
        },
        RuntimeVmCompileContext {
            settings: nervix_vm::VmSettings::default(),
            available_materialized_streams: &HashMap::default(),
            available_lookups: &HashMap::default(),
            current_parametrization: &ResolvedParametrization::unparametrized(),
            udfs: None,
        },
    )
    .assured("the fixture route binds its one field");
    let metrics = runtime.inner.metrics.clone();
    let labels = metrics.register_ingestor_quiesce(
        domain,
        ingestor,
        nervix_models::Unit::SINGLE,
        None,
        nervix_models::IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer),
    );
    ClientIntake {
        runtime: runtime.clone(),
        schema,
        request: RequestIntake {
            context: IngestGroupContext {
                handles,
                domain: domain.clone(),
                ingestor: ingestor.clone(),
                timestamp_source: None,
                output_routes: Arc::new(BoundIngestorRoutes {
                    routes: vec![BoundEntryRoute {
                        relay: named("orders"),
                        program: route,
                        parametrization: BoundRouteParametrization::Unparametrized,
                    }],
                    metadata: IngestMetadataProjection::none(),
                }),
                filter_where: None,
            },
            parametrized_senders: senders,
            metrics: metrics.resolve_global_node_message_metrics(
                domain,
                ModelKind::Ingestor,
                &ModelName::from(ingestor),
                None,
                "received",
            ),
            quiesce: Arc::new(IngestorQuiesceControl::new(
                IngestQuiesceMode::Suspend,
                metrics,
                labels,
            )),
            work: runtime.unit_quiesce_counters(
                domain,
                NodeUnitRef::new(
                    NodeRef::new(ModelKind::Ingestor, ingestor),
                    nervix_models::Unit::SINGLE,
                ),
            ),
        },
        ack_timeout: WAIT,
        allowance: None,
        cut: CancellationToken::new(),
    }
}

/// The admission worker of the client ingestor `orders_in` of a new domain `tenant` of `runtime`,
/// and the input of the relay its route feeds, which has room for one batch and stands for the
/// graph.
pub(super) fn worker_feeding_a_graph(
    runtime: &Runtime,
) -> (ClientIntake, mpsc::Receiver<EntrypointInput>) {
    let domain = domain("tenant");
    install_unpaced_test_domain(runtime, &domain);
    let (orders, graph) = mpsc::channel(1);
    let worker = admission_worker(
        runtime,
        &domain,
        &named::<IngestorName>("orders_in"),
        HashMap::from_iter([(named("orders"), orders)]),
    );
    runtime
        .inner
        .domain_routings
        .get(&domain)
        .verified("the domain was installed above")
        .store(StdArc::new(DomainRoutingSnapshot {
            relay_schemas: HashMap::from_iter([(named("orders"), worker.schema.clone())]),
            ..DomainRoutingSnapshot::default()
        }));
    (worker, graph)
}

/// One row a producer submitted, as the admission worker takes it over.
pub(super) async fn submitted_row(runtime: &Runtime) -> AdmissionJob {
    use crate::runtime_schema::{RuntimeValue, test_runtime_row};

    let body = test_runtime_row([("id".into(), RuntimeValue::U64(1))])
        .one_row_batch()
        .encode_arrow_ipc(runtime.executor())
        .await
        .assured("the fixture has a valid Arrow batch for client admission");
    AdmissionJob {
        user: UserName::parse("fixture_user").assured("a literal user name"),
        attachment: ClientAttachmentId::from_u128(1),
        submission: submission(1),
        body: Bytes::copy_from_slice(body.as_ref()),
        max_batch_rows: NonZeroU32::new(nervix_models::ClientBatchRows::DEFAULT)
            .assured("the default row allowance is nonzero"),
        max_batch_bytes: NonZeroU64::new(1024 * 1024)
            .assured("the fixture grants a nonzero batch allowance"),
    }
}

#[nervix_primitives::test]
async fn runtime_report_chain_admitted_client_batch_log() {
    use crate::runtime::report_observer::ReportLogObserver;

    let runtime = Runtime::default();
    let domain = domain("tenant");
    let ingestor = named::<IngestorName>("orders_in");
    install_unpaced_test_domain(&runtime, &domain);
    let mut intake = admission_worker(&runtime, &domain, &ingestor, HashMap::default());
    let batch = submitted_row(&runtime).await;
    runtime
        .domain_clock_lifecycle(&domain)
        .assured("the fixture retains routing while withdrawing its clock publication")
        .mark_missing();
    let (_running, mut stop) = watch::channel(false);
    let mut logs = ReportLogObserver::new();
    let (outcome, pause) = logs.observe(intake.admit(batch, &mut stop)).await;
    assert!(pause.is_none());
    let AdmissionResult::Admitted { completion, .. } = outcome else {
        panic!("a decoded batch that fails during dispatch was already admitted");
    };
    assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
    assert_eq!(
        logs.next("a client batch failed after it was admitted")
            .fields["error"],
        "failed to establish ingestion time for 'tenant.orders_in': domain 'tenant' clock is \
         unavailable to ingestor 'orders_in': domain 'tenant' is missing from this runtime"
    );
}

/// Nothing of a batch being decoded is in the graph, so no stop waits for it: its decoding ends with
/// the stop, and its producer hears what the admission fence would refuse it with, which tells a
/// domain's stop from the intake a node's shutdown ends for good.
#[nervix_primitives::test]
async fn a_stop_ends_the_decoding_of_a_batch_and_refuses_it() {
    for (quiesced, expected) in [
        (None, ClientSubmissionRefusal::Suspended),
        (
            Some(IngestorQuiesceCause::DomainStop),
            ClientSubmissionRefusal::Suspended,
        ),
        (
            Some(IngestorQuiesceCause::Shutdown),
            ClientSubmissionRefusal::Draining,
        ),
    ] {
        let executor = single_worker_executor();
        let runtime = Runtime::with_executor(executor.clone());
        let (mut worker, mut graph) = worker_feeding_a_graph(&runtime);
        let batch = submitted_row(&runtime).await;
        let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
        if let Some(cause) = quiesced {
            worker.request.quiesce.engage(cause);
        }
        let (stopping, mut stop) = watch::channel(false);
        {
            let mut admission = std::pin::pin!(worker.admit(batch, &mut stop));
            assert!(
                futures_util::poll!(admission.as_mut()).is_pending(),
                "the batch's decoding waits for the one data-path permit"
            );
            stopping.send_replace(true);

            let (outcome, pause) = timeout(WAIT, admission)
                .await
                .assured("the stop ends the decoding while the permit is still held");
            assert!(pause.is_none());
            let AdmissionResult::Refused { refusal, .. } = outcome else {
                panic!("a batch whose decoding a stop ended was never admitted");
            };
            assert_eq!(refusal, expected, "stopped under {quiesced:?}");
        }
        assert_eq!(worker.request.work.admitted_work(), 0);
        assert!(
            graph.try_recv().is_err(),
            "nothing of a refused batch enters the graph"
        );
        filled.release().await;
    }
}

/// A worker its unit stops while it decodes a batch refuses that batch and the one handed over
/// behind it, each once, and ends without waiting for the decoding.
#[nervix_primitives::test]
async fn a_worker_stopped_while_it_decodes_refuses_what_it_has_and_ends() {
    let executor = single_worker_executor();
    let runtime = Runtime::with_executor(executor.clone());
    let (worker, _graph) = worker_feeding_a_graph(&runtime);
    let decoding = submitted_row(&runtime).await;
    let waiting = AdmissionJob {
        submission: submission(2),
        ..submitted_row(&runtime).await
    };
    let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::DataPath).await;
    let data_path = CpuPlace::from(CpuSemaphore::DataPath);
    let waiting_before = data_path.waiting(&executor.snapshot());
    let (handed_over, jobs) = mpsc::channel(2);
    for job in [decoding, waiting] {
        handed_over
            .send(job)
            .await
            .assured("the worker holds its side of the channel");
    }
    let (reports, mut reported) = mpsc::unbounded_channel();
    let (stopping, shutdown) = watch::channel(false);
    let running = nervix_primitives::task::spawn(worker.run(ClientSubmissions {
        jobs,
        reports,
        shutdown,
    }));
    timeout(WAIT, async {
        while data_path.waiting(&executor.snapshot()) == waiting_before {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .assured("the first batch's decoding waits for the one data-path permit");
    stopping.send_replace(true);

    timeout(WAIT, running)
        .await
        .assured("the worker ends while the permit is still held")
        .assured("the worker does not panic");
    let mut refused = Vec::new();
    while let Some(command) = reported.recv().await {
        let EndpointCommand::Admission(AdmissionReport {
            submission,
            result: AdmissionResult::Refused { refusal, .. },
            ..
        }) = command
        else {
            panic!("a stopping worker admits nothing it has not decoded");
        };
        refused.push((submission, refusal));
    }
    assert_eq!(
        refused,
        vec![
            (submission(1), ClientSubmissionRefusal::Suspended),
            (submission(2), ClientSubmissionRefusal::Suspended),
        ]
    );
    filled.release().await;
}

/// An enforced stop cuts an admitted batch on its way into the graph. Its unresolved row is
/// interrupted, and the batch no longer counts among its ingestor's work.
#[nervix_primitives::test]
async fn an_enforced_stop_cuts_an_admitted_batch_on_its_way_into_the_graph() {
    let runtime = Runtime::default();
    let (mut worker, _graph) = worker_feeding_a_graph(&runtime);
    let (_running, mut stop) = watch::channel(false);
    let (taken, pause) = worker.admit(submitted_row(&runtime).await, &mut stop).await;
    assert!(pause.is_none());
    let AdmissionResult::Admitted { .. } = taken else {
        panic!("the graph has room for the first batch");
    };
    let work = worker.request.work.clone();
    assert_eq!(work.admitted_work(), 0, "the first batch is in the graph");
    let cut = worker.cut.clone();
    let batch = submitted_row(&runtime).await;
    let admission =
        nervix_primitives::task::spawn(async move { worker.admit(batch, &mut stop).await });
    timeout(WAIT, async {
        while work.admitted_work() == 0 {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .assured("the second batch is admitted, and the graph has no room for it");
    cut.cancel();

    let (outcome, pause) = timeout(WAIT, admission)
        .await
        .assured("the cut ends the batch's way into the full graph")
        .assured("the worker does not panic");
    assert!(pause.is_none());
    let AdmissionResult::Decided(outcome) = outcome else {
        panic!("an enforced cut decides the remaining rows");
    };
    assert_eq!(outcome, row_outcome(ClientRowResult::Interrupted));
    assert_eq!(work.admitted_work(), 0, "a cut batch is no work in hand");
}

/// An enforced cut reports the row interruption and frees the batch's slot in the window.
#[nervix_primitives::test]
async fn a_batch_cut_on_its_way_into_the_graph_reports_interruption_and_returns_its_slot() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    producer.submit(1);
    producer.submit(2);
    let cut = fixture.next_job().await;
    fixture.send(EndpointCommand::Admission(AdmissionReport {
        attachment: cut.attachment,
        submission: cut.submission,
        result: AdmissionResult::Decided(row_outcome(ClientRowResult::Interrupted)),
        pause: None,
    }));
    assert_eq!(
        producer.outcome().await,
        (1, row_outcome(ClientRowResult::Interrupted)),
    );

    let next = fixture.next_job().await;
    assert_eq!(next.submission, submission(2));
    fixture.admit(&next, WAIT).ack_success();
    assert_eq!(
        producer.outcome().await,
        (2, ClientSubmissionOutcome::Completed)
    );
    assert_eq!(
        fixture.settled_gauges().await,
        ClientIngestorGauges {
            producers: 1,
            ..ClientIngestorGauges::default()
        },
        "every answered batch leaves the counts"
    );
}

fn fields(names: &[&str]) -> Vec<SchemaField> {
    names
        .iter()
        .map(|name| SchemaField {
            name: FieldName::parse(name).assured("a literal field name"),
            ty: ParseAsType::U64,
            optional: false,
            sensitive: false,
        })
        .collect()
}

fn policy(ack_timeout: Duration) -> ClientProducerPolicy {
    ClientProducerPolicy {
        window: AckWindow::Sequential,
        ack_timeout,
        retry_backoff: Duration::from_millis(10),
        retry_max_backoff: Duration::from_millis(100),
    }
}

fn limits(batches: u32, bytes: u64) -> ClientProducerLimits {
    ClientProducerLimits {
        batches: NonZeroU32::new(batches).assured("a literal non-zero count"),
        bytes: NonZeroU64::new(bytes).assured("a literal non-zero size"),
    }
}

fn submission(id: u64) -> ClientSubmissionId {
    ClientSubmissionId::new(NonZeroU64::new(id).assured("a literal non-zero identity"))
}

/// An endpoint task and the admission worker's side of its installed execution, which the test
/// plays.
struct Fixture {
    commands: mpsc::UnboundedSender<EndpointCommand>,
    jobs: mpsc::Receiver<AdmissionJob>,
    gauges: Arc<PublishedClientGauges>,
}

impl Fixture {
    fn start() -> Self {
        let (commands, receiver) = mpsc::unbounded_channel();
        let domain = DomainName::parse("tenant").assured("a literal domain name");
        let ingestor = IngestorName::parse("orders_in").assured("a literal ingestor name");
        let metrics = RuntimeMetrics::default();
        let gauges = Arc::new(PublishedClientGauges::default());
        let endpoint = Endpoint {
            series: metrics.client_ingestor_series(&domain, &ingestor),
            domain,
            ingestor,
            commands: receiver,
            acknowledgements: FuturesUnordered::new(),
            execution: None,
            quiesce_intake: ClientIntakeState::Suspended,
            rate_limit_pause: None,
            attachments: IndexMap::with_hasher(RandomState::default()),
            cursor: 0,
            window_used: 0,
            in_intake: None,
            gauges: gauges.clone(),
            published: ClientIngestorGauges::default(),
        };
        nervix_primitives::task::spawn(endpoint.run());
        let (_, jobs) = mpsc::channel(1);
        Self {
            commands,
            jobs,
            gauges,
        }
    }

    /// The counts the endpoint published once every command sent so far was handled.
    async fn settled_gauges(&self) -> ClientIngestorGauges {
        // An attach is answered only after every command sent before it was handled, and the
        // gauges are published after each command.
        let (reply, attached) = oneshot::channel();
        self.send(EndpointCommand::Attach(AttachCommand {
            user: UserName::parse("fixture_user").assured("a literal user name"),
            expected_fields: fields(&["unmatched"]),
            limits: limits(1, 1),
            max_batch_rows: NonZeroU32::new(nervix_models::ClientBatchRows::DEFAULT)
                .assured("the default row allowance is nonzero"),
            max_batch_bytes: NonZeroU64::MIN,
            serving: ProducerServing::Local,
            reply,
        }));
        let refused = timeout(WAIT, attached)
            .await
            .assured("the endpoint answers an open within the test's wait")
            .assured("the endpoint answers every open it receives");
        assert!(
            refused.is_err(),
            "an open expecting other fields is refused"
        );
        self.gauges.snapshot()
    }

    /// Installs an execution admitting `window` batches at once, and opens its intake.
    fn install(&mut self, window: usize, contract: u8, generation: u64, ack_timeout: Duration) {
        let (jobs, received) = mpsc::channel(1);
        self.jobs = received;
        let execution = Arc::new(ClientExecution {
            contract: ClientEndpointContract::from_digest([contract; 32]),
            generation,
            fields: fields(&["id"]),
            window: NonZeroUsize::new(window).assured("a literal non-zero window"),
            policy: policy(ack_timeout),
            jobs,
        });
        self.send(EndpointCommand::Install(execution));
        self.send(EndpointCommand::Intake(ClientIntakeState::Open));
    }

    fn send(&self, command: EndpointCommand) {
        self.commands
            .send(command)
            .assured("the endpoint task runs for the whole test");
    }

    async fn attach(
        &self,
        expected: Vec<SchemaField>,
        limits: ClientProducerLimits,
    ) -> Result<Producer, ClientProducerRefusal> {
        self.attach_serving(expected, limits, ProducerServing::Local)
            .await
    }

    /// Opens a producer that another node forwards, with the requests the endpoint sends that
    /// node to clear its batches.
    async fn attach_forwarded(
        &self,
        limits: ClientProducerLimits,
    ) -> (Producer, mpsc::UnboundedReceiver<ClientSubmissionId>) {
        let (clearance_requests, clearances) = mpsc::unbounded_channel();
        let serving = ProducerServing::Forwarded { clearance_requests };
        let producer = self
            .attach_serving(fields(&["id"]), limits, serving)
            .await
            .assured("an open with the right schema attaches");
        (producer, clearances)
    }

    async fn attach_serving(
        &self,
        expected: Vec<SchemaField>,
        limits: ClientProducerLimits,
        serving: ProducerServing,
    ) -> Result<Producer, ClientProducerRefusal> {
        self.attach_serving_as_user(
            expected,
            limits,
            serving,
            UserName::parse("fixture_user").assured("a literal user name"),
        )
        .await
    }

    async fn attach_serving_as_user(
        &self,
        expected: Vec<SchemaField>,
        limits: ClientProducerLimits,
        serving: ProducerServing,
        user: UserName,
    ) -> Result<Producer, ClientProducerRefusal> {
        let (reply, answer) = oneshot::channel();
        self.send(EndpointCommand::Attach(AttachCommand {
            user,
            expected_fields: expected,
            limits,
            max_batch_rows: NonZeroU32::new(nervix_models::ClientBatchRows::DEFAULT)
                .assured("the default row allowance is nonzero"),
            max_batch_bytes: NonZeroU64::new(1024).assured("a literal non-zero size"),
            serving,
            reply,
        }));
        let AttachedProducer {
            description,
            events,
        } = timeout(WAIT, answer)
            .await
            .assured("the endpoint answers an open")
            .assured("the endpoint keeps its reply sender")?;
        let handle = ClientProducerHandle {
            commands: self.commands.clone(),
            attachment: description.attachment,
            detached: false,
        };
        Ok(Producer {
            description,
            handle: Some(handle),
            events,
        })
    }

    /// The next batch the endpoint hands its worker.
    async fn next_job(&mut self) -> AdmissionJob {
        timeout(WAIT, self.jobs.recv())
            .await
            .assured("the endpoint hands the worker a batch")
            .assured("the execution keeps its job sender")
    }

    /// Asserts that the worker is handed nothing while the endpoint handles what was sent to it.
    async fn assert_no_job(&mut self, because: &str) {
        let handed = timeout(Duration::from_millis(200), self.jobs.recv()).await;
        assert!(handed.is_err(), "{because}");
    }

    /// Admits a one-row batch and returns the row's acknowledgement.
    fn admit(&self, job: &AdmissionJob, ack_timeout: Duration) -> AckSet {
        let (root, completion) = AckSet::root();
        let rows = root.attach_client_batch(NonZeroU32::MIN);
        let row = rows.row_sets().pop().assured("the fixture admits one row");
        root.ack_success();
        self.send(EndpointCommand::Admission(AdmissionReport {
            attachment: job.attachment,
            submission: job.submission,
            result: AdmissionResult::Admitted {
                completion,
                ack_timeout,
                rows: Some(ClientBatchOutcome::all_admitted(NonZeroU32::MIN, rows)),
                cut: CancellationToken::new(),
            },
            pause: None,
        }));
        row
    }
}

/// One attached producer as a test drives it.
struct Producer {
    description: ClientProducerDescription,
    handle: Option<ClientProducerHandle>,
    events: ClientProducerEvents,
}

impl Producer {
    fn submit(&self, id: u64) {
        self.handle
            .as_ref()
            .assured("the test submits only while the producer is open")
            .submit(submission(id), Bytes::from_static(b"batch"));
    }

    /// Clears a batch the way the node that forwards this producer does.
    fn clear(&self, id: u64) {
        self.handle
            .as_ref()
            .assured("the test clears only while the producer is open")
            .clear(submission(id));
    }

    async fn next_event(&mut self) -> Option<ClientProducerEvent> {
        timeout(WAIT, self.events.outcomes.recv())
            .await
            .assured("the endpoint answers within the deadline")
    }

    async fn outcome(&mut self) -> (u64, ClientSubmissionOutcome) {
        match self.next_event().await {
            Some(ClientProducerEvent::Outcome {
                submission,
                outcome,
                ..
            }) => (submission.get().get(), outcome),
            other => panic!("expected an outcome, got {other:?}"),
        }
    }
}

#[nervix_primitives::test]
async fn an_open_needs_an_installed_execution_and_exactly_its_schema() {
    let mut fixture = Fixture::start();
    assert!(matches!(
        fixture.attach(fields(&["id"]), limits(4, 512)).await,
        Err(ClientProducerRefusal::EndpointUnavailable)
    ));
    fixture.install(1, 7, 3, WAIT);
    assert!(matches!(
        fixture.attach(fields(&["other"]), limits(4, 512)).await,
        Err(ClientProducerRefusal::SchemaMismatch)
    ));
    let producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("the expected schema is the execution's");
    let description = producer.description;
    assert_eq!(description.fields, fields(&["id"]));
    assert_eq!(description.generation, 3);
    assert_eq!(
        description.contract,
        ClientEndpointContract::from_digest([7; 32])
    );
    assert_eq!(description.grant.batches.get(), 4);
    assert_eq!(
        description.grant.max_batch_bytes.get(),
        1024,
        "one submission carries at most what the session's frame does"
    );
    assert_eq!(description.admission, ClientProducerAdmission::Open);
}

#[nervix_primitives::test]
async fn interleaved_client_producer_jobs_keep_the_user_of_their_attachment() {
    let mut fixture = Fixture::start();
    fixture.install(4, 1, 1, WAIT);
    let alice = fixture
        .attach_serving_as_user(
            fields(&["id"]),
            limits(4, 4096),
            ProducerServing::Local,
            UserName::parse("alice").assured("a literal user name"),
        )
        .await
        .assured("the fixture installed the expected input schema");
    let bob = fixture
        .attach_serving_as_user(
            fields(&["id"]),
            limits(4, 4096),
            ProducerServing::Local,
            UserName::parse("bob").assured("a literal user name"),
        )
        .await
        .assured("the fixture installed the expected input schema");
    alice.submit(1);
    bob.submit(2);
    let first = fixture.next_job().await;
    assert_eq!(first.user.as_str(), "alice");
    fixture.admit(&first, WAIT).ack_success();
    let second = fixture.next_job().await;
    assert_eq!(second.user.as_str(), "bob");
    fixture.admit(&second, WAIT).ack_success();
    alice.submit(3);
    let third = fixture.next_job().await;
    assert_eq!(third.user.as_str(), "alice");
    fixture.admit(&third, WAIT).ack_success();
}

/// What a session asks this node for when it opens a producer on `ingestor` of `domain`.
fn local_open(domain: &DomainName, ingestor: &IngestorName) -> ClientProducerOpenRequest {
    ClientProducerOpenRequest {
        user: UserName::parse("fixture_user").assured("a literal user name"),
        domain: domain.clone(),
        ingestor: ingestor.clone(),
        expected_fields: fields(&["id"]),
        limits: limits(4, 4096),
        max_batch_bytes: NonZeroU64::new(1024).assured("a literal non-zero size"),
        retention: ClientProducerRetention::Local,
    }
}

/// A node that runs no endpoint of the ingestor, whether it has not installed the ingestor's domain
/// since it started or not yet the domain's execution, refuses an open as temporarily unavailable.
/// The serving node already checked the open against the committed domain and schedule, which this
/// node's installation trails right after a restart; naming the domain missing would end a
/// restored producer for good while its endpoint is about to start.
#[nervix_primitives::test]
async fn an_open_on_a_node_without_the_endpoint_installed_is_temporarily_unavailable() {
    let runtime = Runtime::default();
    let domain = domain("tenant");
    let ingestor = named::<IngestorName>("orders_in");

    let before_the_domain = runtime
        .open_client_producer(local_open(&domain, &ingestor))
        .await;
    install_unpaced_test_domain(&runtime, &domain);
    let before_the_execution = runtime
        .open_client_producer(local_open(&domain, &ingestor))
        .await;

    assert_eq!(
        before_the_domain.err(),
        Some(ClientProducerRefusal::EndpointUnavailable),
        "a node that has not installed the domain since it started classified the open"
    );
    assert_eq!(
        before_the_execution.err(),
        Some(ClientProducerRefusal::EndpointUnavailable),
        "a node that has not installed the domain's execution classified the open"
    );
}

#[nervix_primitives::test]
async fn producers_take_the_one_window_in_turn() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut first = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    let mut second = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    first.submit(1);
    first.submit(2);
    second.submit(3);

    let job = fixture.next_job().await;
    assert_eq!(job.submission, submission(1));
    let root = fixture.admit(&job, WAIT);
    // The window holds one admitted batch, so nothing else reaches the worker until it resolves.
    assert!(
        timeout(Duration::from_millis(200), fixture.jobs.recv())
            .await
            .is_err(),
        "a second batch waits for the window"
    );
    // Two producers hold three batches between them, and one slot of the window is all they use.
    assert_eq!(
        fixture.settled_gauges().await,
        ClientIngestorGauges {
            producers: 2,
            forwarded_producers: 0,
            outstanding_batches: 3,
            outstanding_bytes: 15,
            admitted_batches: 1,
        }
    );
    root.ack_success();
    assert_eq!(
        first.outcome().await,
        (1, ClientSubmissionOutcome::Completed)
    );

    // The other producer's batch goes next, ahead of the first producer's second one.
    let job = fixture.next_job().await;
    assert_eq!(job.submission, submission(3));
    fixture.admit(&job, WAIT).ack_success();
    assert_eq!(
        second.outcome().await,
        (3, ClientSubmissionOutcome::Completed)
    );
    let job = fixture.next_job().await;
    assert_eq!(job.submission, submission(2));
    fixture.admit(&job, WAIT).no_ack("a route rejected it");
    let (id, outcome) = first.outcome().await;
    assert_eq!(id, 2);
    assert_eq!(
        outcome,
        row_outcome(ClientRowResult::failed(ClientProcessingFailure::Rejected))
    );
    assert_eq!(
        fixture.settled_gauges().await,
        ClientIngestorGauges {
            producers: 2,
            ..ClientIngestorGauges::default()
        },
        "every answered batch leaves the counts"
    );
}

#[nervix_primitives::test]
async fn a_batch_beyond_the_credit_ends_its_producer() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut producer = fixture
        .attach(fields(&["id"]), limits(1, 4096))
        .await
        .assured("an open with the right schema attaches");
    producer.submit(1);
    let job = fixture.next_job().await;
    producer.submit(2);
    assert_eq!(
        producer.outcome().await,
        (
            2,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::CreditExceeded)
        )
    );
    fixture.send(EndpointCommand::Admission(AdmissionReport {
        attachment: job.attachment,
        submission: job.submission,
        result: AdmissionResult::Decided(row_outcome(ClientRowResult::Interrupted)),
        pause: None,
    }));
    assert_eq!(
        producer.outcome().await,
        (1, row_outcome(ClientRowResult::Interrupted)),
    );
    assert_eq!(
        producer.next_event().await,
        Some(ClientProducerEvent::Ended(
            ClientProducerEndReason::ProtocolViolated
        ))
    );
    assert_eq!(producer.next_event().await, None);
}

#[nervix_primitives::test]
async fn a_suspension_refuses_queued_batches_and_reopening_admits_again() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    producer.submit(1);
    let job = fixture.next_job().await;
    producer.submit(2);
    fixture.send(EndpointCommand::Intake(ClientIntakeState::Suspended));
    assert_eq!(
        producer.outcome().await,
        (
            2,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::Suspended)
        )
    );
    producer
        .events
        .admission
        .wait_for(|admission| *admission == ClientProducerAdmission::Suspended)
        .await
        .assured("the endpoint keeps the admission sender while attached");
    // The batch the worker held was admitted before the suspension and completes normally.
    fixture.admit(&job, WAIT).ack_success();
    assert_eq!(
        producer.outcome().await,
        (1, ClientSubmissionOutcome::Completed)
    );

    producer.submit(3);
    assert_eq!(
        producer.outcome().await,
        (
            3,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::Suspended)
        )
    );
    fixture.send(EndpointCommand::Intake(ClientIntakeState::Open));
    producer
        .events
        .admission
        .wait_for(|admission| *admission == ClientProducerAdmission::Open)
        .await
        .assured("the endpoint keeps the admission sender while attached");
    producer.submit(4);
    let job = fixture.next_job().await;
    assert_eq!(job.submission, submission(4));
}

#[nervix_primitives::test]
async fn a_close_refuses_queued_batches_and_releases_after_the_admitted_ones() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    producer.submit(1);
    let job = fixture.next_job().await;
    producer.submit(2);
    producer
        .handle
        .take()
        .assured("the producer is open")
        .close();
    assert_eq!(
        producer.outcome().await,
        (
            2,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::ProducerEnded)
        )
    );
    fixture.admit(&job, WAIT).ack_success();
    assert_eq!(
        producer.outcome().await,
        (1, ClientSubmissionOutcome::Completed)
    );
    assert_eq!(
        producer.next_event().await,
        None,
        "the release closes the events behind the last outcome"
    );
}

#[nervix_primitives::test]
async fn a_changed_contract_or_generation_ends_producers_and_an_unchanged_one_keeps_them() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut kept = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    fixture.send(EndpointCommand::Uninstall);
    fixture.install(1, 1, 1, WAIT);
    kept.submit(1);
    let job = fixture.next_job().await;
    assert_eq!(
        job.submission,
        submission(1),
        "the producer survived the restart"
    );
    fixture.admit(&job, WAIT).ack_success();
    assert_eq!(
        kept.outcome().await,
        (1, ClientSubmissionOutcome::Completed)
    );

    fixture.install(1, 2, 1, WAIT);
    assert_eq!(
        kept.next_event().await,
        Some(ClientProducerEvent::Ended(
            ClientProducerEndReason::EndpointChanged
        ))
    );
    let mut restarted = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    fixture.install(1, 2, 2, WAIT);
    assert_eq!(
        restarted.next_event().await,
        Some(ClientProducerEvent::Ended(
            ClientProducerEndReason::DomainStopped
        ))
    );
}

#[nervix_primitives::test]
async fn an_uninstalled_execution_leaves_the_batch_its_aborted_worker_took_unknown() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    producer.submit(1);
    // The worker takes the batch and is aborted before it reports it, possibly mid-dispatch.
    let _job = fixture.next_job().await;
    fixture.send(EndpointCommand::Uninstall);
    assert_eq!(
        producer.outcome().await,
        (
            1,
            ClientSubmissionOutcome::OutcomeUnknown(ClientOutcomeUncertainty::OwnerLost)
        )
    );
}

#[nervix_primitives::test]
async fn a_batch_a_stopped_worker_never_took_is_refused_and_so_is_every_later_one() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    producer.submit(1);
    producer.submit(2);
    // The worker stops with the first batch handed over and never taken: it refuses that batch,
    // and the endpoint refuses the next one the closed channel no longer takes.
    let (stop, shutdown) = watch::channel(false);
    let mut mailbox = ClientSubmissions {
        jobs: std::mem::replace(&mut fixture.jobs, mpsc::channel(1).1),
        reports: fixture.commands.clone(),
        shutdown,
    };
    stop.send_replace(true);
    let taken = timeout(WAIT, mailbox.next_job())
        .await
        .assured("a stopped worker takes nothing more within the test's wait");
    assert!(taken.is_none(), "a stopped worker takes no batch");
    assert_eq!(
        producer.outcome().await,
        (
            1,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::Suspended)
        )
    );
    assert_eq!(
        producer.outcome().await,
        (
            2,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::Suspended)
        )
    );
}

#[nervix_primitives::test]
async fn ending_the_endpoint_leaves_admitted_batches_unknown() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    producer.submit(1);
    let job = fixture.next_job().await;
    let _root = fixture.admit(&job, WAIT);
    producer.submit(2);
    let (done, ended) = oneshot::channel();
    fixture.send(EndpointCommand::End {
        reason: ClientProducerEndReason::ShuttingDown,
        done,
    });
    timeout(WAIT, ended)
        .await
        .assured("the endpoint ends within the deadline")
        .assured("the endpoint answers the end");
    let mut outcomes = vec![producer.outcome().await, producer.outcome().await];
    outcomes.sort_by_key(|(id, _)| *id);
    assert_eq!(
        outcomes,
        vec![
            (1, row_outcome(ClientRowResult::Interrupted)),
            (
                2,
                ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::ProducerEnded)
            ),
        ]
    );
    assert_eq!(
        producer.next_event().await,
        Some(ClientProducerEvent::Ended(
            ClientProducerEndReason::ShuttingDown
        ))
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn an_acknowledgement_without_progress_times_out() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, Duration::from_millis(50));
    let mut producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    producer.submit(1);
    let job = fixture.next_job().await;
    let _root = fixture.admit(&job, Duration::from_millis(50));
    let (id, outcome) = producer.outcome().await;
    assert_eq!(id, 1);
    assert_eq!(
        outcome,
        row_outcome(ClientRowResult::failed(
            ClientProcessingFailure::AckTimedOut
        ))
    );
}

#[test]
fn a_detail_is_cut_to_its_bound_at_a_character_boundary() {
    let detail = "é".repeat(MAX_OUTCOME_DETAIL_BYTES);
    let bounded = bounded_detail(detail);
    assert!(bounded.len() <= MAX_OUTCOME_DETAIL_BYTES);
    assert!(bounded.chars().all(|character| character == 'é'));
    assert_eq!(bounded_detail("short".to_string()), "short");
}

#[test]
fn a_batch_validated_under_a_hold_is_refused_with_nothing_left_for_a_drain() {
    let metrics = RuntimeMetrics::default();
    let domain = DomainName::parse("tenant").assured("a literal domain name");
    let ingestor = IngestorName::parse("orders_in").assured("a literal ingestor name");
    let metric_labels = metrics.register_ingestor_quiesce(
        &domain,
        &ingestor,
        nervix_models::Unit::SINGLE,
        None,
        nervix_models::IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer),
    );
    let control = IngestorQuiesceControl::new(IngestQuiesceMode::Suspend, metrics, metric_labels);
    let trackers = IngestorAckRootTrackers::detached();
    let counters = Arc::new(NodeQuiesceCounters::default());

    let AdmittedClientBatch {
        root,
        completion: _completion,
        work,
    } = control
        .track_client_batch(&trackers, &counters)
        .assured("an open control admits the batch");
    assert_eq!(
        trackers.ingestor_outstanding(),
        1,
        "an admitted batch's root is tracked before it is dispatched"
    );
    assert_eq!(
        counters.admitted_work(),
        1,
        "an admitted batch counts among its ingestor's work before it is dispatched"
    );
    drop(work);
    assert_eq!(counters.admitted_work(), 0);
    root.ack_success();
    assert_eq!(trackers.ingestor_outstanding(), 0);

    control.engage(IngestorQuiesceCause::EntityHold);
    let refused = control
        .track_client_batch(&trackers, &counters)
        .err()
        .assured("an engaged hold refuses the batch");
    assert_eq!(refused, ClientSubmissionRefusal::Suspended);
    assert_eq!(
        trackers.ingestor_outstanding(),
        0,
        "a refused batch leaves no root for a drain to wait for"
    );
    assert_eq!(
        counters.admitted_work(),
        0,
        "a refused batch leaves no work for a drain to wait for"
    );

    control.release(IngestorQuiesceCause::EntityHold);
    control.engage(IngestorQuiesceCause::OwnershipHandoff);
    let refused = control
        .track_client_batch(&trackers, &counters)
        .err()
        .assured("an ownership handoff refuses the batch for good");
    assert_eq!(refused, ClientSubmissionRefusal::Draining);
}

/// The next batch the endpoint asks the forwarding node to clear.
async fn next_clearance(clearances: &mut mpsc::UnboundedReceiver<ClientSubmissionId>) -> u64 {
    let requested = timeout(WAIT, clearances.recv())
        .await
        .assured("the endpoint asks for the clearance within the deadline")
        .assured("the attachment keeps its clearance requests");
    requested.get().get()
}

#[nervix_primitives::test]
async fn a_forwarded_batch_reaches_the_worker_only_after_its_serving_node_cleared_it() {
    let mut fixture = Fixture::start();
    fixture.install(2, 1, 1, WAIT);
    let (mut producer, mut clearances) = fixture.attach_forwarded(limits(4, 4096)).await;
    producer.submit(1);
    producer.submit(2);
    producer.submit(3);
    // Each of the two turns the window has room for asks for a clearance and holds a slot, and
    // the third batch stays queued.
    assert_eq!(next_clearance(&mut clearances).await, 1);
    assert_eq!(next_clearance(&mut clearances).await, 2);
    assert_eq!(
        fixture.settled_gauges().await,
        ClientIngestorGauges {
            producers: 1,
            forwarded_producers: 1,
            outstanding_batches: 3,
            outstanding_bytes: 15,
            admitted_batches: 2,
        }
    );
    fixture
        .assert_no_job("no batch reaches the worker before its serving node cleared it")
        .await;

    // Clearances come back in the order they were asked for, so one naming a batch the endpoint
    // is not waiting on first changes nothing.
    producer.clear(3);
    producer.clear(2);
    fixture
        .assert_no_job("a clearance out of order clears nothing")
        .await;
    producer.clear(1);
    let job = fixture.next_job().await;
    assert_eq!(job.submission, submission(1));
    fixture.admit(&job, WAIT).ack_success();
    assert_eq!(
        producer.outcome().await,
        (1, ClientSubmissionOutcome::Completed)
    );
    // The slot the first batch freed goes to the third, which is asked about in turn.
    assert_eq!(next_clearance(&mut clearances).await, 3);
    producer.clear(2);
    let job = fixture.next_job().await;
    assert_eq!(job.submission, submission(2));
    fixture.admit(&job, WAIT).ack_success();
    producer.clear(3);
    let job = fixture.next_job().await;
    assert_eq!(job.submission, submission(3));
    fixture.admit(&job, WAIT).ack_success();
    let mut outcomes = vec![producer.outcome().await, producer.outcome().await];
    outcomes.sort_by_key(|(id, _)| *id);
    assert_eq!(
        outcomes,
        vec![
            (2, ClientSubmissionOutcome::Completed),
            (3, ClientSubmissionOutcome::Completed),
        ]
    );
}

#[nervix_primitives::test]
async fn detaching_a_forwarded_producer_returns_the_slots_its_uncleared_batches_held() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let (mut forwarded, mut clearances) = fixture.attach_forwarded(limits(4, 4096)).await;
    let local = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    forwarded.submit(1);
    assert_eq!(next_clearance(&mut clearances).await, 1);
    local.submit(2);
    fixture
        .assert_no_job("the window's one slot is held by the batch being cleared")
        .await;
    // The forwarding node is gone, and the batch it never cleared leaves with its producer.
    drop(forwarded.handle.take());
    let job = fixture.next_job().await;
    assert_eq!(
        job.submission,
        submission(2),
        "the detach returned the slot to the window"
    );
}

#[nervix_primitives::test]
async fn a_suspension_refuses_batches_awaiting_clearance_and_ignores_their_late_clearance() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let (mut producer, mut clearances) = fixture.attach_forwarded(limits(4, 4096)).await;
    producer.submit(1);
    assert_eq!(next_clearance(&mut clearances).await, 1);
    fixture.send(EndpointCommand::Intake(ClientIntakeState::Suspended));
    assert_eq!(
        producer.outcome().await,
        (
            1,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::Suspended)
        )
    );
    // The serving node cleared the batch before it learnt of the refusal.
    producer.clear(1);
    fixture.send(EndpointCommand::Intake(ClientIntakeState::Open));
    producer.submit(2);
    assert_eq!(
        next_clearance(&mut clearances).await,
        2,
        "the refused batch returned its slot"
    );
    producer.clear(2);
    let job = fixture.next_job().await;
    assert_eq!(
        job.submission,
        submission(2),
        "a late clearance of a refused batch admits nothing"
    );
}

#[nervix_primitives::test]
async fn ending_the_endpoint_refuses_a_cleared_batch_that_never_reached_the_worker() {
    let mut fixture = Fixture::start();
    fixture.install(2, 1, 1, WAIT);
    let (mut producer, mut clearances) = fixture.attach_forwarded(limits(4, 4096)).await;
    producer.submit(1);
    producer.submit(2);
    assert_eq!(next_clearance(&mut clearances).await, 1);
    assert_eq!(next_clearance(&mut clearances).await, 2);
    producer.clear(1);
    producer.clear(2);
    // The worker takes the first cleared batch; the second waits for it.
    let job = fixture.next_job().await;
    assert_eq!(job.submission, submission(1));
    let (done, ended) = oneshot::channel();
    fixture.send(EndpointCommand::End {
        reason: ClientProducerEndReason::ShuttingDown,
        done,
    });
    timeout(WAIT, ended)
        .await
        .assured("the endpoint ends within the deadline")
        .assured("the endpoint answers the end");
    let mut outcomes = vec![producer.outcome().await, producer.outcome().await];
    outcomes.sort_by_key(|(id, _)| *id);
    assert_eq!(
        outcomes,
        vec![
            (
                1,
                ClientSubmissionOutcome::OutcomeUnknown(ClientOutcomeUncertainty::OwnerLost)
            ),
            (
                2,
                ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::ProducerEnded)
            ),
        ]
    );
    assert_eq!(
        producer.next_event().await,
        Some(ClientProducerEvent::Ended(
            ClientProducerEndReason::ShuttingDown
        ))
    );
}

#[nervix_primitives::test]
async fn a_local_producer_takes_its_turn_while_the_worker_is_busy_with_a_forwarded_batch() {
    let mut fixture = Fixture::start();
    fixture.install(2, 1, 1, WAIT);
    let local = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("an open with the right schema attaches");
    let (forwarded, mut clearances) = fixture.attach_forwarded(limits(4, 4096)).await;
    local.submit(1);
    let first = fixture.next_job().await;
    assert_eq!(first.submission, submission(1));
    forwarded.submit(2);
    assert_eq!(next_clearance(&mut clearances).await, 2);
    // The window is full, so both producers queue their next batch.
    local.submit(3);
    forwarded.submit(4);
    forwarded.clear(2);
    let first_root = fixture.admit(&first, WAIT);
    let second = fixture.next_job().await;
    assert_eq!(second.submission, submission(2));
    // The first batch's slot frees while the worker holds the second: the local producer's turn
    // comes next, and a busy worker does not pass it over for the forwarded producer.
    first_root.ack_success();
    let refused_turn = timeout(Duration::from_millis(200), clearances.recv()).await;
    assert!(
        refused_turn.is_err(),
        "the freed slot went to the forwarded producer out of turn"
    );
    fixture.admit(&second, WAIT).ack_success();
    let third = fixture.next_job().await;
    assert_eq!(
        third.submission,
        submission(3),
        "the local batch took its turn while the worker was busy"
    );
    assert_eq!(next_clearance(&mut clearances).await, 4);
}

#[nervix_primitives::test]
async fn rate_limit_pause_suspends_all_producers_refuses_queued_batches_and_reopens_on_schedule() {
    let mut fixture = Fixture::start();
    fixture.install(2, 1, 1, WAIT);
    let mut first = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("the first producer attaches");
    let mut second = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("the second producer attaches");
    assert_eq!(
        *first.events.admission.borrow(),
        ClientProducerAdmission::Open
    );
    assert_eq!(
        *second.events.admission.borrow(),
        ClientProducerAdmission::Open
    );

    first.submit(1);
    second.submit(2);
    let job1 = fixture.next_job().await;
    assert_eq!(job1.submission, submission(1));

    let metrics = RuntimeMetrics::default();
    let domain = DomainName::parse("tenant").assured("a literal domain name");
    let ingestor = IngestorName::parse("orders_in").assured("a literal ingestor name");
    let counters = metrics.ingestor_rate_limit_counters(
        &domain,
        &ingestor,
        nervix_models::Unit::SINGLE,
        None,
        nervix_models::IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer),
    );
    let pause_until = nervix_primitives::time::Instant::now() + Duration::from_millis(80);
    fixture.send(EndpointCommand::Admission(AdmissionReport {
        attachment: job1.attachment,
        submission: job1.submission,
        result: AdmissionResult::Decided(row_outcome(ClientRowResult::NotTaken)),
        pause: Some(RateLimitPauseTrigger {
            until: pause_until,
            counters,
        }),
    }));

    assert_eq!(
        first.outcome().await,
        (1, row_outcome(ClientRowResult::NotTaken)),
    );
    assert_eq!(
        second.outcome().await,
        (
            2,
            ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::Suspended),
        ),
        "the queued batch from the second producer is refused while paused"
    );
    assert_eq!(
        *first.events.admission.borrow(),
        ClientProducerAdmission::Suspended
    );
    assert_eq!(
        *second.events.admission.borrow(),
        ClientProducerAdmission::Suspended
    );

    // Once the pause instant passes, both producers reopen and a fresh batch enters intake.
    timeout(WAIT, async {
        while *first.events.admission.borrow() != ClientProducerAdmission::Open
            || *second.events.admission.borrow() != ClientProducerAdmission::Open
        {
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("admission reopens after the rate-limit pause elapses");
    assert!(
        nervix_primitives::time::Instant::now() >= pause_until,
        "admission must not reopen before the limiter's instant"
    );

    second.submit(3);
    let job3 = fixture.next_job().await;
    assert_eq!(job3.submission, submission(3));
    fixture.admit(&job3, WAIT).ack_success();
    assert_eq!(
        second.outcome().await,
        (3, ClientSubmissionOutcome::Completed),
    );
}

#[nervix_primitives::test]
async fn quiesce_keeps_admission_suspended_when_rate_limit_pause_elapses() {
    let mut fixture = Fixture::start();
    fixture.install(1, 1, 1, WAIT);
    let mut producer = fixture
        .attach(fields(&["id"]), limits(4, 4096))
        .await
        .assured("producer attaches");

    producer.submit(1);
    let job1 = fixture.next_job().await;
    let metrics = RuntimeMetrics::default();
    let domain = DomainName::parse("tenant").assured("a literal domain name");
    let ingestor = IngestorName::parse("orders_in").assured("a literal ingestor name");
    let counters = metrics.ingestor_rate_limit_counters(
        &domain,
        &ingestor,
        nervix_models::Unit::SINGLE,
        None,
        nervix_models::IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer),
    );
    fixture.send(EndpointCommand::Admission(AdmissionReport {
        attachment: job1.attachment,
        submission: job1.submission,
        result: AdmissionResult::Decided(row_outcome(ClientRowResult::NotTaken)),
        pause: Some(RateLimitPauseTrigger {
            until: nervix_primitives::time::Instant::now() + Duration::from_millis(50),
            counters,
        }),
    }));
    assert_eq!(
        producer.outcome().await,
        (1, row_outcome(ClientRowResult::NotTaken)),
    );
    assert_eq!(
        *producer.events.admission.borrow(),
        ClientProducerAdmission::Suspended
    );

    // Quiesce engages before the rate-limit pause finishes; admission stays suspended after it.
    fixture.send(EndpointCommand::Intake(ClientIntakeState::Suspended));
    nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        *producer.events.admission.borrow(),
        ClientProducerAdmission::Suspended
    );

    // Releasing quiesce opens admission now that the rate-limit pause has elapsed.
    fixture.send(EndpointCommand::Intake(ClientIntakeState::Open));
    timeout(WAIT, async {
        while *producer.events.admission.borrow() != ClientProducerAdmission::Open {
            nervix_primitives::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("admission opens once both rate-limit pause and quiesce clear");
}
