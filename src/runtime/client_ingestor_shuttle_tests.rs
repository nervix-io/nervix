//! Client ingestor admission fence and terminal-result checks under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants the admission fence against a quiesce and an endpoint's answers are
//!   held to while admissions, acknowledgements, closes and endings race. The invariant that a
//!   graceful stop counts an admitted batch until its rows are in the graph, and that an enforced
//!   one answers every batch the admission worker has exactly once.
//! - **Depends on.** The client ingestor endpoint, the ingestor quiesce control, ACK roots and
//!   their trackers, and the model harness's Shuttle runner.
//! - **Must not know.** Sessions, the interconnect, or the graph behind the admission worker.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
};

use nervix_model_harness::shuttle::{check_interleavings, check_random_and_pct};
use nervix_models::{
    AckWindow, ClientEndpointContract, ClientProcessingFailure, ClientProducerEndReason,
    ClientProducerLimits, ClientProducerPolicy, ClientRowResult, ClientSubmissionOutcome,
    FieldName, IngestQuiesceMode, ParseAsType, SchemaField, StopEnding, StopRequestId,
};
use nervix_primitives::sync::{StdArc, mpsc, oneshot};
// Real atomics are not Shuttle scheduling points, so each record below changes in the same
// scheduling step as the operation it records.
use nervix_primitives::unmodeled::sync::atomic::{
    AtomicBool, AtomicUsize, Ordering as RecordOrdering,
};

use super::*;
use crate::{runtime::test_fixtures::let_the_raced_work_go_on, runtime_ack::AckRootTracker};

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

fn fields() -> Vec<SchemaField> {
    vec![SchemaField {
        name: FieldName::parse("id").assured("a literal field name"),
        ty: ParseAsType::String,
        optional: false,
        sensitive: false,
    }]
}

fn submission(id: u64) -> ClientSubmissionId {
    ClientSubmissionId::new(NonZeroU64::new(id).assured("a literal non-zero identity"))
}

/// Admits one validated batch through the fence, recording whether a drain had already concluded
/// when the batch was dispatched.
async fn admit_one_batch(
    control: Arc<IngestorQuiesceControl>,
    trackers: Arc<IngestorAckRootTrackers>,
    counters: Arc<NodeQuiesceCounters>,
    drained: StdArc<AtomicBool>,
) {
    let Ok(AdmittedClientBatch {
        root,
        completion: _completion,
        work,
    }) = control.track_client_batch(&trackers, &counters)
    else {
        return;
    };
    assert!(
        !drained.load(RecordOrdering::SeqCst),
        "a batch was dispatched after the drain that followed the quiesce concluded"
    );
    nervix_primitives::task::yield_now().await;
    drop(work);
    root.ack_success();
}

/// Drains the intake hold, then transfers its suspension to an overlapping full entity hold.
async fn quiesce_and_drain(
    control: Arc<IngestorQuiesceControl>,
    trackers: Arc<IngestorAckRootTrackers>,
    counters: Arc<NodeQuiesceCounters>,
    drained: StdArc<AtomicBool>,
) {
    control.engage(IngestorQuiesceCause::EntityHold);
    loop {
        nervix_primitives::task::consume_budget().await;
        if trackers.ingestor_outstanding() == 0 {
            break;
        }
        nervix_primitives::task::yield_now().await;
    }
    control.engage(IngestorQuiesceCause::EntityHold);
    control.release(IngestorQuiesceCause::EntityHold);
    assert!(
        matches!(
            control.track_client_batch(&trackers, &counters),
            Err(ClientSubmissionRefusal::Suspended)
        ),
        "releasing the intake hold reopened admission while the full hold remained engaged"
    );
    drained.store(true, RecordOrdering::SeqCst);
}

fn a_batch_racing_a_quiesce_is_counted_or_refused() {
    shuttle::future::block_on(async {
        // A whole runtime is far heavier than one execution of this model needs, so the control
        // takes the metrics it records into directly.
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("tenant").assured("a literal domain name");
        let ingestor = IngestorName::parse("orders_in").assured("a literal ingestor name");
        let metric_labels = metrics.register_ingestor_quiesce(
            &domain,
            &ingestor,
            nervix_models::Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Client(
                nervix_models::ClientIngestorEntity::Producer,
            ),
        );
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Suspend,
            metrics,
            metric_labels,
        ));
        let trackers = Arc::new(IngestorAckRootTrackers::detached());
        let counters = Arc::new(NodeQuiesceCounters::default());
        let drained = StdArc::new(AtomicBool::new(false));
        // The drain spins until the admitted root resolves, so it is spawned after the admission
        // it waits for.
        let admission = nervix_primitives::task::spawn(admit_one_batch(
            control.clone(),
            trackers.clone(),
            counters.clone(),
            drained.clone(),
        ));
        let drain = nervix_primitives::task::spawn(quiesce_and_drain(
            control,
            trackers.clone(),
            counters.clone(),
            drained,
        ));
        admission.await.assured(CHECK_TASK_JOINS);
        drain.await.assured(CHECK_TASK_JOINS);
        assert_eq!(
            trackers.ingestor_outstanding(),
            0,
            "every tracked root resolved"
        );
        assert_eq!(counters.admitted_work(), 0, "every counted batch left");
    });
}

/// A batch validated while a quiesce engages is either counted by the drain that follows, which
/// then waits for it, or refused with its root resolved and nothing dispatched. Replacing the
/// intake hold with an overlapping full hold keeps the same admission fence closed.
#[test]
fn shuttle_a_batch_racing_a_quiesce_is_either_counted_by_its_drain_or_refused_undispatched() {
    check_interleavings(a_batch_racing_a_quiesce_is_counted_or_refused);
}

/// Stops the domain's intake as a node applies a stopping domain, waits until every batch it
/// admitted left the ingestor's work, as the stop's drain does, which reads no root, and then calls
/// the stop off, as a domain whose last request was withdrawn runs on.
async fn stop_drain_and_call_off(
    control: Arc<IngestorQuiesceControl>,
    trackers: Arc<IngestorAckRootTrackers>,
    counters: Arc<NodeQuiesceCounters>,
    drained: StdArc<AtomicBool>,
) {
    control.engage(IngestorQuiesceCause::DomainStop);
    loop {
        nervix_primitives::task::consume_budget().await;
        if counters.admitted_work() == 0 {
            break;
        }
        nervix_primitives::task::yield_now().await;
    }
    assert!(
        matches!(
            control.track_client_batch(&trackers, &counters),
            Err(ClientSubmissionRefusal::Suspended)
        ),
        "a stopping domain's producer admitted a batch after its drain concluded"
    );
    drained.store(true, RecordOrdering::SeqCst);
    // The stop still holds while the admission may run: it must find the fence closed.
    nervix_primitives::task::yield_now().await;
    // A domain whose stop is called off runs on, and its producers submit again: a batch admitted
    // from here on is the running domain's, which no drain of the stop owed anything.
    drained.store(false, RecordOrdering::SeqCst);
    control.release(IngestorQuiesceCause::DomainStop);
    let reopened = control
        .track_client_batch(&trackers, &counters)
        .assured("a domain whose stop was called off admits its producers' batches again");
    reopened.root.ack_success();
}

fn a_batch_racing_the_stop_is_counted_or_refused() {
    shuttle::future::block_on(async {
        // A whole runtime is far heavier than one execution of this model needs, so the control
        // takes the metrics it records into directly.
        let metrics = RuntimeMetrics::default();
        let domain = DomainName::parse("tenant").assured("a literal domain name");
        let ingestor = IngestorName::parse("orders_in").assured("a literal ingestor name");
        let metric_labels = metrics.register_ingestor_quiesce(
            &domain,
            &ingestor,
            nervix_models::Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Client(
                nervix_models::ClientIngestorEntity::Producer,
            ),
        );
        // A stop ends intake whatever the ingestor's `ON QUIESCE` declares, so a buffering mode
        // retains nothing for it.
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: nervix_models::IngestQuiesceOverflow::DropOldest,
            },
            metrics,
            metric_labels,
        ));
        let trackers = Arc::new(IngestorAckRootTrackers::detached());
        let counters = Arc::new(NodeQuiesceCounters::default());
        let drained = StdArc::new(AtomicBool::new(false));
        // The drain spins until the admitted batch leaves the ingestor's work, so it is spawned
        // after the admission it waits for.
        let admission = nervix_primitives::task::spawn(admit_one_batch(
            control.clone(),
            trackers.clone(),
            counters.clone(),
            drained.clone(),
        ));
        let stop = nervix_primitives::task::spawn(stop_drain_and_call_off(
            control.clone(),
            trackers.clone(),
            counters.clone(),
            drained,
        ));
        admission.await.assured(CHECK_TASK_JOINS);
        stop.await.assured(CHECK_TASK_JOINS);
        assert_eq!(
            trackers.ingestor_outstanding(),
            0,
            "every tracked root resolved"
        );
        assert_eq!(counters.admitted_work(), 0, "every counted batch left");
        assert_eq!(
            control.counters().buffered_records,
            0,
            "a stop retained a batch for a buffering mode it does not consult"
        );
    });
}

/// A batch a producer submits while its domain begins stopping is either counted by the stop's
/// drain, which then waits for it to finish, or refused with its root resolved and nothing
/// dispatched, whatever the ingestor's `ON QUIESCE` declares; a stop that is called off admits
/// batches again.
#[test]
fn shuttle_a_batch_racing_the_stop_is_either_counted_by_its_drain_or_refused_undispatched() {
    check_interleavings(a_batch_racing_the_stop_is_counted_or_refused);
}

/// How often the check looks at the node before it takes a stop that never ends as a failure.
const LOOKS: usize = 1024;

/// One row a producer submitted, which the admission worker of its running ingestor takes into the
/// graph while the domain stops.
///
/// The check takes the stop's place: it stops the domain's intake, as every node does once it
/// applies the stop, and looks at the node until nothing is in motion there, which is what lets a
/// stop end. The channel the ingestor's route sends to stands for the graph.
fn a_stop_meets_a_batch_on_its_way_into_the_graph() {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let (mut worker, mut graph) = tests::worker_feeding_a_graph(&runtime);
        let domain = worker.request.context.domain.clone();
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Ingestor,
                worker.request.context.ingestor.clone(),
            ),
            nervix_models::Unit::SINGLE,
        );
        runtime
            .inner
            .ingestor_quiescence
            .insert(unit.clone(), worker.request.quiesce.clone());
        let (shutdown, mut stop) = watch::channel(false);
        runtime.inner.ingestors.insert(
            unit,
            IngestorRuntime {
                shutdown: StdArc::new(shutdown),
                cut: CancellationToken::new(),
                parametrized: Vec::new(),
                tasks: Vec::new(),
                endpoint_intake: None,
                domain_offsets: None,
            },
        );
        let batch = tests::submitted_row(&runtime).await;
        let admission =
            nervix_primitives::task::spawn(async move { worker.admit(batch, &mut stop).await });

        let_the_raced_work_go_on().await;
        runtime.engage_domain_stop_intake(&domain);
        let mut looks = 0;
        while runtime.observe_stopping_domain(&domain).moving() {
            nervix_primitives::task::consume_budget().await;
            looks += 1;
            assert!(looks < LOOKS, "the stopping domain never came to rest");
            nervix_primitives::task::yield_now().await;
        }
        let in_the_graph = graph.try_recv().is_ok();

        let (outcome, pause) = admission.await.assured(CHECK_TASK_JOINS);
        assert!(pause.is_none());
        let let_in = match outcome {
            AdmissionResult::Admitted { .. } => true,
            AdmissionResult::Refused { refusal, .. } => {
                assert_eq!(refusal, ClientSubmissionRefusal::Suspended);
                false
            }
            AdmissionResult::Decided(_) => {
                panic!("only an enforced stop cuts a batch on its way into the graph")
            }
        };
        assert!(
            graph.try_recv().is_err(),
            "the stopping domain had nothing in motion, and then the row of a batch it had let in \
             entered the graph"
        );
        assert_eq!(
            in_the_graph, let_in,
            "a stop that finds nothing in motion finds the row of every batch it let in in the \
             graph, and of no other"
        );
    });
}

/// A client batch racing the stop is either let in, and then counted until its rows are in the
/// graph, or refused, and then nothing of it enters.
#[test]
fn shuttle_a_stop_counts_an_admitted_batch_until_its_rows_are_in_the_graph() {
    check_random_and_pct(a_stop_meets_a_batch_on_its_way_into_the_graph);
}

/// Two batches one producer submitted, which the admission worker of its running ingestor has in
/// hand or waiting while an enforced stop tears the domain down.
///
/// The channel the ingestor's route sends to stands for the graph and has no room, so nothing but
/// the unit's cut ends an admitted batch's way into it.
fn an_enforced_stop_meets_a_worker_with_batches() {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let (worker, mut graph) = tests::worker_feeding_a_graph(&runtime);
        let domain = worker.request.context.domain.clone();
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Ingestor,
                worker.request.context.ingestor.clone(),
            ),
            nervix_models::Unit::SINGLE,
        );
        let occupied = worker
            .request
            .parametrized_senders
            .get(&named::<RelayName>("orders"))
            .cloned()
            .assured("the fixture's route feeds this relay")
            .try_reserve_owned()
            .assured("the graph has one free place before anything is admitted");
        let work = worker.request.work.clone();
        let cut = worker.cut.clone();
        let (handed_over, jobs) = mpsc::channel(2);
        for id in [1, 2] {
            let job = AdmissionJob {
                submission: submission(id),
                ..tests::submitted_row(&runtime).await
            };
            handed_over
                .send(job)
                .await
                .assured("the worker's channel has room for both batches");
        }
        let (reports, mut reported) = mpsc::unbounded_channel();
        let (shutdown, stopping) = watch::channel(false);
        let running = nervix_primitives::task::spawn(worker.run(ClientSubmissions {
            jobs,
            reports,
            shutdown: stopping,
        }));
        runtime.inner.ingestors.insert(
            unit,
            IngestorRuntime {
                shutdown: StdArc::new(shutdown),
                cut,
                parametrized: Vec::new(),
                tasks: vec![running],
                endpoint_intake: None,
                domain_offsets: None,
            },
        );

        let_the_raced_work_go_on().await;
        end_test_domain_stop(
            &runtime,
            &domain,
            StopEnding::Enforced {
                by: StopRequestId::Licensing,
            },
        );
        runtime
            .stop_domain_ingestors(&domain, RouteStop::Now, runtime.graceful_task_stop())
            .await;

        let mut answered = BTreeSet::new();
        while let Some(command) = reported.recv().await {
            let EndpointCommand::Admission(AdmissionReport {
                submission, result, ..
            }) = command
            else {
                panic!("a worker only reports the batches it was handed");
            };
            assert!(
                answered.insert(submission.get().get()),
                "a batch an enforced stop met was answered twice"
            );
            match result {
                AdmissionResult::Refused { refusal, .. } => {
                    assert_eq!(refusal, ClientSubmissionRefusal::Suspended);
                }
                AdmissionResult::Decided(outcome) => {
                    assert_eq!(
                        outcome,
                        ClientSubmissionOutcome::from_row_results(std::iter::once(Some(
                            ClientRowResult::Interrupted,
                        )))
                    );
                }
                // The ending stops the domain's clock ahead of the teardown, and a batch that
                // reads it in between fails.
                AdmissionResult::Admitted {
                    completion, rows, ..
                } => {
                    assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
                    let rows = rows.assured("the admitted batch has one row");
                    assert_eq!(
                        rows.completed(),
                        ClientSubmissionOutcome::from_row_results(std::iter::once(Some(
                            ClientRowResult::failed(ClientProcessingFailure::Rejected),
                        )))
                    );
                }
            }
        }
        assert_eq!(
            answered,
            BTreeSet::from([1, 2]),
            "an enforced stop left a batch without an answer"
        );
        assert_eq!(work.admitted_work(), 0, "a cut batch stayed in hand");
        drop(occupied);
        assert!(
            graph.try_recv().is_err(),
            "nothing of a batch an enforced stop met enters the graph after it"
        );
    });
}

/// An enforced stop ends a client ingestor whatever its worker has in hand: every batch has exactly
/// one answer, none is told that it was completed, and none stays counted.
#[test]
fn shuttle_an_enforced_stop_answers_every_batch_a_worker_has_once_and_leaves_none_in_hand() {
    check_random_and_pct(an_enforced_stop_meets_a_worker_with_batches);
}

/// How the model ends its producer.
#[derive(Debug, Clone, Copy)]
enum ProducerEnding {
    /// The producer closes, so the endpoint releases it once every admitted batch is answered.
    Close,
    /// The endpoint ends, as a node that shuts down ends it.
    EndpointEnd,
}

/// An endpoint with one installed execution admitting two batches at once, and one attached
/// producer that submitted two batches the worker took.
struct EndpointModel {
    commands: mpsc::UnboundedSender<EndpointCommand>,
    endpoint: nervix_primitives::task::JoinHandle<()>,
    jobs: mpsc::Receiver<AdmissionJob>,
    handle: ClientProducerHandle,
    events: ClientProducerEvents,
}

/// An endpoint task, spawned with one installed execution admitting `window` batches at once and
/// admission open, and the admission worker's side of that execution, which a model plays.
struct StartedEndpoint {
    commands: mpsc::UnboundedSender<EndpointCommand>,
    endpoint: nervix_primitives::task::JoinHandle<()>,
    jobs: mpsc::Receiver<AdmissionJob>,
}

/// Label on the spawned endpoint task whose rate-limit pause timer Shuttle triggers explicitly.
#[derive(Clone, Debug)]
struct EndpointRateLimitPauseDeadline;

fn start_endpoint(window: usize) -> StartedEndpoint {
    let (commands, receiver) = mpsc::unbounded_channel();
    let domain = DomainName::parse("tenant").assured("a literal domain name");
    let ingestor = IngestorName::parse("orders_in").assured("a literal ingestor name");
    let metrics = RuntimeMetrics::default();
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
        gauges: Arc::new(PublishedClientGauges::default()),
        published: ClientIngestorGauges::default(),
    };
    let endpoint = nervix_primitives::task::spawn(async move {
        shuttle::current::set_label_for_task(
            shuttle::current::me(),
            EndpointRateLimitPauseDeadline,
        );
        endpoint.run().await;
    });
    let (jobs, received) = mpsc::channel(1);
    let window_size = NonZeroUsize::new(window).assured("a model admits at least one batch");
    let window_max: u64 = window.arch_into();
    let window_max = NonZeroU64::new(window_max).assured("a model admits at least one batch");
    let execution = Arc::new(ClientExecution {
        contract: ClientEndpointContract::from_digest([1; 32]),
        generation: 1,
        fields: fields(),
        window: window_size,
        policy: ClientProducerPolicy {
            window: AckWindow::Parallel { max: window_max },
            ack_timeout: Duration::from_secs(3_600),
            retry_backoff: Duration::from_millis(10),
            retry_max_backoff: Duration::from_millis(100),
        },
        jobs,
    });
    commands
        .send(EndpointCommand::Install(execution))
        .assured("the endpoint runs until the model ends it");
    commands
        .send(EndpointCommand::Intake(ClientIntakeState::Open))
        .assured("the endpoint runs until the model ends it");
    StartedEndpoint {
        commands,
        endpoint,
        jobs: received,
    }
}

/// Attaches one producer, served the way `serving` says, to a started endpoint.
async fn attach_producer(
    commands: &mpsc::UnboundedSender<EndpointCommand>,
    serving: ProducerServing,
) -> (ClientProducerHandle, ClientProducerEvents) {
    let (reply, attached) = oneshot::channel();
    commands
        .send(EndpointCommand::Attach(AttachCommand {
            user: UserName::parse("fixture_user").assured("a literal user name"),
            expected_fields: fields(),
            limits: ClientProducerLimits {
                batches: NonZeroU32::new(4).assured("a literal non-zero count"),
                bytes: NonZeroU64::new(1_024).assured("a literal non-zero size"),
            },
            max_batch_rows: NonZeroU32::new(nervix_models::ClientBatchRows::DEFAULT)
                .assured("the fixture row allowance is nonzero"),
            max_batch_bytes: NonZeroU64::new(1_024).assured("a literal non-zero size"),
            serving,
            reply,
        }))
        .assured("the endpoint runs until the model ends it");
    let AttachedProducer {
        description,
        events,
    } = attached
        .await
        .assured("the endpoint answers every open")
        .assured("an open expecting the execution's fields attaches");
    let handle = ClientProducerHandle {
        commands: commands.clone(),
        attachment: description.attachment,
        detached: false,
    };
    (handle, events)
}

impl EndpointModel {
    async fn start() -> Self {
        let StartedEndpoint {
            commands,
            endpoint,
            jobs: received,
        } = start_endpoint(2);
        let (handle, events) = attach_producer(&commands, ProducerServing::Local).await;
        handle.submit(submission(1), Bytes::from_static(b"one"));
        handle.submit(submission(2), Bytes::from_static(b"two"));
        Self {
            commands,
            endpoint,
            jobs: received,
            handle,
            events,
        }
    }

    /// Takes the next batch the endpoint hands its worker.
    async fn next_job(&mut self) -> AdmissionJob {
        self.jobs
            .recv()
            .await
            .assured("the endpoint hands the worker every batch the window admits")
    }
}

/// Reports one batch admitted under a fresh root, which the returned set resolves. An endpoint
/// that already ended takes no report, as the worker of an ended execution finds.
fn admitted(commands: &mpsc::UnboundedSender<EndpointCommand>, job: &AdmissionJob) -> AckSet {
    admitted_rows(commands, job, NonZeroU32::MIN, CancellationToken::new())
        .pop()
        .assured("the fixture admits exactly one row")
}

fn admitted_rows(
    commands: &mpsc::UnboundedSender<EndpointCommand>,
    job: &AdmissionJob,
    count: NonZeroU32,
    cut: CancellationToken,
) -> Vec<AckSet> {
    let (root, completion) = AckSet::tracked_root(Arc::new(AckRootTracker::default()));
    let rows = root.attach_client_batch(count);
    let row_sets = rows.row_sets();
    root.ack_success();
    let report = EndpointCommand::Admission(AdmissionReport {
        attachment: job.attachment,
        submission: job.submission,
        result: AdmissionResult::Admitted {
            completion,
            ack_timeout: Duration::from_secs(3_600),
            rows: Some(ClientBatchOutcome::all_admitted(count, rows)),
            cut,
        },
        pause: None,
    });
    commands
        .send(report)
        .discarded("an endpoint that ended already answered every batch it held");
    row_sets
}

/// Ends the producer the way `ending` names, while the batches' acknowledgements resolve.
async fn end_producer(
    ending: ProducerEnding,
    handle: ClientProducerHandle,
    commands: mpsc::UnboundedSender<EndpointCommand>,
) {
    match ending {
        ProducerEnding::Close => handle.close(),
        ProducerEnding::EndpointEnd => {
            let (done, ended) = oneshot::channel();
            commands
                .send(EndpointCommand::End {
                    reason: ClientProducerEndReason::ShuttingDown,
                    done,
                })
                .assured("the endpoint runs until this command ends it");
            ended
                .await
                .assured("the endpoint confirms the end it was asked for");
            drop(handle);
        }
    }
}

/// The outcomes a producer's events carried, and whether its end or its release came last.
struct AnsweredEvents {
    outcomes: BTreeMap<u64, ClientSubmissionOutcome>,
    ended: Option<ClientProducerEndReason>,
}

async fn read_every_event(mut events: ClientProducerEvents) -> AnsweredEvents {
    let mut answered = AnsweredEvents {
        outcomes: BTreeMap::new(),
        ended: None,
    };
    while let Some(event) = events.outcomes.recv().await {
        assert!(
            answered.ended.is_none(),
            "an event followed the producer's end: {event:?}"
        );
        match event {
            ClientProducerEvent::Outcome {
                submission,
                outcome,
                ..
            } => {
                let previous = answered.outcomes.insert(submission.get().get(), outcome);
                assert!(previous.is_none(), "a batch was answered twice");
            }
            ClientProducerEvent::Ended(reason) => answered.ended = Some(reason),
        }
    }
    answered
}

fn an_ending_producer_answers_every_batch_once(ending: ProducerEnding) {
    shuttle::future::block_on(async move {
        let mut model = EndpointModel::start().await;
        let first = model.next_job().await;
        let first_root = admitted(&model.commands, &first);
        // The second batch reaches the worker once the first is reported; its admission report
        // races the end and the first batch's acknowledgement.
        let second = model.next_job().await;
        let reporter_commands = model.commands.clone();
        let reporter = nervix_primitives::task::spawn(async move {
            let second_root = admitted(&reporter_commands, &second);
            nervix_primitives::task::yield_now().await;
            second_root.no_ack("a route rejected it");
        });
        let acknowledger = nervix_primitives::task::spawn(async move {
            first_root.ack_success();
        });
        let ender = nervix_primitives::task::spawn(end_producer(
            ending,
            model.handle,
            model.commands.clone(),
        ));
        let answered = read_every_event(model.events).await;
        reporter.await.assured(CHECK_TASK_JOINS);
        acknowledger.await.assured(CHECK_TASK_JOINS);
        ender.await.assured(CHECK_TASK_JOINS);
        drop(model.commands);
        model.endpoint.await.assured(CHECK_TASK_JOINS);

        assert_eq!(
            answered.outcomes.len(),
            2,
            "every batch the producer submitted is answered before its end or release"
        );
        match ending {
            ProducerEnding::Close => {
                assert_eq!(
                    answered.ended, None,
                    "a closed producer is released, not ended"
                );
                assert_eq!(
                    answered.outcomes.get(&1),
                    Some(&ClientSubmissionOutcome::Completed),
                    "a close waits for the acknowledgement of every admitted batch"
                );
                assert_eq!(
                    answered.outcomes.get(&2),
                    Some(&ClientSubmissionOutcome::from_row_results(std::iter::once(
                        Some(ClientRowResult::failed(ClientProcessingFailure::Rejected))
                    ))),
                    "a close waits for the acknowledgement of every admitted batch"
                );
            }
            ProducerEnding::EndpointEnd => {
                assert_eq!(
                    answered.ended,
                    Some(ClientProducerEndReason::ShuttingDown),
                    "the endpoint's end is the producer's last event"
                );
                for outcome in answered.outcomes.values() {
                    assert!(
                        !matches!(outcome, ClientSubmissionOutcome::NotAdmitted(_)),
                        "an admitted batch was reported as not admitted: {outcome:?}"
                    );
                }
            }
        }
    });
}

/// A close racing the acknowledgements and the worker's admission reports answers every admitted
/// batch exactly once, with its real outcome, before the producer is released.
#[test]
fn shuttle_a_closing_producer_answers_every_admitted_batch_once_before_its_release() {
    check_interleavings(|| an_ending_producer_answers_every_batch_once(ProducerEnding::Close));
}

/// An endpoint ending while acknowledgements resolve answers every batch exactly once, never as
/// not admitted once it was admitted, and its end is the producer's last event.
#[test]
fn shuttle_an_ending_endpoint_answers_every_batch_once_and_ends_its_producer_last() {
    check_interleavings(|| {
        an_ending_producer_answers_every_batch_once(ProducerEnding::EndpointEnd)
    });
}

/// Closing and quiescing an intake must preserve fixed row results. An enforced cut can interrupt
/// the remaining row while its acknowledgement is racing the endpoint.
fn row_results_racing_the_end_of_intake(interrupt: bool) {
    shuttle::future::block_on(async move {
        let StartedEndpoint {
            commands,
            endpoint,
            mut jobs,
        } = start_endpoint(1);
        let (handle, mut events) = attach_producer(&commands, ProducerServing::Local).await;
        handle.submit(submission(1), Bytes::from_static(b"three rows"));
        let job = jobs
            .recv()
            .await
            .assured("the worker admits the submitted batch");
        let cut = CancellationToken::new();
        let [accepted, rejected, last]: [AckSet; 3] = admitted_rows(
            &commands,
            &job,
            NonZeroU32::new(3).assured("three rows"),
            cut.clone(),
        )
        .try_into()
        .assured("the dispatcher holds one ACK set per original row");
        accepted.ack_success();
        rejected.no_ack("a route rejected one row");

        commands
            .send(EndpointCommand::Intake(ClientIntakeState::Suspended))
            .assured("the quiesce reaches the producer endpoint");
        events
            .admission
            .changed()
            .await
            .assured("the producer learns about the quiesce");
        assert!(
            events.outcomes.try_recv().is_err(),
            "a quiesce or rejection must not return an early batch reply"
        );

        let ack = nervix_primitives::task::spawn(async move {
            last.ack_success();
        });
        let close = nervix_primitives::task::spawn(async move {
            if interrupt {
                cut.cancel();
            }
            handle.close();
        });
        let answered = read_every_event(events).await;
        ack.await.assured(CHECK_TASK_JOINS);
        close.await.assured(CHECK_TASK_JOINS);
        drop(commands);
        endpoint.await.assured(CHECK_TASK_JOINS);

        assert_eq!(answered.ended, None);
        assert_eq!(answered.outcomes.len(), 1);
        let rejected = ClientRowResult::failed(ClientProcessingFailure::Rejected);
        let expected = |last| {
            ClientSubmissionOutcome::from_row_results(
                [None, Some(rejected.clone()), last].into_iter(),
            )
        };
        let actual = answered
            .outcomes
            .get(&1)
            .assured("the closing producer received its batch reply");
        assert!(
            actual == &expected(None)
                || (interrupt && actual == &expected(Some(ClientRowResult::Interrupted))),
            "the batch must preserve each known row result: {actual:?}"
        );
    });
}

#[test]
fn shuttle_a_quiesced_producer_replies_once_with_its_rows_when_closed_or_cut() {
    for interrupt in [false, true] {
        check_interleavings(move || row_results_racing_the_end_of_intake(interrupt));
    }
}

/// Attaches a producer that another node forwards, with the requests the endpoint sends that node
/// to clear its batches.
async fn attach_forwarded_producer(
    commands: &mpsc::UnboundedSender<EndpointCommand>,
) -> (
    ClientProducerHandle,
    ClientProducerEvents,
    mpsc::UnboundedReceiver<ClientSubmissionId>,
) {
    let (clearance_requests, clearances) = mpsc::unbounded_channel();
    let serving = ProducerServing::Forwarded { clearance_requests };
    let (handle, events) = attach_producer(commands, serving).await;
    (handle, events, clearances)
}

/// The bit a batch sets in a record of the batches cleared so far.
fn cleared_bit(submission: ClientSubmissionId) -> usize {
    let shift = u32::try_from(submission.get().get())
        .assured("a model's submission identities are small literals");
    1_usize
        .checked_shl(shift)
        .assured("a model's submission identities are below the word size")
}

/// Plays the node that forwards a producer: it clears every batch the endpoint asks about until
/// the producer is gone, and records each clearance before it sends it, as a serving link records
/// a batch as possibly admitted before its `Clear` leaves.
async fn clear_requested_batches(
    mut clearances: mpsc::UnboundedReceiver<ClientSubmissionId>,
    commands: mpsc::UnboundedSender<EndpointCommand>,
    attachment: ClientAttachmentId,
    cleared: StdArc<AtomicUsize>,
) {
    while let Some(submission) = clearances.recv().await {
        cleared.fetch_or(cleared_bit(submission), RecordOrdering::SeqCst);
        commands
            .send(EndpointCommand::Clear {
                attachment,
                submission,
            })
            .discarded("an endpoint that ended already answered the batch it would have cleared");
    }
}

/// Asserts that the worker was handed a batch only after its serving node cleared it.
fn assert_cleared_before_the_worker(cleared: &AtomicUsize, job: &AdmissionJob) {
    let recorded = cleared.load(RecordOrdering::SeqCst) & cleared_bit(job.submission);
    assert_ne!(
        recorded, 0,
        "a forwarded batch reached the worker before its serving node cleared it"
    );
}

fn a_detach_racing_a_clearance_admits_only_a_cleared_batch_and_returns_its_slot() {
    shuttle::future::block_on(async {
        let StartedEndpoint {
            commands,
            endpoint,
            mut jobs,
        } = start_endpoint(1);
        let (forwarded, _forwarded_events, clearances) = attach_forwarded_producer(&commands).await;
        let (local, mut local_events) = attach_producer(&commands, ProducerServing::Local).await;
        // The forwarded batch takes the window's one slot while it is cleared, and the local batch
        // waits for that slot.
        forwarded.submit(submission(1), Bytes::from_static(b"forwarded"));
        local.submit(submission(2), Bytes::from_static(b"local"));
        let cleared = StdArc::new(AtomicUsize::new(0));
        let serving = nervix_primitives::task::spawn(clear_requested_batches(
            clearances,
            commands.clone(),
            forwarded.attachment,
            cleared.clone(),
        ));
        // The forwarding node is lost, which detaches its producer.
        let detacher = nervix_primitives::task::spawn(async move {
            drop(forwarded);
        });
        loop {
            let job = jobs
                .recv()
                .await
                .assured("the endpoint hands the worker every batch the window admits");
            if job.submission == submission(1) {
                assert_cleared_before_the_worker(&cleared, &job);
            }
            admitted(&commands, &job).ack_success();
            if job.submission == submission(2) {
                break;
            }
        }
        let answered = local_events.outcomes.recv().await;
        assert_eq!(
            answered,
            Some(ClientProducerEvent::Outcome {
                submission: submission(2),
                outcome: ClientSubmissionOutcome::Completed,
                detail: None,
            }),
            "the local batch took the slot the forwarded batch returned or finished with"
        );
        serving.await.assured(CHECK_TASK_JOINS);
        detacher.await.assured(CHECK_TASK_JOINS);
        drop(local);
        drop(commands);
        endpoint.await.assured(CHECK_TASK_JOINS);
    });
}

/// A forwarded batch reaches the worker only after its serving node cleared it, and a detach that
/// races the clearance either leaves the cleared batch admitted or drops the uncleared one and
/// returns its slot of the window, so another producer's batch is admitted either way.
#[test]
fn shuttle_a_detach_racing_a_clearance_admits_only_a_cleared_batch_and_returns_its_slot() {
    check_interleavings(
        a_detach_racing_a_clearance_admits_only_a_cleared_batch_and_returns_its_slot,
    );
}

fn an_end_racing_clearances_reports_a_batch_not_admitted_exactly_when_the_worker_never_took_it() {
    shuttle::future::block_on(async {
        let StartedEndpoint {
            commands,
            endpoint,
            mut jobs,
        } = start_endpoint(2);
        let (forwarded, events, clearances) = attach_forwarded_producer(&commands).await;
        forwarded.submit(submission(1), Bytes::from_static(b"first"));
        forwarded.submit(submission(2), Bytes::from_static(b"second"));
        let cleared = StdArc::new(AtomicUsize::new(0));
        let serving = nervix_primitives::task::spawn(clear_requested_batches(
            clearances,
            commands.clone(),
            forwarded.attachment,
            cleared.clone(),
        ));
        // The worker takes what it is handed and never reports it, like a worker that the node's
        // end stops, so a second cleared batch waits for it. Its channel closes once the ended
        // endpoint drops its execution.
        let worker_cleared = cleared.clone();
        let worker = nervix_primitives::task::spawn(async move {
            let mut taken = BTreeSet::new();
            while let Some(job) = jobs.recv().await {
                assert_cleared_before_the_worker(&worker_cleared, &job);
                taken.insert(job.submission.get().get());
            }
            taken
        });
        let ender = nervix_primitives::task::spawn(end_producer(
            ProducerEnding::EndpointEnd,
            forwarded,
            commands.clone(),
        ));
        let answered = read_every_event(events).await;
        serving.await.assured(CHECK_TASK_JOINS);
        ender.await.assured(CHECK_TASK_JOINS);
        drop(commands);
        endpoint.await.assured(CHECK_TASK_JOINS);
        let taken = worker.await.assured(CHECK_TASK_JOINS);

        assert_eq!(
            answered.ended,
            Some(ClientProducerEndReason::ShuttingDown),
            "the endpoint's end is the producer's last event"
        );
        for id in [1, 2] {
            let outcome = answered
                .outcomes
                .get(&id)
                .assured("an ending endpoint answers every batch its producer submitted");
            let expected = if taken.contains(&id) {
                ClientSubmissionOutcome::OutcomeUnknown(ClientOutcomeUncertainty::OwnerLost)
            } else {
                ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::ProducerEnded)
            };
            assert_eq!(
                outcome, &expected,
                "batch {id} is not admitted exactly when the worker never took it"
            );
        }
    });
}

/// An endpoint ending while a forwarded producer's batches are cleared answers each exactly once:
/// as not admitted when the worker never took it, whether it was still being cleared or cleared and
/// waiting for the worker, and as of unknown outcome when the worker took it.
#[test]
fn shuttle_an_end_racing_clearances_reports_a_batch_not_admitted_exactly_when_the_worker_never_took_it()
 {
    check_interleavings(
        an_end_racing_clearances_reports_a_batch_not_admitted_exactly_when_the_worker_never_took_it,
    );
}

fn per_row_judgement_answers_every_row_once_and_reopens_admission_no_earlier_than_the_limiter() {
    for ending in [
        None,
        Some(ProducerEnding::Close),
        Some(ProducerEnding::EndpointEnd),
    ] {
        nervix_primitives::time::clear_triggers();
        shuttle::future::block_on(async move {
            let StartedEndpoint {
                commands,
                endpoint,
                mut jobs,
            } = start_endpoint(2);
            let (producer, mut events) = attach_producer(&commands, ProducerServing::Local).await;
            let mut producer = Some(producer);
            let mut admission_watch = events.admission.clone();
            producer
                .as_ref()
                .assured("producer is open")
                .submit(submission(1), Bytes::from_static(b"four-row-batch"));

            let job = jobs
                .recv()
                .await
                .assured("the endpoint hands the worker the submitted batch");

            // Pure per-row split: row 0 admitted, row 1 throttled (SKIP), row 2 triggers PAUSE
            // so rows 2 and 3 are answered NotTaken and never enter the graph.
            let graph_entered = StdArc::new(AtomicUsize::new(0));
            let pause_until = Instant::now() + Duration::from_secs(60);
            let split = split_client_batch(4, |row| match row {
                0 => {
                    graph_entered.fetch_or(1 << row, RecordOrdering::SeqCst);
                    ClientBatchRowVerdict::Admitted
                }
                1 => ClientBatchRowVerdict::Consumed(
                    nervix_models::DurationValue::from_nanoseconds(5_000_000),
                ),
                _ => ClientBatchRowVerdict::Paused(pause_until),
            });
            assert_eq!(split.admitted, vec![0]);
            assert_eq!(split.consumed.len(), 1);
            assert_eq!(split.paused, Some((2, pause_until)));

            let (root, completion) = AckSet::tracked_root(Arc::new(AckRootTracker::default()));
            let admitted_acks = root.attach_client_batch(NonZeroU32::MIN);
            let row0_ack = admitted_acks
                .row_sets()
                .pop()
                .assured("one row entered the graph");
            root.ack_success();

            let mut fixed = vec![ClientRowOutcome {
                row: 1,
                result: ClientRowResult::Throttled {
                    retry_after: nervix_models::DurationValue::from_nanoseconds(5_000_000),
                },
            }];
            for row in 2..4 {
                fixed.push(ClientRowOutcome {
                    row,
                    result: ClientRowResult::NotTaken,
                });
            }
            let outcome_tracker = ClientBatchOutcome {
                row_count: NonZeroU32::new(4).assured("four rows"),
                admitted: admitted_acks,
                admitted_rows: Some(split.admitted.into_boxed_slice()),
                fixed: fixed.into_boxed_slice(),
            };
            let metrics = RuntimeMetrics::default();
            let counters = metrics.ingestor_rate_limit_counters(
                &DomainName::parse("tenant").assured("valid domain"),
                &IngestorName::parse("orders_in").assured("valid ingestor"),
                nervix_models::Unit::SINGLE,
                None,
                IngestorEntityKind::Client(nervix_models::ClientIngestorEntity::Producer),
            );
            commands
                .send(EndpointCommand::Admission(AdmissionReport {
                    attachment: job.attachment,
                    submission: job.submission,
                    result: AdmissionResult::Admitted {
                        completion,
                        ack_timeout: Duration::from_secs(3_600),
                        rows: Some(outcome_tracker),
                        cut: CancellationToken::new(),
                    },
                    pause: Some(RateLimitPauseTrigger {
                        until: pause_until,
                        counters,
                    }),
                }))
                .assured("the endpoint is running");

            // Queue a quiesce suspension/reopen and a probe attach immediately behind the
            // AdmissionReport: because Endpoint::run drains ready commands ahead of the rate-limit
            // timer, Attach snapshots `self.effective_intake().admission()` synchronously right
            // after Intake(Open) and strictly before RateLimitPauseElapsed can fire.
            commands
                .send(EndpointCommand::Intake(ClientIntakeState::Suspended))
                .discarded("the endpoint may already be ending");
            commands
                .send(EndpointCommand::Intake(ClientIntakeState::Open))
                .discarded("the endpoint may already be ending");
            let (probe_reply, probe_barrier) = oneshot::channel();
            commands
                .send(EndpointCommand::Attach(AttachCommand {
                    user: UserName::parse("probe").assured("valid user"),
                    expected_fields: fields(),
                    limits: ClientProducerLimits {
                        batches: NonZeroU32::MIN,
                        bytes: NonZeroU64::new(1024).assured("nonzero"),
                    },
                    max_batch_rows: NonZeroU32::MIN,
                    max_batch_bytes: NonZeroU64::new(1024).assured("nonzero"),
                    serving: ProducerServing::Local,
                    reply: probe_reply,
                }))
                .discarded("the endpoint may already be ending");
            let quiesce_racer = nervix_primitives::task::spawn(async move {
                if let Ok(Ok(attached)) = probe_barrier.await {
                    assert_eq!(
                        attached.description.admission,
                        ClientProducerAdmission::Suspended,
                        "quiesce reopen must not open admission before the rate-limit pause ends"
                    );
                }
                if ending.is_none() {
                    nervix_primitives::time::trigger_timeouts(|labels| {
                        labels.get::<EndpointRateLimitPauseDeadline>().is_some()
                    });
                    while *admission_watch.borrow_and_update() != ClientProducerAdmission::Open {
                        if admission_watch.changed().await.is_err() {
                            break;
                        }
                    }
                    assert_eq!(
                        *admission_watch.borrow(),
                        ClientProducerAdmission::Open,
                        "admission reopens once the rate-limit pause elapses"
                    );
                }
            });

            let acker = nervix_primitives::task::spawn(async move {
                nervix_primitives::task::yield_now().await;
                row0_ack.ack_success();
            });

            let ender = if let Some(ending) = ending {
                let commands = commands.clone();
                let producer = producer.take().assured("producer is open");
                Some(nervix_primitives::task::spawn(async move {
                    end_producer(ending, producer, commands).await;
                }))
            } else {
                None
            };

            let mut answers = Vec::new();
            while let Some(event) = events.outcomes.recv().await {
                match event {
                    ClientProducerEvent::Outcome {
                        submission: id,
                        outcome,
                        ..
                    } => {
                        assert_eq!(id, submission(1));
                        answers.push(outcome);
                        if ending.is_none() {
                            break;
                        }
                    }
                    ClientProducerEvent::Ended(_) => break,
                }
            }

            quiesce_racer.await.assured(CHECK_TASK_JOINS);
            acker.await.assured(CHECK_TASK_JOINS);
            if let Some(ender) = ender {
                ender.await.assured(CHECK_TASK_JOINS);
            }
            drop(producer);
            drop(commands);
            endpoint.await.assured(CHECK_TASK_JOINS);

            let entered = graph_entered.load(RecordOrdering::SeqCst);
            assert_ne!(entered & (1 << 0), 0, "row 0 entered the graph");
            for row in [1u32, 2u32, 3u32] {
                assert_eq!(
                    entered & (1 << row),
                    0,
                    "unadmitted row {row} must never enter the graph"
                );
            }
            if matches!(ending, Some(ProducerEnding::Close)) && answers.is_empty() {
                // An explicit client detach can close the producer before the batch's answer
                // is delivered; the graph-entry invariants above still hold.
                return;
            }
            assert_eq!(
                answers.len(),
                1,
                "the batch must be answered exactly once: {answers:?}"
            );
            let ClientSubmissionOutcome::Rows(rows) = &answers[0] else {
                panic!("expected per-row outcomes, got {:?}", answers[0]);
            };
            assert_eq!(rows.row_count.get(), 4);
            assert!(rows.is_canonical(), "row outcomes must be canonical");
            let mut by_row = BTreeMap::new();
            for entry in &rows.incomplete {
                assert!(
                    by_row.insert(entry.row, entry.result.clone()).is_none(),
                    "row {} was answered more than once",
                    entry.row
                );
            }
            // Row 0 entered the graph and either completed (absent) or was interrupted by ending.
            assert!(
                matches!(by_row.get(&0), None | Some(ClientRowResult::Interrupted)),
                "unexpected row 0 result: {:?}",
                by_row.get(&0)
            );
            // Row 1 was throttled by SKIP and never entered the graph.
            assert!(
                matches!(by_row.get(&1), Some(ClientRowResult::Throttled { .. })),
                "row 1 must be throttled: {:?}",
                by_row.get(&1)
            );
            // Rows 2 and 3 were NotTaken and NEVER entered the graph.
            for row in [2u32, 3u32] {
                assert_eq!(
                    by_row.get(&row),
                    Some(&ClientRowResult::NotTaken),
                    "row {row} must be answered NotTaken"
                );
            }
        });
    }
}

/// Per-row rate-limit judgement and the `NotTaken` answer racing admission changes, producer
/// close and endpoint stop: every row is answered exactly once, no `NotTaken` row ever enters the
/// graph, and admission opens no earlier than the limiter's refill instant.
#[test]
fn shuttle_per_row_judgement_answers_every_row_once_and_reopens_admission_no_earlier_than_the_limiter()
 {
    check_random_and_pct(
        per_row_judgement_answers_every_row_once_and_reopens_admission_no_earlier_than_the_limiter,
    );
}
