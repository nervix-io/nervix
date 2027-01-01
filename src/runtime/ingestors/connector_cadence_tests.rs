//! The one cadence an ingestor's loop tries its transport again on, and the wait it shows while it
//! runs.
//!
//! Layer: test harness.
//! - **Owns.** The connector double whose suspension takes time and whose held transport a hold
//!   double services, and the tests of each failure's wait on a declared policy and on the node's
//!   reconnect policy, of what resets the cadence, of the instant a shown wait starts, of the
//!   failure a batch is retried after and of the flush of what a failed intake left in the open
//!   group.
//! - **Depends on.** The production ingestor loops and host, the fake connector, the host double of
//!   the loop tests, the hold double of the held-transport tests and the runtime's paused clock.
//! - **Must not know.** A connector driver, registry validation or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::collections::VecDeque;

use nervix_connector::IngestorReadHold;
use nervix_connector_fake::{
    FakeIngestor, FakeIngestorPlan, FakeMessage, IngestorObservations as IngestorLoopObservations,
};
use nervix_primitives::sync::blocking::Mutex;

use super::{
    data_path_tests::FailingHold,
    tests::{BeatCadence, FakeHost, cadence_of, empty_ingestor, empty_poll, settlement_of},
    *,
};

/// A policy whose every wait is shorter than a tenth of a second.
const SHORT: ParsedRetryPolicy = ParsedRetryPolicy {
    backoff: Duration::from_millis(10),
    max_backoff: Duration::from_millis(40),
};

/// How long the suspension of a slowly suspended connector takes.
const SUSPENSION: Duration = Duration::from_secs(5);

fn millis<const N: usize>(waits: [u64; N]) -> [Duration; N] {
    waits.map(Duration::from_millis)
}

fn sequential(retry: ParsedRetryPolicy) -> BrokerIngestorPolicy {
    BrokerIngestorPolicy::new(
        IngestorAckPolicy::Sequential {
            timeout: Duration::from_secs(1),
            retry,
        },
        PositionClass::Replayable,
        nervix_models::DataPlaneSettings::default(),
    )
}

/// What one run of the broker loop showed, and how long it took.
struct BrokerRun {
    /// The wait of every failure the loop published, in order.
    shown: Vec<Duration>,
    /// When each was published, counted from the start of the run.
    shown_at: Vec<Duration>,
    elapsed: Duration,
    observations: Arc<Mutex<IngestorLoopObservations>>,
}

/// Runs the broker loop over `connector` until its input ends. On a paused clock the run lasts
/// exactly as long as the waits of the loop and of the connector.
async fn run_broker<C>(
    connector: C,
    observations: Arc<Mutex<IngestorLoopObservations>>,
    policy: BrokerIngestorPolicy,
) -> BrokerRun
where
    C: BrokerIngestorConnector,
{
    let host = FakeHost::running(observations.clone());
    run_broker_on(host, connector, observations, policy).await
}

/// Runs the broker loop of `host` over `connector` until its input ends.
async fn run_broker_on<C>(
    host: FakeHost,
    connector: C,
    observations: Arc<Mutex<IngestorLoopObservations>>,
    policy: BrokerIngestorPolicy,
) -> BrokerRun
where
    C: BrokerIngestorConnector,
{
    let lifecycle = host.lifecycle.clone();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let started = Instant::now();
    run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(host),
        policy,
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    )
    .await;
    drop(shutdown);
    let lifecycle = lifecycle.lock();
    let mut shown = Vec::new();
    for (_, wait) in &lifecycle.transport_failures {
        shown.push(*wait);
    }
    let mut shown_at = Vec::new();
    for at in &lifecycle.failures_published_at {
        shown_at.push(at.duration_since(started));
    }
    BrokerRun {
        shown,
        shown_at,
        elapsed: started.elapsed(),
        observations,
    }
}

fn scripted() -> (FakeIngestor, Arc<Mutex<IngestorLoopObservations>>) {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    (empty_ingestor(observations.clone()), observations)
}

fn resume_failure() -> Report<IngestorError> {
    Report::new(IngestorError::Resume { connector: "fake" })
}

#[test]
fn a_cadence_waits_exactly_what_its_policy_says_and_returns_to_its_start() {
    let transient = resume_failure();
    let misconfigured = Report::new(IngestorError::Misconfigured { connector: "fake" });
    let mut cadence = cadence_of(SHORT);
    assert_eq!(
        [(); 4].map(|()| cadence.take_wait().after(&transient)),
        millis([10, 20, 40, 40]),
        "no wait is raised to a floor, and none passes MAX"
    );
    cadence.reset();
    assert_eq!(cadence.wait().after(&transient), SHORT.backoff);
    assert_eq!(cadence.wait().after_failed_batch(), SHORT.backoff);
    assert_eq!(
        [(); 4].map(|()| cadence.take_wait().after(&misconfigured)),
        millis([10, 20, 40, 40]),
        "a misconfiguration follows the same growing retry policy"
    );
    cadence.reset();
    assert_eq!(cadence.take_wait().after(&misconfigured), SHORT.backoff);
    assert_eq!(
        cadence.wait().after(&transient),
        Duration::from_millis(20),
        "the wait after a misconfiguration grows from BACKOFF"
    );
}

#[test]
fn an_ingestor_follows_its_declared_policy_or_its_nodes_reconnect_policy() {
    let settings =
        nervix_models::DataPlaneSettings::resolve(nervix_models::DataPlaneSettingOverrides {
            reconnect_initial: Some(Duration::from_millis(5)),
            reconnect_max: Some(Duration::from_millis(7)),
            ..Default::default()
        })
        .assured("the reconnect policy starts below its maximum");
    assert_eq!(
        IngestorRetryCadence::policy(IngestorAckPolicy::None, settings),
        ParsedRetryPolicy {
            backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(7),
        }
    );
    for declared in [
        IngestorAckPolicy::Sequential {
            timeout: Duration::from_secs(1),
            retry: SHORT,
        },
        IngestorAckPolicy::Parallel {
            max_in_flight: NonZeroUsize::MIN,
            batch_timeout: Duration::ZERO,
            timeout: Duration::from_secs(1),
            retry: SHORT,
        },
    ] {
        assert_eq!(IngestorRetryCadence::policy(declared, settings), SHORT);
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_failed_resume_waits_exactly_the_declared_policy() {
    let (mut connector, observations) = scripted();
    for _ in 0..5 {
        connector.resume_results.push_back(Err(resume_failure()));
    }
    let run = run_broker(connector, observations, sequential(SHORT)).await;
    assert_eq!(run.shown, millis([10, 20, 40, 40, 40]));
    assert_eq!(run.elapsed, Duration::from_millis(150));
    assert_eq!(run.observations.lock().resumes, 6);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_failed_read_waits_exactly_the_declared_policy() {
    let (mut connector, observations) = scripted();
    connector.failed_reads_left = 5;
    let run = run_broker(connector, observations, sequential(SHORT)).await;
    assert_eq!(run.shown, millis([10, 20, 40, 40, 40]));
    assert_eq!(run.elapsed, Duration::from_millis(150));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_requested_reconnect_waits_on_the_same_cadence_and_is_shown() {
    let (mut connector, observations) = scripted();
    connector.failed_reads_left = 1;
    connector.resume_required = true;
    let run = run_broker(connector, observations, sequential(SHORT)).await;
    assert_eq!(
        run.shown,
        millis([10, 20]),
        "the failed read and the reconnect the next read asked for follow one another"
    );
    assert_eq!(run.elapsed, Duration::from_millis(30));
    let record = run.observations.lock();
    assert_eq!(record.resumes, 2);
    assert_eq!(
        record.reported_errors.len(),
        1,
        "a requested reconnect is shown, and only the failed read is an error event"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_failed_acknowledgement_waits_exactly_the_declared_policy() {
    let (mut connector, observations) = scripted();
    connector.queued().push_back(FakeMessage::new(0, vec![0]));
    connector.replay_rejected = true;
    for _ in 0..4 {
        connector
            .acknowledge_results
            .push_back(Err(Report::new(IngestorError::Acknowledge {
                connector: "fake",
            })));
    }
    let run = run_broker(connector, observations, sequential(SHORT)).await;
    // Each failure is shown as it happens and again as its wait starts, which is the same instant
    // here because the fake transport settles at once.
    assert_eq!(run.shown, millis([10, 10, 20, 20, 40, 40, 40, 40]));
    assert_eq!(run.elapsed, Duration::from_millis(110));
    let record = run.observations.lock();
    assert_eq!(record.acknowledged.len(), 5);
    assert_eq!(record.rejected.len(), 4);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_batch_the_graph_failed_waits_on_the_cadence_without_a_transport_failure() {
    let (mut connector, observations) = scripted();
    connector.queued().push_back(FakeMessage::new(0, vec![0]));
    connector.replay_rejected = true;
    observations.lock().ack_outcomes = VecDeque::from([
        IngestorAcknowledgementOutcome::Failed {
            reason: "refused".to_string(),
        },
        IngestorAcknowledgementOutcome::TimedOut {
            silence: Duration::from_secs(1),
        },
    ]);
    let run = run_broker(connector, observations, sequential(SHORT)).await;
    assert!(run.shown.is_empty());
    assert_eq!(run.elapsed, Duration::from_millis(30));
    assert_eq!(run.observations.lock().acknowledged.len(), 1);
}

#[nervix_primitives::test(start_paused = true)]
async fn one_cadence_grows_across_different_failures_and_restarts_after_an_accepted_batch() {
    let (mut connector, observations) = scripted();
    connector.resume_results.push_back(Err(resume_failure()));
    connector.failed_reads_left = 1;
    connector.queued().push_back(FakeMessage::new(0, vec![0]));
    connector.queued().push_back(FakeMessage::new(1, vec![1]));
    connector.replay_rejected = true;
    connector.acknowledge_results = VecDeque::from([
        Err(Report::new(IngestorError::Acknowledge {
            connector: "fake",
        })),
        Ok(()),
        Err(Report::new(IngestorError::Acknowledge {
            connector: "fake",
        })),
    ]);
    let run = run_broker(connector, observations, sequential(SHORT)).await;
    assert_eq!(
        run.shown,
        millis([
            10, // the failed resume
            20, // the failed read
            40, 40, // the failed acknowledgement, and its wait
            10, 10, // the next message's, after the first was accepted
        ])
    );
    assert_eq!(run.elapsed, Duration::from_millis(80));
}

#[nervix_primitives::test(start_paused = true)]
async fn an_ingestor_without_a_declared_policy_waits_on_its_nodes_reconnect_policy() {
    let (mut connector, observations) = scripted();
    connector.failed_reads_left = 9;
    let policy = BrokerIngestorPolicy::new(
        IngestorAckPolicy::None,
        PositionClass::None,
        nervix_models::DataPlaneSettings::default(),
    );
    let run = run_broker(connector, observations, policy).await;
    assert_eq!(
        run.shown,
        millis([250, 500, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000])
    );
    assert_eq!(run.elapsed, run.shown.iter().sum::<Duration>());
}

/// A fake ingestor whose suspension takes `suspension`, and whose held transport `hold` services.
pub(super) struct DisturbedIngestor {
    pub(super) fake: FakeIngestor,
    pub(super) suspension: Duration,
    pub(super) hold: Option<Box<dyn IngestorReadHold>>,
}

impl nervix_connector::ConnectorDeclarations for DisturbedIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        <FakeIngestor as nervix_connector::ConnectorDeclarations>::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for DisturbedIngestor {
    const KIND: nervix_models::IngestorEntityKind = FakeIngestor::KIND;

    type Plan = FakeIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            Ok(Self {
                fake: FakeIngestor::open(plan, host, instance_index).await?,
                suspension: Duration::ZERO,
                hold: None,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.fake.needs_resume()
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        sleep(self.suspension).await;
        self.fake.suspend().await
    }

    async fn resume(&mut self, host: &IngestorHost) -> IngestorResult<IngestorResume> {
        self.fake.resume(host).await
    }
}

#[async_trait]
impl BrokerIngestorConnector for DisturbedIngestor {
    type Message = FakeMessage;
    type Position = u64;

    fn hold_maintenance(&mut self) -> Option<&mut dyn IngestorReadHold> {
        self.hold
            .as_mut()
            .map(|hold| -> &mut dyn IngestorReadHold { hold.as_mut() })
    }

    async fn next_batch(
        &mut self,
        host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &nervix_connector::IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        self.fake.next_batch(host, request, cancellation).await
    }

    async fn acknowledge(&mut self, positions: &[u64]) -> IngestorResult<()> {
        self.fake.acknowledge(positions).await
    }

    async fn reject(&mut self, positions: &[u64]) -> IngestorResult<()> {
        self.fake.reject(positions).await
    }

    async fn return_positions(&mut self, positions: &[u64]) -> IngestorResult<()> {
        self.fake.return_positions(positions).await
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_wait_is_shown_from_when_it_starts_not_from_when_its_failure_happened() {
    let (mut connector, observations) = scripted();
    connector.queued().push_back(FakeMessage::new(0, vec![0]));
    connector.replay_rejected = true;
    // The first rejection fails while the batch settles, and the second when the host retries it on
    // the resumed transport. The host suspends the connector after each.
    connector.reject_failures_left = 2;
    connector
        .acknowledge_results
        .push_back(Err(Report::new(IngestorError::Acknowledge {
            connector: "fake",
        })));
    let connector = DisturbedIngestor {
        fake: connector,
        suspension: SUSPENSION,
        hold: None,
    };
    let run = run_broker(connector, observations, sequential(SHORT)).await;
    // The acknowledgement, then the rejection: each is shown as it happens, before the suspension.
    assert_eq!(run.shown, millis([10, 10, 10, 20, 20]));
    let first_wait = SUSPENSION;
    let second_failure = first_wait + Duration::from_millis(10);
    let second_wait = second_failure + SUSPENSION;
    assert_eq!(
        run.shown_at,
        [
            Duration::ZERO,
            Duration::ZERO,
            first_wait,
            second_failure,
            second_wait,
        ],
        "each wait is shown again once the suspension before it has ended"
    );
    assert_eq!(run.elapsed, second_wait + Duration::from_millis(20));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_failed_service_of_a_pause_hold_waits_on_the_same_cadence() {
    let (mut fake, observations) = scripted();
    fake.failed_reads_left = 1;
    fake.replay_returned = true;
    fake.queued().push_back(FakeMessage::new(0, vec![0]));
    let (services, serviced) = watch::channel(Vec::new());
    let connector = DisturbedIngestor {
        fake,
        suspension: Duration::ZERO,
        hold: Some(Box::new(FailingHold { services })),
    };
    let mut host = FakeHost::running(observations.clone());
    host.paused_intakes = 4;
    let run = run_broker_on(
        host,
        connector,
        observations,
        sequential(SHORT).with_rate_limit_return(true),
    )
    .await;
    assert_eq!(
        run.shown,
        millis([10, 20, 40, 40, 40]),
        "a failed read and four failed pause-hold services share one retry cadence"
    );
    assert_eq!(run.elapsed, Duration::from_millis(150));
    assert_eq!(serviced.borrow().len(), 4);
}

/// Settles three deliveries one by one, whose acknowledgements answer `acknowledge_results` in
/// order and succeed after it, and returns what the batch leaves to retry and how often a delivery
/// cleared what was shown.
async fn settle_three_deliveries(
    acknowledge_results: VecDeque<IngestorResult<()>>,
) -> (BatchRetry<u64>, usize) {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut host = IngestorLoopHost::new(FakeHost::running(observations.clone()));
    let mut connector = empty_ingestor(observations.clone());
    connector.acknowledge_results = acknowledge_results;
    let messages = (0_u8..3)
        .map(|position| FakeMessage::new(position.into(), vec![position]))
        .collect();
    let batch = IndividualBatch::intake(
        &mut host,
        messages,
        Duration::from_secs(1),
        HeldTransport::Unattended,
    )
    .await;
    let settled = batch
        .settle(
            &mut connector,
            &mut host,
            settlement_of(PositionClass::BrokerRedelivered),
        )
        .await;
    let BatchDisposition::Retry(retry) = settled else {
        panic!("the delivery whose acknowledgement failed is retried");
    };
    let clears = observations.lock().transient_clears;
    (retry, clears)
}

#[nervix_primitives::test]
async fn a_batch_keeps_the_failure_it_is_retried_after_when_a_later_delivery_settles() {
    let (retry, clears) = settle_three_deliveries(VecDeque::from([Err(Report::new(
        IngestorError::Acknowledge { connector: "fake" },
    ))]))
    .await;
    assert!(retry.pending_rejection.is_none());
    let failure = retry
        .failure
        .assured("the failed acknowledgement is the failure the batch is retried after");
    assert_eq!(
        failure.current_context().to_string(),
        "failed to acknowledge fake ingestor positions"
    );
    assert_eq!(
        clears, 2,
        "the deliveries settled after it cleared what was shown, so the loop shows it again"
    );
}

#[nervix_primitives::test]
async fn a_batch_keeps_a_misconfiguration_when_a_later_delivery_fails_otherwise() {
    let (retry, clears) = settle_three_deliveries(VecDeque::from([
        Err(Report::new(IngestorError::Misconfigured {
            connector: "fake",
        })),
        Err(Report::new(IngestorError::Acknowledge {
            connector: "fake",
        })),
    ]))
    .await;
    let failure = retry
        .failure
        .assured("one of the failed acknowledgements is the failure the batch is retried after");
    assert_eq!(
        failure.current_context().outcome(),
        ConnectorOutcome::Misconfiguration
    );
    assert_eq!(clears, 1);
}

#[test]
fn a_misconfiguration_decides_the_wait_of_a_batch_whatever_else_failed() {
    let transient = resume_failure;
    let misconfigured = || Report::new(IngestorError::Misconfigured { connector: "fake" });
    for (first, second, expected) in [
        (
            transient(),
            misconfigured(),
            ConnectorOutcome::Misconfiguration,
        ),
        (
            misconfigured(),
            transient(),
            ConnectorOutcome::Misconfiguration,
        ),
        (transient(), transient(), ConnectorOutcome::Transient),
    ] {
        let mut retry = BatchRetry::<u64> {
            pending_rejection: None,
            pending_return: None,
            failure: None,
        };
        retry.keep_failure(first);
        retry.keep_failure(second);
        let kept = retry.failure.assured("a kept failure stays");
        assert_eq!(kept.current_context().outcome(), expected);
    }
}

/// Runs the paced loop over `connector` for a minute, which every beat and every wait of the tests
/// fits, and returns the failures it published.
async fn run_paced(
    connector: FakeIngestor,
    observations: Arc<Mutex<IngestorLoopObservations>>,
    cadence: BeatCadence,
) -> Vec<(ConnectorOutcome, Duration)> {
    run_paced_on(FakeHost::running(observations), connector, cadence).await
}

/// Runs the paced loop of `host` as [`run_paced`] does.
async fn run_paced_on(
    host: FakeHost,
    connector: FakeIngestor,
    cadence: BeatCadence,
) -> Vec<(ConnectorOutcome, Duration)> {
    let lifecycle = host.lifecycle.clone();
    let (shutdown_tx, shutdown) = watch::channel(false);
    let running = nervix_primitives::task::spawn(run_paced_ingestor(
        connector,
        host,
        cadence,
        NonZeroUsize::MIN,
        shutdown,
        IngestorRetryCadence::new(
            crate::runtime::reconnect_backoff::reconnect_policy(
                nervix_models::DataPlaneSettings::default(),
            ),
            nervix_connector::RetryBackoffSettings::default(),
        ),
    ));
    // The paused clock jumps between the beats and the waits.
    sleep(Duration::from_secs(60)).await;
    shutdown_tx.send_replace(true);
    running.await.assured("the paced loop ends without a panic");
    lifecycle.lock().transport_failures.clone()
}

fn transient(wait: u64) -> (ConnectorOutcome, Duration) {
    (ConnectorOutcome::Transient, Duration::from_millis(wait))
}

/// A drain waits for the rows an intake left in the open group before it failed. The paced loop
/// sends them on at once, whether a replay or a poll failed, and not at its next beat.
#[nervix_primitives::test(start_paused = true)]
async fn a_paced_loop_flushes_what_a_failed_intake_left_in_the_open_group() {
    let (mut connector, observations) = scripted();
    connector.polls = VecDeque::from([empty_poll()]);
    let mut host = FakeHost::running(observations.clone());
    host.failed_intakes =
        VecDeque::from([IngestorIntakeError::Dispatch, IngestorIntakeError::Dispatch]);
    let cadence = BeatCadence::every(Duration::from_secs(10), 1);
    let failures = run_paced_on(host, connector, cadence).await;
    assert!(
        failures.is_empty(),
        "a failed intake is no transport failure: {failures:?}"
    );
    let record = observations.lock();
    assert_eq!(
        record.reported_errors.len(),
        2,
        "the first turn's replay and its poll fail"
    );
    assert_eq!(
        record.flushes, 4,
        "the loop flushes before it resumes, after each failed intake and as it ends"
    );
}

/// A request loop has no flush cadence, so it sends on at once what a failed replay left in the open
/// group.
#[nervix_primitives::test]
async fn a_request_loop_flushes_what_a_failed_replay_left_in_the_open_group() {
    let (connector, observations) = scripted();
    let mut host = FakeHost::running(observations.clone());
    host.failed_intakes = VecDeque::from([IngestorIntakeError::Dispatch]);
    let (shutdown, shutdown_rx) = watch::channel(false);
    shutdown.send_replace(true);
    run_request_ingestor(connector, IngestorLoopHost::new(host), shutdown_rx).await;
    let record = observations.lock();
    assert_eq!(record.reported_errors.len(), 1);
    assert_eq!(record.flushes, 1);
}

/// A stop can end a replay after the payload's first rows reached the open group. The request loop
/// sends those on as well, and it ends without reporting a failure.
#[nervix_primitives::test]
async fn a_request_loop_flushes_what_a_replay_the_stop_ended_left_in_the_open_group() {
    let (connector, observations) = scripted();
    let mut host = FakeHost::running(observations.clone());
    host.failed_intakes = VecDeque::from([IngestorIntakeError::Stopped]);
    let (shutdown, shutdown_rx) = watch::channel(false);
    shutdown.send_replace(true);
    run_request_ingestor(connector, IngestorLoopHost::new(host), shutdown_rx).await;
    let record = observations.lock();
    assert!(
        record.reported_errors.is_empty(),
        "a stop is no failure: {:?}",
        record.reported_errors
    );
    assert_eq!(record.flushes, 1);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_paced_ingestor_reopens_on_the_reconnect_policy_until_a_poll_succeeds() {
    let (mut connector, observations) = scripted();
    connector.failure_loses_transport = true;
    connector.resume_results = VecDeque::from([
        Err(resume_failure()),
        Err(resume_failure()),
        Err(resume_failure()),
        Ok(IngestorResume::Ready),
        // The failed second poll loses the transport.
        Err(resume_failure()),
        Ok(IngestorResume::Ready),
    ]);
    connector.polls = VecDeque::from([
        empty_poll(),
        Err(Report::new(IngestorError::Read { connector: "fake" })),
        empty_poll(),
    ]);
    let cadence = BeatCadence::every(Duration::from_secs(10), 3);
    let failures = run_paced(connector, observations.clone(), cadence).await;
    assert_eq!(
        failures,
        [
            transient(250),
            transient(500),
            transient(1_000),
            // The first poll succeeded, so the cadence starts over.
            transient(250),
        ]
    );
    let record = observations.lock();
    assert_eq!(record.paced_polls.len(), 3);
    assert_eq!(
        record.poll_errors.len(),
        1,
        "only a failed poll is published as one, and it waits for the next beat"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_misconfigured_poll_starts_at_backoff_and_is_a_failure_of_the_cadence() {
    let (mut connector, observations) = scripted();
    connector.failure_loses_transport = true;
    connector.resume_results = VecDeque::from([
        Ok(IngestorResume::Ready),
        // The misconfigured poll loses the transport.
        Err(resume_failure()),
        Ok(IngestorResume::Ready),
    ]);
    connector.polls = VecDeque::from([
        Err(Report::new(IngestorError::Misconfigured {
            connector: "fake",
        })),
        empty_poll(),
    ]);
    let cadence = BeatCadence::every(Duration::from_secs(10), 2);
    let failures = run_paced(connector, observations.clone(), cadence).await;
    assert_eq!(
        failures,
        [
            (
                ConnectorOutcome::Misconfiguration,
                Duration::from_millis(250)
            ),
            transient(500),
        ],
        "the poll waits BACKOFF, and the failure after it has the grown wait"
    );
    let record = observations.lock();
    assert_eq!(record.paced_polls.len(), 2);
    assert!(
        record.poll_errors.is_empty(),
        "a misconfigured poll is shown with its wait, not as a failed poll"
    );
}
