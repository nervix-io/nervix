//! The broker and paced ingestor loops exercised through their host contract.
//!
//! Layer: test harness.
//! - **Owns.** Ingestor and host doubles and the ingestor-loop policy, acknowledgement, replay,
//!   quiesce, flush and configuration-refresh regressions they drive.
//! - **Depends on.** The production ingestor loops and the connector ingestor contract.
//! - **Must not know.** Broker drivers, registry validation or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::{
    collections::{BTreeMap, VecDeque},
    future,
};

use nervix_connector::{IngestorBatchAcknowledgementServices, IngestorError};
use nervix_connector_fake::{
    FakeIngestor, FakeMessage, IngestorObservations as IngestorLoopObservations, RecordedIntake,
};
use nervix_primitives::sync::{Notify, blocking::Mutex};

use super::*;
use crate::runtime::domain_clock::DomainClockWaitError;

enum TestAcknowledgementPlan {
    Outcome(IngestorAcknowledgementOutcome),
    Completion(nervix_primitives::sync::oneshot::Receiver<IngestorAcknowledgementOutcome>),
}

struct ImmediateAcknowledgement {
    plan: Option<TestAcknowledgementPlan>,
    observations: Arc<Mutex<IngestorLoopObservations>>,
}

#[async_trait]
impl IngestorBatchAcknowledgementServices for ImmediateAcknowledgement {
    async fn wait(&mut self, _timeout: Duration) -> IngestorAcknowledgementOutcome {
        self.observations.lock().ack_waits += 1;
        if let Some(plan) = self.plan.take() {
            return match plan {
                TestAcknowledgementPlan::Outcome(outcome) => outcome,
                TestAcknowledgementPlan::Completion(completion) => completion
                    .await
                    .assured("the check completes every admitted delivery"),
            };
        }
        self.observations
            .lock()
            .ack_outcomes
            .pop_front()
            .unwrap_or(IngestorAcknowledgementOutcome::Acknowledged)
    }
}

/// One transport settlement the loop recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RecordedSettlement {
    operation: IngestorSettlementOperation,
    outcome: IngestorSettlementOutcome,
}

/// The acknowledgement and connector lifecycle observations the loop recorded, in order.
#[derive(Default)]
pub(super) struct LifecycleObservations {
    acknowledgements: Vec<IngestorAcknowledgementOutcome>,
    settlements: Vec<RecordedSettlement>,
    pub(super) resumes: Vec<IngestorResumeOutcome>,
    suspends: Vec<IngestorSuspendCause>,
    pub(super) transport_failures: Vec<(ConnectorOutcome, Duration)>,
    /// When each of those failures was published, in the same order.
    pub(super) failures_published_at: Vec<Instant>,
}

#[derive(Default)]
struct ReadObservations {
    oversized: usize,
    reads: Vec<IngestorReadOutcome>,
    payloads: Vec<(usize, u64)>,
    polls: Vec<(IngestorReadOutcome, Duration)>,
}

pub(super) struct FakeHost {
    expected_oversized: usize,
    /// The test retains metric events independently of the fake driver's observations.
    read_observations: Arc<Mutex<ReadObservations>>,
    pub(super) lifecycle: Arc<Mutex<LifecycleObservations>>,
    refused_payload: Option<u8>,
    /// The payload whose intake the ingestor's stop meets while it waits for its allowance.
    stopped_payload: Option<u8>,
    allow_unconfirmed_stop: bool,
    acknowledgements: BTreeMap<u8, TestAcknowledgementPlan>,
    observations: Arc<Mutex<IngestorLoopObservations>>,
    suspend_intake: bool,
    wake_quiesce: bool,
    pub(super) quiesce_change: Option<Arc<Notify>>,
    wake_suspension: bool,
    active: bool,
    /// How many reads find the unit's allowance spent before it returns.
    pub(super) spent_reads: usize,
    /// How the next polls taken in and payloads replayed fail, in order.
    pub(super) failed_intakes: VecDeque<IngestorIntakeError>,
    /// The node whose handle the loop hands its connector, which records what the connector did
    /// through it.
    connector: nervix_connector_fake::FakeIngestorHost,
    /// The held memory the loop's read payloads count in, for a host that reports them.
    held_memory: Option<nervix_execution::HeldMemory>,
    /// For each batch taken in, its message count and what the node's line for ingest showed
    /// while the loop took it in.
    held_at_intake: Arc<Mutex<Vec<(usize, u64)>>>,
}

impl FakeHost {
    pub(super) fn running(observations: Arc<Mutex<IngestorLoopObservations>>) -> Self {
        Self {
            expected_oversized: 0,
            read_observations: Arc::new(Mutex::new(ReadObservations::default())),
            lifecycle: Arc::new(Mutex::new(LifecycleObservations::default())),
            refused_payload: None,
            stopped_payload: None,
            allow_unconfirmed_stop: false,
            acknowledgements: BTreeMap::new(),
            observations,
            suspend_intake: false,
            wake_quiesce: false,
            quiesce_change: None,
            wake_suspension: false,
            active: true,
            spent_reads: 0,
            failed_intakes: VecDeque::new(),
            connector: nervix_connector_fake::FakeIngestorHost::default(),
            held_memory: None,
            held_at_intake: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Fails the intake the test scripted to fail, as one whose first rows reached the open group.
    fn fail_scripted_intake(&mut self) -> IngestorIntakeResult<()> {
        match self.failed_intakes.pop_front() {
            Some(failure) => Err(Report::new(failure)),
            None => Ok(()),
        }
    }

    /// Record what the node's line for ingest shows as a batch of `messages` is taken in.
    fn observe_held_at_intake(&self, messages: usize) {
        let Some(memory) = &self.held_memory else {
            return;
        };
        let ingest = memory
            .report()
            .bytes_of(nervix_models::HeldMemoryHolder::Ingest)
            .assured("a report lists every kind of holder");
        self.held_at_intake.lock().push((messages, ingest));
    }
}

#[async_trait]
impl IngestorLoopServices for FakeHost {
    fn connector_host(&self) -> nervix_connector::IngestorHost {
        self.connector.host()
    }

    fn read_budget(&mut self, window: NonZeroUsize) -> IngestorReadBudget {
        let Some(remaining) = self.spent_reads.checked_sub(1) else {
            return IngestorReadBudget::Take(window);
        };
        self.spent_reads = remaining;
        IngestorReadBudget::WaitUntil(Instant::now() + Duration::from_secs(3_600))
    }

    fn record_read(&self, outcome: nervix_connector::IngestorReadOutcome) {
        self.read_observations.lock().reads.push(outcome);
    }
    fn record_read_payloads(&self, payloads: usize, bytes: u64) {
        self.read_observations
            .lock()
            .payloads
            .push((payloads, bytes));
    }

    fn hold_read_payloads(&self, bytes: u64) -> Option<nervix_execution::HeldBytes> {
        let memory = self.held_memory.as_ref()?;
        Some(
            memory
                .line(nervix_models::HeldMemoryHolder::Ingest)
                .hold(bytes),
        )
    }

    async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        _maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        self.observations
            .lock()
            .intake
            .push((RecordedIntake::Unacknowledged, messages.len()));
        self.observe_held_at_intake(messages.len());
        if self.stopped_payload.is_some_and(|stopped| {
            messages
                .first()
                .is_some_and(|message| message.payload == [stopped])
        }) {
            return Err(Report::new(IngestorIntakeError::Stopped));
        }
        Ok(())
    }

    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        _maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        self.observations
            .lock()
            .intake
            .push((RecordedIntake::Acknowledged, messages.len()));
        let plan = if self.acknowledgements.is_empty() {
            None
        } else {
            assert_eq!(messages.len(), 1, "each delivery has its own graph outcome");
            self.acknowledgements.remove(&messages[0].payload[0])
        };
        if self.refused_payload.is_some_and(|refused| {
            messages
                .first()
                .is_some_and(|message| message.payload == [refused])
        }) {
            return Err(Report::new(IngestorIntakeError::Dispatch));
        }
        if self.stopped_payload.is_some_and(|stopped| {
            messages
                .first()
                .is_some_and(|message| message.payload == [stopped])
        }) {
            return Err(Report::new(IngestorIntakeError::Stopped));
        }
        Ok(IngestorBatchAcknowledgement::new(
            ImmediateAcknowledgement {
                plan,
                observations: self.observations.clone(),
            },
        ))
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        self.observations.lock().flushes += 1;
        Ok(())
    }

    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        self.fail_scripted_intake()?;
        let mut observations = self.observations.lock();
        let Some(remaining) = observations.pending_replays.checked_sub(1) else {
            return Ok(false);
        };
        observations.pending_replays = remaining;
        observations.sequence.push("replay");
        Ok(true)
    }

    fn next_flush(&self) -> Option<Instant> {
        None
    }

    fn should_suspend_intake(&self) -> bool {
        self.suspend_intake
    }

    async fn wait_for_quiesce_change(&mut self) {
        if let Some(change) = self.quiesce_change.as_ref() {
            change.notified().await;
            self.observations.lock().quiesce_waits += 1;
            return;
        }
        if self.wake_quiesce {
            self.observations.lock().quiesce_waits += 1;
            return;
        }
        future::pending().await
    }

    async fn wait_until_not_suspended(&mut self) {
        if self.wake_suspension {
            self.observations.lock().suspension_waits += 1;
            return;
        }
        future::pending().await
    }

    async fn wait_until_active(&mut self) -> bool {
        self.active
    }

    fn mark_ready(&self) {
        self.observations.lock().ready += 1;
    }

    fn mark_unready(&self) {
        self.observations.lock().unready += 1;
    }

    fn record_transport_failure(&self, error: &Report<IngestorError>, retry_after: Duration) {
        let mut lifecycle = self.lifecycle.lock();
        lifecycle
            .transport_failures
            .push((error.current_context().outcome(), retry_after));
        lifecycle.failures_published_at.push(Instant::now());
    }
    fn clear_transient_error(&self) {
        self.observations.lock().transient_clears += 1;
    }
    fn report_error(&self, message: String) {
        self.observations.lock().reported_errors.push(message);
    }
    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        self.lifecycle.lock().acknowledgements.push(outcome.clone());
        if let IngestorAcknowledgementOutcome::Failed { reason } = outcome {
            self.observations
                .lock()
                .reported_errors
                .push(reason.clone());
        }
    }
    fn record_transport_settlement(
        &self,
        operation: IngestorSettlementOperation,
        outcome: IngestorSettlementOutcome,
        _elapsed: Duration,
    ) {
        self.lifecycle
            .lock()
            .settlements
            .push(RecordedSettlement { operation, outcome });
    }
    fn record_resume(&self, outcome: IngestorResumeOutcome) {
        self.lifecycle.lock().resumes.push(outcome);
    }
    fn record_suspend(&self, cause: IngestorSuspendCause) {
        self.lifecycle.lock().suspends.push(cause);
    }
    fn record_transport_redeliveries(&self, positions: usize) {
        panic!("a replayable test ingestor discarded {positions} positions after a reconnect");
    }
    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        assert_eq!(
            payloads.get(),
            self.expected_oversized,
            "the driver returns only its scripted oversized answer"
        );
        self.read_observations.lock().oversized += payloads.get();
    }
    fn record_unconfirmed_stop(&self, positions: usize) {
        assert!(
            self.allow_unconfirmed_stop,
            "a test ingestor stopped with {positions} positions waiting on their trees"
        );
        self.observations.lock().unconfirmed_stops.push(positions);
    }
}

#[async_trait]
impl PacedIngestorLoopServices for FakeHost {
    fn record_poll(&self, outcome: nervix_connector::IngestorReadOutcome, elapsed: Duration) {
        self.read_observations.lock().polls.push((outcome, elapsed));
    }

    async fn intake_poll(
        &mut self,
        poll: IngestorPoll,
        _intake_batch: NonZeroUsize,
    ) -> IngestorIntakeResult<PollIntake> {
        self.fail_scripted_intake()?;
        Ok(PollIntake {
            entered: !poll.answer.is_empty(),
            arriving: None,
        })
    }

    fn begin_poll(&mut self) -> bool {
        !self.suspend_intake
    }

    fn record_poll_error(&self, reason: String, hint: Option<nervix_connector::BackoffHint>) {
        let mut observations = self.observations.lock();
        observations.poll_errors.push(reason.clone());
        observations.poll_error_hints.push(hint);
        drop(observations);
        self.report_error(reason);
    }
}

/// The cadence a paced ingestor of a default node reopens its transport on.
fn paced_cadence() -> IngestorRetryCadence {
    cadence_of(crate::runtime::reconnect_backoff::reconnect_policy(
        nervix_models::DataPlaneSettings::default(),
    ))
}

/// The cadence of `policy` on a default node, which doubles each wait and adds no jitter.
pub(super) fn cadence_of(policy: nervix_connector::ParsedRetryPolicy) -> IngestorRetryCadence {
    IngestorRetryCadence::new(policy, nervix_connector::RetryBackoffSettings::default())
}

/// A settlement of the delivery tests, whose wait starts at one millisecond and ends at a second.
pub(super) fn settlement_of(position_class: PositionClass) -> BatchSettlement {
    let cadence = cadence_of(nervix_connector::ParsedRetryPolicy {
        backoff: Duration::from_millis(1),
        max_backoff: Duration::from_secs(1),
    });
    BatchSettlement {
        position_class,
        retry: cadence.wait(),
    }
}

fn replayable(acknowledgement: IngestorAckPolicy) -> BrokerIngestorPolicy {
    BrokerIngestorPolicy::new(
        acknowledgement,
        PositionClass::Replayable,
        nervix_models::DataPlaneSettings::default(),
    )
}

fn three_messages() -> VecDeque<FakeMessage> {
    (0..3)
        .map(|position| {
            FakeMessage::new(
                position,
                vec![u8::try_from(position).verified("the test positions are all below 256")],
            )
        })
        .collect()
}

async fn run_policy_with_refresh(
    policy: IngestorAckPolicy,
    resume_required: bool,
) -> Arc<Mutex<IngestorLoopObservations>> {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.queued().extend(three_messages());
    connector.resume_required = resume_required;
    connector.replays_pending_after_resume = 0;
    let host = IngestorLoopHost::new(FakeHost::running(observations.clone()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    run_ingestor_instance_with_retry(
        connector,
        host,
        replayable(policy),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    )
    .await;
    drop(shutdown_tx);
    observations
}

async fn run_policy(policy: IngestorAckPolicy) -> Arc<Mutex<IngestorLoopObservations>> {
    run_policy_with_refresh(policy, false).await
}

/// The loop counts the payloads it read in the node's line for ingest, as the node's own bytes,
/// from the read until their batch is settled, and gives them back once it is.
#[nervix_primitives::test]
async fn a_read_batch_counts_its_payloads_in_the_ingest_line_until_it_is_settled() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.queued().extend(three_messages());
    let memory = nervix_execution::HeldMemory::new();
    let mut services = FakeHost::running(observations.clone());
    services.held_memory = Some(memory.clone());
    let held_at_intake = services.held_at_intake.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(services),
        replayable(IngestorAckPolicy::None),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    )
    .await;
    drop(shutdown_tx);

    let intakes = held_at_intake.lock().clone();
    let mut taken = 0;
    for (messages, held) in intakes {
        // Every fixture payload is one byte long.
        let carried = u64::try_from(messages).assured("a test batch's message count fits in u64");
        assert_eq!(
            held, carried,
            "a batch's undecoded payloads count while the loop takes it in"
        );
        taken += messages;
    }
    assert_eq!(taken, 3, "the loop took in every message it read");
    let report = memory.report();
    assert_eq!(
        report.bytes_of(nervix_models::HeldMemoryHolder::Ingest),
        Some(0),
        "settled batches give their payloads back"
    );
    assert_eq!(report.total_bytes, 0);
}

fn retry_policy() -> nervix_connector::ParsedRetryPolicy {
    nervix_connector::ParsedRetryPolicy {
        backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(2),
    }
}

pub(super) fn empty_ingestor(observations: Arc<Mutex<IngestorLoopObservations>>) -> FakeIngestor {
    FakeIngestor::empty(observations)
}

struct FailedCadence;

/// A cadence with one beat, after which none is ever due.
pub(super) struct SingleOccurrenceCadence {
    pub(super) occurrence: Option<Timestamp>,
}

#[async_trait]
impl PacedIngestorCadence for SingleOccurrenceCadence {
    async fn next(
        &mut self,
        _cancellation: &CancellationToken,
    ) -> DomainClockWaitResult<Timestamp> {
        match self.occurrence.take() {
            Some(occurrence) => Ok(occurrence),
            None => std::future::pending().await,
        }
    }
}

#[nervix_primitives::test]
async fn runtime_report_chain_ingestor_lifecycle() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let mut connector = empty_ingestor(observations.clone());
    connector.stop_after_poll = Some(shutdown_tx);
    connector
        .suspend_results
        .push_back(Err(Report::new(std::io::Error::other(
            "could not pause the connection",
        ))
        .change_context(IngestorError::Suspend { connector: "fake" })));
    connector
        .close_results
        .push_back(Err(Report::new(std::io::Error::other(
            "could not finish the connection",
        ))
        .change_context(IngestorError::Close { connector: "fake" })));
    connector
        .polls
        .push_back(Err(Report::new(std::io::Error::other(
            "the connection refused the poll",
        ))
        .change_context(IngestorError::Read { connector: "fake" })));
    let mut host = FakeHost::running(observations.clone());
    host.suspend_intake = true;
    host.wake_suspension = true;
    let mut ready = true;
    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            &mut ready,
            &mut false,
            &mut shutdown,
            &mut paced_cadence(),
        )
        .await,
        PacedIngestorAction::Restart
    );
    host.suspend_intake = false;
    run_paced_ingestor(
        connector,
        host,
        SingleOccurrenceCadence {
            occurrence: Some(Timestamp::from_unix_nanos(1)),
        },
        NonZeroUsize::MIN,
        shutdown,
        paced_cadence(),
    )
    .await;

    let observations = observations.lock();
    assert_eq!(
        observations.poll_errors,
        ["failed to read from fake ingestor: the connection refused the poll"]
    );
    assert_eq!(
        observations.reported_errors,
        [
            "failed to suspend fake ingestor: could not pause the connection",
            "failed to read from fake ingestor: the connection refused the poll",
            "failed to close fake ingestor: could not finish the connection",
        ]
    );
}

/// A cadence whose beats fall every `interval` from the instant it was made, handed out up to
/// `beats` of them. Beat `n` is due at `n` intervals after the Unix epoch, and waiting for it is
/// cancel-safe: a dropped wait hands the same beat out again.
pub(super) struct BeatCadence {
    start: Instant,
    interval: Duration,
    next: u32,
    beats: u32,
}

impl BeatCadence {
    pub(super) fn every(interval: Duration, beats: u32) -> Self {
        Self {
            start: Instant::now(),
            interval,
            next: 0,
            beats,
        }
    }

    fn beat(&self, n: u32) -> Timestamp {
        let nanos = i64::try_from((self.interval * n).as_nanos())
            .assured("a test beat lies within a day of the epoch");
        Timestamp::from_unix_nanos(nanos)
    }
}

#[async_trait]
impl PacedIngestorCadence for BeatCadence {
    async fn next(
        &mut self,
        _cancellation: &CancellationToken,
    ) -> DomainClockWaitResult<Timestamp> {
        if self.next == self.beats {
            return std::future::pending().await;
        }
        let due = self.start + self.interval * self.next;
        sleep(due.saturating_duration_since(Instant::now())).await;
        let beat = self.beat(self.next);
        self.next += 1;
        Ok(beat)
    }
}

/// A failed poll whose answer asked the ingestor to wait `delay`, as a 429 states it.
fn slowed_down_poll(delay: Duration) -> nervix_connector::IngestorResult<IngestorPoll> {
    let hint =
        nervix_connector::BackoffHint::new(delay, nervix_connector::BackoffHintSource::RetryAfter)
            .assured("the test delay is positive");
    Err(Report::new(IngestorError::Read { connector: "fake" }).attach(hint))
}

pub(super) fn empty_poll() -> nervix_connector::IngestorResult<IngestorPoll> {
    Ok(IngestorPoll {
        answer: nervix_connector::IngestorPollAnswer::Messages(Vec::new()),
        undecodable: Vec::new(),
        dropped_header_values: 0,
        observed_at: Timestamp::from_unix_nanos(1),
    })
}

/// Runs the paced loop over `polls` on beats every ten seconds, `beats` of them, until the loop
/// has nothing left to wait for, and answers each poll's scheduled beat and how long after the
/// first beat it ran.
async fn paced_polls(
    polls: Vec<nervix_connector::IngestorResult<IngestorPoll>>,
    beats: u32,
) -> (
    Vec<(Timestamp, Duration)>,
    Vec<Option<nervix_connector::BackoffHint>>,
) {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.polls.extend(polls);
    let cadence = BeatCadence::every(Duration::from_secs(10), beats);
    let start = cadence.start;
    let host = FakeHost::running(observations.clone());
    let (shutdown_tx, shutdown) = watch::channel(false);
    let running = nervix_primitives::task::spawn(run_paced_ingestor(
        connector,
        host,
        cadence,
        NonZeroUsize::MIN,
        shutdown,
        paced_cadence(),
    ));
    // Every beat and every deferral has passed by then; the paused clock jumps between them.
    sleep(Duration::from_secs(10) * (beats + 10)).await;
    shutdown_tx.send_replace(true);
    running.await.assured("the paced loop ends without a panic");
    let observations = observations.lock();
    let polls = observations
        .paced_polls
        .iter()
        .map(|(scheduled_at, ran_at)| (*scheduled_at, ran_at.saturating_duration_since(start)))
        .collect();
    (polls, observations.poll_error_hints.clone())
}

#[nervix_primitives::test(start_paused = true)]
async fn a_poll_asked_to_slow_down_until_after_the_next_beat_runs_then_as_that_beats_poll() {
    let (polls, hints) = paced_polls(
        vec![
            slowed_down_poll(Duration::from_secs(15)),
            empty_poll(),
            empty_poll(),
        ],
        3,
    )
    .await;
    let beat = |seconds: i64| Timestamp::from_unix_nanos(seconds * 1_000_000_000);
    assert_eq!(
        polls,
        [
            (beat(0), Duration::ZERO),
            (beat(10), Duration::from_secs(15)),
            (beat(20), Duration::from_secs(20)),
        ],
        "the 10 s beat's poll waits for the instant 15 s after the first beat, keeping its beat, \
         and the 20 s beat runs as usual"
    );
    assert_eq!(
        hints,
        [nervix_connector::BackoffHint::new(
            Duration::from_secs(15),
            nervix_connector::BackoffHintSource::RetryAfter,
        )],
        "the failed poll publishes the hint it was asked to wait for"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_poll_asked_to_slow_down_past_the_beat_after_it_is_dropped_for_that_beat() {
    let (polls, _) = paced_polls(
        vec![
            slowed_down_poll(Duration::from_secs(3_600)),
            empty_poll(),
            empty_poll(),
        ],
        4,
    )
    .await;
    let beat = |seconds: i64| Timestamp::from_unix_nanos(seconds * 1_000_000_000);
    assert_eq!(
        polls,
        [
            (beat(0), Duration::ZERO),
            (beat(20), Duration::from_secs(20)),
            (beat(30), Duration::from_secs(30)),
        ],
        "an hour's hint defers by one beat and no more: the 10 s beat is dropped"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_hint_that_ends_before_the_next_beat_changes_nothing() {
    let (polls, _) = paced_polls(
        vec![
            slowed_down_poll(Duration::from_secs(5)),
            empty_poll(),
            empty_poll(),
        ],
        3,
    )
    .await;
    let beat = |seconds: i64| Timestamp::from_unix_nanos(seconds * 1_000_000_000);
    assert_eq!(
        polls,
        [
            (beat(0), Duration::ZERO),
            (beat(10), Duration::from_secs(10)),
            (beat(20), Duration::from_secs(20)),
        ]
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_failed_poll_without_a_hint_defers_nothing() {
    let (polls, hints) = paced_polls(
        vec![
            Err(Report::new(IngestorError::Read { connector: "fake" })),
            empty_poll(),
        ],
        2,
    )
    .await;
    let beat = |seconds: i64| Timestamp::from_unix_nanos(seconds * 1_000_000_000);
    assert_eq!(
        polls,
        [
            (beat(0), Duration::ZERO),
            (beat(10), Duration::from_secs(10))
        ]
    );
    assert_eq!(hints, [None]);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_shutdown_ends_a_deferred_polls_wait_at_once() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector
        .polls
        .extend([slowed_down_poll(Duration::from_secs(3_600)), empty_poll()]);
    let cadence = BeatCadence::every(Duration::from_secs(10), 3);
    let start = cadence.start;
    let host = FakeHost::running(observations.clone());
    let (shutdown_tx, shutdown) = watch::channel(false);
    let running = nervix_primitives::task::spawn(run_paced_ingestor(
        connector,
        host,
        cadence,
        NonZeroUsize::MIN,
        shutdown,
        paced_cadence(),
    ));
    // At 12 s the 10 s beat's poll is deferred: it waits for the hour the first poll's answer
    // asked for, or for the 20 s beat.
    sleep(Duration::from_secs(12)).await;
    shutdown_tx.send_replace(true);
    running.await.assured("the paced loop ends without a panic");
    assert_eq!(
        Instant::now().saturating_duration_since(start),
        Duration::from_secs(12),
        "the loop ends when the shutdown arrives, without waiting for a beat or for the hint"
    );
    let scheduled: Vec<Timestamp> = observations
        .lock()
        .paced_polls
        .iter()
        .map(|(scheduled_at, _)| *scheduled_at)
        .collect();
    assert_eq!(
        scheduled,
        [Timestamp::from_unix_nanos(0)],
        "the deferred poll never runs"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_quiesce_change_ends_a_deferred_polls_wait_at_once() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector
        .polls
        .extend([slowed_down_poll(Duration::from_secs(3_600)), empty_poll()]);
    let cadence = BeatCadence::every(Duration::from_secs(10), 3);
    let start = cadence.start;
    let quiesce_change = Arc::new(Notify::new());
    let mut host = FakeHost::running(observations.clone());
    host.quiesce_change = Some(quiesce_change.clone());
    let (shutdown_tx, shutdown) = watch::channel(false);
    let running = nervix_primitives::task::spawn(run_paced_ingestor(
        connector,
        host,
        cadence,
        NonZeroUsize::MIN,
        shutdown,
        paced_cadence(),
    ));
    // At 12 s the 10 s beat's poll is deferred. The change wakes only a wait that observes it now.
    sleep(Duration::from_secs(12)).await;
    quiesce_change.notify_waiters();
    sleep(Duration::from_millis(1)).await;
    assert_eq!(
        observations.lock().quiesce_waits,
        1,
        "the deferral's wait ends when the quiesce changes, not at the next beat"
    );
    sleep(Duration::from_secs(30)).await;
    shutdown_tx.send_replace(true);
    running.await.assured("the paced loop ends without a panic");
    let polls: Vec<(Timestamp, Duration)> = observations
        .lock()
        .paced_polls
        .iter()
        .map(|(scheduled_at, ran_at)| (*scheduled_at, ran_at.saturating_duration_since(start)))
        .collect();
    let beat = |seconds: i64| Timestamp::from_unix_nanos(seconds * 1_000_000_000);
    assert_eq!(
        polls,
        [
            (beat(0), Duration::ZERO),
            (beat(20), Duration::from_secs(20)),
        ],
        "the loop takes the quiesce change first, and then polls the next beat"
    );
}

/// A cadence that fails once its beats are handed out, as one whose domain clock stops does.
struct StoppingCadence {
    beats: BeatCadence,
}

#[async_trait]
impl PacedIngestorCadence for StoppingCadence {
    async fn next(&mut self, cancellation: &CancellationToken) -> DomainClockWaitResult<Timestamp> {
        if self.beats.next == self.beats.beats {
            return FailedCadence.next(cancellation).await;
        }
        self.beats.next(cancellation).await
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_cadence_that_fails_during_a_deferral_ends_the_loop_and_is_reported() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector
        .polls
        .extend([slowed_down_poll(Duration::from_secs(3_600)), empty_poll()]);
    let beats = BeatCadence::every(Duration::from_secs(10), 2);
    let start = beats.start;
    let (_shutdown_tx, shutdown) = watch::channel(false);
    run_paced_ingestor(
        connector,
        FakeHost::running(observations.clone()),
        StoppingCadence { beats },
        NonZeroUsize::MIN,
        shutdown,
        paced_cadence(),
    )
    .await;
    assert_eq!(
        Instant::now().saturating_duration_since(start),
        Duration::from_secs(10),
        "the loop ends when the cadence the deferral waits on fails, at the 10 s beat"
    );
    let observations = observations.lock();
    let scheduled: Vec<Timestamp> = observations
        .paced_polls
        .iter()
        .map(|(scheduled_at, _)| *scheduled_at)
        .collect();
    assert_eq!(scheduled, [Timestamp::from_unix_nanos(0)]);
    assert_eq!(
        observations.reported_errors.last().map(String::as_str),
        Some(
            "could not advance ingestor cadence: domain 'orders' clock became unavailable while \
             waiting for a logical deadline: domain 'orders' clock generation 3 is stopped"
        )
    );
    assert_eq!(observations.closes, 1);
}

#[async_trait]
impl PacedIngestorCadence for FailedCadence {
    async fn next(
        &mut self,
        _cancellation: &CancellationToken,
    ) -> DomainClockWaitResult<Timestamp> {
        let domain = domain("orders");
        Err(Report::new(DomainClockAccessError::Stopped {
            domain: domain.clone(),
            generation: 3,
        })
        .change_context(DomainClockWaitError::Clock { domain }))
    }
}

#[nervix_primitives::test]
async fn runtime_report_chain_ingestor_cadence() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let connector = empty_ingestor(observations.clone());
    let host = FakeHost::running(observations.clone());
    let (_shutdown_tx, shutdown) = watch::channel(false);

    run_paced_ingestor(
        connector,
        host,
        FailedCadence,
        NonZeroUsize::MIN,
        shutdown,
        paced_cadence(),
    )
    .await;

    let observations = observations.lock();
    assert_eq!(
        observations.reported_errors,
        [
            "could not advance ingestor cadence: domain 'orders' clock became unavailable while \
             waiting for a logical deadline: domain 'orders' clock generation 3 is stopped"
        ]
    );
    assert_eq!(observations.closes, 1);
    assert_eq!(observations.unready, 1);
}

#[nervix_primitives::test]
async fn runtime_report_chain_ingestor_resume() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector
        .resume_results
        .push_back(Err(Report::new(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "broker refused the connection",
        ))
        .change_context(IngestorError::Resume { connector: "fake" })));
    let mut host = FakeHost::running(observations.clone());
    host.wake_quiesce = true;
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut ready = false;

    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            &mut ready,
            &mut false,
            &mut shutdown,
            &mut paced_cadence(),
        )
        .await,
        PacedIngestorAction::Restart
    );
    assert_eq!(
        host.lifecycle.lock().transport_failures,
        [(ConnectorOutcome::Transient, Duration::from_millis(250))],
        "a paced ingestor reopens its transport on the node's reconnect policy"
    );
    let observations = observations.lock();
    assert!(observations.poll_errors.is_empty());
    assert_eq!(
        observations.reported_errors,
        ["failed to resume fake ingestor: broker refused the connection"]
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_paced_resume_refusal_grows_from_backoff_and_clears_when_ready() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector
        .resume_results
        .push_back(Err(Report::new(IngestorError::Misconfigured {
            connector: "fake",
        })));
    connector
        .resume_results
        .push_back(Err(Report::new(IngestorError::Misconfigured {
            connector: "fake",
        })));
    let mut host = FakeHost::running(observations.clone());
    let connector_host = host.connector_host();
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut ready = false;
    let mut failed_poll = false;
    let mut retry = cadence_of(nervix_connector::ParsedRetryPolicy {
        backoff: Duration::from_millis(5),
        max_backoff: Duration::from_secs(1),
    });
    let expected_wait = Duration::from_millis(5);
    let started_at = Instant::now();
    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &connector_host,
            &mut ready,
            &mut failed_poll,
            &mut shutdown,
            &mut retry,
        )
        .await,
        PacedIngestorAction::Restart
    );
    assert!(!ready);
    assert_eq!(started_at.elapsed(), expected_wait);
    assert_eq!(
        host.lifecycle.lock().transport_failures,
        [(ConnectorOutcome::Misconfiguration, expected_wait)]
    );
    assert_eq!(
        host.lifecycle.lock().resumes,
        [IngestorResumeOutcome::Misconfigured]
    );
    assert_eq!(observations.lock().transient_clears, 0);
    let second_started_at = Instant::now();
    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &connector_host,
            &mut ready,
            &mut failed_poll,
            &mut shutdown,
            &mut retry,
        )
        .await,
        PacedIngestorAction::Restart
    );
    assert!(!ready);
    assert_eq!(second_started_at.elapsed(), Duration::from_millis(10));
    assert_eq!(
        host.lifecycle.lock().transport_failures,
        [
            (ConnectorOutcome::Misconfiguration, expected_wait),
            (
                ConnectorOutcome::Misconfiguration,
                Duration::from_millis(10)
            ),
        ]
    );
    assert_eq!(observations.lock().transient_clears, 0);
    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &connector_host,
            &mut ready,
            &mut failed_poll,
            &mut shutdown,
            &mut retry,
        )
        .await,
        PacedIngestorAction::Poll
    );
    assert!(ready);
    assert_eq!(observations.lock().transient_clears, 1);
    assert_eq!(
        retry.wait().after_failed_batch(),
        Duration::from_millis(20),
        "a successful connection alone does not reset the retry cadence"
    );
}

/// An ingestor names the entity it reads, with what refused or interrupted its lookup. Any other
/// failure reads as its most specific cause.
#[test]
fn an_ingestor_names_the_entity_its_lookup_failed_for_and_what_failed_it() {
    use nervix_connector::{HostServiceError, MissingExternalEntity};

    let resuming = |verification: EntityVerificationError| {
        Report::new(HostServiceError::DnsNotInstalled)
            .change_context(verification)
            .change_context(IngestorError::Resume { connector: "fake" })
    };
    let missing = MissingExternalEntity {
        kind: "topic",
        name: "orders".to_owned(),
    };
    let MissingExternalEntity { kind, name } = missing.clone();
    for (verification, described) in [
        (
            EntityVerificationError::Missing(missing),
            "topic 'orders' does not exist",
        ),
        (
            EntityVerificationError::Refused {
                kind,
                name: name.clone(),
            },
            "access to topic 'orders' was refused: the node DNS resolver is not installed",
        ),
        (
            EntityVerificationError::Unavailable { kind, name },
            "could not verify topic 'orders': the node DNS resolver is not installed",
        ),
    ] {
        assert_eq!(ingestor_failure_reason(&resuming(verification)), described);
    }
    let unresolved = Report::new(HostServiceError::DnsNotInstalled)
        .change_context(IngestorError::Resume { connector: "fake" });
    assert_eq!(
        ingestor_failure_reason(&unresolved),
        "the node DNS resolver is not installed"
    );
}

#[nervix_primitives::test]
async fn a_paced_ingestor_waits_for_its_topic_before_it_can_poll() {
    use nervix_connector_fake::{ProvisionedTopic, ProvisionedTopicState};

    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let topic = ProvisionedTopic::new("orders".to_owned(), ProvisionedTopicState::Missing);
    let mut connector = empty_ingestor(observations.clone()).with_provisioned_topic(topic.clone());
    let mut host = FakeHost::running(observations.clone());
    host.wake_quiesce = true;
    let connector_host = host.connector_host();
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut ready = false;
    let mut failed_poll = false;
    let mut retry = cadence_of(nervix_connector::ParsedRetryPolicy {
        backoff: Duration::from_millis(5),
        max_backoff: Duration::from_secs(1),
    });

    let refused = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &connector_host,
        &mut ready,
        &mut failed_poll,
        &mut shutdown,
        &mut retry,
    )
    .await;
    assert_eq!(refused, PacedIngestorAction::Restart);
    assert!(!ready);
    assert_eq!(topic.attempts().checks, 1);
    assert_eq!(
        host.lifecycle.lock().resumes,
        [IngestorResumeOutcome::Misconfigured]
    );
    assert!(
        observations
            .lock()
            .reported_errors
            .iter()
            .any(|error| error.contains("topic 'orders' does not exist"))
    );

    topic.set_state(ProvisionedTopicState::Unreachable);
    let interrupted = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &connector_host,
        &mut ready,
        &mut failed_poll,
        &mut shutdown,
        &mut retry,
    )
    .await;
    assert_eq!(interrupted, PacedIngestorAction::Restart);
    assert!(!ready);
    assert_eq!(
        host.lifecycle.lock().transport_failures,
        [
            (ConnectorOutcome::Misconfiguration, Duration::from_millis(5)),
            // The refusal counted as a failure, so the wait after the next one has grown.
            (ConnectorOutcome::Transient, Duration::from_millis(10)),
        ]
    );
    assert!(
        observations
            .lock()
            .reported_errors
            .iter()
            .any(|error| error.contains("could not verify topic 'orders'"))
    );

    topic.set_state(ProvisionedTopicState::Refused);
    let denied = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &connector_host,
        &mut ready,
        &mut failed_poll,
        &mut shutdown,
        &mut retry,
    )
    .await;
    assert_eq!(denied, PacedIngestorAction::Restart);
    assert!(!ready);
    assert_eq!(
        host.lifecycle.lock().transport_failures.last(),
        Some(&(
            ConnectorOutcome::Misconfiguration,
            Duration::from_millis(20)
        ))
    );
    assert!(
        observations
            .lock()
            .reported_errors
            .iter()
            .any(|error| error.contains("access to topic 'orders' was refused"))
    );

    topic.set_state(ProvisionedTopicState::Available);
    let recovered = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &connector_host,
        &mut ready,
        &mut failed_poll,
        &mut shutdown,
        &mut retry,
    )
    .await;
    assert_eq!(recovered, PacedIngestorAction::Poll);
    assert!(ready);
    assert_eq!(topic.attempts().checks, 4);
    assert_eq!(observations.lock().transient_clears, 1);
}

#[nervix_primitives::test]
async fn ingestor_loop_replays_a_buffer_released_during_resume_before_polling() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.queued().extend(three_messages());
    connector.resume_required = false;
    connector.replays_pending_after_resume = 2;
    let host = IngestorLoopHost::new(FakeHost::running(observations.clone()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    run_ingestor_instance_with_retry(
        connector,
        host,
        replayable(IngestorAckPolicy::None),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    )
    .await;
    drop(shutdown_tx);

    let observations = observations.lock();
    assert_eq!(
        observations.sequence,
        vec![
            "resume",
            "replay",
            "replay",
            "next_batch",
            "next_batch",
            "next_batch",
            "next_batch",
        ]
    );
    assert_eq!(observations.pending_replays, 0);
}

#[nervix_primitives::test]
async fn ingestor_shutdown_cancels_pending_resume_and_closes_the_ingestor() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let started = Arc::new(Notify::new());
    let mut connector = empty_ingestor(observations.clone());
    connector.resume_gate = Some(started.clone());
    let host = IngestorLoopHost::new(FakeHost::running(observations.clone()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let running = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
        connector,
        host,
        replayable(IngestorAckPolicy::None),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    ));
    started.notified().await;
    shutdown_tx.send_replace(true);
    nervix_primitives::time::timeout(Duration::from_secs(10), running)
        .await
        .assured("shutdown cancels the pending resume through the ingestor-loop select")
        .assured("the ingestor loop exits without a task panic");
    assert_eq!(observations.lock().closes, 1);
}

#[nervix_primitives::test]
async fn ingestor_quiesce_change_cancels_pending_resume_before_retrying() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let started = Arc::new(Notify::new());
    let changed = Arc::new(Notify::new());
    let mut connector = empty_ingestor(observations.clone());
    connector.resume_gate = Some(started.clone());
    let mut fake_host = FakeHost::running(observations.clone());
    fake_host.quiesce_change = Some(changed.clone());
    let host = IngestorLoopHost::new(fake_host);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let running = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
        connector,
        host,
        replayable(IngestorAckPolicy::None),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    ));
    started.notified().await;
    changed.notify_one();
    nervix_primitives::time::timeout(Duration::from_secs(10), started.notified())
        .await
        .assured("the quiesce notification interrupts resume so the loop retries it");
    shutdown_tx.send_replace(true);
    nervix_primitives::time::timeout(Duration::from_secs(10), running)
        .await
        .assured("shutdown cancels the retried resume through the ingestor-loop select")
        .assured("the ingestor loop exits without a task panic");
    let observations = observations.lock();
    assert_eq!(observations.resumes, 2);
    assert_eq!(observations.quiesce_waits, 1);
    assert_eq!(observations.closes, 1);
}

#[nervix_primitives::test]
async fn request_ingestor_loop_replays_retained_requests_and_closes_the_ingestor_at_shutdown() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    observations.lock().pending_replays = 2;
    let connector = empty_ingestor(observations.clone());
    let host = IngestorLoopHost::new(FakeHost::running(observations.clone()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    shutdown_tx.send_replace(true);

    run_request_ingestor(connector, host, shutdown_rx).await;

    // Requests dispatch on the request path, so the loop never reads from the ingestor: it only
    // replays what the buffer retained before it observes the shutdown.
    let observations = observations.lock();
    assert_eq!(observations.sequence, vec!["replay", "replay"]);
    assert_eq!(observations.pending_replays, 0);
    assert!(observations.requests.is_empty());
    assert_eq!(observations.resumes, 0);
    assert_eq!(observations.closes, 1);
    assert_eq!(observations.unready, 1);
}

#[nervix_primitives::test]
async fn paced_ingestor_preparation_suspends_a_ready_ingestor_until_quiesce_releases() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    let mut host = FakeHost::running(observations.clone());
    host.suspend_intake = true;
    host.wake_suspension = true;
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut ready = true;

    let action = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &nervix_connector_fake::FakeIngestorHost::default().host(),
        &mut ready,
        &mut false,
        &mut shutdown,
        &mut paced_cadence(),
    )
    .await;

    assert_eq!(action, PacedIngestorAction::Restart);
    assert!(!ready);
    let observations = observations.lock();
    assert_eq!(observations.flushes, 1);
    assert_eq!(observations.suspends, 1);
    assert_eq!(observations.suspension_waits, 1);
    assert_eq!(observations.unready, 1);
}

#[nervix_primitives::test]
async fn paced_ingestor_preparation_retries_resume_until_the_ingestor_is_ready() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    // Nothing announces what the first resume waits for, so the quiesce change ends its wait.
    connector.resume_results = VecDeque::from([
        Ok(IngestorResume::Waiting {
            until: HostAnnouncement::new(std::future::pending()),
        }),
        Err(Report::new(IngestorError::Resume { connector: "fake" })),
        Ok(IngestorResume::Ready),
    ]);
    let mut host = FakeHost::running(observations.clone());
    host.wake_quiesce = true;
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut ready = false;

    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            &mut ready,
            &mut false,
            &mut shutdown,
            &mut paced_cadence(),
        )
        .await,
        PacedIngestorAction::Restart
    );
    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            &mut ready,
            &mut false,
            &mut shutdown,
            &mut paced_cadence(),
        )
        .await,
        PacedIngestorAction::Restart
    );
    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            &mut ready,
            &mut false,
            &mut shutdown,
            &mut paced_cadence(),
        )
        .await,
        PacedIngestorAction::Poll
    );

    assert!(ready);
    let observations = observations.lock();
    assert_eq!(observations.resumes, 3);
    assert_eq!(observations.flushes, 3);
    assert_eq!(observations.quiesce_waits, 2);
    assert_eq!(observations.ready, 1);
    assert_eq!(observations.unready, 2);
    assert_eq!(observations.transient_clears, 1);
    assert!(observations.poll_errors.is_empty());
    assert_eq!(observations.reported_errors.len(), 1);
}

/// A paced resume that waits for what its host announces prepares the ingestor again once the
/// announcement arrives, and an hour passing prepares nothing: the wait carries no timer.
#[nervix_primitives::test(start_paused = true)]
async fn a_waiting_paced_resume_is_prepared_again_only_once_its_announcement_arrives() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    let (announce, announcement) = nervix_primitives::sync::oneshot::channel::<()>();
    connector.resume_results = VecDeque::from([Ok(IngestorResume::Waiting {
        until: HostAnnouncement::new(async move {
            announcement
                .await
                .assured("the test announces before it drops the announcement's sender");
        }),
    })]);
    let mut host = FakeHost::running(observations.clone());
    let connector_host = host.connector_host();
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    // An ingestor that is not ready is resumed before it polls.
    let mut ready = false;
    let mut failed_poll = false;
    let mut retry = paced_cadence();

    let action = {
        let mut preparing = std::pin::pin!(prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &connector_host,
            &mut ready,
            &mut failed_poll,
            &mut shutdown,
            &mut retry,
        ));
        assert!(
            nervix_primitives::time::timeout(Duration::from_secs(3600), preparing.as_mut())
                .await
                .is_err(),
            "nothing but the announcement ends a paced resume's wait"
        );
        announce
            .send(())
            .assured("the waiting preparation keeps the announcement until it arrives");
        preparing.await
    };

    assert_eq!(action, PacedIngestorAction::Restart);
    assert!(!ready);
    assert_eq!(
        host.lifecycle.lock().resumes,
        [IngestorResumeOutcome::Waiting]
    );
    assert!(host.lifecycle.lock().transport_failures.is_empty());
    assert_eq!(observations.lock().unready, 1);
}

#[nervix_primitives::test]
async fn paced_ingestor_preparation_stops_when_the_host_is_inactive() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    let mut host = FakeHost::running(observations.clone());
    host.active = false;
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut ready = false;

    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            &mut ready,
            &mut false,
            &mut shutdown,
            &mut paced_cadence(),
        )
        .await,
        PacedIngestorAction::Stop
    );
    assert_eq!(observations.lock().resumes, 0);
}

#[nervix_primitives::test]
async fn paced_ingestor_preparation_stops_suspended_intake_after_shutdown_closes() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    let mut host = FakeHost::running(observations.clone());
    host.suspend_intake = true;
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    drop(shutdown_tx);
    let mut ready = false;

    assert_eq!(
        prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            &mut ready,
            &mut false,
            &mut shutdown,
            &mut paced_cadence(),
        )
        .await,
        PacedIngestorAction::Stop
    );
    assert_eq!(observations.lock().flushes, 1);
}

#[nervix_primitives::test]
async fn ingestor_loop_accepts_no_ack_messages_one_at_a_time() {
    let observations = run_policy(IngestorAckPolicy::None).await;
    let observations = observations.lock();
    assert_eq!(
        observations.intake,
        vec![(RecordedIntake::Unacknowledged, 1); 3]
    );
    assert_eq!(observations.acknowledged, vec![vec![0], vec![1], vec![2]]);
    assert_eq!(observations.ack_waits, 0);
    assert!(observations.rejected.is_empty());
}

/// Runs `policy` over three queued messages for a host whose intake of the second meets the
/// ingestor's stop while it waits for its `RATE LIMIT` allowance.
async fn run_policy_stopped_at_the_second_intake(
    policy: BrokerIngestorPolicy,
) -> Arc<Mutex<IngestorLoopObservations>> {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.queued().extend(three_messages());
    let mut services = FakeHost::running(observations.clone());
    services.stopped_payload = Some(1);
    services.allow_unconfirmed_stop = true;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(services),
        policy,
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    )
    .await;
    drop(shutdown_tx);
    observations
}

/// The host reports the batch as left unconfirmed, for its transport to present again, except on a
/// transport that keeps no position and so presents nothing again.
#[nervix_primitives::test]
async fn a_stop_during_an_intake_hold_leaves_the_batch_unconfirmed_and_ends_the_loop() {
    let sequential = IngestorAckPolicy::Sequential {
        timeout: Duration::from_secs(1),
        retry: retry_policy(),
    };
    let settings = nervix_models::DataPlaneSettings::default();
    let without_positions =
        BrokerIngestorPolicy::new(IngestorAckPolicy::None, PositionClass::None, settings);
    for (policy, unconfirmed) in [
        (replayable(IngestorAckPolicy::None), vec![1]),
        (replayable(sequential), vec![1]),
        (without_positions, Vec::new()),
    ] {
        let observations = run_policy_stopped_at_the_second_intake(policy).await;
        let observations = observations.lock();
        assert_eq!(
            observations.intake.len(),
            2,
            "the loop read nothing after the stop"
        );
        assert_eq!(observations.acknowledged, vec![vec![0]]);
        assert!(
            observations.rejected.is_empty(),
            "a stop rejects nothing on the transport"
        );
        assert_eq!(observations.unconfirmed_stops, unconfirmed);
        assert!(
            observations.reported_errors.is_empty(),
            "a stop is no failure to report: {:?}",
            observations.reported_errors
        );
    }
}

#[nervix_primitives::test]
async fn ingestor_loop_waits_and_commits_each_sequential_ack() {
    let observations = run_policy(IngestorAckPolicy::Sequential {
        timeout: Duration::from_secs(1),
        retry: retry_policy(),
    })
    .await;
    let observations = observations.lock();
    assert_eq!(
        observations.intake,
        vec![(RecordedIntake::Acknowledged, 1); 3]
    );
    assert_eq!(observations.acknowledged, vec![vec![0], vec![1], vec![2]]);
    assert_eq!(observations.ack_waits, 3);
    assert!(observations.rejected.is_empty());
}

#[nervix_primitives::test]
async fn failed_rewind_cannot_commit_past_an_unacknowledged_kafka_position() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    observations.lock().ack_outcomes = VecDeque::from([
        IngestorAcknowledgementOutcome::Failed {
            reason: "relay owner crashed".to_string(),
        },
        IngestorAcknowledgementOutcome::Acknowledged,
        IngestorAcknowledgementOutcome::Acknowledged,
    ]);
    let mut connector = empty_ingestor(observations.clone());
    connector
        .queued()
        .extend(three_messages().into_iter().take(2));
    connector.reject_failures_left = 2;
    connector.replay_rejected = true;
    let host = IngestorLoopHost::new(FakeHost::running(observations.clone()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let policy = IngestorAckPolicy::Sequential {
        timeout: Duration::from_secs(1),
        retry: retry_policy(),
    };
    run_ingestor_instance_with_retry(
        connector,
        host,
        replayable(policy),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    )
    .await;
    drop(shutdown_tx);

    let observations = observations.lock();
    assert_eq!(observations.rejected, vec![vec![0], vec![0], vec![0]]);
    assert_eq!(observations.acknowledged, vec![vec![0], vec![1]]);
    assert_eq!(observations.suspends, 2);
    assert_eq!(observations.resumes, 3);
}

#[nervix_primitives::test]
async fn ingestor_loop_commits_one_parallel_ack_batch() {
    let observations = run_policy(IngestorAckPolicy::Parallel {
        max_in_flight: NonZeroUsize::new(3).verified("three is a nonzero ingestor batch bound"),
        batch_timeout: Duration::from_millis(10),
        timeout: Duration::from_secs(1),
        retry: retry_policy(),
    })
    .await;
    let observations = observations.lock();
    assert_eq!(observations.intake, vec![(RecordedIntake::Acknowledged, 3)]);
    assert_eq!(observations.acknowledged, vec![vec![0, 1, 2]]);
    assert_eq!(observations.ack_waits, 1);
    assert_eq!(observations.requests[0].max_messages.get(), 3);
    assert_eq!(
        observations.requests[0].batch_timeout,
        Some(Duration::from_millis(10))
    );
    assert!(observations.rejected.is_empty());
}

#[nervix_primitives::test]
async fn ingestor_loop_resumes_after_connector_configuration_changes() {
    let observations = run_policy_with_refresh(IngestorAckPolicy::None, true).await;
    let observations = observations.lock();
    assert_eq!(observations.resumes, 2);
    assert_eq!(observations.ready, 2);
    assert_eq!(observations.unready, 2);
    assert_eq!(observations.intake.len(), 3);
    assert_eq!(observations.acknowledged, vec![vec![0], vec![1], vec![2]]);
}

#[nervix_primitives::test]
async fn individual_settlement_confirms_successes_and_requeues_only_the_failed_delivery() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut services = FakeHost::running(observations.clone());
    services.acknowledgements = BTreeMap::from([
        (
            0,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
        (
            1,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Failed {
                reason: "refused".into(),
            }),
        ),
        (
            2,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
    ]);
    let mut host = IngestorLoopHost::new(services);
    let mut connector = empty_ingestor(observations.clone());
    let batch = IndividualBatch::intake(
        &mut host,
        three_messages().into(),
        Duration::from_secs(1),
        None,
    )
    .await;
    let result = batch
        .settle(
            &mut connector,
            &mut host,
            settlement_of(PositionClass::BrokerRedelivered),
        )
        .await;
    assert!(matches!(
        result,
        BatchDisposition::Retry(BatchRetry {
            pending_rejection: None,
            ..
        })
    ));
    let record = observations.lock();
    let mut confirmed = record.acknowledged.clone();
    confirmed.sort();
    assert_eq!(confirmed, vec![vec![0], vec![2]]);
    assert_eq!(record.rejected, vec![vec![1]]);
    assert_eq!(record.intake, vec![(RecordedIntake::Acknowledged, 1); 3]);
}

#[nervix_primitives::test]
async fn individual_settlement_retains_each_unsettled_position_once_after_a_transport_failure() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut services = FakeHost::running(observations.clone());
    services.acknowledgements = BTreeMap::from([
        (
            0,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
        (
            1,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Failed {
                reason: "refused".into(),
            }),
        ),
        (
            2,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
    ]);
    let mut host = IngestorLoopHost::new(services);
    let mut connector = empty_ingestor(observations.clone());
    connector.reject_failures_left = 1;
    let batch = IndividualBatch::intake(
        &mut host,
        three_messages().into(),
        Duration::from_secs(1),
        None,
    )
    .await;
    let result = batch
        .settle(
            &mut connector,
            &mut host,
            settlement_of(PositionClass::BrokerRedelivered),
        )
        .await;
    let BatchDisposition::Retry(BatchRetry {
        pending_rejection: Some(mut retained),
        ..
    }) = result
    else {
        panic!("the failed rejection retains the unsettled positions for recovery");
    };
    let record = observations.lock();
    assert_eq!(record.rejected, vec![vec![1]]);
    assert!(retained.contains(&1));
    retained.extend(record.acknowledged.iter().flatten());
    retained.sort();
    assert_eq!(
        retained,
        [0, 1, 2],
        "confirmed and retained positions partition the original batch"
    );
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_individual_settlement_preserves_every_delivery_until_its_own_graph_outcome() {
    nervix_model_harness::shuttle::check_interleavings(|| {
        shuttle::future::block_on(async {
            let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
            let mut services = FakeHost::running(observations.clone());
            let mut completions = Vec::new();
            for id in 0..3u8 {
                let (sender, receiver) = nervix_primitives::sync::oneshot::channel();
                services
                    .acknowledgements
                    .insert(id, TestAcknowledgementPlan::Completion(receiver));
                completions.push(nervix_primitives::task::spawn(async move {
                    let outcome = if id == 1 {
                        IngestorAcknowledgementOutcome::Failed {
                            reason: "refused".into(),
                        }
                    } else {
                        IngestorAcknowledgementOutcome::Acknowledged
                    };
                    assert!(
                        sender.send(outcome).is_ok(),
                        "a sibling outcome cannot cancel this delivery's graph wait"
                    );
                }));
            }
            let mut host = IngestorLoopHost::new(services);
            let mut connector = empty_ingestor(observations.clone());
            let batch = IndividualBatch::intake(
                &mut host,
                three_messages().into(),
                Duration::from_secs(3_600),
                None,
            )
            .await;
            let result = batch
                .settle(
                    &mut connector,
                    &mut host,
                    settlement_of(PositionClass::BrokerRedelivered),
                )
                .await;
            assert!(matches!(
                result,
                BatchDisposition::Retry(BatchRetry {
                    pending_rejection: None,
                    ..
                })
            ));
            for completion in completions {
                completion
                    .await
                    .assured("a panicking modeled completion fails the check");
            }
            let record = observations.lock();
            let mut confirmed = record.acknowledged.clone();
            confirmed.sort();
            assert_eq!(confirmed, [vec![0], vec![2]]);
            assert_eq!(record.rejected, [vec![1]]);
        });
    });
}

#[nervix_primitives::test]
async fn individual_settlement_confirms_ready_siblings_while_one_graph_wait_remains_pending() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let (sender, receiver) = nervix_primitives::sync::oneshot::channel();
    let mut services = FakeHost::running(observations.clone());
    services.acknowledgements = BTreeMap::from([
        (
            0,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
        (1, TestAcknowledgementPlan::Completion(receiver)),
        (
            2,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
    ]);
    let completion = nervix_primitives::task::spawn({
        let observations = observations.clone();
        async move {
            nervix_primitives::time::timeout(Duration::from_secs(10), async {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    if observations.lock().acknowledged.len() == 2 {
                        break;
                    }
                    sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .assured("ready siblings confirm before the pending graph responds");
            assert!(
                sender
                    .send(IngestorAcknowledgementOutcome::Failed {
                        reason: "refused".into(),
                    })
                    .is_ok()
            );
        }
    });
    let mut host = IngestorLoopHost::new(services);
    let mut connector = empty_ingestor(observations.clone());
    let batch = IndividualBatch::intake(
        &mut host,
        three_messages().into(),
        Duration::from_secs(30),
        None,
    )
    .await;
    let result = batch
        .settle(
            &mut connector,
            &mut host,
            settlement_of(PositionClass::BrokerRedelivered),
        )
        .await;
    assert!(matches!(
        result,
        BatchDisposition::Retry(BatchRetry {
            pending_rejection: None,
            ..
        })
    ));
    completion
        .await
        .assured("the completion task's assertion passes");
    assert_eq!(observations.lock().rejected, [vec![1]]);
}

async fn individual_transport_recovery_keeps_admitted_graph_work() {
    let rejection = Arc::new(Notify::new());
    let observations = Arc::new(Mutex::new(IngestorLoopObservations {
        rejection_notice: Some(rejection.clone()),
        ..IngestorLoopObservations::default()
    }));
    let (sender, receiver) = nervix_primitives::sync::oneshot::channel();
    let mut services = FakeHost::running(observations.clone());
    services.acknowledgements = BTreeMap::from([
        (
            0,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
        (
            1,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Failed {
                reason: "refused".into(),
            }),
        ),
        (2, TestAcknowledgementPlan::Completion(receiver)),
    ]);
    let completion = nervix_primitives::task::spawn(async move {
        rejection.notified().await;
        assert!(
            sender
                .send(IngestorAcknowledgementOutcome::Acknowledged)
                .is_ok(),
            "a failed transport must retain the graph wait of every admitted sibling"
        );
    });
    let mut host = IngestorLoopHost::new(services);
    let mut connector = empty_ingestor(observations.clone());
    connector.reject_failures_left = 1;
    let batch = IndividualBatch::intake(
        &mut host,
        three_messages().into(),
        Duration::from_secs(30),
        None,
    )
    .await;
    let result = batch
        .settle(
            &mut connector,
            &mut host,
            settlement_of(PositionClass::BrokerRedelivered),
        )
        .await;
    completion
        .await
        .assured("every admitted graph delivery completes before recovery");
    let BatchDisposition::Retry(BatchRetry {
        pending_rejection: Some(mut retained),
        ..
    }) = result
    else {
        panic!("the lost transport retains every unconfirmed position");
    };
    assert!(retained.contains(&1));
    assert!(
        retained.contains(&2),
        "the sibling completed after the transport was lost"
    );
    let record = observations.lock();
    retained.extend(record.acknowledged.iter().flatten());
    retained.sort();
    assert_eq!(retained, [0, 1, 2]);
    assert_eq!(
        record.rejected,
        [vec![1]],
        "one failed settlement starts recovery once"
    );
}

#[nervix_primitives::test]
async fn individual_settlement_waits_for_admitted_graph_work_before_recovering_the_transport() {
    individual_transport_recovery_keeps_admitted_graph_work().await;
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_individual_settlement_keeps_admitted_graph_work_until_transport_recovery() {
    nervix_model_harness::shuttle::check_interleavings(|| {
        shuttle::future::block_on(individual_transport_recovery_keeps_admitted_graph_work());
    });
}

#[nervix_primitives::test]
async fn individual_settlement_leaves_every_delivery_from_a_stopped_intake_on_unconfirmed() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut services = FakeHost::running(observations.clone());
    services.stopped_payload = Some(1);
    services.allow_unconfirmed_stop = true;
    let mut host = IngestorLoopHost::new(services);
    let mut connector = empty_ingestor(observations.clone());
    let batch = IndividualBatch::intake(
        &mut host,
        three_messages().into(),
        Duration::from_secs(1),
        None,
    )
    .await;
    let result = batch
        .settle(
            &mut connector,
            &mut host,
            settlement_of(PositionClass::BrokerRedelivered),
        )
        .await;
    assert!(matches!(result, BatchDisposition::Shutdown));
    let record = observations.lock();
    // The stop ended the intake: the delivery after the stopped one was never offered to the host.
    assert_eq!(record.intake, [(RecordedIntake::Acknowledged, 1); 2]);
    assert!(
        record.rejected.is_empty(),
        "a stop rejects nothing on the transport"
    );
    assert!(
        record.reported_errors.is_empty(),
        "a stop is no failure to report: {:?}",
        record.reported_errors
    );
    let unconfirmed: usize = record.unconfirmed_stops.iter().sum();
    let confirmed: usize = record.acknowledged.iter().map(Vec::len).sum();
    assert_eq!(
        unconfirmed + confirmed,
        3,
        "every delivery is confirmed or left unconfirmed for redelivery"
    );
    assert!(
        unconfirmed >= 2,
        "the stopped delivery and the one after it stay unconfirmed"
    );
}

#[nervix_primitives::test]
async fn individual_settlement_requeues_only_the_delivery_the_host_refused() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut services = FakeHost::running(observations.clone());
    services.refused_payload = Some(1);
    let mut host = IngestorLoopHost::new(services);
    let mut connector = empty_ingestor(observations.clone());
    let batch = IndividualBatch::intake(
        &mut host,
        three_messages().into(),
        Duration::from_secs(1),
        None,
    )
    .await;
    let result = batch
        .settle(
            &mut connector,
            &mut host,
            settlement_of(PositionClass::BrokerRedelivered),
        )
        .await;
    assert!(matches!(
        result,
        BatchDisposition::Retry(BatchRetry {
            pending_rejection: None,
            ..
        })
    ));
    let record = observations.lock();
    let mut confirmed = record.acknowledged.clone();
    confirmed.sort();
    assert_eq!(confirmed, [vec![0], vec![2]]);
    assert_eq!(record.rejected, [vec![1]]);
    assert_eq!(record.reported_errors.len(), 1);
}

#[nervix_primitives::test]
async fn individual_settlement_counts_every_unconfirmed_position_when_shutdown_ends_its_waits() {
    for transport_failed in [false, true] {
        let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
        let mut services = FakeHost::running(observations.clone());
        services.allow_unconfirmed_stop = true;
        let (middle, last) = if transport_failed {
            (
                IngestorAcknowledgementOutcome::Failed {
                    reason: "refused".into(),
                },
                IngestorAcknowledgementOutcome::Shutdown,
            )
        } else {
            (
                IngestorAcknowledgementOutcome::Shutdown,
                IngestorAcknowledgementOutcome::Acknowledged,
            )
        };
        services.acknowledgements = BTreeMap::from([
            (
                0,
                TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
            ),
            (1, TestAcknowledgementPlan::Outcome(middle)),
            (2, TestAcknowledgementPlan::Outcome(last)),
        ]);
        let mut host = IngestorLoopHost::new(services);
        let mut connector = empty_ingestor(observations.clone());
        connector.reject_failures_left = usize::from(transport_failed);
        let batch = IndividualBatch::intake(
            &mut host,
            three_messages().into(),
            Duration::from_secs(1),
            None,
        )
        .await;
        let result = batch
            .settle(
                &mut connector,
                &mut host,
                settlement_of(PositionClass::BrokerRedelivered),
            )
            .await;
        assert!(matches!(result, BatchDisposition::Shutdown));
        let record = observations.lock();
        assert_eq!(record.unconfirmed_stops.len(), 1);
        assert_eq!(
            record.acknowledged.iter().map(Vec::len).sum::<usize>() + record.unconfirmed_stops[0],
            3
        );
        if transport_failed {
            assert_eq!(record.rejected, [vec![1]]);
        }
    }
}

#[test]
fn broker_read_observation_follows_each_typed_answer_once() {
    struct Case {
        result: nervix_connector::IngestorResult<IngestorBatch<FakeMessage>>,
        expected: IngestorReadOutcome,
    }
    let cases = [
        Case {
            result: Ok(IngestorBatch::Messages(three_messages().into())),
            expected: IngestorReadOutcome::Delivered,
        },
        Case {
            result: Ok(IngestorBatch::Messages(Vec::new())),
            expected: IngestorReadOutcome::Empty,
        },
        Case {
            result: Ok(IngestorBatch::Interrupted {
                gathered: three_messages().into(),
            }),
            expected: IngestorReadOutcome::Interrupted,
        },
        Case {
            result: Ok(IngestorBatch::Oversized {
                payloads: NonZeroUsize::MIN,
            }),
            expected: IngestorReadOutcome::Empty,
        },
        Case {
            result: Ok(IngestorBatch::ResumeRequired),
            expected: IngestorReadOutcome::Empty,
        },
        Case {
            result: Ok(IngestorBatch::Closed),
            expected: IngestorReadOutcome::Empty,
        },
        Case {
            result: Err(Report::new(IngestorError::Read { connector: "fake" })),
            expected: IngestorReadOutcome::Failed,
        },
    ];
    for case in cases {
        let expected_oversized = match &case.result {
            Ok(IngestorBatch::Oversized { payloads }) => payloads.get(),
            _ => 0,
        };
        let mut host = FakeHost::running(Arc::new(Mutex::new(IngestorLoopObservations::default())));
        host.expected_oversized = expected_oversized;
        let events = host.read_observations.clone();
        let mut host = IngestorLoopHost::new(host);
        let _outcome = read::BrokerRead {
            batch: case.result,
            end: read::ReadEnd::Stopping,
        }
        .into_outcome(&mut host);
        assert_eq!(events.lock().reads, [case.expected]);
        assert_eq!(events.lock().oversized, expected_oversized);
    }
}

#[nervix_primitives::test]
async fn broker_payload_observation_counts_the_transport_batch_and_skips_buffer_replay() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.queued().extend(three_messages());
    connector.replays_pending_after_resume = 2;
    let services = FakeHost::running(observations);
    let events = services.read_observations.clone();
    let (_shutdown, receiver) = watch::channel(false);
    run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(services),
        replayable(IngestorAckPolicy::None),
        receiver,
        nervix_connector::RetryBackoffSettings::default(),
    )
    .await;
    let events = events.lock();
    assert_eq!(events.payloads, [(1, 1), (1, 1), (1, 1)]);
    assert_eq!(
        events.reads,
        [
            IngestorReadOutcome::Delivered,
            IngestorReadOutcome::Delivered,
            IngestorReadOutcome::Delivered,
            IngestorReadOutcome::Empty
        ]
    );
}

#[nervix_primitives::test]
async fn paced_reads_record_one_outcome_and_one_duration_for_each_poll_answer() {
    for expected in [
        IngestorReadOutcome::Delivered,
        IngestorReadOutcome::Empty,
        IngestorReadOutcome::Failed,
    ] {
        let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
        let mut connector = empty_ingestor(observations.clone());
        let (shutdown, receiver) = watch::channel(false);
        connector.stop_after_poll = Some(shutdown);
        let mut messages = Vec::new();
        if expected == IngestorReadOutcome::Delivered {
            messages.push(nervix_connector::IngestorPollMessage {
                payload: vec![7],
                headers: nervix_connector::RetainedIngestHeaders::none(),
                metadata: nervix_connector::RetainedIngestMetadata::none(1),
            });
        }
        let poll = IngestorPoll {
            answer: nervix_connector::IngestorPollAnswer::Messages(messages),
            undecodable: Vec::new(),
            dropped_header_values: 0,
            observed_at: Timestamp::from_unix_nanos(1),
        };
        connector
            .polls
            .push_back(if expected == IngestorReadOutcome::Failed {
                Err(Report::new(IngestorError::Read { connector: "fake" }))
            } else {
                Ok(poll)
            });
        let host = FakeHost::running(observations);
        let events = host.read_observations.clone();
        run_paced_ingestor(
            connector,
            host,
            SingleOccurrenceCadence {
                occurrence: Some(Timestamp::from_unix_nanos(1)),
            },
            NonZeroUsize::MIN,
            receiver,
            paced_cadence(),
        )
        .await;
        let events = events.lock();
        assert_eq!(events.polls.len(), 1);
        assert_eq!(events.polls[0].0, expected);
        assert!(
            events.reads.is_empty(),
            "paced reads are recorded through the timed observation once"
        );
    }
}

#[nervix_primitives::test]
async fn ending_an_inflight_paced_poll_records_interruption_once() {
    use futures_util::FutureExt as _;
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let host = FakeHost::running(observations);
    let events = host.read_observations.clone();
    let (_messages, receiver) = nervix_primitives::sync::mpsc::channel(1);
    let connector = FakeIngestor::new(receiver);
    let (shutdown, receiver) = watch::channel(false);
    let mut running = Box::pin(run_paced_ingestor(
        connector,
        host,
        SingleOccurrenceCadence {
            occurrence: Some(Timestamp::from_unix_nanos(1)),
        },
        NonZeroUsize::MIN,
        receiver,
        paced_cadence(),
    ));
    assert!(
        running.as_mut().now_or_never().is_none(),
        "the poll waits for a transport answer"
    );
    assert!(events.lock().polls.is_empty());
    shutdown.send_replace(true);
    running.await;
    let events = events.lock();
    assert_eq!(events.polls.len(), 1);
    assert_eq!(events.polls[0].0, IngestorReadOutcome::Interrupted);
}

fn settlement(
    operation: IngestorSettlementOperation,
    outcome: IngestorSettlementOutcome,
) -> RecordedSettlement {
    RecordedSettlement { operation, outcome }
}

fn sequential_policy() -> IngestorAckPolicy {
    IngestorAckPolicy::Sequential {
        timeout: Duration::from_secs(1),
        retry: retry_policy(),
    }
}

/// Runs the broker loop over `connector` with `host` until the connector's input closes, and
/// answers the lifecycle observations the host recorded.
async fn run_recording_broker(
    connector: FakeIngestor,
    host: FakeHost,
    policy: IngestorAckPolicy,
) -> Arc<Mutex<LifecycleObservations>> {
    let lifecycle = host.lifecycle.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(host),
        replayable(policy),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    )
    .await;
    drop(shutdown_tx);
    lifecycle
}

#[nervix_primitives::test]
async fn every_acknowledgement_wait_is_recorded_once_before_its_positions_settle() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    observations.lock().ack_outcomes = VecDeque::from([
        IngestorAcknowledgementOutcome::Failed {
            reason: "refused".to_string(),
        },
        IngestorAcknowledgementOutcome::TimedOut {
            silence: Duration::from_secs(1),
        },
        IngestorAcknowledgementOutcome::Acknowledged,
        IngestorAcknowledgementOutcome::Acknowledged,
    ]);
    let mut connector = empty_ingestor(observations.clone());
    connector
        .queued()
        .extend(three_messages().into_iter().take(2));
    connector.replay_rejected = true;

    let lifecycle = run_recording_broker(
        connector,
        FakeHost::running(observations.clone()),
        sequential_policy(),
    )
    .await;

    let lifecycle = lifecycle.lock();
    assert_eq!(
        lifecycle.acknowledgements,
        vec![
            IngestorAcknowledgementOutcome::Failed {
                reason: "refused".to_string(),
            },
            IngestorAcknowledgementOutcome::TimedOut {
                silence: Duration::from_secs(1),
            },
            IngestorAcknowledgementOutcome::Acknowledged,
            IngestorAcknowledgementOutcome::Acknowledged,
        ]
    );
    use IngestorSettlementOperation::{Acknowledge, Reject};
    use IngestorSettlementOutcome::Succeeded;
    assert_eq!(
        lifecycle.settlements,
        vec![
            settlement(Reject, Succeeded),
            settlement(Reject, Succeeded),
            settlement(Acknowledge, Succeeded),
            settlement(Acknowledge, Succeeded),
        ]
    );
    assert!(lifecycle.suspends.is_empty());
    assert_eq!(lifecycle.resumes, vec![IngestorResumeOutcome::Ready]);
    let observations = observations.lock();
    assert_eq!(observations.rejected, vec![vec![0], vec![0]]);
    assert_eq!(observations.acknowledged, vec![vec![0], vec![1]]);
    assert_eq!(observations.reported_errors, vec!["refused".to_string()]);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_misconfigured_acknowledgement_retries_from_backoff_without_losing_the_position() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.queued().push_back(FakeMessage::new(0, vec![7]));
    connector.replay_rejected = true;
    connector
        .acknowledge_results
        .push_back(Err(Report::new(IngestorError::Misconfigured {
            connector: "fake",
        })));

    let started_at = Instant::now();
    let lifecycle = run_recording_broker(
        connector,
        FakeHost::running(observations.clone()),
        sequential_policy(),
    )
    .await;

    assert_eq!(started_at.elapsed(), retry_policy().backoff);
    use IngestorSettlementOperation::{Acknowledge, Reject};
    use IngestorSettlementOutcome::{Misconfigured, Succeeded};
    assert_eq!(
        lifecycle.lock().settlements,
        [
            settlement(Acknowledge, Misconfigured),
            settlement(Reject, Succeeded),
            settlement(Acknowledge, Succeeded),
        ]
    );
    let observations = observations.lock();
    assert_eq!(observations.acknowledged, [vec![0], vec![0]]);
    assert_eq!(observations.rejected, [vec![0]]);
    assert_eq!(observations.reported_errors.len(), 1);
}

#[nervix_primitives::test]
async fn a_failed_rejection_is_recorded_and_suspends_the_connector_for_its_rejection() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    observations.lock().ack_outcomes = VecDeque::from([
        IngestorAcknowledgementOutcome::Failed {
            reason: "relay owner crashed".to_string(),
        },
        IngestorAcknowledgementOutcome::Acknowledged,
    ]);
    let mut connector = empty_ingestor(observations.clone());
    connector
        .queued()
        .extend(three_messages().into_iter().take(1));
    connector.reject_failures_left = 2;
    connector.replay_rejected = true;

    let lifecycle = run_recording_broker(
        connector,
        FakeHost::running(observations.clone()),
        sequential_policy(),
    )
    .await;

    let lifecycle = lifecycle.lock();
    use IngestorSettlementOperation::{Acknowledge, Reject};
    use IngestorSettlementOutcome::{Failed, Succeeded};
    assert_eq!(
        lifecycle.settlements,
        vec![
            settlement(Reject, Failed),
            settlement(Reject, Failed),
            settlement(Reject, Succeeded),
            settlement(Acknowledge, Succeeded),
        ],
        "the retried rejection after each resume is a transport settlement of its own"
    );
    assert_eq!(
        lifecycle.suspends,
        vec![
            IngestorSuspendCause::Rejection,
            IngestorSuspendCause::Rejection
        ]
    );
    assert_eq!(
        lifecycle.resumes,
        vec![IngestorResumeOutcome::Ready; 3],
        "the initial resume and the resume after each failed rejection"
    );
    assert_eq!(observations.lock().suspends, 2);
}

#[nervix_primitives::test]
async fn a_failed_read_that_loses_the_transport_suspends_the_connector_for_its_read_failure() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector
        .queued()
        .extend(three_messages().into_iter().take(1));
    connector.failed_reads_left = 1;
    connector.failure_loses_transport = true;

    let lifecycle = run_recording_broker(
        connector,
        FakeHost::running(observations.clone()),
        sequential_policy(),
    )
    .await;

    let lifecycle = lifecycle.lock();
    assert_eq!(lifecycle.suspends, vec![IngestorSuspendCause::ReadFailure]);
    assert_eq!(lifecycle.resumes, vec![IngestorResumeOutcome::Ready; 2]);
    assert_eq!(
        lifecycle.acknowledgements,
        vec![IngestorAcknowledgementOutcome::Acknowledged]
    );
    assert_eq!(
        observations.lock().suspends,
        0,
        "the connector suspended itself; the host only records it"
    );
}

#[nervix_primitives::test]
async fn a_failed_read_that_keeps_the_transport_and_a_requested_resume_suspend_nothing() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector
        .queued()
        .extend(three_messages().into_iter().take(1));
    connector.failed_reads_left = 1;
    connector.resume_required = true;

    let lifecycle = run_recording_broker(
        connector,
        FakeHost::running(observations.clone()),
        sequential_policy(),
    )
    .await;

    let lifecycle = lifecycle.lock();
    assert!(lifecycle.suspends.is_empty());
    assert_eq!(
        lifecycle.resumes,
        vec![IngestorResumeOutcome::Ready; 2],
        "the initial resume and the one the connector asked for"
    );
}

#[nervix_primitives::test]
async fn every_completed_broker_resume_is_recorded_with_its_outcome() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.resume_results = VecDeque::from([
        Ok(IngestorResume::Waiting {
            until: HostAnnouncement::new(std::future::ready(())),
        }),
        Err(Report::new(IngestorError::Resume { connector: "fake" })),
        Ok(IngestorResume::Ready),
    ]);

    let lifecycle = run_recording_broker(
        connector,
        FakeHost::running(observations.clone()),
        sequential_policy(),
    )
    .await;

    assert_eq!(
        lifecycle.lock().resumes,
        vec![
            IngestorResumeOutcome::Waiting,
            IngestorResumeOutcome::Failed,
            IngestorResumeOutcome::Ready,
        ]
    );
}

/// A resume that waits for what its host announces is resumed again once the announcement arrives,
/// and an hour passing resumes nothing: the wait carries no timer, and it publishes no countdown.
#[nervix_primitives::test(start_paused = true)]
async fn a_waiting_broker_resume_is_resumed_only_once_its_announcement_arrives() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    let (announce, announcement) = nervix_primitives::sync::oneshot::channel::<()>();
    connector.resume_results = VecDeque::from([
        Ok(IngestorResume::Waiting {
            until: HostAnnouncement::new(async move {
                announcement
                    .await
                    .assured("the test announces before it drops the announcement's sender");
            }),
        }),
        Ok(IngestorResume::Ready),
    ]);
    let host = FakeHost::running(observations.clone());
    let lifecycle = host.lifecycle.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let instance = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(host),
        replayable(sequential_policy()),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    ));
    while lifecycle.lock().resumes.is_empty() {
        nervix_primitives::task::yield_now().await;
    }

    nervix_primitives::time::sleep(Duration::from_secs(3600)).await;
    assert_eq!(
        lifecycle.lock().resumes,
        [IngestorResumeOutcome::Waiting],
        "nothing but the announcement resumes a waiting ingestor"
    );
    assert!(lifecycle.lock().transport_failures.is_empty());

    announce
        .send(())
        .assured("the waiting loop keeps the announcement until it arrives");
    instance
        .await
        .assured("the loop ends once its scripted transport closes");
    drop(shutdown_tx);
    assert_eq!(
        lifecycle.lock().resumes,
        [IngestorResumeOutcome::Waiting, IngestorResumeOutcome::Ready]
    );
}

#[nervix_primitives::test]
async fn a_stop_during_an_acknowledgement_wait_is_recorded_before_its_unconfirmed_positions() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    observations.lock().ack_outcomes = VecDeque::from([IngestorAcknowledgementOutcome::Shutdown]);
    let mut connector = empty_ingestor(observations.clone());
    connector
        .queued()
        .extend(three_messages().into_iter().take(1));
    let mut host = FakeHost::running(observations.clone());
    host.allow_unconfirmed_stop = true;

    let lifecycle = run_recording_broker(connector, host, sequential_policy()).await;

    let lifecycle = lifecycle.lock();
    assert_eq!(
        lifecycle.acknowledgements,
        vec![IngestorAcknowledgementOutcome::Shutdown]
    );
    assert!(lifecycle.settlements.is_empty());
    assert_eq!(observations.lock().unconfirmed_stops, vec![1]);
}

#[nervix_primitives::test]
async fn a_quiesce_suspends_only_a_ready_connector_and_is_recorded_once() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let connector = empty_ingestor(observations.clone());
    let mut host = FakeHost::running(observations.clone());
    host.suspend_intake = true;
    let lifecycle = host.lifecycle.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let run = nervix_primitives::task::spawn(run_ingestor_instance_with_retry(
        connector,
        IngestorLoopHost::new(host),
        replayable(sequential_policy()),
        shutdown_rx,
        nervix_connector::RetryBackoffSettings::default(),
    ));

    // A connector the loop never resumed is not ready, so the quiesce has nothing to suspend.
    shutdown_tx.send_replace(true);
    run.await
        .assured("the loop ends at shutdown without panicking");
    assert!(lifecycle.lock().suspends.is_empty());

    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    let mut host = FakeHost::running(observations.clone());
    host.suspend_intake = true;
    host.wake_suspension = true;
    let mut ready = true;
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let action = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &nervix_connector_fake::FakeIngestorHost::default().host(),
        &mut ready,
        &mut false,
        &mut shutdown,
        &mut paced_cadence(),
    )
    .await;
    assert_eq!(action, PacedIngestorAction::Restart);
    assert_eq!(
        host.lifecycle.lock().suspends,
        vec![IngestorSuspendCause::Quiesce]
    );
}

#[nervix_primitives::test]
async fn paced_preparation_records_resume_outcomes_and_a_poll_failure_that_lost_the_transport() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector.resume_results = VecDeque::from([
        Err(Report::new(IngestorError::Resume { connector: "fake" })),
        Ok(IngestorResume::Ready),
        Ok(IngestorResume::Ready),
    ]);
    connector.failure_loses_transport = true;
    connector.polls = VecDeque::from([Err(Report::new(IngestorError::Read { connector: "fake" }))]);
    let mut host = FakeHost::running(observations.clone());
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut ready = false;
    let mut failed_poll = false;

    let action = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &nervix_connector_fake::FakeIngestorHost::default().host(),
        &mut ready,
        &mut failed_poll,
        &mut shutdown,
        &mut paced_cadence(),
    )
    .await;
    assert_eq!(action, PacedIngestorAction::Restart);
    let action = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &nervix_connector_fake::FakeIngestorHost::default().host(),
        &mut ready,
        &mut failed_poll,
        &mut shutdown,
        &mut paced_cadence(),
    )
    .await;
    assert_eq!(action, PacedIngestorAction::Poll);
    assert!(
        connector
            .poll(
                &nervix_connector_fake::FakeIngestorHost::default().host(),
                Timestamp::from_unix_nanos(0)
            )
            .await
            .is_err()
    );
    failed_poll = true;
    let action = prepare_paced_ingestor(
        &mut connector,
        &mut host,
        &nervix_connector_fake::FakeIngestorHost::default().host(),
        &mut ready,
        &mut failed_poll,
        &mut shutdown,
        &mut paced_cadence(),
    )
    .await;
    assert_eq!(action, PacedIngestorAction::Poll);
    assert!(!failed_poll, "the read-failure suspension is recorded once");

    let lifecycle = host.lifecycle.lock();
    assert_eq!(
        lifecycle.resumes,
        vec![
            IngestorResumeOutcome::Failed,
            IngestorResumeOutcome::Ready,
            IngestorResumeOutcome::Ready,
        ]
    );
    assert_eq!(lifecycle.suspends, vec![IngestorSuspendCause::ReadFailure]);
}

/// What a connector published through the handle `node` gave it: every transient status, in
/// order, how often it withdrew one, and what it shows now.
fn published_through(
    node: &nervix_connector_fake::FakeIngestorHost,
) -> (Vec<String>, usize, Option<String>) {
    let observed = node.observations();
    let mut reasons = Vec::with_capacity(observed.transient_errors.len());
    for (reason, _retry_after) in observed.transient_errors {
        reasons.push(reason);
    }
    (reasons, observed.transient_clears, observed.transient_error)
}

/// The broker loop takes its connector's handle from its host once and hands it to every resume
/// and read, so a connector that reports its own connection publishes each failure through that
/// one handle and withdraws it there once it has resumed.
#[nervix_primitives::test]
async fn the_broker_loop_drives_every_resume_and_read_with_the_handle_its_host_gives_it() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut connector = empty_ingestor(observations.clone());
    connector
        .queued()
        .extend(three_messages().into_iter().take(1));
    connector.status_retry = Some(Duration::from_millis(1));
    connector.failed_reads_left = 1;
    connector.failure_loses_transport = true;
    connector.resume_results = VecDeque::from([
        Err(Report::new(IngestorError::Resume { connector: "fake" })),
        Ok(IngestorResume::Ready),
    ]);
    let host = FakeHost::running(observations.clone());
    let node = host.connector.clone();

    let lifecycle = run_recording_broker(connector, host, sequential_policy()).await;

    assert_eq!(
        lifecycle.lock().resumes,
        vec![
            IngestorResumeOutcome::Failed,
            IngestorResumeOutcome::Ready,
            IngestorResumeOutcome::Ready,
        ],
        "the failed resume, its retry, and the resume the failed read needed"
    );
    let (reasons, withdrawn, shown) = published_through(&node);
    assert_eq!(
        reasons,
        [
            "failed to resume fake ingestor",
            "failed to read from fake ingestor"
        ],
        "the failed resume and the failed read each reached the handle of the loop's host"
    );
    assert_eq!(
        withdrawn, 2,
        "each resume that succeeded withdrew the status through the same handle"
    );
    assert_eq!(shown, None);
}

/// The paced loop hands the same handle to every resume and poll.
#[nervix_primitives::test]
async fn the_paced_loop_drives_every_resume_and_poll_with_the_handle_its_host_gives_it() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let (shutdown_tx, shutdown) = watch::channel(false);
    let mut connector = empty_ingestor(observations.clone());
    connector.status_retry = Some(Duration::from_millis(1));
    connector.stop_after_poll = Some(shutdown_tx);
    connector
        .polls
        .push_back(Err(Report::new(IngestorError::Read { connector: "fake" })));
    let host = FakeHost::running(observations.clone());
    let node = host.connector.clone();

    run_paced_ingestor(
        connector,
        host,
        SingleOccurrenceCadence {
            occurrence: Some(Timestamp::from_unix_nanos(1)),
        },
        NonZeroUsize::MIN,
        shutdown,
        paced_cadence(),
    )
    .await;

    let (reasons, withdrawn, shown) = published_through(&node);
    assert_eq!(
        withdrawn, 1,
        "the resume before the poll withdrew the connector's status through the handle"
    );
    assert_eq!(reasons, ["failed to read from fake ingestor"]);
    assert_eq!(shown.as_deref(), Some("failed to read from fake ingestor"));
}

struct IndividualReturningIngestor {
    acknowledged: Arc<Mutex<Vec<Vec<u64>>>>,
    rejected: Arc<Mutex<Vec<Vec<u64>>>>,
    returned: Arc<Mutex<Vec<Vec<u64>>>>,
    returned_before_prefix_settled: Arc<Mutex<Option<bool>>>,
    prefix_settled: Arc<Mutex<bool>>,
}

impl nervix_connector::ConnectorDeclarations for IndividualReturningIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_models::defined_names(nervix_models::ConnectorKind::Nats);
}

impl IngestorConnector for IndividualReturningIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Nats(nervix_models::NatsIngestorEntity::Stream);
    type Plan = ();

    async fn open(
        _plan: Self::Plan,
        _host: &nervix_connector::IngestorHost,
        _instance_index: u64,
    ) -> IngestorResult<Self> {
        Err(Report::new(IngestorError::Open { connector: "NATS" }))
    }
}

#[async_trait]
impl BrokerIngestorConnector for IndividualReturningIngestor {
    type Message = FakeMessage;
    type Position = u64;

    const SETTLEMENT: IngestorSettlement = IngestorSettlement::Individual;

    async fn next_batch(
        &mut self,
        _host: &nervix_connector::IngestorHost,
        _request: IngestorBatchRequest,
        _cancellation: &nervix_connector::IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        Ok(IngestorBatch::Closed)
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.acknowledged.lock().push(positions.to_vec());
        *self.prefix_settled.lock() = true;
        Ok(())
    }

    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.rejected.lock().push(positions.to_vec());
        *self.prefix_settled.lock() = true;
        Ok(())
    }

    async fn return_positions(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        *self.returned_before_prefix_settled.lock() = Some(!*self.prefix_settled.lock());
        self.returned.lock().push(positions.to_vec());
        Ok(())
    }
}

struct IndividualSplittingFakeHost {
    inner: FakeHost,
    split_at: usize,
    pause_until: Option<Instant>,
    returned_counter: Arc<Mutex<usize>>,
}

#[async_trait]
impl IngestorLoopServices for IndividualSplittingFakeHost {
    fn connector_host(&self) -> nervix_connector::IngestorHost {
        self.inner.connector_host()
    }
    fn record_read(&self, outcome: nervix_connector::IngestorReadOutcome) {
        self.inner.record_read(outcome);
    }
    fn record_read_payloads(&self, payloads: usize, bytes: u64) {
        self.inner.record_read_payloads(payloads, bytes);
    }
    async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        self.inner
            .intake_unacknowledged(messages, maintenance)
            .await
    }
    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        self.inner.intake_acknowledged(messages, maintenance).await
    }
    async fn intake_acknowledged_individual_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<SplitIndividualIntake> {
        let consumed = self.split_at.min(messages.len());
        let mut outcomes = Vec::with_capacity(consumed);
        for message in messages.into_iter().take(consumed) {
            let ack = self
                .inner
                .intake_acknowledged(vec![message], reborrow_maintenance(&mut maintenance))
                .await?;
            outcomes.push(IndividualIntakeOutcome::Acknowledged(ack));
        }
        Ok(SplitIndividualIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until: self.pause_until,
            },
            outcomes,
        })
    }
    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        self.inner.flush().await
    }
    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        self.inner.replay_buffered().await
    }
    fn next_flush(&self) -> Option<Instant> {
        self.inner.next_flush()
    }
    fn should_suspend_intake(&self) -> bool {
        self.inner.should_suspend_intake()
    }
    async fn wait_for_quiesce_change(&mut self) {
        self.inner.wait_for_quiesce_change().await;
    }
    async fn wait_until_not_suspended(&mut self) {
        self.inner.wait_until_not_suspended().await;
    }
    async fn wait_until_active(&mut self) -> bool {
        self.inner.wait_until_active().await
    }
    fn mark_ready(&self) {
        self.inner.mark_ready();
    }
    fn mark_unready(&self) {
        self.inner.mark_unready();
    }
    fn record_transport_failure(&self, error: &Report<IngestorError>, retry_after: Duration) {
        self.inner.record_transport_failure(error, retry_after);
    }
    fn clear_transient_error(&self) {
        self.inner.clear_transient_error();
    }
    fn report_error(&self, message: String) {
        self.inner.report_error(message);
    }
    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        self.inner.record_acknowledgement(outcome);
    }
    fn record_transport_settlement(
        &self,
        operation: IngestorSettlementOperation,
        outcome: IngestorSettlementOutcome,
        elapsed: Duration,
    ) {
        self.inner
            .record_transport_settlement(operation, outcome, elapsed);
    }
    fn record_resume(&self, outcome: IngestorResumeOutcome) {
        self.inner.record_resume(outcome);
    }
    fn record_suspend(&self, cause: IngestorSuspendCause) {
        self.inner.record_suspend(cause);
    }
    fn record_transport_redeliveries(&self, positions: usize) {
        self.inner.record_transport_redeliveries(positions);
    }
    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        self.inner.record_oversized_payloads(payloads);
    }
    fn record_unconfirmed_stop(&self, positions: usize) {
        self.inner.record_unconfirmed_stop(positions);
    }
    fn record_rate_limit_returned(&self, messages: usize) {
        *self.returned_counter.lock() += messages;
    }
}

/// An independently settled `ACK PARALLEL` connector on the stop-and-return path returns the
/// paused suffix immediately and still settles each consumed prefix delivery independently so a
/// failing sibling never rejects a healthy one.
#[nervix_primitives::test]
async fn individual_splitting_batch_settles_prefix_independently_and_returns_paused_suffix() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut inner = FakeHost::running(observations);
    inner.acknowledgements = BTreeMap::from([
        (
            0,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
        (
            1,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Failed {
                reason: "refused".into(),
            }),
        ),
    ]);
    let returned_counter = Arc::new(Mutex::new(0usize));
    let pause_until = Instant::now() + Duration::from_secs(5);
    let mut host = IngestorLoopHost::new(IndividualSplittingFakeHost {
        inner,
        split_at: 2,
        pause_until: Some(pause_until),
        returned_counter: returned_counter.clone(),
    });
    let acknowledged = Arc::new(Mutex::new(Vec::new()));
    let rejected = Arc::new(Mutex::new(Vec::new()));
    let returned = Arc::new(Mutex::new(Vec::new()));
    let returned_before_prefix_settled = Arc::new(Mutex::new(None));
    let mut connector = IndividualReturningIngestor {
        acknowledged: acknowledged.clone(),
        rejected: rejected.clone(),
        returned: returned.clone(),
        returned_before_prefix_settled: returned_before_prefix_settled.clone(),
        prefix_settled: Arc::new(Mutex::new(false)),
    };
    let messages: Vec<FakeMessage> = (0..4)
        .map(|position| FakeMessage::new(position, vec![u8::try_from(position).verified("fits")]))
        .collect();
    let policy = BrokerIngestorPolicy::new(
        IngestorAckPolicy::Parallel {
            max_in_flight: NonZeroUsize::new(4).assured("4 is positive"),
            batch_timeout: Duration::from_millis(10),
            timeout: Duration::from_secs(1),
            retry: retry_policy(),
        },
        PositionClass::BrokerRedelivered,
        nervix_models::DataPlaneSettings::default(),
    )
    .with_rate_limit_return(true);
    let cadence = cadence_of(retry_policy());

    let disposition =
        handle_batch(&mut connector, &mut host, policy, cadence.wait(), messages).await;
    assert!(matches!(disposition, BatchDisposition::Retry(_)));
    assert_eq!(*acknowledged.lock(), vec![vec![0]]);
    assert_eq!(*rejected.lock(), vec![vec![1]]);
    assert_eq!(*returned.lock(), vec![vec![2, 3]]);
    assert_eq!(*returned_counter.lock(), 2);
    assert_eq!(*returned_before_prefix_settled.lock(), Some(true));
}

#[nervix_primitives::test]
async fn individual_splitting_batch_pauses_once_all_prefix_deliveries_succeed() {
    let observations = Arc::new(Mutex::new(IngestorLoopObservations::default()));
    let mut inner = FakeHost::running(observations);
    inner.acknowledgements = BTreeMap::from([
        (
            0,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
        (
            1,
            TestAcknowledgementPlan::Outcome(IngestorAcknowledgementOutcome::Acknowledged),
        ),
    ]);
    let returned_counter = Arc::new(Mutex::new(0usize));
    let pause_until = Instant::now() + Duration::from_secs(5);
    let mut host = IngestorLoopHost::new(IndividualSplittingFakeHost {
        inner,
        split_at: 2,
        pause_until: Some(pause_until),
        returned_counter: returned_counter.clone(),
    });
    let acknowledged = Arc::new(Mutex::new(Vec::new()));
    let rejected = Arc::new(Mutex::new(Vec::new()));
    let returned = Arc::new(Mutex::new(Vec::new()));
    let mut connector = IndividualReturningIngestor {
        acknowledged: acknowledged.clone(),
        rejected: rejected.clone(),
        returned: returned.clone(),
        returned_before_prefix_settled: Arc::new(Mutex::new(None)),
        prefix_settled: Arc::new(Mutex::new(false)),
    };
    let messages: Vec<FakeMessage> = (0..4)
        .map(|position| FakeMessage::new(position, vec![u8::try_from(position).verified("fits")]))
        .collect();
    let policy = BrokerIngestorPolicy::new(
        IngestorAckPolicy::Parallel {
            max_in_flight: NonZeroUsize::new(4).assured("4 is positive"),
            batch_timeout: Duration::from_millis(10),
            timeout: Duration::from_secs(1),
            retry: retry_policy(),
        },
        PositionClass::BrokerRedelivered,
        nervix_models::DataPlaneSettings::default(),
    )
    .with_rate_limit_return(true);
    let cadence = cadence_of(retry_policy());

    let disposition =
        handle_batch(&mut connector, &mut host, policy, cadence.wait(), messages).await;
    assert!(matches!(disposition, BatchDisposition::PauseUntil(until) if until == pause_until));
    let mut confirmed = acknowledged.lock().clone();
    confirmed.sort();
    assert_eq!(confirmed, vec![vec![0], vec![1]]);
    assert!(rejected.lock().is_empty());
    assert_eq!(*returned.lock(), vec![vec![2, 3]]);
    assert_eq!(*returned_counter.lock(), 2);
}
