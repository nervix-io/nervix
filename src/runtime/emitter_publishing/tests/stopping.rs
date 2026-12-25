//! Layer: test harness.
//! - **Owns.** Checks of what a flush and a commit do when their domain begins to stop.
//! - **Depends on.** The production publisher, its scripted connectors and a domain clock the test
//!   controls.
//! - **Must not know.** Who stops the domain, or what a teardown lists as cut.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests drive the publisher of a stopping domain")
)]

use nervix_connector_fake::EmitterObservations;
use nervix_primitives::{sync::blocking::Mutex, time::timeout};

use super::*;

/// Longer than any of these waits takes once the stop it follows began, on a loaded machine too.
const OBSERVATION: Duration = Duration::from_secs(30);

/// A retry delay no check waits out, so only the stop can end the wait for it.
const BACKOFF: Duration = Duration::from_secs(3600);

/// An emitter's context whose domain the check stops, with the owner of that domain's clock.
struct StoppableEmitter {
    context: EmitterConnectorContext,
    clock: DomainClockLifecycle,
}

impl StoppableEmitter {
    fn new() -> Self {
        let mut context = emitter_context();
        let clock = DomainClockLifecycle::new(context.domain.clone());
        clock.synchronize(
            &unpaced_domain_state(context.domain.as_str()),
            &test_domain_clock_authority(),
        );
        context.clock = clock
            .bind()
            .assured("the fixture installs an unpaced domain clock");
        Self { context, clock }
    }

    /// Commits `status` for the domain.
    fn commit(&self, status: nervix_models::DomainStatus) {
        let mut state = unpaced_domain_state(self.context.domain.as_str());
        state.status = status;
        self.clock
            .synchronize(&state, &test_domain_clock_authority());
    }
}

/// Everything a publish borrows from the emitter's task, for a policy that retries after
/// [`BACKOFF`].
struct PublisherParts {
    faults: ConfiguredFaultInjection,
    _shutdown: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    _stop: watch::Sender<Option<Instant>>,
    stop_rx: watch::Receiver<Option<Instant>>,
    backoff: RuntimeReconnectBackoff,
    give_up: EmitterGiveUp,
}

impl PublisherParts {
    fn new() -> Self {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (stop, stop_rx) = watch::channel(None);
        Self {
            faults: ConfiguredFaultInjection::default(),
            _shutdown: shutdown,
            shutdown_rx,
            _stop: stop,
            stop_rx,
            backoff: RuntimeReconnectBackoff::from_policy(
                ParsedRetryPolicy {
                    backoff: BACKOFF,
                    max_backoff: BACKOFF,
                },
                nervix_connector::RetryBackoffSettings::default(),
            ),
            give_up: EmitterGiveUp::new(None),
        }
    }

    fn control(&mut self) -> EmitterPublishControl<'_> {
        EmitterPublishControl {
            fault_injection: &self.faults,
            shutdown_rx: &mut self.shutdown_rx,
            stop_rx: &mut self.stop_rx,
            backoff: &mut self.backoff,
            give_up: &mut self.give_up,
        }
    }
}

/// One row with no source waiting for its answer.
fn one_row() -> EmitterPublishBatch {
    EmitterPublishBatch::from_batch(
        input_batch_with(1, 0, AckSet::empty()),
        Timestamp::from_unix_nanos(1),
    )
}

/// The writes and commits the scripted destination was handed.
fn handed_over<W>(observations: &Mutex<EmitterObservations<W>>) -> (usize, usize) {
    let observations = observations.lock();
    (observations.writes.len(), observations.commits.len())
}

/// Polls `publishing` until its first attempt failed and it waits for the next one, begins a stop
/// of the emitter's domain, and returns what `publishing` answers then.
async fn answer_once_the_domain_stops<T>(
    emitter: &StoppableEmitter,
    publishing: impl Future<Output = EmitterRuntimeResult<T>>,
) -> Report<EmitterRuntimeError> {
    let mut events = emitter.context.runtime.events().subscribe();
    let mut publishing = std::pin::pin!(publishing);
    nervix_primitives::select! {
        _ = publishing.as_mut() => panic!("the failed attempt leaves its retry an hour away"),
        event = events.recv() => {
            let RuntimeEvent::Error(error) = event.assured("the failed attempt is reported");
            assert!(error.message.contains("failed to flush"), "{}", error.message);
        }
    }
    emitter.commit(nervix_models::DomainStatus::Stopping);
    match timeout(OBSERVATION, publishing)
        .await
        .assured("a stop that begins ends the wait for the retry")
    {
        Ok(_) => panic!("nothing was attempted again"),
        Err(error) => error,
    }
}

/// A flush retries inside itself while its domain runs, and its emitter does nothing else
/// meanwhile. The drain of a stop waits for the emitter's answer, so a stop that begins ends the
/// wait. The rows stay with the emitter, whose task schedules their retry.
#[nervix_primitives::test]
async fn a_flush_that_waits_for_its_retry_hands_its_rows_back_once_a_stop_begins() {
    let emitter = StoppableEmitter::new();
    let publisher = FakeEmitter::new([PublishAnswer::Fail]);
    let observations = publisher.observations();
    let mut connector = EmitterConnectorState::opened(Box::new(mapped_emitter(publisher)));
    let mut buffer = releasing_buffer();
    buffer
        .push(&emitter.context, one_row())
        .assured("the row fits the buffer");
    let mut parts = PublisherParts::new();
    let mut control = parts.control();

    let error = answer_once_the_domain_stops(
        &emitter,
        connector.flush_all(
            "scripted",
            &emitter.context,
            &mut control,
            &mut buffer,
            EmitterPublishAttemptKind::Initial,
        ),
    )
    .await;

    assert!(
        error.current_context().is_retryable_publish_failure(),
        "the task retries what the failed attempt left: {error:?}"
    );
    assert_eq!(buffer.pending().len(), 1);
    assert_eq!(handed_over(&observations), (1, 0));
}

/// The same for the commit of what an emitter staged: a stop that begins ends the wait for the next
/// commit, and the rows stay staged.
#[nervix_primitives::test]
async fn a_commit_that_waits_for_its_retry_hands_its_rows_back_once_a_stop_begins() {
    let emitter = StoppableEmitter::new();
    let mut connector = EmitterConnectorState::opened(Box::new(staging_emitter(
        BACKOFF,
        u64::MAX,
        Some(EmitterWriteError::Commit {
            connector: "scripted",
        }),
    )));
    let mut buffer = releasing_buffer();
    let mut parts = PublisherParts::new();
    let mut control = parts.control();
    let staged = publish(
        &mut connector,
        &emitter.context,
        &mut control,
        &mut buffer,
        one_row(),
    )
    .await;
    assert!(staged.is_none(), "a staged row is sent only by its commit");

    let error = answer_once_the_domain_stops(
        &emitter,
        connector.flush_all(
            "scripted",
            &emitter.context,
            &mut control,
            &mut buffer,
            EmitterPublishAttemptKind::Initial,
        ),
    )
    .await;

    assert!(
        error.current_context().is_retryable_publish_failure(),
        "the task retries the failed commit: {error:?}"
    );
    assert_eq!(connector.staged_messages(), 1);
}

/// In a domain that stops already, a flush makes one attempt at the commit and leaves the next one
/// to the emitter's task, as it does for a publish.
#[nervix_primitives::test]
async fn a_stopping_domains_flush_attempts_a_commit_once() {
    let emitter = StoppableEmitter::new();
    let mut connector = EmitterConnectorState::opened(Box::new(staging_emitter(
        BACKOFF,
        u64::MAX,
        Some(EmitterWriteError::Commit {
            connector: "scripted",
        }),
    )));
    let mut buffer = releasing_buffer();
    let mut parts = PublisherParts::new();
    let mut control = parts.control();
    let staged = publish(
        &mut connector,
        &emitter.context,
        &mut control,
        &mut buffer,
        one_row(),
    )
    .await;
    assert!(staged.is_none(), "a staged row is sent only by its commit");
    emitter.commit(nervix_models::DomainStatus::Stopping);

    let flushed = timeout(
        OBSERVATION,
        connector.flush_all(
            "scripted",
            &emitter.context,
            &mut control,
            &mut buffer,
            EmitterPublishAttemptKind::Initial,
        ),
    )
    .await
    .assured("a stopping domain's flush waits out no backoff");

    let Err(error) = flushed else {
        panic!("the scripted commit fails once");
    };
    assert!(
        error.current_context().is_retryable_publish_failure(),
        "the task retries the failed commit: {error:?}"
    );
    assert_eq!(connector.staged_messages(), 1);
}
