//! Shuttle concurrency checks for the ingestor quiesce control.
//!
//! Layer: test harness.
//! - **Owns.** Interleaving invariants for lock-free open intake, interrupted retained and live
//!   deliveries waiting on data-path permits, and payloads racing a domain stop while earlier
//!   records remain retained.
//! - **Depends on.** The production quiesce control, execution semaphores, runtime test fixtures
//!   and Shuttle.
//! - **Must not know.** Broker drivers, cluster consensus or schedule installation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_execution::CpuSemaphore;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{IngestQuiesceMode, IngestQuiesceOverflow};
use nervix_primitives::{
    sync::{Arc, blocking::mpsc, watch},
    thread,
};

use super::*;

/// What a control answers to each intake check an ingestor makes.
#[derive(Debug, PartialEq, Eq)]
struct IntakeAnswers {
    suspends_intake: bool,
    skips_poll: bool,
    endpoint_admission: Result<(), Option<Duration>>,
    dispatches: bool,
    replays: bool,
}

impl IntakeAnswers {
    /// Ask `control` every intake check a message, a poll and a loop turn make.
    fn of(control: &IngestorQuiesceControl) -> Self {
        let suspends_intake = control.should_suspend_intake();
        let skips_poll = control.should_skip_poll();
        let endpoint_admission = control.endpoint_admission();
        let intake = control.intake(
            BufferedIngestPayload::new(
                b"live",
                BufferedIngestMetadata::without_headers(),
                Timestamp::from_unix_nanos(1),
            ),
            false,
        );
        let replays = control.take_buffered().is_some();
        Self {
            suspends_intake,
            skips_poll,
            endpoint_admission,
            dispatches: matches!(intake, IngestorQuiesceIntake::Dispatch(_)),
            replays,
        }
    }
}

/// An open buffering control answers every intake check while another thread holds the lock
/// that owns retained payloads, which that thread releases only after every check answered.
fn open_control_intake_under_held_retention() {
    // A whole runtime is far heavier than one execution of this model needs, so the control
    // takes the metrics it records into directly.
    let metrics = RuntimeMetrics::default();
    let metric_labels = metrics.register_ingestor_quiesce(
        &domain("default"),
        &named("paused_ingestor"),
        nervix_models::Unit::SINGLE,
        None,
        nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
    );
    let control = Arc::new(IngestorQuiesceControl::new(
        IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        },
        metrics,
        metric_labels,
    ));
    let (held_tx, held_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let retention = thread::spawn({
        let control = control.clone();
        move || {
            let retained = control.buffer.lock();
            held_tx
                .send(())
                .assured("the model keeps the receiver until retention is held");
            release_rx
                .recv()
                .assured("the model releases retention once every intake check has answered");
            drop(retained);
        }
    });
    held_rx
        .recv()
        .assured("the retention thread reports once it holds the lock");

    // Retention and replay own this lock, and it stays held until every check has
    // answered, so a check that reached it from a message, a poll or a loop turn would
    // leave every thread blocked, which Shuttle reports as a deadlock.
    let answers = IntakeAnswers::of(&control);
    release_tx
        .send(())
        .assured("the retention thread waits for its release");
    retention.join().assured(
        "Shuttle fails the whole execution when a model thread panics, so no join observes one",
    );

    assert_eq!(
        answers,
        IntakeAnswers {
            suspends_intake: false,
            skips_poll: false,
            endpoint_admission: Ok(()),
            dispatches: true,
            replays: false,
        }
    );
}

/// An ingestor that is neither quiesced nor retaining payloads answers every message, poll
/// and loop turn without the lock that owns retained payloads.
#[test]
fn shuttle_an_open_control_answers_intake_without_waiting_on_retained_payloads() {
    check_interleavings(open_control_intake_under_held_retention);
}

/// What ends a delivery whose unfolding waits for a data-path permit that never frees.
#[derive(Debug, Clone, Copy)]
enum Interruption {
    Quiesce,
    Shutdown,
}

/// Runs `job` until its first poll leaves it pending, reports that through `pending`, and
/// then finishes it. A job the executor admits is pending once it holds its place in the
/// semaphore's queue and waits for a permit.
async fn announce_once_pending<F>(
    job: F,
    pending: nervix_primitives::sync::oneshot::Sender<()>,
) -> F::Output
where
    F: Future,
{
    let mut job = std::pin::pin!(job);
    std::future::poll_fn(|context| match job.as_mut().poll(context) {
        std::task::Poll::Ready(_) => {
            panic!("the semaphore's only permit was expected to stay held while this job queued")
        }
        std::task::Poll::Pending => std::task::Poll::Ready(()),
    })
    .await;
    pending
        .send(())
        .assured("the check waits for the job to hold its place");
    job.await
}

/// The only data-path permit of a [`single_worker_executor`], held by a job until
/// [`Self::release`], with another job waiting behind it. Shuttle's semaphores refuse a
/// charge of no bytes, so each job is charged one.
struct HeldDataPathQueue {
    release: nervix_primitives::sync::oneshot::Sender<()>,
    running: nervix_primitives::task::JoinHandle<()>,
    queued: nervix_primitives::task::JoinHandle<()>,
}

impl HeldDataPathQueue {
    async fn hold(executor: &Executor) -> Self {
        let (started, has_started) = nervix_primitives::sync::oneshot::channel::<()>();
        let (release, released) = nervix_primitives::sync::oneshot::channel::<()>();
        let holder = executor.clone();
        let holding_charge = executor
            .try_reserve(nervix_execution::DataKind::Completion, 1)
            .assured("the untouched total has room for one byte");
        let running = nervix_primitives::task::spawn(async move {
            holder
                .run_behind(
                    CpuSemaphore::DataPath,
                    holding_charge,
                    move |_charge, _cancellation| {
                        started
                            .send(())
                            .assured("the check waits for the holding job to run");
                        released
                            .blocking_recv()
                            .assured("the check releases the permit before it ends");
                    },
                )
                .await
                .assured("the holding job takes the semaphore's only permit");
        });
        // The job holds the semaphore's only permit once it reports.
        has_started
            .await
            .assured("the holding job reports once it holds the permit");

        let (queued_in, is_queued) = nervix_primitives::sync::oneshot::channel::<()>();
        let waiter = executor.clone();
        let queued_charge = executor
            .try_reserve(nervix_execution::DataKind::Completion, 1)
            .assured("the node's total has room for one more byte");
        let queued = nervix_primitives::task::spawn(async move {
            announce_once_pending(
                waiter.run_behind(
                    CpuSemaphore::DataPath,
                    queued_charge,
                    |_charge, _cancellation| (),
                ),
                queued_in,
            )
            .await
            .assured("the queued job runs once the permit frees");
        });
        is_queued
            .await
            .assured("the queued job reports once it waits behind the held permit");
        Self {
            release,
            running,
            queued,
        }
    }

    async fn release(self) {
        self.release
            .send(())
            .assured("the holding job waits for its release");
        self.running
            .await
            .assured("the holding job ends once released");
        self.queued
            .await
            .assured("the queued job ends once it had the permit");
    }
}

/// A delivery waits for a data-path permit while another task quiesces or stops the
/// ingestor. Only that interruption can end the wait, so a waiter that registered
/// after reading the state it waits on would never wake, which Shuttle reports as a
/// deadlock. Once it ends, the payload is back at the front of its buffer, counted as it
/// was.
fn interrupted_delivery_keeps_its_payload(interruption: Interruption) {
    shuttle::future::block_on(async move {
        let metrics = RuntimeMetrics::default();
        let metric_labels = metrics.register_ingestor_quiesce(
            &domain("default"),
            &named("paused_ingestor"),
            nervix_models::Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
        );
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::EndpointBuffer {
                max_size: "1MiB".to_string(),
                response: nervix_models::EndpointPauseResponse::Immediate,
            },
            metrics,
            metric_labels,
        ));
        control.engage(IngestorQuiesceCause::EntityHold);
        let intake = control.intake(
            BufferedIngestPayload::new(
                b"retained",
                BufferedIngestMetadata::without_headers(),
                Timestamp::from_unix_nanos(1),
            ),
            true,
        );
        assert!(matches!(intake, IngestorQuiesceIntake::Buffered));
        control.release(IngestorQuiesceCause::EntityHold);
        let retained = control.counters();

        let executor = single_worker_executor();
        let held = HeldDataPathQueue::hold(&executor).await;
        let (shutdown_tx, shutdown) = watch::channel(false);
        let delivery = control
            .take_buffered()
            .assured("a released control hands out its retained payload");
        let interrupter = nervix_primitives::task::spawn({
            let control = control.clone();
            async move {
                match interruption {
                    Interruption::Quiesce => {
                        control.engage(IngestorQuiesceCause::EntityHold);
                    }
                    Interruption::Shutdown => {
                        shutdown_tx.send_replace(true);
                    }
                }
                // The sender outlives the delivery either way, so a dropped sender never
                // stands in for the interruption under check.
                shutdown_tx
            }
        });

        let charge = executor
            .try_reserve(nervix_execution::DataKind::Completion, 1)
            .assured("the node's total has room for one more byte");
        let unfolding =
            executor.run_behind(CpuSemaphore::DataPath, charge, |_charge, _cancellation| ());
        let outcome = delivery.run_until_interrupted(&shutdown, unfolding).await;
        assert!(
            outcome.is_none(),
            "only the interruption ends a wait for a place that never frees"
        );
        assert_eq!(
            control.counters(),
            retained,
            "a payload out for delivery stays counted"
        );
        drop(delivery);
        assert_eq!(
            control.counters(),
            retained,
            "an interrupted delivery returns its payload counted as it was"
        );
        let _shutdown_tx = interrupter
            .await
            .assured("the interrupting task returns the shutdown sender");

        if let Interruption::Quiesce = interruption {
            control.release(IngestorQuiesceCause::EntityHold);
        }
        let returned = control
            .take_buffered()
            .assured("the returned payload is back at the front of the buffer")
            .finish();
        assert_eq!(returned.payload(), b"retained");
        assert_eq!(control.counters().buffered_records, 0);
        held.release().await;
    });
}

#[test]
fn shuttle_a_new_quiesce_ends_a_delivery_waiting_for_a_data_path_permit() {
    check_interleavings(|| interrupted_delivery_keeps_its_payload(Interruption::Quiesce));
}

#[test]
fn shuttle_a_shutdown_ends_a_delivery_waiting_for_a_data_path_permit() {
    check_interleavings(|| interrupted_delivery_keeps_its_payload(Interruption::Shutdown));
}

/// What ends the wait of a live payload for a data-path permit that never frees.
#[derive(Debug, Clone, Copy)]
enum LiveInterruption {
    BufferingQuiesce,
    Stop,
}

/// A live payload the open control let dispatch waits for a data-path permit while another
/// task quiesces the ingestor under `BUFFER` or stops it. Only that
/// interruption can end the wait, so a waiter that registered after reading the decision
/// it watches would never wake, which Shuttle reports as a deadlock. A new decision is the
/// one the payload is decided under next, and the buffer retains it, counted with its
/// bytes; a stop leaves nothing retained.
fn interrupted_live_delivery(interruption: LiveInterruption) {
    shuttle::future::block_on(async move {
        let metrics = RuntimeMetrics::default();
        let metric_labels = metrics.register_ingestor_quiesce(
            &domain("default"),
            &named("paused_ingestor"),
            nervix_models::Unit::SINGLE,
            None,
            nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
        );
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Buffer {
                max_size: "1MiB".to_string(),
                overflow: IngestQuiesceOverflow::DropOldest,
            },
            metrics,
            metric_labels,
        ));
        let mut decided = control.observation();
        let intake = control.intake(
            BufferedIngestPayload::new(
                b"live",
                BufferedIngestMetadata::without_headers(),
                Timestamp::from_unix_nanos(1),
            ),
            false,
        );
        let IngestorQuiesceIntake::Dispatch(live) = intake else {
            panic!("an open control lets a live payload dispatch");
        };

        let executor = single_worker_executor();
        let held = HeldDataPathQueue::hold(&executor).await;
        let (stop_tx, mut stop) = watch::channel(false);
        let interrupter = nervix_primitives::task::spawn({
            let control = control.clone();
            async move {
                match interruption {
                    LiveInterruption::BufferingQuiesce => {
                        control.engage(IngestorQuiesceCause::EntityHold);
                    }
                    LiveInterruption::Stop => {
                        stop_tx.send_replace(true);
                    }
                }
                // The sender outlives the delivery either way, so a dropped sender never
                // stands in for the interruption under check.
                stop_tx
            }
        });

        let charge = executor
            .try_reserve(nervix_execution::DataKind::Completion, 1)
            .assured("the node's total has room for one more byte");
        let unfolding =
            executor.run_behind(CpuSemaphore::DataPath, charge, |_charge, _cancellation| ());
        let end = control
            .run_until_redecided(&mut decided, &mut stop, unfolding)
            .await;
        let _stop_tx = interrupter
            .await
            .assured("the interrupting task returns the stop sender");

        match interruption {
            LiveInterruption::BufferingQuiesce => {
                assert!(
                    matches!(end, LiveDeliveryEnd::Redecide),
                    "only the new decision ends a wait for a place that never frees: {end:?}"
                );
                assert!(
                    decided.is_quiesced(),
                    "the payload is decided next under the decision that ended its wait"
                );
                assert!(matches!(
                    control.intake(live, false),
                    IngestorQuiesceIntake::Buffered
                ));
                assert_eq!(control.counters().buffered_records, 1);
                assert_eq!(control.counters().buffered_bytes, b"live".len());
                control.release(IngestorQuiesceCause::EntityHold);
            }
            LiveInterruption::Stop => {
                assert!(
                    matches!(end, LiveDeliveryEnd::Stopped),
                    "only the stop ends a wait for a place that never frees: {end:?}"
                );
                assert_eq!(control.counters(), IngestorQuiesceCounters::default());
            }
        }
        held.release().await;
    });
}

#[test]
fn shuttle_a_new_quiesce_decides_again_on_a_live_payload_waiting_for_a_data_path_permit() {
    check_interleavings(|| {
        interrupted_live_delivery(LiveInterruption::BufferingQuiesce);
    });
}

#[test]
fn shuttle_a_stop_ends_a_live_payload_waiting_for_a_data_path_permit() {
    check_interleavings(|| interrupted_live_delivery(LiveInterruption::Stop));
}

fn received(bytes: &'static [u8]) -> BufferedIngestPayload {
    BufferedIngestPayload::new(
        bytes,
        BufferedIngestMetadata::without_headers(),
        Timestamp::from_unix_nanos(1),
    )
}

/// A paused buffering ingestor whose domain begins stopping while earlier records are still
/// retained: a payload it receives while the stop's intake engages is always retained behind the
/// earlier records so it never jumps ahead of them; nothing retained replays into the stopping
/// graph, polling ends and no endpoint request is admitted. A stop that is called off resumes the
/// domain, whose release of both holds replays every retained record in arrival order.
fn intake_racing_the_stop_of_a_paused_buffering_ingestor() {
    // A whole runtime is far heavier than one execution of this model needs, so the
    // control takes the metrics it records into directly.
    let metrics = RuntimeMetrics::default();
    let metric_labels = metrics.register_ingestor_quiesce(
        &domain("default"),
        &named("paused_ingestor"),
        nervix_models::Unit::SINGLE,
        None,
        nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Endpoint),
    );
    let control = Arc::new(IngestorQuiesceControl::new(
        IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        },
        metrics,
        metric_labels,
    ));
    control.engage(IngestorQuiesceCause::DomainPause);
    assert!(matches!(
        control.intake(received(b"retained"), false),
        IngestorQuiesceIntake::Buffered
    ));
    let intake = thread::spawn({
        let control = control.clone();
        move || match control.intake(received(b"racing"), false) {
            IngestorQuiesceIntake::Buffered => {}
            other => panic!(
                "a payload racing a stop while earlier records are still retained must stay \
                 behind them instead of jumping ahead: {other:?}"
            ),
        }
    });
    let stop = thread::spawn({
        let control = control.clone();
        move || {
            control.engage(IngestorQuiesceCause::DomainStop);
            assert!(
                control.take_buffered().is_none(),
                "a stopping ingestor replayed what its pause retained"
            );
            assert_eq!(
                control.endpoint_admission(),
                Err(None),
                "a stopping ingestor admitted an endpoint request"
            );
            assert!(
                control.should_skip_poll(),
                "a stopping ingestor polled its source"
            );
        }
    });
    intake.join().assured(
        "Shuttle fails the whole execution when a model thread panics, so no join observes one",
    );
    stop.join().assured(
        "Shuttle fails the whole execution when a model thread panics, so no join observes one",
    );

    // What the stop's teardown counts and discards is both retained records in arrival order.
    assert_eq!(control.counters().buffered_records, 2);
    // A stopping domain keeps its pause's hold until it runs again, and releasing it
    // alone leaves the stop's intake ended.
    control.release(IngestorQuiesceCause::DomainPause);
    assert!(
        control.take_buffered().is_none(),
        "releasing the pause's hold replayed retained payloads while the stop held"
    );
    control.release(IngestorQuiesceCause::DomainStop);
    let mut replayed = Vec::new();
    while let Some(delivery) = control.take_buffered() {
        replayed.push(delivery.finish().payload().to_vec());
    }
    assert_eq!(
        replayed,
        vec![b"retained".to_vec(), b"racing".to_vec()],
        "a stop called off replays everything its pause retained in arrival order"
    );
    assert_eq!(control.counters().buffered_records, 0);
}

#[test]
fn shuttle_a_payload_racing_the_stop_of_a_paused_buffering_ingestor_is_retained_for_the_cut_or_dispatched()
 {
    check_interleavings(intake_racing_the_stop_of_a_paused_buffering_ingestor);
}
