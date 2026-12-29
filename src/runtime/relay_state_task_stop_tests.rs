//! Materialized relay unit state task stop tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a relay unit's state task is waited for until it finishes the work
//!   in its hands when a graceful stop ends it, within the limit of the stop's operation when it
//!   has one, and is ended at once when an enforced stop does.
//! - **Depends on.** The relay state task's handle.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc, oneshot, watch,
    },
    task::JoinHandle,
    time::{Instant, sleep},
};

use super::*;

/// The handle of a state task that runs `task`, and what tells the task to stop.
fn state_task(
    task: impl FnOnce(watch::Receiver<bool>) -> JoinHandle<()>,
) -> (RelayStateTask, mpsc::Receiver<RelayStateCommand>) {
    let (shutdown, stopping) = watch::channel(false);
    let (commands, command_rx) = mpsc::channel(1);
    let state = RelayStateTask {
        shutdown,
        unit: Unit::SINGLE,
        task: task(stopping),
        commands,
        change_turn: ChangeTurn::of_new_task(),
    };
    (state, command_rx)
}

#[nervix_primitives::test(start_paused = true)]
async fn a_graceful_stop_waits_past_its_report_threshold_for_the_state_task_to_finish() {
    let report_after = Duration::from_millis(10);
    let finished = Arc::new(AtomicBool::new(false));
    let (release, released) = oneshot::channel::<()>();
    let task_finished = finished.clone();
    let (state, _commands) = state_task(|mut stopping| {
        nervix_primitives::task::spawn(async move {
            stopping
                .wait_for(|stopping| *stopping)
                .await
                .discarded("the state task's handle holds the sender for the whole test");
            released
                .await
                .discarded("the test releases the task once its stop is waiting");
            task_finished.store(true, Ordering::Release);
        })
    });
    let stopping =
        nervix_primitives::task::spawn(state.stop(TaskStopWait::Finish { report_after }));
    // Well past the report threshold the stop still waits, and the task is still finishing.
    sleep(report_after * 100).await;
    assert!(!stopping.is_finished());
    release
        .send(())
        .discarded("the state task waits for its release");
    stopping
        .await
        .assured("the stop task joins")
        .assured("a state task that finished its work stops cleanly");
    assert!(finished.load(Ordering::Acquire));
}

#[nervix_primitives::test]
async fn an_enforced_stop_ends_a_state_task_that_would_never_end_at_once() {
    let (state, _commands) = state_task(|_| nervix_primitives::task::spawn(std::future::pending()));
    state
        .stop(TaskStopWait::Now)
        .await
        .assured("an enforced stop ends the state task as it asked");
}

/// A graceful stop within the limit of its operation, such as a node's terminal teardown, waits for
/// a state task until the limit passes, then ends the task still finishing the work in its hands
/// and reports that it did not stop cleanly.
#[nervix_primitives::test(start_paused = true)]
async fn a_state_task_still_finishing_when_its_stop_limit_passes_is_ended_and_reported() {
    let limit_after = Duration::from_secs(60);
    let (state, _commands) = state_task(|_| nervix_primitives::task::spawn(std::future::pending()));
    let started = Instant::now();
    let error = state
        .stop(TaskStopWait::FinishWithin {
            report_after: Duration::from_millis(10),
            limit: started + limit_after,
        })
        .await
        .expect_err("a state task the limit ended did not stop cleanly");
    assert_eq!(
        started.elapsed(),
        limit_after,
        "the stop waits for the state task until its limit passes, and not longer"
    );
    assert!(
        matches!(
            error.current_context(),
            RelayStateTaskStopError::LimitPassed
        ),
        "the report says that the limit ended the task: {error:?}"
    );
}

#[nervix_primitives::test]
async fn a_state_task_cancelled_before_it_ended_fails_its_stop_with_the_cause() {
    let (state, _commands) = state_task(|_| {
        let task = nervix_primitives::task::spawn(std::future::pending());
        task.abort();
        task
    });
    let error = state
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect_err("a cancelled state task must fail its stop");
    assert!(matches!(
        error.current_context(),
        RelayStateTaskStopError::Join
    ));
    assert!(error.contains::<nervix_primitives::task::Cancelled>());
}
