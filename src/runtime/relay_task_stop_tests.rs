//! Relay task stop tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a relay's owner and state tasks are waited for until they finish
//!   the work in their hands when a graceful stop ends them, within the limit of the stop's
//!   operation when it has one, and are ended at once when an enforced stop does.
//! - **Depends on.** The runtime relay boundary and its relay task handles.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_primitives::{
    sync::{Arc, watch},
    time::sleep,
};

use super::*;

/// A relay task fixture whose stop is signalled through `shutdown`: once signalled, it waits for
/// the test's release and then finishes, recording that it did.
struct FinishingRelayTask {
    finished: Arc<AtomicBool>,
    release: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl FinishingRelayTask {
    fn spawn(mut shutdown: watch::Receiver<bool>) -> Self {
        let finished = Arc::new(AtomicBool::new(false));
        let (release, released) = oneshot::channel();
        let task_finished = finished.clone();
        let task = nervix_primitives::task::spawn(async move {
            shutdown
                .wait_for(|stopping| *stopping)
                .await
                .discarded("the fixture's stop owner holds the sender for the whole test");
            released
                .await
                .discarded("the test releases the fixture once its stop is waiting");
            task_finished.store(true, Ordering::Release);
        });
        Self {
            finished,
            release,
            task,
        }
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_graceful_relay_task_stop_waits_past_its_report_threshold_for_the_task_to_finish() {
    let report_after = Duration::from_millis(10);
    let (state_shutdown, state_shutdown_rx) = watch::channel(false);
    let (commands, _command_rx) = mpsc::channel(1);
    let FinishingRelayTask {
        finished,
        release,
        task,
    } = FinishingRelayTask::spawn(state_shutdown_rx);
    let state = RelayStateTask {
        shutdown: state_shutdown,
        unit: Unit::SINGLE,
        task,
        commands,
        change_turn: crate::runtime::state_change::ChangeTurn::default(),
    };
    let stopping = nervix_primitives::task::spawn(
        state.stop(crate::runtime::TaskStopWait::Finish { report_after }),
    );
    // Well past the report threshold the stop still waits, and the task is still finishing.
    sleep(report_after * 100).await;
    assert!(!stopping.is_finished());
    release
        .send(())
        .discarded("the fixture task waits for its release");
    stopping
        .await
        .assured("the stop task joins")
        .assured("a state task that finished its work stops cleanly");
    assert!(finished.load(Ordering::Acquire));

    let (owner_shutdown, owner_shutdown_rx) = watch::channel(false);
    let FinishingRelayTask {
        finished,
        release,
        task,
    } = FinishingRelayTask::spawn(owner_shutdown_rx);
    let owner = RelayOwnerTask {
        shutdown: owner_shutdown,
        task,
    };
    let stopping = nervix_primitives::task::spawn(
        owner.stop(crate::runtime::TaskStopWait::Finish { report_after }),
    );
    sleep(report_after * 100).await;
    assert!(!stopping.is_finished());
    release
        .send(())
        .discarded("the fixture task waits for its release");
    stopping
        .await
        .assured("the stop task joins")
        .assured("an owner task that finished its work stops cleanly");
    assert!(finished.load(Ordering::Acquire));
}

#[nervix_primitives::test]
async fn an_enforced_relay_task_stop_ends_a_task_that_would_never_end_at_once() {
    let (state_shutdown, _state_shutdown_rx) = watch::channel(false);
    let (commands, _command_rx) = mpsc::channel(1);
    let state = RelayStateTask {
        shutdown: state_shutdown,
        unit: Unit::SINGLE,
        task: nervix_primitives::task::spawn(std::future::pending()),
        commands,
        change_turn: crate::runtime::state_change::ChangeTurn::default(),
    };
    state
        .stop(crate::runtime::TaskStopWait::Now)
        .await
        .assured("an enforced stop ends the state task as it asked");

    let (owner_shutdown, _owner_shutdown_rx) = watch::channel(false);
    let owner = RelayOwnerTask {
        shutdown: owner_shutdown,
        task: nervix_primitives::task::spawn(std::future::pending()),
    };
    owner
        .stop(crate::runtime::TaskStopWait::Now)
        .await
        .assured("an enforced stop ends the owner task as it asked");
}

/// A graceful stop within the limit of its operation, such as a node's terminal teardown, waits for
/// a relay task until the limit passes, then ends the task still finishing the work in its hands
/// and reports that it did not stop cleanly, naming the task.
#[nervix_primitives::test(start_paused = true)]
async fn a_relay_task_still_finishing_when_its_stop_limit_passes_is_ended_and_reported() {
    let report_after = Duration::from_millis(10);
    let limit_after = Duration::from_secs(60);
    let (state_shutdown, _state_shutdown_rx) = watch::channel(false);
    let (commands, _command_rx) = mpsc::channel(1);
    let state = RelayStateTask {
        shutdown: state_shutdown,
        unit: Unit::SINGLE,
        task: nervix_primitives::task::spawn(std::future::pending()),
        commands,
        change_turn: crate::runtime::state_change::ChangeTurn::default(),
    };
    let started = nervix_primitives::time::Instant::now();
    let state_error = state
        .stop(crate::runtime::TaskStopWait::FinishWithin {
            report_after,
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
            state_error.current_context(),
            RelayTaskStopError::LimitPassed {
                task: RelayTaskKind::State
            }
        ),
        "the report names the state task the limit ended: {state_error:?}"
    );

    let (owner_shutdown, _owner_shutdown_rx) = watch::channel(false);
    let owner = RelayOwnerTask {
        shutdown: owner_shutdown,
        task: nervix_primitives::task::spawn(std::future::pending()),
    };
    let started = nervix_primitives::time::Instant::now();
    let owner_error = owner
        .stop(crate::runtime::TaskStopWait::FinishWithin {
            report_after,
            limit: started + limit_after,
        })
        .await
        .expect_err("an owner task the limit ended did not stop cleanly");
    assert_eq!(
        started.elapsed(),
        limit_after,
        "the stop waits for the owner task until its limit passes, and not longer"
    );
    assert!(
        matches!(
            owner_error.current_context(),
            RelayTaskStopError::LimitPassed {
                task: RelayTaskKind::Owner
            }
        ),
        "the report names the owner task the limit ended: {owner_error:?}"
    );
}
