//! Relay task stop tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a relay's owner and state tasks are waited for until they finish
//!   the work in their hands when a graceful stop ends them, within the limit of the stop's
//!   operation when it has one, and are ended at once when an enforced stop does. Tests that an
//!   owner told to hand on under a hold empties for as long as its reader takes batches, and keeps
//!   them where it takes none. Tests that an owner whose rows end in state that is left behind
//!   hands them on and has their source send them again.
//! - **Depends on.** The runtime relay boundary and its relay task handles.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_primitives::{
    sync::{Arc, watch},
    time::{Instant, sleep},
};
use nonzero_ext::nonzero;

use super::*;
use crate::{
    runtime::relay_owner_order::RelayOwnerHandOnOutcome,
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// A relay task fixture that its stop tells to end: once told, it waits for the test's release and
/// then finishes, recording that it did.
struct FinishingRelayTask {
    finished: Arc<AtomicBool>,
    release: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl FinishingRelayTask {
    /// Starts the fixture, which `told_to_end` tells to end once it holds for what `signal`
    /// carries.
    fn spawn<T: Send + Sync + 'static>(
        mut signal: watch::Receiver<T>,
        told_to_end: fn(&T) -> bool,
    ) -> Self {
        let finished = Arc::new(AtomicBool::new(false));
        let (release, released) = oneshot::channel();
        let task_finished = finished.clone();
        let task = nervix_primitives::task::spawn(async move {
            signal
                .wait_for(told_to_end)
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
    } = FinishingRelayTask::spawn(state_shutdown_rx, |stopping| *stopping);
    let state = RelayStateTask {
        shutdown: state_shutdown,
        unit: Unit::SINGLE,
        task,
        commands,
        change_turn: crate::runtime::state_change::ChangeTurn::of_new_task(),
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

    let (orders, followed) = watch::channel(RelayOwnerOrder::Serve);
    let FinishingRelayTask {
        finished,
        release,
        task,
    } = FinishingRelayTask::spawn(followed, |order| matches!(order, RelayOwnerOrder::End));
    let (tenure, _tenure_rx) = watch::channel(UnitTenure::Stays);
    let owner = RelayOwnerTask {
        orders,
        tenure,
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
        change_turn: crate::runtime::state_change::ChangeTurn::of_new_task(),
    };
    state
        .stop(crate::runtime::TaskStopWait::Now)
        .await
        .assured("an enforced stop ends the state task as it asked");

    let (orders, _followed) = watch::channel(RelayOwnerOrder::Serve);
    let (tenure, _tenure_rx) = watch::channel(UnitTenure::Stays);
    let owner = RelayOwnerTask {
        orders,
        tenure,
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
        change_turn: crate::runtime::state_change::ChangeTurn::of_new_task(),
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

    let (orders, _followed) = watch::channel(RelayOwnerOrder::Serve);
    let (tenure, _tenure_rx) = watch::channel(UnitTenure::Stays);
    let owner = RelayOwnerTask {
        orders,
        tenure,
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

/// A relay whose owner runs here, with one reader. The owner's buffer has room for two batches, and
/// the reader's queue for one.
struct OwnedRelay {
    services: Arc<RelayBoundaryServices>,
    owned: RelayUnitRef,
    owner: RelayOwnerTask,
}

impl OwnedRelay {
    fn start() -> (Self, RelayRuntimeFanIn) {
        Self::start_with(AckMode::Attached)
    }

    /// The relay with a reader that reads in `mode`.
    fn start_with(mode: AckMode) -> (Self, RelayRuntimeFanIn) {
        let services = Arc::new(RelayBoundaryServices::new(
            RelayBoundaryFanout::direct_with_capacity(nonzero!(2usize)),
            0,
            0,
            Vec::new(),
            None,
            RelayPartitioning::Whole,
            Arc::new(crate::runtime_ack::AckRootTracker::default()),
        ));
        let reader = services.add_local_runtime_consumer(mode);
        let relay = named::<RelayName>("orders");
        let owner = Runtime::default()
            .spawn_relay_owner_task(
                &domain("default"),
                &relay,
                Unit::SINGLE,
                services.clone(),
                None,
            )
            .assured("the relay has the one unit of an unpartitioned relay");
        let relay = Self {
            services,
            owned: RelayUnitRef::new(relay, Unit::SINGLE),
            owner,
        };
        (relay, reader)
    }

    /// Puts a batch of the one record `value` into the owner's buffer, which has room for it.
    async fn send(&self, value: i64) {
        self.send_for(value, AckSet::empty()).await;
    }

    /// As [`Self::send`], from a source that waits for the answer to the record.
    async fn send_and_wait(&self, value: i64) -> AckCompletion {
        let (source, answer) = AckSet::root();
        self.send_for(value, source.clone()).await;
        source.ack_success();
        answer
    }

    async fn send_for(&self, value: i64, acks: AckSet) {
        let batch = RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
            acks,
        )
        .assured("the record matches the relay's schema");
        let taken = self
            .services
            .enqueue_owner_batch(&batch, Unit::SINGLE)
            .await;
        assert!(taken.is_ok(), "the owner of a running relay takes a batch");
    }

    /// Holds the relay as a swap does, producers and the owner's hand-on alike.
    fn hold(&self) -> RelayDispatchGateLease {
        RelayDispatchGateLease::engage(
            self.services.fanout.dispatch_gate(),
            Instant::now() + Duration::from_secs(86_400),
            "local scheduled node swap",
        )
    }

    /// Orders the owner to hand on all it holds in spite of the hold, and waits for its answer.
    async fn hand_on(&self, per_batch: Duration) -> RelayOwnerHandOnOutcome {
        let (order, mut answers) =
            RelayOwnerOrder::to_hand_on(std::collections::BTreeSet::from([self.owned.clone()]));
        self.owner.follow(order);
        answers.until_emptied(per_batch).await
    }
}

/// The value of the next batch `reader` gets.
async fn next_value(reader: &mut RelayRuntimeFanIn) -> Option<RuntimeValue> {
    let batch = reader
        .recv()
        .await
        .assured("the relay outlives its reader in these tests");
    batch_value(&batch.batch, "value")
}

/// Waits until the one place in the queue of `reader` is taken.
async fn until_full(reader: &RelayRuntimeFanIn) {
    while reader.pending_len() == 0 {
        nervix_primitives::task::consume_budget().await;
        sleep(Duration::from_millis(1)).await;
    }
}

/// The swap gives up and leaves the owner where it is. A batch the owner was handing on under the
/// order is still on its way then, so the next hold has to wait for it as for any other.
#[nervix_primitives::test(start_paused = true)]
async fn an_owner_told_to_hand_on_keeps_what_its_reader_does_not_take() {
    let per_batch = Duration::from_secs(30);
    let (relay, mut reader) = OwnedRelay::start();
    relay.send(1).await;
    until_full(&reader).await;
    // The hold comes before the owner has taken the second batch out of its buffer.
    relay.send(2).await;
    let mut hold = relay.hold();
    assert!(
        hold.wait_quiescent().await,
        "nothing is on its way out of the relay"
    );

    assert_eq!(
        relay.hand_on(per_batch).await,
        RelayOwnerHandOnOutcome::Stalled {
            owner: relay.owned.clone(),
        }
    );
    relay.owner.follow(RelayOwnerOrder::Serve);
    drop(hold);

    let mut next_hold = relay.hold();
    {
        let fence = next_hold.wait_quiescent();
        tokio::pin!(fence);
        assert!(
            futures_util::poll!(fence.as_mut()).is_pending(),
            "the second batch is still on its way"
        );
        assert_eq!(next_value(&mut reader).await, Some(RuntimeValue::I64(1)));
        assert!(fence.await, "the reader has room for the second batch now");
    }
    drop(next_hold);

    relay.send(3).await;
    for value in 2..=3 {
        assert_eq!(
            next_value(&mut reader).await,
            Some(RuntimeValue::I64(value)),
            "the owner serves on, and each batch comes once and in order"
        );
    }
    assert_eq!(reader.pending_len(), 0);
}

/// The reader takes a batch every twenty seconds, so all of them together take longer than the time
/// one batch may take.
#[nervix_primitives::test(start_paused = true)]
async fn an_owner_told_to_hand_on_empties_for_as_long_as_its_reader_takes_batches() {
    let per_batch = Duration::from_secs(30);
    let (relay, mut reader) = OwnedRelay::start();
    relay.send(1).await;
    until_full(&reader).await;
    relay.send(2).await;
    relay.send(3).await;
    let mut hold = relay.hold();
    assert!(
        hold.wait_quiescent().await,
        "nothing is on its way out of the relay"
    );
    let started = Instant::now();
    let reading = nervix_primitives::task::spawn(async move {
        let mut values = Vec::new();
        for _ in 0..3 {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_secs(20)).await;
            values.push(next_value(&mut reader).await);
        }
        values
    });

    assert_eq!(
        relay.hand_on(per_batch).await,
        RelayOwnerHandOnOutcome::Emptied
    );
    assert!(started.elapsed() > per_batch);
    assert_eq!(
        relay.services.fanout.owner_buffer_len(Unit::SINGLE),
        Some((0, 2)),
        "an owner that answered holds nothing any more"
    );
    relay
        .owner
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: per_batch,
        })
        .await
        .assured("an owner that holds nothing ends under the hold");
    let mut expected = Vec::new();
    for value in 1..=3 {
        expected.push(Some(RuntimeValue::I64(value)));
    }
    assert_eq!(
        reading.await.assured("the reader takes every batch"),
        expected
    );
}

/// Another node has gone on without the state that the relay's rows end in here. The reader gets
/// each row all the same, and the row's source learns that it has to send it again.
#[rstest::rstest]
#[nervix_primitives::test]
async fn an_owner_whose_rows_end_in_state_left_behind_hands_them_on_and_refuses_them(
    #[values(AckMode::Attached, AckMode::Detached)] mode: AckMode,
) {
    let (relay, mut reader) = OwnedRelay::start_with(mode);
    for (value, left_behind) in [(1, false), (2, true), (3, false)] {
        if left_behind {
            UnitTenure::leave_state_behind(&relay.owner.tenure);
        } else {
            UnitTenure::keep_state(&relay.owner.tenure);
        }
        let answer = relay.send_and_wait(value).await;
        let batch = reader
            .recv()
            .await
            .assured("the relay outlives its reader in these tests");
        assert_eq!(
            batch_value(&batch.batch, "value"),
            Some(RuntimeValue::I64(value))
        );
        batch.ack_success();
        let mut expected = AckOutcome::Ack;
        if left_behind {
            expected = AckOutcome::NoAck(RelayRefusal::StateLeftBehind.to_string());
        }
        assert_eq!(answer.wait().await, expected);
    }
}
