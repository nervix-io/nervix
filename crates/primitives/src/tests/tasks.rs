//! The contract of task handles, of reads outside the cooperative budget and of futures polled
//! within it, which every mode's backend keeps.
//!
//! The ordinary build runs the scripts on Tokio's runtime, where the abort-on-drop handle is Tokio
//! Util's, and the Shuttle build inside a Shuttle execution, where it is this crate's own over
//! Shuttle's join handle.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};

use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::ResultExt as _;

use crate::{
    sync::oneshot,
    task::{AbortOnDropHandle, Cancelled, consume_budget, spawn, unconstrained, within_budget},
};

/// More delivered values than Tokio's cooperative budget lets one task poll read.
const READS_BEYOND_ONE_BUDGET: usize = 300;

/// Futures enough in one set for a turn that polls all of them to stand out from one that ends
/// with its budget.
#[cfg(not(feature = "shuttle"))]
const READS_OF_A_LONG_SET: usize = 4_096;

/// `count` oneshot receivers, the `n`th already holding `n`.
fn delivered_values(count: usize) -> Vec<oneshot::Receiver<usize>> {
    let mut receivers = Vec::with_capacity(count);
    for value in 0..count {
        let (sender, receiver) = oneshot::channel();
        sender
            .send(value)
            .assured("the receiver is held below, so the value is delivered");
        receivers.push(receiver);
    }
    receivers
}

/// Whether `read` has a value now, polled once without waiting for one.
#[cfg(not(feature = "shuttle"))]
fn is_ready<F: Future + Unpin>(read: &mut F) -> bool {
    let mut context = Context::from_waker(Waker::noop());
    Pin::new(read).poll(&mut context).is_ready()
}

/// In one synchronous pass, a task that reads more delivered values than its cooperative budget
/// allows finds a later value not ready, though it has arrived.
///
/// This is the control for [`unconstrained_reads_take_every_delivered_value`]: it shows that the
/// pass below spends the runtime's budget, so that check does not pass for want of one. Only a
/// runtime that keeps a budget runs it, and Shuttle keeps none.
#[cfg(not(feature = "shuttle"))]
pub(super) async fn a_spent_budget_leaves_delivered_values_unread() {
    let mut receivers = delivered_values(READS_BEYOND_ONE_BUDGET);
    let mut refused_a_delivered_value = false;
    for receiver in &mut receivers {
        if !is_ready(receiver) {
            refused_a_delivered_value = true;
        }
    }
    assert!(
        refused_a_delivered_value,
        "the pass spends the task's cooperative budget"
    );
}

/// A future polled outside the cooperative budget reads a value that has arrived, however many
/// reads the task made before it in the same poll.
pub(super) async fn unconstrained_reads_take_every_delivered_value() {
    let mut receivers = delivered_values(READS_BEYOND_ONE_BUDGET);
    for (expected, receiver) in receivers.iter_mut().enumerate() {
        let mut read = unconstrained(receiver);
        let mut context = Context::from_waker(Waker::noop());
        let Poll::Ready(value) = Pin::new(&mut read).poll(&mut context) else {
            panic!("value {expected} arrived before the read, which reads it outside the budget");
        };
        assert_eq!(
            value.assured("the value was sent before its sender was dropped"),
            expected
        );
    }
}

/// The polls a set makes while it runs `futures` to their end in one task.
#[cfg(not(feature = "shuttle"))]
async fn polls_of_a_set<F: Future>(futures: Vec<F>) -> usize {
    let polls = std::cell::Cell::new(0_usize);
    let mut set = FuturesUnordered::new();
    for future in futures {
        let mut future = Box::pin(future);
        let polls = &polls;
        set.push(std::future::poll_fn(move |context| {
            polls.set(
                polls
                    .get()
                    .checked_add(1)
                    .expect("the test counts few polls"),
            );
            future.as_mut().poll(context)
        }));
    }
    while set.next().await.is_some() {
        consume_budget().await;
    }
    polls.get()
}

/// A set whose futures read delivered values goes on polling all of them once its task's budget is
/// spent, turn after turn, though none can read.
///
/// This is the control for [`a_long_set_within_the_budget_polls_each_future_about_once`]: it shows
/// that the set there spends the runtime's budget many times over.
#[cfg(not(feature = "shuttle"))]
pub(super) async fn a_long_set_beyond_the_budget_polls_all_its_futures_every_turn() {
    let polls = polls_of_a_set(delivered_values(READS_OF_A_LONG_SET)).await;
    assert!(
        polls > 4 * READS_OF_A_LONG_SET,
        "the set polls its {READS_OF_A_LONG_SET} futures on every turn, {polls} times in all"
    );
}

/// The turn of a task whose budget is spent ends with the next futures of its set that are polled
/// within the budget, so the set polls few futures more than have something to read.
#[cfg(not(feature = "shuttle"))]
pub(super) async fn a_long_set_within_the_budget_polls_each_future_about_once() {
    let mut reads = Vec::with_capacity(READS_OF_A_LONG_SET);
    for receiver in delivered_values(READS_OF_A_LONG_SET) {
        reads.push(within_budget(receiver));
    }
    let polls = polls_of_a_set(reads).await;
    assert!(
        polls < 2 * READS_OF_A_LONG_SET,
        "the set of {READS_OF_A_LONG_SET} futures polls each about once, not {polls} times in all"
    );
}

/// Futures polled within the budget all finish, with what each has read, however many turns of
/// their task that takes.
pub(super) async fn futures_within_the_budget_all_finish() {
    let mut set = FuturesUnordered::new();
    for receiver in delivered_values(READS_BEYOND_ONE_BUDGET) {
        set.push(within_budget(receiver));
    }
    let mut read = Vec::with_capacity(READS_BEYOND_ONE_BUDGET);
    while let Some(value) = set.next().await {
        consume_budget().await;
        read.push(value.assured("the value was sent before its sender was dropped"));
    }
    read.sort_unstable();
    let expected: Vec<usize> = (0..READS_BEYOND_ONE_BUDGET).collect();
    assert_eq!(read, expected);
}

/// An abort-on-drop handle hands over its task's output, ends its task on request, and ends it when
/// the handle is dropped.
pub(super) async fn abort_on_drop_handles_end_their_tasks() {
    let finished = AbortOnDropHandle::new(spawn(async { 7_u8 }));
    assert_eq!(finished.await.assured("the task returns a constant"), 7);

    let requested = AbortOnDropHandle::new(spawn(std::future::pending::<u8>()));
    requested.abort();
    let ended = requested.await;
    assert_eq!(ended, Err(Cancelled));

    // The task holds the sender until it ends, so the receiver learns when the task's future is
    // dropped.
    let (mut held, released) = oneshot::channel::<()>();
    let dropped = AbortOnDropHandle::new(spawn(async move { held.closed().await }));
    drop(dropped);
    assert!(released.await.is_err());
}

/// A task's panic is never the value of its join: the join re-raises it, with its original payload,
/// in the task that awaits it, whether the task is joined by its handle, through a set, or as the
/// set shuts down. Only the ordinary runtime runs it, since Shuttle ends an execution at its first
/// panic; the catch below stands for the test's own boundary.
#[cfg(not(feature = "shuttle"))]
pub(super) async fn a_joined_panic_re_raises_in_the_awaiting_task() {
    use futures_util::FutureExt as _;
    use meticulous::OptionExt as _;

    use crate::task::{JoinHandle, JoinSet};

    fn payload(rejoined: std::thread::Result<impl Sized>) -> &'static str {
        let Err(payload) = rejoined else {
            panic!("a panicked task's join never returns a value");
        };
        payload
            .downcast_ref::<&'static str>()
            .copied()
            .assured("every task below panics with a fixed message")
    }

    let task: JoinHandle<u8> = spawn(async { std::panic::panic_any("the joined task's panic") });
    let rejoined = std::panic::AssertUnwindSafe(task).catch_unwind().await;
    assert_eq!(payload(rejoined), "the joined task's panic");

    let mut set = JoinSet::<u8>::new();
    set.spawn(async { std::panic::panic_any("a set member's panic") });
    let rejoined = std::panic::AssertUnwindSafe(set.join_next())
        .catch_unwind()
        .await;
    assert_eq!(payload(rejoined), "a set member's panic");

    let mut set = JoinSet::<u8>::new();
    let (started, began) = oneshot::channel::<()>();
    set.spawn(async move {
        started
            .send(())
            .assured("the test awaits the start before it shuts the set down");
        std::panic::panic_any("a shut down member's panic")
    });
    // The member panics in the poll that sent the start, which an abort cannot interrupt, so the
    // shutdown that follows joins its panic.
    began.await.assured("the member sends before it panics");
    let rejoined = std::panic::AssertUnwindSafe(set.shutdown())
        .catch_unwind()
        .await;
    assert_eq!(payload(rejoined), "a shut down member's panic");
}
