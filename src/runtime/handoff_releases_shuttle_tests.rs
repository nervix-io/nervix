//! Waiters that come and go while a node releases the hold of a planned move, explored under
//! Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariant that every release that follows a waiter's look at the count changes
//!   what the waiter holds, and that nothing else does, whichever order the leaving of another
//!   waiter, the follower's answers and the release take.
//! - **Depends on.** The production count, its follower and the map in which waiters join it, and
//!   the Shuttle runner of the model harness.
//! - **Must not know.** How a question reaches another node, or why anyone waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::oneshot;

use super::*;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

/// One waiter leaves while another joins, and the node releases a hold once the other holds a count.
/// The other joined the follower that stays for it or began one of its own, and learns of exactly
/// that release. A waiter nobody wakes is a deadlock, which Shuttle reports.
fn a_release_after_one_waiter_left_and_another_joined() {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let node = ClusterNodeName::parse("node-1").expect("the check names a valid node");
        let earlier = runtime.follow_handoff_releases(&node);
        let leaving = nervix_primitives::task::spawn(async move { drop(earlier) });
        let (counted, until_counted) = oneshot::channel();
        let joining = runtime.clone();
        let waiting = nervix_primitives::task::spawn(async move {
            let mut releases = joining.follow_handoff_releases(&node);
            let seen = *releases
                .wait_for(Option::is_some)
                .await
                .expect("a node can always ask itself");
            assert_eq!(seen, Some(0), "nothing was released yet");
            counted
                .send(())
                .expect("the check waits for the waiter's first look");
            releases
                .changed()
                .await
                .expect("a node can always ask itself");
            assert_eq!(
                *releases.borrow(),
                Some(1),
                "only a release changes the count"
            );
        });
        until_counted
            .await
            .expect("the waiter says when it holds a count");
        runtime.inner.handoff_releases.announce();
        leaving.await.assured(MODEL_TASK_JOINS);
        waiting.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_release_reaches_a_waiter_that_joined_while_another_left() {
    check_interleavings(a_release_after_one_waiter_left_and_another_joined);
}
