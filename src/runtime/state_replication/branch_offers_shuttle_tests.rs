//! The wait of an owner for its first replica, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that the assignment which gives an owner its first replica is never
//!   missed by the task that waits for it.
//! - **Depends on.** The production wait and the Shuttle runner of the model harness.
//! - **Must not know.** What the owner offers its replica, or how an assignment is committed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::{
    StdArc,
    atomic::{AtomicBool, Ordering},
    oneshot, watch,
};

use super::report_first_replica;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// A node stores an assignment that gives an owner its first replica, then announces it, while the
/// task that waits for that replica starts. Whichever comes first, the task reports the replica: a
/// task that read the assignment before it registered for the announcement could miss it and wait
/// for ever, which Shuttle reports as a deadlock.
fn an_assignment_racing_the_wait_for_a_first_replica() {
    shuttle::future::block_on(async {
        let replicated = StdArc::new(AtomicBool::new(false));
        let (assignments, announced) = watch::channel(0_u64);
        let (report, reported) = oneshot::channel();
        let waiting = nervix_primitives::task::spawn(report_first_replica(announced, report, {
            let replicated = replicated.clone();
            move || replicated.load(Ordering::SeqCst)
        }));
        replicated.store(true, Ordering::SeqCst);
        assignments.send_replace(1);
        reported
            .await
            .expect("the wait reports the first replica before it ends");
        waiting.await.assured(MODEL_TASK_JOINS);
        // The node keeps announcing assignments for as long as its owners run.
        drop(assignments);
    });
}

#[test]
fn shuttle_an_assignment_racing_the_wait_for_a_first_replica_is_never_missed() {
    check_interleavings(an_assignment_racing_the_wait_for_a_first_replica);
}
