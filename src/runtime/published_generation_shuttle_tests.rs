//! A branch's published generations and the wake of the task that keeps them current, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariant of the branch's dirty mark and its wake: a snapshot task that
//!   registers for the wake before it reads the mark never waits while the branch's live state is
//!   dirty, whether the branch marks it before, during or after the task's read, and a publication
//!   that cleared the mark leaves a later change to wake the task again. The same holds for a save
//!   another node wants: the task never waits while one is owed.
//! - **Depends on.** The production published generations and the Shuttle runner of the model
//!   harness.
//! - **Must not know.** What a generation holds, how it is persisted, or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::{StdArc, mpsc, oneshot};

use super::PublishedGenerations;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The snapshot task's loop as the runtime runs it: register for the wake, read the mark, and ask
/// the branch task to publish while its state is dirty, until the branch published `expected`.
async fn snapshot_task(
    generations: StdArc<PublishedGenerations<u64>>,
    requests: mpsc::Sender<oneshot::Sender<()>>,
    expected: u64,
) {
    loop {
        let mut changed = pin!(generations.changed().notified());
        changed.as_mut().enable();
        if generations.is_live_dirty() {
            let (published, reply) = oneshot::channel();
            requests
                .send(published)
                .await
                .assured("the branch task serves requests until the snapshot task ends");
            reply
                .await
                .assured("the branch task answers every request it takes");
            continue;
        }
        if generations.load().value == expected {
            return;
        }
        changed.await;
    }
}

/// The branch task: it alone changes its live state, marking it dirty, and publishes it when the
/// snapshot task asks, which clears the mark; it changes the state `changes` times.
async fn branch_task(
    generations: StdArc<PublishedGenerations<u64>>,
    mut requests: mpsc::Receiver<oneshot::Sender<()>>,
    changes: u64,
) {
    let mut live = 0;
    loop {
        nervix_primitives::select! {
            biased;
            request = requests.recv() => {
                let Some(reply) = request else {
                    return;
                };
                generations.publish(live);
                reply
                    .send(())
                    .assured("the snapshot task waits for the publication it asked for");
            }
            () = std::future::ready(()), if live < changes => {
                live += 1;
                generations.mark_live_dirty();
            }
        }
        nervix_primitives::task::yield_now().await;
    }
}

/// The branch changes its live state twice while the snapshot task registers, reads the mark, has
/// the branch publish and waits. The snapshot task ends having had the last change published: a
/// missed wake would leave it waiting with the state dirty, which Shuttle reports as a deadlock.
fn a_branch_change_racing_the_snapshot_task_wait() {
    shuttle::future::block_on(async {
        let generations = StdArc::new(PublishedGenerations::restored(0, 0_u64));
        let (requests, served) = mpsc::channel(1);
        let branch = nervix_primitives::task::spawn(branch_task(generations.clone(), served, 2));
        snapshot_task(generations.clone(), requests, 2).await;
        branch.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            generations.load().value,
            2,
            "the snapshot task stopped before the branch published its last change"
        );
        assert!(
            !generations.is_live_dirty(),
            "the last publication left the live state marked dirty"
        );
    });
}

#[test]
fn shuttle_a_branch_change_racing_the_snapshot_task_wait_is_never_missed() {
    check_interleavings(a_branch_change_racing_the_snapshot_task_wait);
}

/// The snapshot task's loop for a state whose saves another node may want: register for the wake,
/// read whether a save is wanted, and save what is published while one is, until the generation at
/// `expected` is saved.
async fn saving_task(generations: StdArc<PublishedGenerations<u64>>, expected: u64) {
    loop {
        let mut changed = pin!(generations.changed().notified());
        changed.as_mut().enable();
        if generations.is_persistence_wanted() {
            let published = generations.load();
            // The write itself, during which the branch goes on publishing.
            nervix_primitives::task::yield_now().await;
            generations.record_persisted(published.revision);
            continue;
        }
        if generations.last_persisted_lsm() >= expected {
            return;
        }
        changed.await;
    }
}

/// Another node wants the newest of two publications saved, each time while the snapshot task may be
/// registering, reading what is wanted, saving or waiting. The snapshot task ends having saved the
/// last one: a missed wake would leave it waiting with a save owed, which Shuttle reports as a
/// deadlock.
fn a_wanted_save_racing_the_snapshot_task_wait() {
    shuttle::future::block_on(async {
        let generations = StdArc::new(PublishedGenerations::restored(0, 0_u64));
        let wanting = generations.clone();
        let requests = nervix_primitives::task::spawn(async move {
            for value in 1..=2 {
                let revision = wanting.publish(value);
                nervix_primitives::task::yield_now().await;
                wanting.want_persisted(revision);
                nervix_primitives::task::yield_now().await;
            }
        });
        saving_task(generations.clone(), 2).await;
        requests.await.assured(MODEL_TASK_JOINS);
        assert_eq!(generations.last_persisted_lsm(), 2);
        assert!(
            !generations.is_persistence_wanted(),
            "a save is still owed after the newest generation was saved"
        );
    });
}

#[test]
fn shuttle_a_save_another_node_wants_is_never_left_waiting() {
    check_interleavings(a_wanted_save_racing_the_snapshot_task_wait);
}
