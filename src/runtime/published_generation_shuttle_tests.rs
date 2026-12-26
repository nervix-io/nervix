//! A branch's published generations and the wake of the task that keeps them current, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariant of the branch's dirty mark and its wake: a snapshot task that
//!   registers for the wake before it reads the mark never waits while the branch's live state is
//!   dirty, whether the branch marks it before, during or after the task's read, and a publication
//!   that cleared the mark leaves a later change to wake the task again. A generation the branch
//!   publishes ahead of its offer is offered too, whichever of the two moves first, and whoever
//!   offers returns with an offer that covers it, also beside another task's offer.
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

/// The snapshot task of a state whose branch publishes every generation by itself: register for the
/// wake, read the mark, and offer the newest generation while the branch is ahead of the last
/// offer, until generation `last` was offered.
async fn offering_task(generations: StdArc<PublishedGenerations<u64>>, last: u64) {
    let mut offered_before = 0;
    loop {
        let mut changed = pin!(generations.changed().notified());
        changed.as_mut().enable();
        if generations.is_live_dirty() {
            if let Some(offered) = generations.offer_newest() {
                assert!(
                    offered >= offered_before,
                    "generation {offered} was offered after generation {offered_before}"
                );
                offered_before = offered;
            }
            continue;
        }
        if generations.offered_lsm() == last {
            return;
        }
        changed.await;
    }
}

/// The branch publishes three generations ahead of their offer while the snapshot task registers,
/// reads the mark, offers the newest one and waits. The snapshot task ends having offered the last
/// generation: an offer that cleared the mark of a generation it had not read, or a publication that
/// woke nobody, would leave the task waiting for ever, which Shuttle reports as a deadlock.
fn a_publication_racing_the_offer_of_the_one_before() {
    const LAST: u64 = 3;
    shuttle::future::block_on(async {
        let generations = StdArc::new(PublishedGenerations::restored(0, 0_u64));
        let branch = nervix_primitives::task::spawn({
            let generations = generations.clone();
            async move {
                for value in 1..=LAST {
                    let revision = generations.publish_ahead(value);
                    assert_eq!(revision, value, "each generation takes the next revision");
                    nervix_primitives::task::yield_now().await;
                }
            }
        });
        offering_task(generations.clone(), LAST).await;
        branch.await.assured(MODEL_TASK_JOINS);
        assert_eq!(generations.load().value, LAST);
    });
}

#[test]
fn shuttle_a_generation_published_ahead_of_its_offer_is_always_offered() {
    check_interleavings(a_publication_racing_the_offer_of_the_one_before);
}

/// Two tasks offer the one generation the branch published: the task that keeps the state current,
/// and one that needs everything published so far, as an ownership move does. Whichever comes second
/// finds the mark cleared, and still returns only once the offer covers the generation: a move
/// would otherwise take the stored copy before it for the newest state. At least one of the two is
/// told the revision, which is what the replicas learn of the generation from.
fn an_offer_beside_the_offer_of_another_task() {
    /// Offer as either task does, and return the revision the replicas are to be told.
    fn offer(generations: &PublishedGenerations<u64>, published: u64) -> Option<u64> {
        let told = generations.offer_newest();
        assert!(
            generations.offered_lsm() >= published,
            "an offer returned before it covered generation {published}"
        );
        told
    }

    shuttle::future::block_on(async {
        let generations = StdArc::new(PublishedGenerations::restored(0, 0_u64));
        let published = generations.publish_ahead(1);
        let current = nervix_primitives::task::spawn({
            let generations = generations.clone();
            async move { offer(&generations, published) }
        });
        let reader = offer(&generations, published);
        let current = current.await.assured(MODEL_TASK_JOINS);
        assert!(
            current == Some(published) || reader == Some(published),
            "neither offer told the replicas of generation {published}"
        );
    });
}

#[test]
fn shuttle_an_offer_beside_another_covers_what_was_published_before_it() {
    check_interleavings(an_offer_beside_the_offer_of_another_task);
}
