//! Waiters that come and go while a node releases the hold of a planned move, explored under
//! Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariant that every release that follows a node's answer to a waiter reaches
//!   that waiter, and that nothing else does, whichever order the leaving of another waiter, the
//!   follower's questions and the release take.
//! - **Depends on.** The production count, its follower and the map in which waiters join it, and
//!   the Shuttle runner of the model harness.
//! - **Must not know.** How a question reaches another node, or why anyone waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{
    sync::oneshot,
    task::{spawn, yield_now},
};

use super::*;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

/// A node that follows the releases of another. The question that the interconnect carries between
/// them in production asks the other node's count directly.
#[derive(Clone)]
struct FollowingNode {
    follows: Arc<HandoffReleases>,
    followed: Arc<HandoffReleases>,
}

impl FollowingNode {
    async fn follow(&self) -> watch::Receiver<u64> {
        let release = HandoffRelease::HoldEnded;
        let hold_of_node_2 = FollowedRelease {
            node: ClusterNodeName::parse("node-2").expect("the check names a valid node"),
            release,
        };
        let followed = self.followed.clone();
        HandoffReleases::follow(&self.follows, &hold_of_node_2, move |held| {
            let followed = followed.clone();
            async move {
                let run = ClusterNodeIncarnation::new(1);
                Ok(followed.count_differing_from(release, run, held).await)
            }
        })
        .await
        .expect("the followed node answers every question")
    }
}

/// One waiter comes and leaves, before the node's first answer or after it, while another joins. The
/// other one holds an answer when the node releases a hold. It joined the follower that stays for
/// it or began one of its own, and it is told of exactly that release. A waiter nobody wakes is a
/// deadlock, which Shuttle reports.
fn a_release_after_one_waiter_left_and_another_joined() {
    shuttle::future::block_on(async {
        let node = FollowingNode {
            follows: Arc::default(),
            followed: Arc::default(),
        };
        let leaving = node.clone();
        let leaving = spawn(async move {
            // Shuttle picks the order of the tasks. An order of the branches drawn at random would
            // end its exhaustive search.
            nervix_primitives::select! {
                biased;
                _ = leaving.follow() => {}
                () = yield_now() => {}
            }
        });
        let (answered, until_answered) = oneshot::channel();
        let joining = node.clone();
        let waiting = spawn(async move {
            let mut releases = joining.follow().await;
            answered
                .send(())
                .expect("the check waits for the waiter's first answer");
            releases
                .changed()
                .await
                .expect("the followed node answers every question");
            assert_eq!(
                *joining.followed.holds_ended.borrow(),
                1,
                "only a release wakes a waiter that holds an answer"
            );
        });
        until_answered
            .await
            .expect("the waiter says when it holds an answer");
        node.followed.announce(HandoffRelease::HoldEnded);
        leaving.await.assured(MODEL_TASK_JOINS);
        waiting.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_release_reaches_a_waiter_that_joined_while_another_left() {
    check_interleavings(a_release_after_one_waiter_left_and_another_joined);
}
