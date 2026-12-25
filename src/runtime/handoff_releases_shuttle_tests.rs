//! Waiters that come and go while a node releases the hold of a planned move, explored under
//! Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariant that every release that follows a node's answer to a waiter reaches
//!   that waiter, and that nothing else does, whichever order the leaving of another waiter, the
//!   questions of each follower on the way and the release take.
//! - **Depends on.** The production count, its follower, the map in which waiters join it and the
//!   answer a node gives another, and the Shuttle runner of the model harness.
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

/// The run that the followed node is in.
const RUN: ClusterNodeIncarnation = ClusterNodeIncarnation::new(1);

/// A node that follows the holds another one releases. The question that the interconnect carries
/// between them in production asks the other node's count directly.
#[derive(Clone)]
struct FollowingNode {
    follows: Arc<HandoffReleases>,
    followed: Arc<HandoffReleases>,
}

impl FollowingNode {
    fn hold_of_the_followed_node() -> FollowedRelease {
        let node = ClusterNodeName::parse("node-2").expect("the check names a valid node");
        FollowedRelease::of(&node, HandoffRelease::HoldEnded)
    }

    async fn follow(&self) -> ReleaseWatch {
        let followed = self.followed.clone();
        let hold = Self::hold_of_the_followed_node();
        HandoffReleases::follow(&self.follows, hold, move |held| {
            let mut releases = followed.subscribe(HandoffRelease::HoldEnded);
            async move { Ok(releases.answer(RUN, held).await) }
        })
        .await
        .expect("the followed node answers every question")
    }
}

/// A node that follows those holds through [`FollowingNode`], which begins to follow them with each
/// question and stops once it has answered, unless the next question is there by then.
struct NodeBeyond {
    follows: Arc<HandoffReleases>,
    between: FollowingNode,
}

impl NodeBeyond {
    async fn follow(&self) -> ReleaseWatch {
        let between = self.between.clone();
        let node_between = ClusterNodeName::parse("node-3").expect("the check names a valid node");
        let hold = FollowingNode::hold_of_the_followed_node().through(&node_between);
        HandoffReleases::follow(&self.follows, hold, move |held| {
            let between = between.clone();
            async move { Ok(between.follow().await.answer(RUN, held).await) }
        })
        .await
        .expect("the node between answers every question")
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
            assert!(
                releases.changed().await,
                "the followed node answers every question"
            );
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

/// A node releases a hold while the node between it and a waiter answers that one, stops to follow
/// or begins again. The waiter holds an answer by then and is told of exactly that release, also
/// when nobody followed the node as it happened. A waiter nobody wakes is a deadlock, which Shuttle
/// reports.
fn a_release_while_the_node_between_answers() {
    shuttle::future::block_on(async {
        let followed = Arc::<HandoffReleases>::default();
        let beyond = NodeBeyond {
            follows: Arc::default(),
            between: FollowingNode {
                follows: Arc::default(),
                followed: followed.clone(),
            },
        };
        let mut releases = beyond.follow().await;
        let releasing = followed.clone();
        let releasing = spawn(async move { releasing.announce(HandoffRelease::HoldEnded) });
        assert!(
            releases.changed().await,
            "the node between answers every question"
        );
        assert_eq!(
            *followed.holds_ended.borrow(),
            1,
            "only a release wakes a waiter that holds an answer"
        );
        releasing.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_release_reaches_a_waiter_that_joined_while_another_left() {
    check_interleavings(a_release_after_one_waiter_left_and_another_joined);
}

#[test]
fn shuttle_a_release_reaches_a_waiter_through_a_node_that_follows_for_it() {
    check_interleavings(a_release_while_the_node_between_answers);
}
