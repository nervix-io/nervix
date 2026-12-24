//! Following what a node does that can end a wait for a planned move.
//!
//! Layer: test harness.
//!
//! - **Owns.** What a waiter learns of the releases of another node and of its own, that it learns of
//!   the kind it follows and no other, that it learns of another node's restart and departure as
//!   well, what reaches it through a node between the two, how many questions a node keeps open to
//!   another however many wait, and when it stops asking.
//! - **Depends on.** The production count and its followers, authenticated loopback transports and
//!   the runtime's test fixtures.
//! - **Must not know.** What a hold keeps from working, or why anyone waits for its end.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, pin::pin};

use futures_util::poll;
use nervix_interconnect::Transport;
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::{
        handoff_releases::test_fixtures::FollowedRun,
        test_fixtures::{attach_loopback_cluster_over, connect_transports, named},
    },
};

/// Scheduler-independent hang guard for event-driven observations.
const WAIT: Duration = Duration::from_secs(30);

/// `node-1`, which follows the releases of `node-2` over the interconnect.
struct ConnectedNodes {
    authority: TestCertificateAuthority,
    asker: Runtime,
    asker_transport: Transport,
    asked: FollowedRun,
}

impl ConnectedNodes {
    async fn start() -> Self {
        let authority = TestCertificateAuthority::generate();
        let asker = Runtime::default();
        let asker_transport = authority.interconnect("test", &named("node-1")).await;
        attach_loopback_cluster_over(&asker, &named("node-1"), asker_transport.clone()).await;
        let first_run = ClusterNodeIncarnation::new(1);
        let asked = FollowedRun::start(&authority, &asker_transport, "node-2", first_run).await;
        Self {
            authority,
            asker,
            asker_transport,
            asked,
        }
    }

    /// Starts `node-2` again after its first run crashed, before anyone noticed that it was gone.
    async fn restart_node_2(&mut self) {
        self.asked.crash().await;
        let next_run = ClusterNodeIncarnation::new(2);
        self.asked =
            FollowedRun::start(&self.authority, &self.asker_transport, "node-2", next_run).await;
    }

    /// Follows the holds that `node-2` releases, from its first answer on.
    async fn follow(&self) -> ReleaseWatch {
        self.follow_what(of_node("node-2", HandoffRelease::HoldEnded))
            .await
    }

    /// Follows what `followed` names, from the first answer on.
    async fn follow_what(&self, followed: FollowedRelease) -> ReleaseWatch {
        timeout(WAIT, self.asker.follow_handoff_releases(followed))
            .await
            .expect("the node that is asked answers")
            .expect("the node can be followed")
    }

    /// Waits until `waiter` is told that the node of `followed` can no longer be followed, and
    /// checks that whoever waits for that node later is told so at once.
    async fn until_lost(&self, mut waiter: ReleaseWatch, followed: FollowedRelease) {
        let goes_on = timeout(WAIT, waiter.changed())
            .await
            .expect("the waiter hears of the end");
        assert!(!goes_on, "no answer comes from a node that left");
        let later = timeout(WAIT, self.asker.follow_handoff_releases(followed))
            .await
            .expect("a later waiter hears of it too");
        assert!(later.is_none(), "a node that left cannot be followed");
    }
}

/// The run that `node-3` is in, unlike any of `node-2`.
const RUN_OF_NODE_3: ClusterNodeIncarnation = ClusterNodeIncarnation::new(7);

/// `node-1`, which follows `node-3` through `node-2`. Only `node-2` reaches both others.
struct NodesInALine {
    nodes: ConnectedNodes,
    beyond: FollowedRun,
}

impl NodesInALine {
    async fn start() -> Self {
        let nodes = ConnectedNodes::start().await;
        let beyond = FollowedRun::start(
            &nodes.authority,
            &nodes.asked.transport,
            "node-3",
            RUN_OF_NODE_3,
        )
        .await;
        Self { nodes, beyond }
    }

    /// The holds that `node-3` releases, as `node-2` passes them on.
    fn followed() -> FollowedRelease {
        of_node("node-3", HandoffRelease::HoldEnded).through(&named("node-2"))
    }

    /// Follows the holds that `node-3` releases until both other nodes hold a question about them.
    async fn follow(&self) -> ReleaseWatch {
        let waiter = self.nodes.follow_what(Self::followed()).await;
        self.nodes.asked.until_asked(2, 1).await;
        self.beyond.until_open(1).await;
        waiter
    }

    /// Releases a hold on `node-3`.
    fn release_a_hold(&self) {
        let releases = &self.beyond.runtime.inner.handoff_releases;
        releases.announce(HandoffRelease::HoldEnded);
    }

    /// Checks that `waiter` holds `released` as the count of `node-3`.
    fn assert_counted(waiter: &ReleaseWatch, released: u64) {
        let ReleaseWatch::Followed(counts) = waiter else {
            panic!("node-1 does not count what node-3 does");
        };
        let counted = HandoffReleaseCount {
            run: RUN_OF_NODE_3,
            released,
        };
        assert_eq!(*counts.borrow(), Some(counted));
    }
}

fn of_node(node: &str, release: HandoffRelease) -> FollowedRelease {
    FollowedRelease::of(&named(node), release)
}

/// Waits until `waiter` is told that it should look again.
async fn until_told(waiter: &mut ReleaseWatch) {
    let goes_on = timeout(WAIT, waiter.changed())
        .await
        .expect("the waiter is told");
    assert!(goes_on, "the node can still be followed");
}

/// Checks that nothing has told `waiter` to look again so far, as `reason` says.
async fn assert_untold(waiter: &mut ReleaseWatch, reason: &str) {
    assert!(poll!(pin!(waiter.changed())).is_pending(), "{reason}");
}

/// However many wait for a node's releases, one question is open to it. The node answers it once it
/// releases a hold, and every waiter learns of that. A waiter that names its own node as the one to
/// ask shares that question too.
#[nervix_primitives::test]
async fn every_waiter_learns_of_a_release_through_one_question() {
    let nodes = ConnectedNodes::start().await;
    let hold = of_node("node-2", HandoffRelease::HoldEnded);
    let mut waiters = [
        nodes.follow_what(hold.clone()).await,
        nodes.follow_what(hold.clone()).await,
        nodes.follow_what(hold.through(&named("node-1"))).await,
    ];
    // The node answered the first question at once and holds the second.
    nodes.asked.until_asked(2, 1).await;
    for waiter in &mut waiters {
        assert_untold(waiter, "nothing was released yet").await;
    }

    let releases = nodes.asked.runtime.inner.handoff_releases.clone();
    releases.announce(HandoffRelease::HoldEnded);
    for waiter in &mut waiters {
        until_told(waiter).await;
    }
    nodes.asked.until_asked(3, 1).await;
}

/// A node counts the holds it releases and the changes of its partition services apart, so a
/// waiter for one of them is not woken by the other.
#[nervix_primitives::test]
async fn a_waiter_is_told_of_nothing_but_what_it_follows() {
    let nodes = ConnectedNodes::start().await;
    let mut hold = nodes.follow().await;
    let mut services = nodes
        .follow_what(of_node("node-2", HandoffRelease::ServicesChanged))
        .await;
    // The node answered the first question about each at once and holds the second.
    nodes.asked.until_asked(4, 2).await;
    let releases = nodes.asked.runtime.inner.handoff_releases.clone();

    releases.announce(HandoffRelease::ServicesChanged);
    until_told(&mut services).await;
    nodes.asked.until_asked(5, 2).await;
    assert_untold(&mut hold, "no hold was released yet").await;

    releases.announce(HandoffRelease::HoldEnded);
    until_told(&mut hold).await;
    nodes.asked.until_asked(6, 2).await;
    assert_untold(&mut services, "the services changed only once").await;
}

/// The question ends with the last waiter. A waiter that comes later has the node asked again, and
/// is not kept waiting for the first answer.
#[nervix_primitives::test]
async fn a_node_is_asked_only_while_something_waits() {
    let nodes = ConnectedNodes::start().await;
    let waiter = nodes.follow().await;
    nodes.asked.until_asked(2, 1).await;

    drop(waiter);
    nodes.asked.until_asked(2, 0).await;

    let _later = nodes.follow().await;
    nodes.asked.until_asked(4, 1).await;
}

/// A node that runs again holds nothing of its earlier run, and counts from zero as that one did. A
/// waiter hears of the new run although neither of them released a hold.
#[nervix_primitives::test]
async fn a_waiter_is_told_when_the_node_runs_again() {
    let mut nodes = ConnectedNodes::start().await;
    let mut waiter = nodes.follow().await;
    nodes.asked.until_asked(2, 1).await;

    nodes.restart_node_2().await;
    until_told(&mut waiter).await;
    // The new run answered the question it was asked first, and holds the one after it.
    nodes.asked.until_asked(2, 1).await;
}

/// A node that left the cluster answers nothing any more, so whoever waits for its releases is told
/// instead of waiting for nothing.
#[nervix_primitives::test]
async fn a_waiter_is_told_when_the_node_left_the_cluster() {
    let nodes = ConnectedNodes::start().await;
    let waiter = nodes.follow().await;

    nodes
        .asker_transport
        .replace_live_nodes(&BTreeSet::from([named("node-1")]));
    let hold = of_node("node-2", HandoffRelease::HoldEnded);
    nodes.until_lost(waiter, hold).await;
}

/// A node that the waiter's own node does not reach is followed through one that reaches both. What
/// the waiter holds is that node's own count. The node between passes it on, and releases of its own
/// add nothing to it.
#[nervix_primitives::test]
async fn a_waiter_follows_a_node_through_another_that_reaches_it() {
    let line = NodesInALine::start().await;
    let mut waiter = line.follow().await;
    NodesInALine::assert_counted(&waiter, 0);

    let between = &line.nodes.asked.runtime.inner.handoff_releases;
    between.announce(HandoffRelease::HoldEnded);
    line.release_a_hold();
    until_told(&mut waiter).await;
    NodesInALine::assert_counted(&waiter, 1);
    line.nodes.asked.until_asked(3, 1).await;
}

/// A node is followed for another one only while something there waits.
#[nervix_primitives::test]
async fn a_node_is_followed_for_a_waiter_only_while_that_one_waits() {
    let line = NodesInALine::start().await;
    let waiter = line.follow().await;

    drop(waiter);
    line.nodes.asked.until_asked(2, 0).await;
    line.beyond.until_open(0).await;
}

/// The node between learns that the followed node left the cluster and says so, and the waiter is
/// told as if it had asked that node itself.
#[nervix_primitives::test]
async fn a_waiter_is_told_when_the_node_between_can_follow_no_longer() {
    let line = NodesInALine::start().await;
    let waiter = line.follow().await;

    let members = BTreeSet::from([named("node-1"), named("node-2")]);
    line.nodes.asked.transport.replace_live_nodes(&members);
    line.nodes
        .until_lost(waiter, NodesInALine::followed())
        .await;
}

/// Nobody follows a node while the one between is gone. A release that happens then is not missed,
/// because the next run of the node between finds a count that the waiter does not hold.
#[nervix_primitives::test]
async fn a_waiter_is_told_of_a_release_that_the_node_between_missed() {
    let mut line = NodesInALine::start().await;
    let mut waiter = line.follow().await;

    line.nodes.restart_node_2().await;
    line.beyond.until_open(0).await;
    line.release_a_hold();
    connect_transports(&line.nodes.asked.transport, &line.beyond.transport);
    until_told(&mut waiter).await;
    NodesInALine::assert_counted(&waiter, 1);
}

/// A node follows its own releases as it follows another's, with an interconnect and without one.
#[nervix_primitives::test]
async fn a_waiter_learns_of_the_releases_of_its_own_node() {
    let nodes = ConnectedNodes::start().await;
    for runtime in [Runtime::default(), nodes.asker] {
        for release in [HandoffRelease::HoldEnded, HandoffRelease::ServicesChanged] {
            let own = of_node("node-1", release);
            let mut waiter = timeout(WAIT, runtime.follow_handoff_releases(own))
                .await
                .expect("a node answers itself")
                .expect("a node can always ask itself");
            runtime.inner.handoff_releases.announce(release);
            until_told(&mut waiter).await;
        }
    }
}
