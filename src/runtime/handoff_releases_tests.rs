//! Following what a node does that can end a wait for a planned move.
//!
//! Layer: test harness.
//!
//! - **Owns.** What a waiter learns of the releases of another node and of its own, that it learns of
//!   the kind it follows and no other, that it learns of another node's restart and departure as
//!   well, how many questions a node keeps open to another however many wait, and when it stops
//!   asking.
//! - **Depends on.** The production count and its followers, authenticated loopback transports and
//!   the runtime's test fixtures.
//! - **Must not know.** What a hold keeps from working, or why anyone waits for its end.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_interconnect::Transport;
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::test_fixtures::{FollowedRun, attach_loopback_cluster_over, named},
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
    async fn follow(&self) -> watch::Receiver<u64> {
        self.follow_what(HandoffRelease::HoldEnded).await
    }

    /// Follows each `release` of `node-2`, from its first answer on.
    async fn follow_what(&self, release: HandoffRelease) -> watch::Receiver<u64> {
        timeout(
            WAIT,
            self.asker
                .follow_handoff_releases(&of_node("node-2", release)),
        )
        .await
        .expect("node-2 answers")
        .expect("node-2 can be asked")
    }
}

fn of_node(node: &str, release: HandoffRelease) -> FollowedRelease {
    FollowedRelease {
        node: named(node),
        release,
    }
}

/// Waits until `waiter` is told that it should look again.
async fn until_told(waiter: &mut watch::Receiver<u64>) {
    timeout(WAIT, waiter.changed())
        .await
        .expect("the waiter is told")
        .expect("the followed node can still be asked");
}

/// However many wait for a node's releases, one question is open to it. The node answers it once it
/// releases a hold, and every waiter learns of that.
#[nervix_primitives::test]
async fn every_waiter_learns_of_a_release_through_one_question() {
    let nodes = ConnectedNodes::start().await;
    let mut waiters = [nodes.follow().await, nodes.follow().await];
    // The node answered the first question at once and holds the second.
    nodes.asked.until_asked(2, 1).await;
    for waiter in &waiters {
        let told = waiter.has_changed().expect("node-2 can still be asked");
        assert!(!told, "nothing was released yet");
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
    let mut hold = nodes.follow_what(HandoffRelease::HoldEnded).await;
    let mut services = nodes.follow_what(HandoffRelease::ServicesChanged).await;
    // The node answered the first question about each at once and holds the second.
    nodes.asked.until_asked(4, 2).await;
    let releases = nodes.asked.runtime.inner.handoff_releases.clone();

    releases.announce(HandoffRelease::ServicesChanged);
    until_told(&mut services).await;
    nodes.asked.until_asked(5, 2).await;
    let told = hold.has_changed().expect("node-2 can still be asked");
    assert!(!told, "no hold was released yet");

    releases.announce(HandoffRelease::HoldEnded);
    until_told(&mut hold).await;
    nodes.asked.until_asked(6, 2).await;
    let told = services.has_changed().expect("node-2 can still be asked");
    assert!(!told, "the services changed only once");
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
    let mut waiter = nodes.follow().await;

    nodes
        .asker_transport
        .replace_live_nodes(&BTreeSet::from([named("node-1")]));
    let told = timeout(WAIT, waiter.changed())
        .await
        .expect("the waiter hears of the end");
    assert!(told.is_err(), "the answers end with the node's membership");

    let of_node_2 = of_node("node-2", HandoffRelease::HoldEnded);
    let later = timeout(WAIT, nodes.asker.follow_handoff_releases(&of_node_2))
        .await
        .expect("a later waiter hears of it too");
    assert!(later.is_none(), "a node that left cannot be followed");
}

/// A node follows its own releases as it follows another's, with an interconnect and without one.
#[nervix_primitives::test]
async fn a_waiter_learns_of_the_releases_of_its_own_node() {
    let nodes = ConnectedNodes::start().await;
    for runtime in [Runtime::default(), nodes.asker] {
        for release in [HandoffRelease::HoldEnded, HandoffRelease::ServicesChanged] {
            let own = of_node("node-1", release);
            let mut waiter = timeout(WAIT, runtime.follow_handoff_releases(&own))
                .await
                .expect("a node answers itself")
                .expect("a node can always ask itself");
            runtime.inner.handoff_releases.announce(release);
            until_told(&mut waiter).await;
        }
    }
}
