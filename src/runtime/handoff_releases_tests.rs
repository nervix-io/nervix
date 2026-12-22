//! Following the holds of planned moves that a node releases.
//!
//! Layer: test harness.
//!
//! - **Owns.** What a waiter learns of the releases of another node and of its own, how many
//!   questions a node keeps open to another however many wait, and when it stops asking.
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
    runtime::test_fixtures::{
        ReleaseQuestions, attach_loopback_cluster_over, connect_transports, named,
        serve_handoff_releases,
    },
};

/// Scheduler-independent hang guard for event-driven observations.
const WAIT: Duration = Duration::from_secs(30);

/// `node-1`, which follows the releases of `node-2` over the interconnect.
struct ConnectedNodes {
    asker: Runtime,
    asker_transport: Transport,
    asked: Runtime,
    /// What `node-2` was asked so far.
    questions: watch::Receiver<ReleaseQuestions>,
}

impl ConnectedNodes {
    async fn start() -> Self {
        let authority = TestCertificateAuthority::generate();
        let asker = Runtime::default();
        let asker_transport = authority.interconnect("test", &named("node-1")).await;
        attach_loopback_cluster_over(&asker, &named("node-1"), asker_transport.clone()).await;
        let asked = Runtime::default();
        let asked_transport = authority.interconnect("test", &named("node-2")).await;
        let questions = serve_handoff_releases(&asked, &asked_transport);
        connect_transports(&asker_transport, &asked_transport);
        Self {
            asker,
            asker_transport,
            asked,
            questions,
        }
    }

    fn follow(&self) -> watch::Receiver<Option<u64>> {
        self.asker.follow_handoff_releases(&named("node-2"))
    }

    /// Waits until `node-2` was asked `asked` times and has yet to answer `open` of the questions.
    async fn until_asked(&mut self, asked: u64, open: u64) {
        let expected = ReleaseQuestions { asked, open };
        let reached = timeout(WAIT, self.questions.wait_for(|seen| *seen == expected))
            .await
            .map(|seen| seen.is_ok());
        assert_eq!(
            reached.ok(),
            Some(true),
            "node-2 was asked {:?} instead of {expected:?}",
            *self.questions.borrow()
        );
    }
}

/// Waits until `waiter` holds `count`.
async fn until_counted(waiter: &mut watch::Receiver<Option<u64>>, count: u64) {
    timeout(WAIT, waiter.wait_for(|counted| *counted == Some(count)))
        .await
        .expect("the count reaches the waiter")
        .expect("the followed node goes on answering");
}

/// However many wait for a node's releases, one question is open to it. The node answers it once it
/// releases a hold, and every waiter learns of that.
#[nervix_primitives::test]
async fn every_waiter_learns_of_a_release_through_one_question() {
    let mut nodes = ConnectedNodes::start().await;
    let mut waiters = [nodes.follow(), nodes.follow()];
    for waiter in &mut waiters {
        until_counted(waiter, 0).await;
    }
    // The node answered the first question at once and holds the second.
    nodes.until_asked(2, 1).await;

    nodes.asked.inner.handoff_releases.announce();
    for waiter in &mut waiters {
        until_counted(waiter, 1).await;
    }
    nodes.until_asked(3, 1).await;
}

/// The question ends with the last waiter. A waiter that comes later learns what was released in
/// between.
#[nervix_primitives::test]
async fn a_node_is_asked_only_while_something_waits() {
    let mut nodes = ConnectedNodes::start().await;
    let mut waiter = nodes.follow();
    until_counted(&mut waiter, 0).await;
    nodes.until_asked(2, 1).await;

    drop(waiter);
    nodes.until_asked(2, 0).await;

    nodes.asked.inner.handoff_releases.announce();
    let mut later = nodes.follow();
    until_counted(&mut later, 1).await;
}

/// A node that left the cluster answers nothing any more, so whoever waits for its releases is told
/// instead of waiting for nothing.
#[nervix_primitives::test]
async fn a_waiter_is_told_when_the_node_left_the_cluster() {
    let nodes = ConnectedNodes::start().await;
    let mut waiter = nodes.follow();
    until_counted(&mut waiter, 0).await;

    nodes
        .asker_transport
        .replace_live_nodes(&BTreeSet::from([named("node-1")]));
    let told = timeout(WAIT, waiter.changed())
        .await
        .expect("the waiter hears of the end");
    assert!(told.is_err(), "the count ends with the node's membership");

    let mut later = nodes.follow();
    let answered = timeout(WAIT, later.wait_for(Option::is_some))
        .await
        .expect("the later waiter hears of the end")
        .is_ok();
    assert!(!answered, "a node that left cannot be followed");
}

/// A node follows its own releases as it follows another's, with an interconnect and without one.
#[nervix_primitives::test]
async fn a_waiter_learns_of_the_releases_of_its_own_node() {
    let nodes = ConnectedNodes::start().await;
    let node = named("node-1");
    for runtime in [Runtime::default(), nodes.asker] {
        let mut waiter = runtime.follow_handoff_releases(&node);
        until_counted(&mut waiter, 0).await;
        runtime.inner.handoff_releases.announce();
        until_counted(&mut waiter, 1).await;
    }
}
