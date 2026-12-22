//! Following the holds of planned moves that a node releases.
//!
//! Layer: test harness.
//!
//! - **Owns.** What a waiter learns of the releases of another node and of its own, that it learns of
//!   another node's restart and departure as well, how many questions a node keeps open to another
//!   however many wait, and when it stops asking.
//! - **Depends on.** The production count and its followers, authenticated loopback transports and
//!   the runtime's test fixtures.
//! - **Must not know.** What a hold keeps from working, or why anyone waits for its end.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_interconnect::{ExchangeDeadline, Transport};
use nervix_primitives::time::{Instant, timeout};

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

/// One run of `node-2`, whose releases `node-1` follows.
struct AskedRun {
    runtime: Runtime,
    transport: Transport,
    /// What this run was asked so far.
    questions: watch::Receiver<ReleaseQuestions>,
}

impl AskedRun {
    async fn start(
        authority: &TestCertificateAuthority,
        asker: &Transport,
        run: ClusterNodeIncarnation,
    ) -> Self {
        let runtime = Runtime::default();
        let transport = authority.interconnect("test", &named("node-2")).await;
        let questions = serve_handoff_releases(&runtime, &transport, run);
        connect_transports(asker, &transport);
        Self {
            runtime,
            transport,
            questions,
        }
    }

    /// Ends this run as a crash does: nothing it holds is answered.
    async fn crash(&self) {
        self.transport
            .shutdown(Some(ExchangeDeadline::OperationCeiling(Instant::now())))
            .await;
    }
}

/// `node-1`, which follows the releases of `node-2` over the interconnect.
struct ConnectedNodes {
    authority: TestCertificateAuthority,
    asker: Runtime,
    asker_transport: Transport,
    asked: AskedRun,
}

impl ConnectedNodes {
    async fn start() -> Self {
        let authority = TestCertificateAuthority::generate();
        let asker = Runtime::default();
        let asker_transport = authority.interconnect("test", &named("node-1")).await;
        attach_loopback_cluster_over(&asker, &named("node-1"), asker_transport.clone()).await;
        let first_run = ClusterNodeIncarnation::new(1);
        let asked = AskedRun::start(&authority, &asker_transport, first_run).await;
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
        self.asked = AskedRun::start(&self.authority, &self.asker_transport, next_run).await;
    }

    /// Follows the releases of `node-2` from its first answer on.
    async fn follow(&self) -> watch::Receiver<u64> {
        timeout(WAIT, self.asker.follow_handoff_releases(&named("node-2")))
            .await
            .expect("node-2 answers")
            .expect("node-2 can be asked")
    }

    /// Waits until the present run of `node-2` was asked `asked` times and has yet to answer `open`
    /// of the questions.
    async fn until_asked(&mut self, asked: u64, open: u64) {
        let expected = ReleaseQuestions { asked, open };
        let questions = &mut self.asked.questions;
        let reached = timeout(WAIT, questions.wait_for(|seen| *seen == expected))
            .await
            .map(|seen| seen.is_ok());
        assert_eq!(
            reached.ok(),
            Some(true),
            "node-2 was asked {:?} instead of {expected:?}",
            *questions.borrow()
        );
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
    let mut nodes = ConnectedNodes::start().await;
    let mut waiters = [nodes.follow().await, nodes.follow().await];
    // The node answered the first question at once and holds the second.
    nodes.until_asked(2, 1).await;
    for waiter in &waiters {
        let told = waiter.has_changed().expect("node-2 can still be asked");
        assert!(!told, "nothing was released yet");
    }

    nodes.asked.runtime.inner.handoff_releases.announce();
    for waiter in &mut waiters {
        until_told(waiter).await;
    }
    nodes.until_asked(3, 1).await;
}

/// The question ends with the last waiter. A waiter that comes later has the node asked again, and
/// is not kept waiting for the first answer.
#[nervix_primitives::test]
async fn a_node_is_asked_only_while_something_waits() {
    let mut nodes = ConnectedNodes::start().await;
    let waiter = nodes.follow().await;
    nodes.until_asked(2, 1).await;

    drop(waiter);
    nodes.until_asked(2, 0).await;

    let _later = nodes.follow().await;
    nodes.until_asked(4, 1).await;
}

/// A node that runs again holds nothing of its earlier run, and counts from zero as that one did. A
/// waiter hears of the new run although neither of them released a hold.
#[nervix_primitives::test]
async fn a_waiter_is_told_when_the_node_runs_again() {
    let mut nodes = ConnectedNodes::start().await;
    let mut waiter = nodes.follow().await;
    nodes.until_asked(2, 1).await;

    nodes.restart_node_2().await;
    until_told(&mut waiter).await;
    // The new run answered the question it was asked first, and holds the one after it.
    nodes.until_asked(2, 1).await;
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

    let node_2 = named("node-2");
    let later = timeout(WAIT, nodes.asker.follow_handoff_releases(&node_2))
        .await
        .expect("a later waiter hears of it too");
    assert!(later.is_none(), "a node that left cannot be followed");
}

/// A node follows its own releases as it follows another's, with an interconnect and without one.
#[nervix_primitives::test]
async fn a_waiter_learns_of_the_releases_of_its_own_node() {
    let nodes = ConnectedNodes::start().await;
    let node = named("node-1");
    for runtime in [Runtime::default(), nodes.asker] {
        let mut waiter = timeout(WAIT, runtime.follow_handoff_releases(&node))
            .await
            .expect("a node answers itself")
            .expect("a node can always ask itself");
        runtime.inner.handoff_releases.announce();
        until_told(&mut waiter).await;
    }
}
