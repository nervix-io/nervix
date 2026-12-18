//! Leadership publication racing elections, endpoint announcements and sessions, explored through
//! its production owner, publication and session follower.
//!
//! Layer: test harness.
//! - **Owns.** An election or endpoints announced at any point of the owner's pass are published,
//!   only distinct values are published, and a session that subscribes during a change is told
//!   each value once and leaves no waiter when it ends.
//! - **Depends on.** The production leadership owner, publication and follower, the shared modeled
//!   inputs, modeled cancellation and the Shuttle runner.
//! - **Must not know.** Raft, gossip, frames, transports or elapsed time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::sync::CancellationToken;

use super::{modeled_inputs::*, *};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

fn assert_each_told_once(told: &[Leadership]) {
    for pair in told.windows(2) {
        assert_ne!(
            pair[0], pair[1],
            "a session is told a value again only after being told another: {told:?}"
        );
    }
}

/// node-2 wins an election, and gossip lists its endpoints only after that, both racing every
/// step of the owner's pass and its wait.
fn an_election_and_its_endpoints_racing_the_owners_pass() {
    shuttle::future::block_on(async {
        let cluster = ModeledCluster::start();
        let mut session = cluster.publication.follow();
        cluster.leader.send_replace(Some(tenure("node-2", 2)));
        cluster.endpoints.send_modify(|known| {
            known.insert(node("node-2"), advertised("node-2"));
        });
        // Nothing else ever changes an input. An announcement the owner missed leaves this session
        // waiting for ever, and Shuttle reports the deadlock; no elapsed-time timeout wakes it.
        let mut told = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let leadership = told_next(&mut session).await;
            let complete = leadership == Leadership::Remote(advertised("node-2"));
            told.push(leadership);
            if complete {
                break;
            }
        }
        assert_each_told_once(&told);
        let publication = cluster.stop().await;
        drop(publication);
        let rest = told_until_the_end(&mut session).await;
        assert!(
            rest.is_empty(),
            "nothing changed after node-2's endpoints, so nothing more is told: {rest:?}"
        );
    });
}

#[test]
fn shuttle_an_election_and_its_endpoints_racing_the_owners_pass_are_published() {
    // Fair select polling requests modeled random data, so both searches supply that data.
    check_random(
        an_election_and_its_endpoints_racing_the_owners_pass,
        RANDOM_ITERATIONS,
    );
    check_pct(
        an_election_and_its_endpoints_racing_the_owners_pass,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}

/// Announcements that do not change leadership (the same leader again, the same endpoints again,
/// another node's endpoints) arrive in a burst before one that does. Every publication the owner
/// makes carries a value that differs from the one before it.
fn a_burst_that_changes_nothing() {
    shuttle::future::block_on(async {
        let cluster = ModeledCluster::start();
        let mut publications = cluster.publication.sender.subscribe();
        let burst = nervix_primitives::task::spawn({
            let leader = cluster.leader.clone();
            let endpoints = cluster.endpoints.clone();
            async move {
                leader.send_replace(Some(tenure("node-1", 1)));
                endpoints.send_modify(|known| {
                    known.insert(node("node-1"), advertised("node-1"));
                });
                endpoints.send_modify(|known| {
                    known.insert(node("node-2"), advertised("node-2"));
                });
                leader.send_replace(Some(tenure("node-1", 1)));
                leader.send_replace(Some(tenure("node-2", 2)));
            }
        });
        // The check subscribed before the burst began, and it reads before each wait: the owner
        // may have published the settled value before the first read.
        let mut published = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let current = publications.borrow_and_update().clone();
            let settled = current.as_ref().is_some_and(|observation| {
                observation.leadership == Leadership::Remote(advertised("node-2"))
            });
            published.push(current);
            if settled {
                break;
            }
            publications
                .changed()
                .await
                .assured("the check holds the publication while it reads it");
        }
        for pair in published.windows(2) {
            assert_ne!(
                pair[0], pair[1],
                "the owner publishes only a value that differs from the published one: \
                 {published:?}"
            );
        }
        burst
            .await
            .assured("Shuttle fails an execution whose burst panics, so no join observes one");
        drop(publications);
        cluster.stop().await;
    });
}

#[test]
fn shuttle_a_burst_of_announcements_publishes_only_distinct_values() {
    check_random(a_burst_that_changes_nothing, RANDOM_ITERATIONS);
    check_pct(a_burst_that_changes_nothing, PCT_ITERATIONS, PCT_DEPTH);
}

/// One session ends while it waits for a change, and another subscribes while node-2's election
/// may or may not be published yet.
fn a_session_subscribing_during_a_change() {
    shuttle::future::block_on(async {
        let cluster = ModeledCluster::start();
        let ending = CancellationToken::new();
        let ended = nervix_primitives::task::spawn({
            let mut session = cluster.publication.follow();
            let ending = ending.clone();
            async move {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    nervix_primitives::select! {
                        biased;
                        () = ending.cancelled() => return,
                        told = session.next() => {
                            if told.is_none() {
                                return;
                            }
                        }
                    }
                }
            }
        });
        cluster.endpoints.send_modify(|known| {
            known.insert(node("node-2"), advertised("node-2"));
        });
        cluster.leader.send_replace(Some(tenure("node-2", 2)));
        let mut session = cluster.publication.follow();
        let subscribing =
            nervix_primitives::task::spawn(async move { told_until_the_end(&mut session).await });
        ending.cancel();
        ended
            .await
            .assured("Shuttle fails an execution whose session panics, so no join observes one");
        assert_eq!(
            cluster.publication.sender.receiver_count(),
            1,
            "a session that ended while it waited leaves no subscription behind"
        );
        let publication = cluster.stop().await;
        drop(publication);
        let told = subscribing
            .await
            .assured("Shuttle fails an execution whose session panics, so no join observes one");
        assert_each_told_once(&told);
        assert_eq!(
            told.last(),
            Some(&Leadership::Remote(advertised("node-2"))),
            "a session that subscribed during the change is told the value that change published"
        );
    });
}

#[test]
fn shuttle_a_session_subscribing_during_a_change_is_told_each_value_once_and_leaves_no_waiter() {
    check_random(a_session_subscribing_during_a_change, RANDOM_ITERATIONS);
    check_pct(
        a_session_subscribing_during_a_change,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}
