//! The rounds of a wait for a committed change, over the production revision barrier, explored under
//! Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants of the production round driver: a node that catches up while the wait
//!   is between two rounds is seen by the next round, no round begins before its predecessor's
//!   deadline expired, and a leadership change before a round ends the wait without that round.
//! - **Depends on.** The production round driver, revision barrier, progress state and readiness
//!   classification, with model leadership and availability in place of consensus and gossip.
//! - **Must not know.** Sockets, Raft or gossip.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "explores completion's round driver under Shuttle")
)]

use std::{collections::BTreeSet, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::ApplicationProgressPhase;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{clear_triggers, trigger_timeouts},
};
use shuttle::future::block_on;

use super::{
    ApplicationProgressState, ApplicationRevisionParticipants, ApplicationRevisionPhase,
    BarrierNode, CompletionExchanges,
    model::{
        MODEL_THREAD_JOINS, ModelAvailability, ModelLeadership, REVISION, identity, ready, tenure,
    },
    observation::{LeadershipWatch as _, ObservedLeadership as _},
    rounds::{CompletionRounds, CurrentLeader, FirstRound, Round, Rounds},
    wait_for_application_revision,
};

const PCT_DEPTH: usize = 3;
/// The term the model leader leads.
const TERM: u64 = 4;
const PCT_ITERATIONS: usize = 1_000;
const RANDOM_ITERATIONS: usize = 1_000;

/// The label of the task whose barrier deadlines a check's clock expires.
#[derive(Clone, Copy, Debug)]
struct RoundDeadline;

/// A barrier's deadline far beyond the model: Shuttle expires it only when a check's clock does.
fn far_deadline() -> nervix_primitives::time::Instant {
    nervix_primitives::time::Instant::now()
        .checked_add(Duration::from_secs(3_600))
        .assured("an hour from now is a representable instant")
}

/// The leader a model node observes, read from the leadership the check publishes.
struct ObservedModelLeader {
    leadership: ModelLeadership,
    local: ClusterNodeName,
}

impl CurrentLeader for ObservedModelLeader {
    async fn current_leader(&self) -> Option<ClusterNodeName> {
        let tenure = self.leadership.watch().tenure()?;
        Some(tenure.leader_id().clone())
    }

    fn local_node_id(&self) -> &ClusterNodeName {
        &self.local
    }
}

/// A leader that made `REVISION` ready itself, whose availability view holds one follower live, and
/// the production state its barriers read.
struct RoundsLeader {
    identity: ClusterNodeIdentity,
    leadership: ModelLeadership,
    availability: ModelAvailability,
    exchanges: CompletionExchanges,
    progress: ApplicationProgressState,
    /// How many rounds the wait began.
    rounds: AtomicUsize,
}

impl RoundsLeader {
    fn new(identity: &ClusterNodeIdentity, follower: &ClusterNodeIdentity) -> Self {
        let progress = ApplicationProgressState::new(identity.clone());
        progress.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
        Self {
            identity: identity.clone(),
            leadership: ModelLeadership::new(Some(tenure(identity, TERM))),
            availability: ModelAvailability::new(BTreeSet::from([follower.clone()])),
            exchanges: CompletionExchanges::new(),
            progress,
            rounds: AtomicUsize::new(0),
        }
    }

    /// One round of the wait: the production barrier for every live node making `REVISION` ready,
    /// ended as the production readiness classification ends it. A round the clock ended clears
    /// the clock, so the next round waits for an expiry of its own.
    async fn round(&self) -> Round<bool> {
        self.rounds.fetch_add(1, Ordering::SeqCst);
        let waited = wait_for_application_revision(
            BarrierNode {
                leadership: &self.leadership,
                availability: &self.availability,
                exchanges: &self.exchanges,
                progress: &self.progress,
            },
            REVISION,
            ApplicationRevisionPhase::RuntimeReady,
            ApplicationRevisionParticipants::EveryLiveNode,
            far_deadline(),
        )
        .await;
        let Err(incomplete) = waited else {
            return Round::Ended(true);
        };
        let error = incomplete.readiness_error(REVISION);
        if !error.current_context().waits_for_readiness() {
            return Round::Ended(false);
        }
        clear_triggers();
        Round::BudgetSpent
    }

    /// Runs the wait of `node` in rounds on its own model thread, whose barrier deadlines the check's
    /// clock expires.
    fn wait_in_rounds(node: &Arc<Self>, first: FirstRound) -> thread::JoinHandle<Rounds<bool>> {
        let node = Arc::clone(node);
        thread::spawn(move || {
            block_on(async move {
                shuttle::current::set_label_for_task(shuttle::current::me(), RoundDeadline);
                let leader = ObservedModelLeader {
                    leadership: node.leadership.clone(),
                    local: node.identity.node_id().clone(),
                };
                CompletionRounds::new(&leader, first)
                    .run(|| node.round())
                    .await
            })
        })
    }
}

/// Expires the deadline of the barrier the wait's round runs, and of every round it begins before
/// the round that the expiry ended clears the clock.
fn expire_round_deadlines() {
    trigger_timeouts(|labels| labels.get::<RoundDeadline>().is_some());
}

/// A follower's report that it made the revision ready races a wait whose rounds the check's clock
/// may end once. The report lands before a round, during one or between two: a round that reads
/// the follower ready completes the wait, and the round the clock ended is followed by one more,
/// whose first read finds a report that landed in between. A round begun before its predecessor's
/// deadline expired would push the count of rounds past the clock's one expiry; a next round that
/// missed the report would wait with nothing left to wake it, which the model reports as a
/// deadlock.
fn a_report_racing_the_rounds_of_a_wait() {
    clear_triggers();
    let leader = identity("leader", 1);
    let follower = identity("follower", 2);
    let node = Arc::new(RoundsLeader::new(&leader, &follower));
    let waiting = RoundsLeader::wait_in_rounds(&node, FirstRound::AfterLeaderRead);
    let progress = node.progress.clone();
    let live = BTreeSet::from([follower.clone()]);
    let reporter = thread::spawn(move || progress.record_report(ready(follower, REVISION), &live));
    let clock = thread::spawn(expire_round_deadlines);

    reporter.join().assured(MODEL_THREAD_JOINS);
    clock.join().assured(MODEL_THREAD_JOINS);
    assert_eq!(
        waiting.join().assured(MODEL_THREAD_JOINS),
        Rounds::Ended(true),
        "the wait ended before every live node made the revision ready"
    );
    let begun = node.rounds.load(Ordering::SeqCst);
    assert!(
        begun <= 2,
        "the clock expired one deadline, yet the wait began {begun} rounds"
    );
}

/// Another node is elected while the wait's round waits for a follower that never makes the
/// revision ready, and the check's clock then expires that round's deadline. Whether the election
/// lands before the wait reads the leader, during a round or after one, the wait ends naming the new
/// leader and begins no round after its leader read observed the election.
fn an_election_racing_the_rounds_of_a_wait(first: FirstRound) {
    clear_triggers();
    let leader = identity("leader", 1);
    let follower = identity("follower", 2);
    let successor = identity("successor", 3);
    let node = Arc::new(RoundsLeader::new(&leader, &follower));
    let waiting = RoundsLeader::wait_in_rounds(&node, first);
    let leadership = node.leadership.clone();
    let elected = successor.clone();
    let election = thread::spawn(move || {
        leadership.observe(Some(tenure(&elected, TERM + 1)));
        expire_round_deadlines();
    });

    election.join().assured(MODEL_THREAD_JOINS);
    assert_eq!(
        waiting.join().assured(MODEL_THREAD_JOINS),
        Rounds::NotLeading(Some(successor.node_id().clone())),
        "the wait did not end with the elected leader"
    );
    let begun = node.rounds.load(Ordering::SeqCst);
    assert!(
        begun <= 1,
        "the wait began {begun} rounds although only the one before the election can run"
    );
}

#[test]
fn shuttle_a_report_between_two_rounds_is_seen_by_the_next_and_no_round_begins_before_its_predecessors_deadline()
 {
    check_random(a_report_racing_the_rounds_of_a_wait, RANDOM_ITERATIONS);
    check_pct(
        a_report_racing_the_rounds_of_a_wait,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}

#[test]
fn shuttle_an_election_before_a_round_ends_the_wait_without_that_round() {
    for first in [FirstRound::AfterLeaderRead, FirstRound::Unconditional] {
        check_random(
            move || an_election_racing_the_rounds_of_a_wait(first),
            RANDOM_ITERATIONS,
        );
        check_pct(
            move || an_election_racing_the_rounds_of_a_wait(first),
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }
}
