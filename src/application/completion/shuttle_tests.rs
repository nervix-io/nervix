//! The leader's held view answer, a node's shared exchanges with the barriers that follow them, a
//! barrier's wake on an election, and the HTTPS listener barrier's wake on an installation,
//! explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The lost-wakeup, sharing and teardown invariants of the production leader view,
//!   exchanges, revision barrier and HTTPS listener barrier.
//! - **Depends on.** The production owners, with model leadership and availability in place of
//!   consensus and gossip, and a wire that hands each request to the answering node's production
//!   owner in place of the transport.
//! - **Must not know.** Sockets, Raft or gossip.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "explores completion's owners under Shuttle")
)]

use std::{collections::BTreeSet, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::LeaderTenure;
use nervix_interconnect::{
    ApplicationCompletionPeersResponse, ApplicationProgress, ApplicationProgressPhase,
    HttpsListenerInstallation,
};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
use nervix_primitives::{
    sync::{Arc, CancellationToken},
    thread,
};
use shuttle::future::block_on;

use super::{
    ApplicationProgressState, ApplicationRevisionParticipants, ApplicationRevisionPhase,
    BarrierNode, CompletionExchanges, HttpsListenerInstalled, LeaderView, RevisionTarget,
    exchanges::{CompletionWire, ExchangeEnd},
    model::{
        MODEL_THREAD_JOINS, ModelAvailability, ModelLeadership, REVISION, identity, ready, tenure,
    },
    wait_for_application_revision, wait_for_revision_target,
};

const PCT_DEPTH: usize = 3;
/// The term the model leader leads.
const TERM: u64 = 4;
const PCT_ITERATIONS: usize = 1_000;
const RANDOM_ITERATIONS: usize = 1_000;

/// A barrier's deadline far beyond the model: Shuttle never expires a timeout no check triggers.
fn far_deadline() -> nervix_primitives::time::Instant {
    nervix_primitives::time::Instant::now()
        .checked_add(Duration::from_secs(3_600))
        .assured("an hour from now is a representable instant")
}

/// A node whose barriers the model runs: what they read and the exchanges they share.
struct ModelNode {
    leadership: ModelLeadership,
    availability: ModelAvailability,
    exchanges: CompletionExchanges,
    progress: ApplicationProgressState,
}

impl ModelNode {
    /// The production barrier of this node, waiting for every live participant to make `REVISION`
    /// ready.
    async fn wait_for_ready_revision(&self) -> bool {
        wait_for_application_revision(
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
        .await
        .is_ok()
    }

    /// The production HTTPS listener barrier of this node, waiting for every live participant's
    /// listener to install `REVISION`.
    async fn wait_for_installed_listeners(&self) -> bool {
        wait_for_revision_target(
            BarrierNode {
                leadership: &self.leadership,
                availability: &self.availability,
                exchanges: &self.exchanges,
                progress: &self.progress,
            },
            RevisionTarget {
                revision: REVISION,
                reads: HttpsListenerInstalled,
                participants: ApplicationRevisionParticipants::EveryLiveNode,
            },
            far_deadline(),
        )
        .await
        .is_ok()
    }
}

/// A leader node of the model: its progress, its leadership and its availability view.
#[derive(Clone)]
struct ModelLeader {
    progress: ApplicationProgressState,
    leadership: ModelLeadership,
    availability: ModelAvailability,
}

impl ModelLeader {
    /// The leader `identity`, leading `TERM`, whose availability view holds `followers` live.
    fn new(identity: &ClusterNodeIdentity, followers: &[&ClusterNodeIdentity]) -> Self {
        let mut live = BTreeSet::new();
        for follower in followers {
            live.insert((*follower).clone());
        }
        Self {
            progress: ApplicationProgressState::new(identity.clone()),
            leadership: ModelLeadership::new(Some(tenure(identity, TERM))),
            availability: ModelAvailability::new(live),
        }
    }

    /// The leader's production answer to a follower's view exchange that observes it leading
    /// `term` and holds `held`.
    async fn answer(
        &self,
        term: u64,
        held: Option<ApplicationCompletionPeersResponse>,
    ) -> Option<ApplicationCompletionPeersResponse> {
        LeaderView {
            leadership: &self.leadership,
            availability: &self.availability,
            progress: &self.progress,
        }
        .answer(term, held)
        .await
    }
}

/// Whether `view` holds a report of `identity` that made `REVISION` ready.
fn holds_ready(view: &ApplicationCompletionPeersResponse, identity: &ClusterNodeIdentity) -> bool {
    for progress in &view.progress {
        if &progress.identity != identity {
            continue;
        }
        let Some(revision) = progress.reached(ApplicationProgressPhase::RuntimeReady) else {
            return false;
        };
        return revision >= REVISION;
    }
    false
}

/// Two followers' reports race a follower that holds the leader's view and asks again after every
/// answer. The leader registers before it reads, so a report between its read and its wait answers
/// the open exchange; a lost wake would leave the exchange held with no change to come, which the
/// model reports as a deadlock. Each answer carries the newest view, so the two reports cost at
/// most two answers.
fn reports_racing_a_held_view() {
    let leader = identity("leader", 1);
    let first = identity("follower-a", 2);
    let second = identity("follower-b", 3);
    let model = ModelLeader::new(&leader, &[&first, &second]);
    let live = BTreeSet::from([first.clone(), second.clone()]);
    let held = block_on(model.answer(TERM, None)).assured("the model leader leads its term");

    let following = model.clone();
    let watched_first = first.clone();
    let watched_second = second.clone();
    let follower = thread::spawn(move || {
        block_on(async move {
            let mut held = held;
            let mut answers = 0_usize;
            while !holds_ready(&held, &watched_first) || !holds_ready(&held, &watched_second) {
                held = following
                    .answer(TERM, Some(held))
                    .await
                    .assured("the model leader keeps leading its term");
                answers = answers
                    .checked_add(1)
                    .assured("the model answers at most a few exchanges");
            }
            answers
        })
    });
    let first_state = model.progress.clone();
    let first_live = live.clone();
    let first_reporter =
        thread::spawn(move || first_state.record_report(ready(first, REVISION), &first_live));
    let second_state = model.progress.clone();
    let second_reporter =
        thread::spawn(move || second_state.record_report(ready(second, REVISION), &live));

    first_reporter.join().assured(MODEL_THREAD_JOINS);
    second_reporter.join().assured(MODEL_THREAD_JOINS);
    let answers = follower.join().assured(MODEL_THREAD_JOINS);
    assert!(
        answers <= 2,
        "two reports cost {answers} answers, more than one per report"
    );
}

/// The wire of a follower in the model: its view exchange is the leader's production answer and
/// its record exchange the asked node's production answer, handed over in process.
#[derive(Clone)]
struct ModelWire {
    local: ClusterNodeIdentity,
    leadership: ModelLeadership,
    leader: ModelLeader,
    asked: ApplicationProgressState,
}

impl CompletionWire for ModelWire {
    type Leadership = ModelLeadership;

    fn leadership(&self) -> &ModelLeadership {
        &self.leadership
    }

    fn local_identity(&self) -> &ClusterNodeIdentity {
        &self.local
    }

    async fn view(
        &self,
        tenure: &LeaderTenure,
        held: Option<ApplicationCompletionPeersResponse>,
    ) -> Result<Option<ApplicationCompletionPeersResponse>, ExchangeEnd> {
        Ok(self.leader.answer(tenure.term(), held).await)
    }

    async fn record(
        &self,
        node: &ClusterNodeName,
        held: Option<ApplicationProgress>,
    ) -> Result<ApplicationProgress, ExchangeEnd> {
        let answering = if node == self.leader.progress.identity().node_id() {
            &self.leader.progress
        } else {
            &self.asked
        };
        Ok(answering.record_differing_from(held.as_ref()).await)
    }
}

/// Two barriers on a follower wait for a revision that the leader, the follower and a third node
/// make ready, while the third node's report reaches the leader. Both barriers share the follower's
/// one view exchange and one record exchange per node, and both complete: a wake lost by any owner
/// leaves a barrier waiting, which the model reports as a deadlock. Once they completed and the
/// follower's exchanges stopped, neither answering node holds a waiter for them.
fn barriers_sharing_a_followers_exchanges() {
    let leader = identity("leader", 1);
    let follower = identity("follower", 2);
    let third = identity("third", 3);
    let model = ModelLeader::new(&leader, &[&follower, &third]);
    let follower_state = ApplicationProgressState::new(follower.clone());
    let third_state = ApplicationProgressState::new(third.clone());
    let follower_leadership = ModelLeadership::new(Some(tenure(&leader, TERM)));
    let exchanges = CompletionExchanges::new();
    let wire = ModelWire {
        local: follower.clone(),
        leadership: follower_leadership.clone(),
        leader: model.clone(),
        asked: third_state.clone(),
    };
    let shutdown = CancellationToken::new();
    let driving = exchanges.clone();
    let driver_shutdown = shutdown.clone();
    let driver = nervix_primitives::task::spawn(async move {
        driving.run(wire, driver_shutdown).await;
    });

    let node = Arc::new(ModelNode {
        leadership: follower_leadership,
        availability: ModelAvailability::new(BTreeSet::new()),
        exchanges,
        progress: follower_state.clone(),
    });
    let mut barriers = Vec::new();
    for _ in 0..2 {
        let node = Arc::clone(&node);
        barriers.push(thread::spawn(move || {
            block_on(node.wait_for_ready_revision())
        }));
    }

    let live = BTreeSet::from([follower.clone(), third.clone()]);
    let leader_state = model.progress.clone();
    let leader_writer = thread::spawn(move || {
        leader_state.advance(ApplicationProgressPhase::Authoritative, REVISION);
        leader_state.advance(ApplicationProgressPhase::RuntimePrepared, REVISION);
        leader_state.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
    });
    let advancing_third = third_state.clone();
    let reported_leader = model.progress.clone();
    let third_writer = thread::spawn(move || {
        advancing_third.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
        reported_leader.record_report(ready(third, REVISION), &live);
    });
    let follower_writer = thread::spawn(move || {
        follower_state.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
    });

    leader_writer.join().assured(MODEL_THREAD_JOINS);
    third_writer.join().assured(MODEL_THREAD_JOINS);
    follower_writer.join().assured(MODEL_THREAD_JOINS);
    for barrier in barriers {
        assert!(
            barrier.join().assured(MODEL_THREAD_JOINS),
            "a barrier sharing the follower's exchanges ended before every node was ready"
        );
    }
    shutdown.cancel();
    block_on(driver).assured("the exchanges' owner ends without panicking");
    assert_eq!(
        model.progress.waiters(),
        0,
        "the leader still holds a view exchange the follower ended"
    );
    assert_eq!(
        third_state.waiters(),
        0,
        "the third node still holds a record exchange the follower ended"
    );
}

/// A barrier on a node that knows no leader waits while the node is elected and leads with its own
/// record ready. The barrier registers for a leadership change before it reads the leadership, so
/// an election between its read and its wait ends the wait; a lost wake would leave it waiting with
/// nothing to come, which the model reports as a deadlock.
fn an_election_racing_a_waiting_barrier() {
    let node = identity("node", 1);
    let progress = ApplicationProgressState::new(node.clone());
    progress.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
    let leadership = ModelLeadership::new(None);
    let waiting = Arc::new(ModelNode {
        leadership: leadership.clone(),
        availability: ModelAvailability::new(BTreeSet::new()),
        exchanges: CompletionExchanges::new(),
        progress,
    });
    let barrier = thread::spawn(move || block_on(waiting.wait_for_ready_revision()));
    let election = thread::spawn(move || leadership.observe(Some(tenure(&node, 1))));

    election.join().assured(MODEL_THREAD_JOINS);
    assert!(
        barrier.join().assured(MODEL_THREAD_JOINS),
        "a barrier that waited for a leader did not complete once one was elected"
    );
}

/// The installation of `REVISION` by a node's HTTPS listener, as its installation section records
/// it with the revision prepared.
fn installed() -> Option<HttpsListenerInstallation> {
    Some(HttpsListenerInstallation::Installed { revision: REVISION })
}

/// An HTTPS listener barrier on a follower waits while the leader, the follower and a third node
/// record their listener's installation of the revision with the revision prepared, and the third
/// node's report reaches the leader. The barrier registers for its node's record, the leader's view
/// and the followed records before it reads them, so an installation recorded between a read and
/// its wait ends the wait; a lost wake would leave the barrier waiting with no change to come, which
/// the model reports as a deadlock. Once it completed and the follower's exchanges stopped, neither
/// answering node holds a waiter for it.
fn installations_racing_a_waiting_listener_barrier() {
    let leader = identity("leader", 1);
    let follower = identity("follower", 2);
    let third = identity("third", 3);
    let model = ModelLeader::new(&leader, &[&follower, &third]);
    let follower_state = ApplicationProgressState::new(follower.clone());
    let third_state = ApplicationProgressState::new(third.clone());
    let follower_leadership = ModelLeadership::new(Some(tenure(&leader, TERM)));
    let exchanges = CompletionExchanges::new();
    let wire = ModelWire {
        local: follower.clone(),
        leadership: follower_leadership.clone(),
        leader: model.clone(),
        asked: third_state.clone(),
    };
    let shutdown = CancellationToken::new();
    let driving = exchanges.clone();
    let driver_shutdown = shutdown.clone();
    let driver = nervix_primitives::task::spawn(async move {
        driving.run(wire, driver_shutdown).await;
    });

    let node = Arc::new(ModelNode {
        leadership: follower_leadership,
        availability: ModelAvailability::new(BTreeSet::new()),
        exchanges,
        progress: follower_state.clone(),
    });
    let barrier = thread::spawn(move || block_on(node.wait_for_installed_listeners()));

    let live = BTreeSet::from([follower.clone(), third]);
    let leader_state = model.progress.clone();
    let leader_writer =
        thread::spawn(move || leader_state.record_runtime_prepared(REVISION, installed()));
    let installing_third = third_state.clone();
    let reported_leader = model.progress.clone();
    let third_writer = thread::spawn(move || {
        installing_third.record_runtime_prepared(REVISION, installed());
        reported_leader.record_report(installing_third.local(), &live);
    });
    let follower_writer =
        thread::spawn(move || follower_state.record_runtime_prepared(REVISION, installed()));

    leader_writer.join().assured(MODEL_THREAD_JOINS);
    third_writer.join().assured(MODEL_THREAD_JOINS);
    follower_writer.join().assured(MODEL_THREAD_JOINS);
    assert!(
        barrier.join().assured(MODEL_THREAD_JOINS),
        "the listener barrier ended before every listener installed the revision"
    );
    shutdown.cancel();
    block_on(driver).assured("the exchanges' owner ends without panicking");
    assert_eq!(
        model.progress.waiters(),
        0,
        "the leader still holds a view exchange the follower ended"
    );
    assert_eq!(
        third_state.waiters(),
        0,
        "the third node still holds a record exchange the follower ended"
    );
}

#[test]
fn shuttle_an_installation_between_a_listener_barriers_read_and_its_wait_ends_the_wait() {
    check_random(
        installations_racing_a_waiting_listener_barrier,
        RANDOM_ITERATIONS,
    );
    check_pct(
        installations_racing_a_waiting_listener_barrier,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}

#[test]
fn shuttle_the_leaders_held_view_answers_every_racing_report_with_the_newest_view() {
    check_random(reports_racing_a_held_view, RANDOM_ITERATIONS);
    check_pct(reports_racing_a_held_view, PCT_ITERATIONS, PCT_DEPTH);
}

#[test]
fn shuttle_barriers_sharing_a_followers_exchanges_all_complete_and_leave_no_waiter_behind() {
    check_random(barriers_sharing_a_followers_exchanges, RANDOM_ITERATIONS);
    check_pct(
        barriers_sharing_a_followers_exchanges,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}

#[test]
fn shuttle_an_election_between_a_barriers_read_and_its_wait_ends_the_wait() {
    check_random(an_election_racing_a_waiting_barrier, RANDOM_ITERATIONS);
    check_pct(
        an_election_racing_a_waiting_barrier,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}
