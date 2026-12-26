//! The held answers of a node's record and of a leader's view, a node's shared exchanges and the
//! barriers that follow them, and a barrier's wake on an election, as owner tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** The owner tests of the held record answer, the leader view, the exchanges with
//!   their bound of one open view exchange and one record exchange per node, the barrier, and its
//!   wait for named nodes without a deadline.
//! - **Depends on.** The production owners, with model leadership and availability in place of
//!   consensus and gossip, and a wire that hands each request to the answering node's production
//!   owner in place of the transport.
//! - **Must not know.** Sockets, Raft or gossip.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests completion's owners")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::LeaderTenure;
use nervix_interconnect::{
    ApplicationCompletionPeersResponse, ApplicationProgress, ApplicationProgressPhase,
};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
use nervix_primitives::sync::{Arc, CancellationToken, watch};

use super::{
    ApplicationProgressState, ApplicationRevisionIncomplete, CompletionExchanges, LeaderView,
    exchanges::{CompletionWire, ExchangeEnd},
    model::{
        ChangingAvailability, ModelAvailability, ModelLeadership, ModelNode, REVISION, failed,
        identity, prepared, ready, tenure,
    },
};

/// How long a test waits for an answer that must come.
const BOUND: Duration = Duration::from_secs(30);

/// How many times a test yields so that a task that would ask again gets to run.
const SETTLING_YIELDS: usize = 200;

async fn settle() {
    for _ in 0..SETTLING_YIELDS {
        nervix_primitives::task::yield_now().await;
    }
}

#[nervix_primitives::test]
async fn a_held_record_answer_waits_for_the_next_advance_and_answers_another_record_at_once() {
    let asked = identity("asked", 1);
    let state = ApplicationProgressState::new(asked.clone());

    assert_eq!(
        state.record_differing_from(None).await,
        state.local(),
        "an asker that holds no record is answered at once"
    );
    let earlier = ApplicationProgress::new(identity("asked", 0));
    assert_eq!(
        state.record_differing_from(Some(&earlier)).await,
        state.local(),
        "an asker that holds an earlier incarnation's record is answered at once"
    );

    let held = state.local();
    let mut answer = Box::pin(state.record_differing_from(Some(&held)));
    assert!(
        futures_util::poll!(answer.as_mut()).is_pending(),
        "an asker that holds the current record is answered only once it changes"
    );
    state.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
    let answered = nervix_primitives::time::timeout(BOUND, answer)
        .await
        .assured("the advance answers the held request within its test bound");
    assert_eq!(answered, ready(asked, REVISION));
    assert_eq!(state.waiters(), 0, "an answered request leaves no waiter");
}

#[nervix_primitives::test]
async fn the_leaders_held_view_answers_a_report_and_nothing_once_it_leads_no_more() {
    let leader = identity("leader", 1);
    let follower = identity("follower", 2);
    let progress = ApplicationProgressState::new(leader.clone());
    let leadership = ModelLeadership::new(Some(tenure(&leader, 3)));
    let live = BTreeSet::from([follower.clone()]);
    let availability = ModelAvailability::new(live.clone());
    let view = LeaderView {
        leadership: &leadership,
        availability: &availability,
        progress: &progress,
    };

    let current = view
        .answer(3, None)
        .await
        .assured("a leader answers a follower that holds none of its views");
    assert_eq!(current.leader, leader);
    assert_eq!(current.term, 3);
    assert_eq!(current.peers, vec![follower.clone(), leader.clone()]);
    assert_eq!(current.progress, vec![progress.local()]);

    let mut held = Box::pin(view.answer(3, Some(current.clone())));
    assert!(
        futures_util::poll!(held.as_mut()).is_pending(),
        "a follower that holds the current view is answered only once it changes"
    );
    progress.record_report(ready(follower.clone(), REVISION), &live);
    let changed = nervix_primitives::time::timeout(BOUND, held)
        .await
        .assured("the report answers the held view within its test bound")
        .assured("the leader still leads its term");
    assert_eq!(
        changed.progress,
        vec![ready(follower, REVISION), progress.local()]
    );

    let mut held = Box::pin(view.answer(3, Some(changed)));
    assert!(futures_util::poll!(held.as_mut()).is_pending());
    leadership.observe(None);
    assert!(
        futures_util::poll!(held.as_mut()).is_pending(),
        "a node that observes no leader may lead the term again, so it answers once it observes \
         one"
    );
    let successor = identity("successor", 9);
    leadership.observe(Some(tenure(&successor, 4)));
    let ended = nervix_primitives::time::timeout(BOUND, held)
        .await
        .assured("a later term answers the held view within its test bound");
    assert_eq!(
        ended, None,
        "a node that observes a later term never leads the addressed one"
    );
    assert_eq!(view.answer(3, None).await, None);
    assert_eq!(progress.waiters(), 0, "an answered view leaves no waiter");
}

#[nervix_primitives::test]
async fn a_leader_that_does_not_observe_its_term_yet_answers_once_it_does() {
    let leader = identity("leader", 1);
    let other = identity("other", 2);
    let progress = ApplicationProgressState::new(leader.clone());
    let leadership = ModelLeadership::new(Some(tenure(&other, 4)));
    let availability = ModelAvailability::new(BTreeSet::new());
    let view = LeaderView {
        leadership: &leadership,
        availability: &availability,
        progress: &progress,
    };

    let mut lagging = Box::pin(view.answer(5, None));
    assert!(
        futures_util::poll!(lagging.as_mut()).is_pending(),
        "a node that observes an earlier term may lead the addressed one already"
    );
    leadership.observe(Some(tenure(&leader, 5)));
    let answered = nervix_primitives::time::timeout(BOUND, lagging)
        .await
        .assured("observing its term answers the held view within its test bound")
        .assured("the node leads the addressed term");
    assert_eq!(answered.term, 5);

    assert_eq!(
        view.answer(4, None).await,
        None,
        "a node that observes a later term never leads an earlier one"
    );
    leadership.observe(Some(tenure(&other, 6)));
    assert_eq!(
        view.answer(6, None).await,
        None,
        "a node that observes another node leading the addressed term never leads it"
    );
    assert_eq!(progress.waiters(), 0);
}

/// How many exchanges of each kind a model wire holds open, and the most it held at once.
#[derive(Debug, Default, Clone)]
struct WireLoad {
    open_views: usize,
    most_views: usize,
    open_records: BTreeMap<ClusterNodeName, usize>,
    most_records: usize,
    sent: usize,
}

impl WireLoad {
    fn open_view(&mut self) {
        self.open_views = self
            .open_views
            .checked_add(1)
            .assured("a test opens few exchanges");
        self.most_views = self.most_views.max(self.open_views);
        self.count_send();
    }

    fn open_record(&mut self, node: &ClusterNodeName) {
        let open = self.open_records.entry(node.clone()).or_default();
        *open = open.checked_add(1).assured("a test opens few exchanges");
        self.most_records = self.most_records.max(*open);
        self.count_send();
    }

    fn count_send(&mut self) {
        self.sent = self
            .sent
            .checked_add(1)
            .assured("a test sends few requests");
    }
}

/// An exchange a model wire counts as open until it is answered or dropped.
enum OpenExchange {
    View,
    Record(ClusterNodeName),
}

struct CountedExchange {
    load: Arc<watch::Sender<WireLoad>>,
    exchange: OpenExchange,
}

impl Drop for CountedExchange {
    fn drop(&mut self) {
        self.load.send_modify(|load| match &self.exchange {
            OpenExchange::View => {
                load.open_views = load
                    .open_views
                    .checked_sub(1)
                    .verified("an exchange closes once, after it opened");
            }
            OpenExchange::Record(node) => {
                if let Some(open) = load.open_records.get_mut(node) {
                    *open = open
                        .checked_sub(1)
                        .verified("an exchange closes once, after it opened");
                }
            }
        });
    }
}

/// A leader of the model: its progress, its leadership and its availability view.
#[derive(Clone)]
struct ModelLeader {
    progress: ApplicationProgressState,
    leadership: ModelLeadership,
    availability: ModelAvailability,
}

/// The wire of a follower in the model: its view exchange is the leader's production answer and
/// its record exchange the asked node's production answer, each counted while it is open.
#[derive(Clone)]
struct ModelWire {
    local: ClusterNodeIdentity,
    leadership: ModelLeadership,
    leader: ModelLeader,
    nodes: BTreeMap<ClusterNodeName, ApplicationProgressState>,
    load: Arc<watch::Sender<WireLoad>>,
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
        self.load.send_modify(WireLoad::open_view);
        let _open = CountedExchange {
            load: Arc::clone(&self.load),
            exchange: OpenExchange::View,
        };
        let answer = LeaderView {
            leadership: &self.leader.leadership,
            availability: &self.leader.availability,
            progress: &self.leader.progress,
        }
        .answer(tenure.term(), held)
        .await;
        Ok(answer)
    }

    async fn record(
        &self,
        node: &ClusterNodeName,
        held: Option<ApplicationProgress>,
    ) -> Result<ApplicationProgress, ExchangeEnd> {
        let Some(answering) = self.nodes.get(node) else {
            return Err(ExchangeEnd::MemberGone);
        };
        self.load.send_modify(|load| load.open_record(node));
        let _open = CountedExchange {
            load: Arc::clone(&self.load),
            exchange: OpenExchange::Record(node.clone()),
        };
        Ok(answering.record_differing_from(held.as_ref()).await)
    }
}

#[nervix_primitives::test]
async fn barriers_on_a_follower_share_one_exchange_per_node_ask_nothing_while_waiting_and_leave_no_waiter()
 {
    let leader = identity("leader", 1);
    let follower = identity("follower", 2);
    let third = identity("third", 3);
    let model = ModelLeader {
        progress: ApplicationProgressState::new(leader.clone()),
        leadership: ModelLeadership::new(Some(tenure(&leader, 4))),
        availability: ModelAvailability::new(BTreeSet::from([follower.clone(), third.clone()])),
    };
    let third_state = ApplicationProgressState::new(third.clone());
    let (load, _) = watch::channel(WireLoad::default());
    let load = Arc::new(load);
    let follower_leadership = ModelLeadership::new(Some(tenure(&leader, 4)));
    let wire = ModelWire {
        local: follower.clone(),
        leadership: follower_leadership.clone(),
        leader: model.clone(),
        nodes: BTreeMap::from([
            (leader.node_id().clone(), model.progress.clone()),
            (third.node_id().clone(), third_state.clone()),
        ]),
        load: Arc::clone(&load),
    };
    let exchanges = CompletionExchanges::new();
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
        progress: ApplicationProgressState::new(follower.clone()),
    });

    let mut barriers = Vec::new();
    for _ in 0..3 {
        let node = Arc::clone(&node);
        barriers.push(nervix_primitives::task::spawn(async move {
            node.wait_for_ready_revision().await
        }));
    }
    settle().await;
    let sent_while_waiting = load.borrow().sent;
    settle().await;
    assert_eq!(
        load.borrow().sent,
        sent_while_waiting,
        "a barrier asks no node again while nothing changes"
    );

    model
        .progress
        .advance(ApplicationProgressPhase::RuntimeReady, REVISION);
    third_state.advance(ApplicationProgressPhase::RuntimeReady, REVISION);
    node.progress
        .advance(ApplicationProgressPhase::RuntimeReady, REVISION);
    for barrier in barriers {
        let completed = nervix_primitives::time::timeout(BOUND, barrier)
            .await
            .assured("every barrier completes within its test bound")
            .assured("a barrier ends without panicking");
        assert!(completed, "a barrier ended before every node was ready");
    }

    shutdown.cancel();
    nervix_primitives::time::timeout(BOUND, driver)
        .await
        .assured("the exchanges' owner ends within its test bound")
        .assured("the exchanges' owner ends without panicking");
    let load = load.borrow().clone();
    assert_eq!(load.most_views, 1, "the barriers shared one view exchange");
    assert_eq!(
        load.most_records, 1,
        "the barriers shared one record exchange per node"
    );
    assert_eq!(load.open_views, 0);
    assert_eq!(
        model.progress.waiters(),
        0,
        "the leader holds no view exchange once the follower's exchanges stopped"
    );
    assert_eq!(
        third_state.waiters(),
        0,
        "the third node holds no record exchange once the follower's exchanges stopped"
    );
}

#[nervix_primitives::test]
async fn a_barrier_that_knows_no_leader_completes_once_its_node_is_elected() {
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
    let barrier_node = Arc::clone(&waiting);
    let mut barrier = Box::pin(async move { barrier_node.wait_for_ready_revision().await });
    assert!(
        futures_util::poll!(barrier.as_mut()).is_pending(),
        "a barrier that knows no leader knows no participants yet"
    );
    leadership.observe(Some(tenure(&node, 1)));
    let completed = nervix_primitives::time::timeout(BOUND, barrier)
        .await
        .assured("the election ends the barrier's wait within its test bound");
    assert!(
        completed,
        "the elected node's own record completes the barrier"
    );
}

/// What ends a wait for a named node that has not prepared the revision yet.
#[derive(Clone, Copy, Debug)]
enum NamedNode {
    Prepares,
    Fails,
    Leaves,
}

#[nervix_primitives::test]
async fn a_wait_for_a_named_node_ends_once_it_prepared_the_revision_failed_it_or_left() {
    let owner = identity("owner", 2);
    let unnamed = identity("unnamed", 3);
    let live = BTreeSet::from([owner.clone(), unnamed]);
    let named = BTreeSet::from([owner.node_id().clone()]);
    for step in [NamedNode::Prepares, NamedNode::Fails, NamedNode::Leaves] {
        let node = ModelNode::leading(
            identity("asking", 1),
            ChangingAvailability::new(live.clone()),
        );
        let mut waiting = Box::pin(
            node.barrier()
                .wait_until_runtime_revision_prepared_on(&named, REVISION),
        );
        assert!(
            futures_util::poll!(waiting.as_mut()).is_pending(),
            "the named node has not prepared the revision yet"
        );

        match step {
            NamedNode::Prepares => node
                .progress
                .record_report(prepared(owner.clone(), REVISION), &live),
            NamedNode::Fails => node
                .progress
                .record_report(failed(owner.clone(), REVISION, "no room"), &live),
            NamedNode::Leaves => node.availability.leave(&owner),
        }
        let ended = nervix_primitives::time::timeout(BOUND, waiting)
            .await
            .assured("what the named node did ends the wait within its test bound");
        match (step, ended) {
            (NamedNode::Prepares | NamedNode::Leaves, Ok(())) => {}
            (NamedNode::Fails, Err(ApplicationRevisionIncomplete::Failed { node, .. })) => {
                assert_eq!(&node, owner.node_id());
            }
            (step, ended) => panic!("the wait ended with {ended:?} although its node {step:?}"),
        }
    }
}
