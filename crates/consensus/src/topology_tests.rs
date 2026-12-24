//! What a topology watch reports of the elections OpenRaft publishes.
//!
//! Layer: test harness.
//!
//! - **Owns.** When a watch reports an election: once observers can read it, and never one from
//!   before its subscription.
//! - **Depends on.** The production watch over OpenRaft's own watch channels.
//! - **Must not know.** How Raft elects a leader, or what a waiter does with one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests what a topology watch reports")
)]

use futures_util::FutureExt as _;
use openraft::{
    metrics::RaftServerMetrics,
    type_config::{
        TypeConfigExt as _,
        alias::{WatchReceiverOf, WatchSenderOf},
        async_runtime::watch::WatchSender as _,
    },
};

use super::*;

/// What OpenRaft publishes on one node of the cluster's leadership: its server metrics first, then
/// the full metrics observers read. It keeps a receiver of each from before the first election and
/// hands out clones of them, which have seen no election.
struct PublishedTopology {
    server: WatchSenderOf<TypeConfig, RaftServerMetrics<TypeConfig>>,
    full: WatchSenderOf<TypeConfig, RaftMetrics<TypeConfig>>,
    retained_server: WatchReceiverOf<TypeConfig, RaftServerMetrics<TypeConfig>>,
    retained_full: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
}

impl PublishedTopology {
    fn before_the_first_election() -> Self {
        let initial = RaftMetrics::<TypeConfig>::new_initial(node("node-1"));
        let (server, retained_server) = TypeConfig::watch_channel(RaftServerMetrics {
            id: initial.id.clone(),
            vote: initial.vote.clone(),
            state: initial.state,
            current_leader: None,
            membership_config: initial.membership_config.clone(),
            committed_membership_config: initial.committed_membership_config.clone(),
        });
        let (full, retained_full) = TypeConfig::watch_channel(initial);
        Self {
            server,
            full,
            retained_server,
            retained_full,
        }
    }

    fn subscribe(&self) -> RaftTopologyWatcher {
        RaftTopologyWatcher::observing(self.retained_server.clone(), self.retained_full.clone())
    }

    /// The first publication of the election of `leader` in `term`, which observers cannot read
    /// yet.
    fn elect_in_server_metrics(&self, leader: &str, term: u64) {
        self.server.send_if_modified(|server| {
            server.vote = Vote::new_committed(term, node(leader));
            server.current_leader = Some(node(leader));
            true
        });
    }

    /// The second publication of the election of `leader` in `term`.
    fn elect_in_full_metrics(&self, leader: &str, term: u64) {
        self.full.send_if_modified(|full| {
            full.vote = Vote::new_committed(term, node(leader));
            full.current_term = term;
            full.current_leader = Some(node(leader));
            true
        });
    }
}

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the literal is a valid node name")
}

/// The term whose leader `topology` reports now, or nothing when it has no change to report.
fn reported_term(topology: &mut RaftTopologyWatcher) -> Option<u64> {
    let published = topology.changed().now_or_never()?;
    assert!(published, "the test keeps both publishers");
    let tenure = topology
        .leader_tenure()
        .assured("the elections under test are the only changes, and a reported one is readable");
    Some(tenure.term())
}

#[test]
fn topology_wakes_only_after_leadership_is_visible_to_observers() {
    let published = PublishedTopology::before_the_first_election();
    let mut topology = published.subscribe();

    published.elect_in_server_metrics("node-1", 1);
    assert!(topology.leader_tenure().is_none());
    assert_eq!(reported_term(&mut topology), None);
    published.elect_in_full_metrics("node-1", 1);
    assert_eq!(reported_term(&mut topology), Some(1));

    published.full.send_if_modified(|full| {
        full.last_log_index = Some(12);
        true
    });
    assert_eq!(reported_term(&mut topology), None);
}

/// A wait that takes a new subscription each time would otherwise end at once every time, with an
/// election it already read.
#[test]
fn a_subscription_reports_the_next_election_and_none_from_before_it() {
    let published = PublishedTopology::before_the_first_election();
    published.elect_in_server_metrics("node-1", 1);
    published.elect_in_full_metrics("node-1", 1);

    let mut topology = published.subscribe();
    let known = topology
        .leader_tenure()
        .assured("both publications of the election precede the subscription");
    assert_eq!(known.term(), 1);
    assert_eq!(
        reported_term(&mut topology),
        None,
        "a new subscription reported an election from before it"
    );

    published.elect_in_server_metrics("node-1", 2);
    published.elect_in_full_metrics("node-1", 2);
    assert_eq!(reported_term(&mut topology), Some(2));
    assert_eq!(reported_term(&mut topology), None);
}

/// A subscription between the two publications of an election cannot read its leader yet, so it
/// still reports that election once observers can read it.
#[test]
fn a_subscription_during_an_election_reports_it_once_observers_can_read_it() {
    let published = PublishedTopology::before_the_first_election();
    published.elect_in_server_metrics("node-1", 1);

    let mut topology = published.subscribe();
    assert!(topology.leader_tenure().is_none());
    assert_eq!(reported_term(&mut topology), None);
    published.elect_in_full_metrics("node-1", 1);
    assert_eq!(reported_term(&mut topology), Some(1));
    assert_eq!(reported_term(&mut topology), None);
}

/// A new leader's peers can follow it, and ask it for what only the leader answers, before its own
/// metrics show its election. Until then they name the preceding leader, or none.
#[test]
fn a_node_asked_as_the_leader_waits_until_it_sees_its_own_election() {
    let asked = node("node-2");
    let published = PublishedTopology::before_the_first_election();
    let mut topology = published.subscribe();
    let wait = topology.next_tenure_of(&asked, None);
    tokio::pin!(wait);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the node answered before it saw any election"
    );

    published.elect_in_server_metrics("node-1", 1);
    published.elect_in_full_metrics("node-1", 1);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the node answered while it saw the preceding leader"
    );

    published.elect_in_server_metrics("node-2", 2);
    assert!(wait.as_mut().now_or_never().is_none());
    published.elect_in_full_metrics("node-2", 2);
    let tenure = LeaderTenure::new(asked.clone(), 2);
    assert_eq!(wait.now_or_never(), Some(Some(tenure)));
}

#[test]
fn a_node_asked_as_the_leader_stops_waiting_once_raft_stops() {
    let published = PublishedTopology::before_the_first_election();
    let mut topology = published.subscribe();
    drop(published);

    let wait = topology
        .next_tenure_of(&node("node-2"), None)
        .now_or_never();
    assert_eq!(wait, Some(None));
}

/// Raft can refuse a leader's read while its metrics still show the leader's tenure, for example
/// while it hands its leadership over. The peers can also follow a leader's next tenure before the
/// leader sees it. So the leader neither asks again under the tenure Raft refused nor gives up.
#[test]
fn a_leader_refused_in_one_tenure_waits_for_its_next_one() {
    let asked = node("node-2");
    let published = PublishedTopology::before_the_first_election();
    published.elect_in_server_metrics("node-2", 1);
    published.elect_in_full_metrics("node-2", 1);
    let mut topology = published.subscribe();
    let refused = topology
        .next_tenure_of(&asked, None)
        .now_or_never()
        .flatten()
        .assured("the node sees itself leading since before it was asked");
    assert_eq!(refused.term(), 1);

    let wait = topology.next_tenure_of(&asked, Some(&refused));
    tokio::pin!(wait);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the node asked again under the tenure Raft refused"
    );
    published.elect_in_server_metrics("node-1", 2);
    published.elect_in_full_metrics("node-1", 2);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the node answered while another node led"
    );
    published.elect_in_server_metrics("node-2", 3);
    published.elect_in_full_metrics("node-2", 3);
    let tenure = LeaderTenure::new(asked.clone(), 3);
    assert_eq!(wait.now_or_never(), Some(Some(tenure)));
}
