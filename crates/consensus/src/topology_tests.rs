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
use meticulous::{OptionExt as _, ResultExt as _};
use openraft::type_config::{
    TypeConfigExt as _, alias::WatchSenderOf, async_runtime::watch::WatchSender as _,
};

use super::*;

/// What OpenRaft publishes of one node's leadership: its server metrics first, then the full
/// metrics observers read. It keeps a receiver of each from before the first election and hands
/// out clones of them, which have seen no election.
struct PublishedTopology {
    node: ClusterNodeName,
    server: WatchSenderOf<TypeConfig, RaftServerMetrics<TypeConfig>>,
    full: WatchSenderOf<TypeConfig, RaftMetrics<TypeConfig>>,
    retained_server: WatchReceiverOf<TypeConfig, RaftServerMetrics<TypeConfig>>,
    retained_full: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
}

impl PublishedTopology {
    fn before_the_first_election() -> Self {
        let node = ClusterNodeName::parse("node-1").assured("the literal is a valid node name");
        let initial = RaftMetrics::<TypeConfig>::new_initial(node.clone());
        let (server, retained_server) = TypeConfig::watch_channel(RaftServerMetrics {
            id: node.clone(),
            vote: initial.vote.clone(),
            state: initial.state,
            current_leader: None,
            membership_config: initial.membership_config.clone(),
            committed_membership_config: initial.committed_membership_config.clone(),
        });
        let (full, retained_full) = TypeConfig::watch_channel(initial);
        Self {
            node,
            server,
            full,
            retained_server,
            retained_full,
        }
    }

    fn subscribe(&self) -> RaftTopologyWatcher {
        RaftTopologyWatcher::new(self.retained_server.clone(), self.retained_full.clone())
    }

    /// The first publication of the node's election in `term`, which observers cannot read yet.
    fn elect_in_server_metrics(&self, term: u64) {
        self.server.send_if_modified(|server| {
            server.vote = Vote::new_committed(term, self.node.clone());
            server.current_leader = Some(self.node.clone());
            true
        });
    }

    /// The second publication of the node's election in `term`.
    fn elect_in_full_metrics(&self, term: u64) {
        self.full.send_if_modified(|full| {
            full.vote = Vote::new_committed(term, self.node.clone());
            full.current_term = term;
            full.current_leader = Some(self.node.clone());
            true
        });
    }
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

    published.elect_in_server_metrics(1);
    assert!(topology.leader_tenure().is_none());
    assert_eq!(reported_term(&mut topology), None);
    published.elect_in_full_metrics(1);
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
    published.elect_in_server_metrics(1);
    published.elect_in_full_metrics(1);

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

    published.elect_in_server_metrics(2);
    published.elect_in_full_metrics(2);
    assert_eq!(reported_term(&mut topology), Some(2));
    assert_eq!(reported_term(&mut topology), None);
}

/// A subscription between the two publications of an election cannot read its leader yet, so it
/// still reports that election once observers can read it.
#[test]
fn a_subscription_during_an_election_reports_it_once_observers_can_read_it() {
    let published = PublishedTopology::before_the_first_election();
    published.elect_in_server_metrics(1);

    let mut topology = published.subscribe();
    assert!(topology.leader_tenure().is_none());
    assert_eq!(reported_term(&mut topology), None);
    published.elect_in_full_metrics(1);
    assert_eq!(reported_term(&mut topology), Some(1));
    assert_eq!(reported_term(&mut topology), None);
}
