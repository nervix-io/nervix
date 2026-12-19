//! A wait for a change of a node's Raft topology, against scripted publications.
//!
//! Outside the layer order: a harness.
//! - **Owns.** Every ending of the wait: a change reaches the waiter only once the metrics its
//!   leadership is read from show it, and the wait ends with the node's Raft.
//! - **Depends on.** The production wait.
//! - **Must not know.** OpenRaft or what a waiter decides.

use meticulous::ResultExt as _;

use super::{TopologyObservations, topology_changed};
use crate::{ClusterNodeName, LeaderTenure};

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the literal follows the node-name grammar")
}

fn tenure(leader: &str, term: u64) -> LeaderTenure {
    LeaderTenure {
        leader_id: node(leader),
        term,
    }
}

/// Which of a node's metrics one publication changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Metrics {
    Server,
    Complete,
}

/// One publication of a node's metrics: the leader it names, or none while no leader is known.
#[derive(Debug, Clone)]
struct Publication {
    metrics: Metrics,
    leader: Option<LeaderTenure>,
}

fn server(leader: Option<LeaderTenure>) -> Publication {
    Publication {
        metrics: Metrics::Server,
        leader,
    }
}

fn complete(leader: Option<LeaderTenure>) -> Publication {
    Publication {
        metrics: Metrics::Complete,
        leader,
    }
}

/// A node that publishes its metrics in the scripted order, and whose Raft stops after the last
/// publication. A wait for one of its metrics takes every publication up to that metrics' next one.
struct Script {
    server: Option<LeaderTenure>,
    complete: Option<LeaderTenure>,
    rest: std::vec::IntoIter<Publication>,
}

impl Script {
    /// A node that knows `leader` in both metrics, then publishes `publications`.
    fn new(leader: Option<LeaderTenure>, publications: Vec<Publication>) -> Self {
        Self {
            server: leader.clone(),
            complete: leader,
            rest: publications.into_iter(),
        }
    }

    /// Takes publications up to and including the next one of `metrics`, or answers `false` once
    /// none is left.
    fn publish_through(&mut self, metrics: Metrics) -> bool {
        for publication in self.rest.by_ref() {
            match publication.metrics {
                Metrics::Server => self.server = publication.leader,
                Metrics::Complete => self.complete = publication.leader,
            }
            if publication.metrics == metrics {
                return true;
            }
        }
        false
    }
}

impl TopologyObservations for Script {
    async fn server_changed(&mut self) -> bool {
        self.publish_through(Metrics::Server)
    }

    async fn complete_changed(&mut self) -> bool {
        self.publish_through(Metrics::Complete)
    }

    fn complete_shows_server(&self) -> bool {
        self.complete == self.server
    }

    fn see_complete_show_server(&mut self) -> bool {
        self.complete_shows_server()
    }
}

#[nervix_primitives::test]
async fn a_change_reaches_the_waiter_once_the_complete_metrics_show_it() {
    let elected = tenure("node-2", 4);
    let mut unreported = false;
    let mut script = Script::new(
        Some(tenure("node-1", 3)),
        vec![
            server(None),
            complete(None),
            server(Some(elected.clone())),
            complete(Some(elected.clone())),
            server(Some(tenure("node-3", 5))),
        ],
    );
    assert!(topology_changed(&mut unreported, &mut script).await);
    assert_eq!(
        script.complete, None,
        "the first change reaches the waiter once the complete metrics show no leader either"
    );
    assert!(topology_changed(&mut unreported, &mut script).await);
    assert_eq!(
        script.complete,
        Some(elected),
        "the election reaches the waiter once the complete metrics show it"
    );
    assert_eq!(script.rest.len(), 1, "the wait took no later publication");
    assert!(!unreported, "a reported change is not reported again");
}

#[nervix_primitives::test]
async fn a_change_a_dropped_wait_saw_reaches_the_next_wait() {
    let elected = tenure("node-2", 4);
    // A wait saw the server metrics show the election and was dropped before the complete metrics
    // showed it.
    let mut unreported = true;
    let mut script = Script::new(
        Some(tenure("node-1", 3)),
        vec![
            complete(Some(elected.clone())),
            server(Some(tenure("node-3", 5))),
        ],
    );
    script.server = Some(elected.clone());
    assert!(topology_changed(&mut unreported, &mut script).await);
    assert_eq!(
        script.complete,
        Some(elected),
        "the next wait reports the change the dropped one saw"
    );
    assert!(!unreported);
    assert_eq!(
        script.rest.len(),
        1,
        "the next wait asked for no other change of the server metrics"
    );
}

#[nervix_primitives::test]
async fn a_change_the_complete_metrics_already_show_reaches_the_waiter_at_once() {
    let elected = tenure("node-2", 4);
    // The complete metrics publish the election first here, as a waiter that reads them after
    // their publication sees it.
    let mut unreported = false;
    let mut script = Script::new(
        Some(tenure("node-1", 3)),
        vec![
            complete(Some(elected.clone())),
            server(Some(elected.clone())),
            complete(Some(elected.clone())),
        ],
    );
    assert!(topology_changed(&mut unreported, &mut script).await);
    assert_eq!(script.complete, Some(elected));
    assert_eq!(
        script.rest.len(),
        1,
        "the wait asked for no publication after the change it reported"
    );
}

#[nervix_primitives::test]
async fn a_wait_ends_once_the_nodes_raft_stopped() {
    let mut unreported = false;
    let mut script = Script::new(Some(tenure("node-1", 3)), Vec::new());
    assert!(!topology_changed(&mut unreported, &mut script).await);
}

#[nervix_primitives::test]
async fn a_wait_for_a_change_that_raft_stopped_before_completing_ends_with_it() {
    let mut unreported = false;
    let mut script = Script::new(
        Some(tenure("node-1", 3)),
        vec![server(Some(tenure("node-2", 4)))],
    );
    assert!(!topology_changed(&mut unreported, &mut script).await);
}

/// Raft can publish a whole change, in both metrics, while nothing waits for one. The next wait
/// reports it at once instead of waiting for a change after it.
#[nervix_primitives::test]
async fn a_change_published_whole_between_two_waits_reaches_the_next_wait() {
    use futures_util::FutureExt as _;
    use openraft::{
        metrics::{RaftMetrics, RaftServerMetrics},
        type_config::{TypeConfigExt as _, async_runtime::watch::WatchSender as _},
    };

    use super::RaftTopologyWatcher;
    use crate::{TypeConfig, Vote};

    let elected = node("node-1");
    let initial = RaftMetrics::<TypeConfig>::new_initial(elected.clone());
    let server = RaftServerMetrics {
        id: elected.clone(),
        vote: initial.vote.clone(),
        state: initial.state,
        current_leader: None,
        membership_config: initial.membership_config.clone(),
        committed_membership_config: initial.committed_membership_config.clone(),
    };
    let (server_publisher, server) = TypeConfig::watch_channel(server);
    let (complete_publisher, complete) = TypeConfig::watch_channel(initial);
    let mut topology = RaftTopologyWatcher::observing(server, complete);

    server_publisher.send_if_modified(|metrics| {
        metrics.vote = Vote::new_committed(1, elected.clone());
        metrics.current_leader = Some(elected.clone());
        true
    });
    complete_publisher.send_if_modified(|metrics| {
        metrics.vote = Vote::new_committed(1, elected.clone());
        metrics.current_leader = Some(elected.clone());
        true
    });

    assert_eq!(topology.changed().now_or_never(), Some(true));
    assert!(
        topology.changed().now_or_never().is_none(),
        "a reported change is not reported again"
    );
}
