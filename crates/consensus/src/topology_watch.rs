//! A wait for a change of the leadership, vote or membership this node's Raft reports.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** When a change of this node's server state, leader, vote or membership reaches the
//!   one waiting for it.
//! - **Depends on.** The server metrics and the complete metrics this node's Raft publishes, in
//!   that order, for one change.
//! - **Must not know.** What a waiter reads or decides once the topology changed.
//!
//! Raft publishes one change twice: in its server metrics, then in its complete metrics, which
//! every reading of this node's leadership uses. A waiter woken by the first can run before the
//! second is published. Were it told of the change then, it would read the leadership from before
//! the change and wait again, for a change that already happened. So a change reaches a waiter
//! only once the complete metrics show it, and a wait dropped in between, as when another input of
//! the waiter's wakes it first, leaves the change for its next wait to report.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use openraft::{
    RaftMetrics,
    metrics::RaftServerMetrics,
    type_config::{alias::WatchReceiverOf, async_runtime::watch::WatchReceiver as _},
};

use crate::{NervixRaft, TypeConfig};

/// What a topology wait observes of its node.
trait TopologyObservations {
    /// Completes once the server metrics may have changed since they were last seen. It answers
    /// `false` once the node's Raft stopped, so they change no more.
    async fn server_changed(&mut self) -> bool;

    /// Completes once the complete metrics may have changed since they were last seen. It answers
    /// `false` once the node's Raft stopped.
    async fn complete_changed(&mut self) -> bool;

    /// Whether the complete metrics show the server state, leader, vote and membership that the
    /// server metrics show now.
    fn complete_shows_server(&self) -> bool;
}

/// Waits until the server metrics change and the complete metrics show the change. Answers `false`
/// once the node's Raft stopped.
///
/// `unreported` holds whether the server metrics changed since the last change a wait reported. A
/// wait dropped after it saw them change, and before the complete metrics showed the change, leaves
/// it set, so the next wait reports that change instead of waiting for another.
async fn topology_changed(
    unreported: &mut bool,
    observations: &mut impl TopologyObservations,
) -> bool {
    if !*unreported {
        if !observations.server_changed().await {
            return false;
        }
        *unreported = true;
    }
    loop {
        nervix_primitives::task::consume_budget().await;
        if observations.complete_shows_server() {
            *unreported = false;
            return true;
        }
        // Raft publishes the complete metrics of a change right after its server metrics, in the
        // same report, so this waits no longer than that publication.
        if !observations.complete_changed().await {
            return false;
        }
    }
}

/// Retained Raft leadership and membership observation.
pub struct RaftTopologyWatcher {
    metrics: RaftTopologyMetrics,
    /// Whether the server metrics changed since the last change this watcher reported.
    unreported: bool,
}

impl RaftTopologyWatcher {
    pub(crate) fn of(raft: &NervixRaft) -> Self {
        Self {
            metrics: RaftTopologyMetrics {
                server: raft.server_metrics(),
                complete: raft.metrics(),
            },
            unreported: false,
        }
    }

    /// Waits for a change of this node's server state, leader, vote or membership, which every
    /// reading of this node's leadership shows once this answers. Returns `false` after the Raft
    /// core has stopped. A wait dropped before it answered loses no change: the next one reports it.
    pub async fn changed(&mut self) -> bool {
        topology_changed(&mut self.unreported, &mut self.metrics).await
    }
}

/// The two metrics this node's Raft publishes each change in.
struct RaftTopologyMetrics {
    server: WatchReceiverOf<TypeConfig, RaftServerMetrics<TypeConfig>>,
    complete: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
}

impl TopologyObservations for RaftTopologyMetrics {
    async fn server_changed(&mut self) -> bool {
        self.server.changed().await.is_ok()
    }

    async fn complete_changed(&mut self) -> bool {
        self.complete.changed().await.is_ok()
    }

    fn complete_shows_server(&self) -> bool {
        // Copied out first, so the two receivers are never read under one another's lock.
        let server = self.server.borrow_watched().clone();
        let complete = self.complete.borrow_watched();
        complete.state == server.state
            && complete.current_leader == server.current_leader
            && complete.vote == server.vote
            && complete.membership_config == server.membership_config
            && complete.committed_membership_config == server.committed_membership_config
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
