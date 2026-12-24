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

use crate::{ClusterNodeName, LeaderTenure, NervixRaft, TypeConfig};

/// What a topology wait observes of its node.
trait TopologyObservations {
    /// Completes once the server metrics may have changed since they were last seen. It answers
    /// `false` once the node's Raft stopped, so they change no more.
    async fn server_changed(&mut self) -> bool;

    /// Completes once the complete metrics may have changed since they were last seen. It answers
    /// `false` once the node's Raft stopped.
    async fn complete_changed(&mut self) -> bool;

    /// Whether the complete metrics show the server state, leader, vote and membership that the
    /// server metrics show now. Neither counts as seen, so a change no wait reported yet still ends
    /// the next wait for one.
    fn complete_shows_server(&self) -> bool;

    /// What [`Self::complete_shows_server`] answers, with both metrics counted as seen. It reads the
    /// complete metrics first: they are published last, so a change that lands between the two
    /// reads leaves its complete metrics unseen, and the wait for them ends.
    fn see_complete_show_server(&mut self) -> bool;
}

/// Waits until the server metrics change and the complete metrics show the change. Answers `false`
/// once the node's Raft stopped.
///
/// `unreported` holds whether the server metrics changed since the last change a wait reported. A
/// wait dropped after it saw them change, and before the complete metrics showed the change, leaves
/// it set, so the next wait reports that change instead of waiting for another. A wait that finds
/// the two metrics apart, as a subscription that lands between the two publications of one change
/// does, reports that change once the complete metrics show it.
async fn topology_changed(
    unreported: &mut bool,
    observations: &mut impl TopologyObservations,
) -> bool {
    if !*unreported {
        if observations.complete_shows_server() && !observations.server_changed().await {
            return false;
        }
        *unreported = true;
    }
    loop {
        nervix_primitives::task::consume_budget().await;
        if observations.see_complete_show_server() {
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

/// Retained Raft leadership and membership observation. It reports what changes after it was
/// taken: the leadership and membership it starts from count as seen.
pub struct RaftTopologyWatcher {
    metrics: RaftTopologyMetrics,
    /// Whether the server metrics changed since the last change this watcher reported.
    unreported: bool,
}

impl RaftTopologyWatcher {
    pub(crate) fn of(raft: &NervixRaft) -> Self {
        Self::observing(raft.server_metrics(), raft.metrics())
    }

    /// A watcher of the server metrics `server` and the complete metrics `complete` one Raft
    /// publishes, starting from what they hold now. OpenRaft hands out receivers that have seen
    /// nothing, so a first wait on them would report an election from before the subscription.
    pub(crate) fn observing(
        server: WatchReceiverOf<TypeConfig, RaftServerMetrics<TypeConfig>>,
        complete: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
    ) -> Self {
        let mut watcher = Self {
            metrics: RaftTopologyMetrics { server, complete },
            unreported: false,
        };
        watcher.mark_seen();
        watcher
    }

    /// The current leader and term once Raft's complete metrics report its committed election.
    pub fn leader_tenure(&self) -> Option<LeaderTenure> {
        let observed = self.metrics.complete.borrow_watched();
        let elected = observed.vote.leader_id();
        if !observed.vote.is_committed()
            || observed.current_leader.as_ref() != Some(&elected.node_id)
        {
            return None;
        }
        Some(LeaderTenure {
            leader_id: elected.node_id.clone(),
            term: elected.term,
        })
    }

    /// Coalesce topology changes before a pass reads the current state. A publication still
    /// crossing from the server metrics into the complete metrics remains unreported.
    pub fn mark_seen(&mut self) {
        self.unreported = !self.metrics.see_complete_show_server();
    }

    /// Wait for a different leadership observation or for consensus to stop.
    pub async fn changed_tenure(&mut self, preceding: Option<&LeaderTenure>) -> bool {
        while self.leader_tenure().as_ref() == preceding {
            nervix_primitives::task::consume_budget().await;
            if !self.changed().await {
                return false;
            }
        }
        true
    }

    /// The tenure `node` leads once Raft's complete metrics show one other than `refused`, or
    /// nothing once the Raft core has stopped.
    ///
    /// A new leader's peers can follow it before its own metrics show its election. So a node that
    /// is asked for what only the leader answers waits here instead of refusing.
    pub(crate) async fn next_tenure_of(
        &mut self,
        node: &ClusterNodeName,
        refused: Option<&LeaderTenure>,
    ) -> Option<LeaderTenure> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let observed = LeaderTenure::observed(&self.metrics.complete.borrow_watched());
            if let Some(tenure) = observed
                && tenure.leader_id() == node
                && Some(&tenure) != refused
            {
                return Some(tenure);
            }
            if !self.changed().await {
                return None;
            }
        }
    }

    /// Waits for a change of this node's server state, leader, vote or membership, which every
    /// reading of this node's leadership shows once this answers. Returns `false` after the Raft
    /// core has stopped. A wait dropped before it answered loses no change: the next one reports it.
    pub async fn changed(&mut self) -> bool {
        topology_changed(&mut self.unreported, &mut self.metrics).await
    }

    /// The leader the newest server state names, marked seen so that [`Self::changed`] next waits
    /// for a newer state. A waiter reads the leader here, from the state it waits on: the Raft core
    /// announces a server state before it updates the metrics [`crate::Observer::current_leader`]
    /// reads, so that read can still name the previous leader just after this watch woke.
    pub fn current_leader(&mut self) -> Option<ClusterNodeName> {
        self.metrics
            .server
            .borrow_and_update()
            .current_leader
            .clone()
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
        Self::shows(
            &self.complete.borrow_watched(),
            &self.server.borrow_watched(),
        )
    }

    fn see_complete_show_server(&mut self) -> bool {
        // Arguments are read in order, so the complete metrics are read and marked seen first.
        Self::shows(
            &self.complete.borrow_and_update(),
            &self.server.borrow_and_update(),
        )
    }
}

impl RaftTopologyMetrics {
    /// Whether `complete` shows what `server` shows of the node's topology.
    fn shows(complete: &RaftMetrics<TypeConfig>, server: &RaftServerMetrics<TypeConfig>) -> bool {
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
