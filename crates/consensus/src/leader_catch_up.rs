//! A leader's wait until its state holds everything written to its log before its leadership.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** When a leader has caught up with its log, and the wait until it has.
//! - **Depends on.** Leader tenures and leadership observations, the positions Raft gives log
//!   entries, the end of the stored log, and the applied position and leadership a node publishes.
//! - **Must not know.** What is decided from the state, or how a wait that ended is answered.
//!
//! A node leads from the moment it is elected, but it has not necessarily applied what its
//! predecessors wrote. It commits their last entries together with the first entry of its own, and
//! applies them afterwards. Until then, whatever it decides from its state may contradict a change
//! its log already holds, and the state machine then refuses the decision.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::io;

use error_stack::Report;
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::watch;
use openraft::{
    RaftMetrics,
    storage::RaftLogStorage,
    type_config::{
        alias::{CommittedLeaderIdOf, WatchReceiverOf},
        async_runtime::watch::WatchReceiver as _,
    },
    vote::RaftLeaderId as _,
};

use crate::{
    ConsensusError, FjallStore, LeaderTenure, LeadershipObservation, LogIdOf, NervixRaft, Proposer,
    TypeConfig,
};

/// What a wait observes of its node.
trait CatchUpObservations {
    /// The newest entry the node's state was applied through. The state holds it and everything the
    /// log holds before it.
    fn applied(&self) -> Option<LogIdOf>;

    /// The leadership the node knows now.
    fn leadership(&self) -> Option<LeaderTenure>;

    /// Completes once either may have changed since the observations began. It answers `false` once
    /// the node's consensus stopped, so neither changes any more.
    async fn changed(&mut self) -> bool;
}

/// How a leader's wait ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CatchUp {
    /// This node leads the tenure, and its state holds everything written to its log before it.
    CaughtUp(LeaderTenure),
    /// This node does not lead, or it stopped leading before its state caught up.
    NotLeading(LeadershipObservation),
}

/// The end of the log this process found when it opened its store.
#[derive(Debug, Clone)]
pub(crate) struct OpenedLog {
    last: Option<LogIdOf>,
}

impl OpenedLog {
    /// The end of the log `store` holds, read before Raft starts and writes to it.
    pub(crate) async fn of(store: &FjallStore) -> io::Result<Self> {
        let mut store = store.clone();
        let log = RaftLogStorage::<TypeConfig>::get_log_state(&mut store).await?;
        Ok(Self {
            last: log.last_log_id,
        })
    }

    /// Whether a state applied through `applied` holds everything written to this node's log before
    /// it began to lead `tenure` in this process.
    ///
    /// A new leader's first entry follows everything its predecessors left in its log, and entries
    /// apply in log order. So once the newest applied entry is one the tenure wrote, the state
    /// misses nothing written before the tenure.
    ///
    /// A process that restarts before anyone replaced it as the leader resumes the tenure it led and
    /// writes no first entry again. What it wrote before it stopped may still be unapplied, so the
    /// end of the log it found, which is then the tenure's too, has to be applied as well.
    fn is_applied(&self, tenure: &LeaderTenure, applied: Option<&LogIdOf>) -> bool {
        let Some(applied) = applied else {
            return false;
        };
        if !tenure.wrote(applied) {
            return false;
        }
        match &self.last {
            Some(last) if tenure.wrote(last) => applied.index >= last.index,
            Some(_) | None => true,
        }
    }
}

impl LeaderTenure {
    /// Whether the leader of this tenure wrote `entry`. One term can have several leaders, which the
    /// node tells apart.
    fn wrote(&self, entry: &LogIdOf) -> bool {
        entry.leader_id.term == self.term && entry.leader_id.node_id == self.leader_id
    }

    /// Whether a leadership after this one wrote `entry`, in the order Raft gives leaderships.
    pub(crate) fn precedes(&self, entry: &LogIdOf) -> bool {
        entry.leader_id > CommittedLeaderIdOf::<TypeConfig>::new(self.term, self.leader_id.clone())
    }

    /// The tenure a node's Raft metrics show, or none while the node knows no leader.
    pub(crate) fn observed(metrics: &RaftMetrics<TypeConfig>) -> Option<Self> {
        let leader_id = metrics.current_leader.clone()?;
        Some(Self {
            leader_id,
            term: metrics.current_term,
        })
    }
}

/// Waits until `local`, which leads, has applied everything written to its log before its tenure.
///
/// The wait has no limit of its own. It ends once the node caught up, once the tenure ended, once
/// the node's consensus stopped, or when its caller drops it. `observations` begin before this reads
/// them, so no change between a read and the wait for the next one is missed.
async fn catch_up(
    observations: &mut impl CatchUpObservations,
    local: &ClusterNodeName,
    opened: &OpenedLog,
) -> CatchUp {
    let observed = observations.leadership();
    let tenure = match observed {
        Some(tenure) if tenure.leader_id() == local => tenure,
        observed => {
            return CatchUp::NotLeading(LeadershipObservation::of_ended_tenure(
                local,
                observed.as_ref(),
            ));
        }
    };
    loop {
        nervix_primitives::task::consume_budget().await;
        if opened.is_applied(&tenure, observations.applied().as_ref()) {
            return CatchUp::CaughtUp(tenure);
        }
        if !observations.changed().await {
            return CatchUp::NotLeading(LeadershipObservation::NoLeader);
        }
        let current = observations.leadership();
        if let Some(observed) = LeadershipObservation::of_end(local, &tenure, current.as_ref()) {
            return CatchUp::NotLeading(observed);
        }
    }
}

/// What a running node publishes about its state and its leadership.
struct NodeObservations<'a> {
    store: &'a FjallStore,
    applied: watch::Receiver<u64>,
    /// The complete metrics, which are the last Raft publishes of one change. Its server metrics
    /// precede them, so a wait on those could read a leadership that is not published yet.
    leadership: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
}

impl<'a> NodeObservations<'a> {
    fn begin(raft: &NervixRaft, store: &'a FjallStore) -> Self {
        Self {
            store,
            applied: store.inner.applied_tx.subscribe(),
            leadership: raft.metrics(),
        }
    }
}

impl CatchUpObservations for NodeObservations<'_> {
    fn applied(&self) -> Option<LogIdOf> {
        self.store.inner.last_applied()
    }

    fn leadership(&self) -> Option<LeaderTenure> {
        LeaderTenure::observed(&self.leadership.borrow_watched())
    }

    async fn changed(&mut self) -> bool {
        nervix_primitives::select! {
            changed = self.applied.changed() => changed.is_ok(),
            changed = self.leadership.changed() => changed.is_ok(),
        }
    }
}

impl Proposer {
    /// The tenure this node leads, once its state holds everything written to its log before the
    /// tenure. A leader that decides a proposal from its state waits for this first. Otherwise its
    /// decision may miss a change its predecessor already wrote, and the state machine refuses it.
    ///
    /// A leader that caught up is answered at once, from what this node knows about itself, and asks
    /// no other node. The wait has no limit of its own: it ends with the tenure, with this node's
    /// consensus or with its caller. A node that does not lead, or stopped leading first, is
    /// answered with [`ConsensusError::LeadershipLost`].
    pub async fn caught_up_tenure(&self) -> error_stack::Result<LeaderTenure, ConsensusError> {
        let mut observations = NodeObservations::begin(&self.inner.raft, &self.inner.store);
        let ended = catch_up(
            &mut observations,
            &self.inner.local_node_id,
            &self.inner.opened_log,
        )
        .await;
        match ended {
            CatchUp::CaughtUp(tenure) => Ok(tenure),
            CatchUp::NotLeading(observed) => {
                Err(Report::new(ConsensusError::LeadershipLost { observed }))
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
