//! Progress that makes a failed automatic Raft membership change worth trying again.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The committed membership, learner replication and link observations for a retry.
//! - **Depends on.** Raft metrics, the admission candidates and the interconnect's link state.
//! - **Must not know.** Application startup, gossip publication or graph placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns Raft membership retry observations")
)]

use error_stack::Report;
use nervix_interconnect::{MemberLink, PoolClass};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::StdArc;
use openraft::{
    error::{ChangeMembershipError, ClientWriteError, RaftError},
    metrics::RaftMetrics,
    type_config::async_runtime::watch::WatchReceiver as _,
};

use super::{
    Administrator, ConsensusError, LeaderTenure, MembershipCandidates, StoredMembershipOf,
    TypeConfig,
};

/// The progress a failed membership write needs. This is attached to the original error so
/// retrying does not replace the cause reported to an operator.
#[derive(Debug, Clone)]
pub struct MembershipRetry {
    committed: StdArc<StoredMembershipOf>,
    peer: Option<PeerProgress>,
    progress: CommittedProgress,
}

#[derive(Debug, Clone)]
enum CommittedProgress {
    ChangedMembership,
    NewEntry,
}

#[derive(Debug, Clone)]
struct PeerProgress {
    name: ClusterNodeName,
    matched: Option<u64>,
    link_at_attempt: MemberLink,
}

impl MembershipRetry {
    fn before_attempt(
        metrics: &RaftMetrics<TypeConfig>,
        peer: Option<(ClusterNodeName, MemberLink)>,
    ) -> Self {
        let peer = peer.map(|(name, link_at_attempt)| PeerProgress {
            matched: Self::matched_index(metrics, &name),
            name,
            link_at_attempt,
        });
        Self {
            committed: metrics.committed_membership_config.clone(),
            peer,
            progress: CommittedProgress::ChangedMembership,
        }
    }

    fn after_conflict(
        mut self,
        cause: &RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
    ) -> Option<Self> {
        match cause {
            RaftError::APIError(ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::InProgress(_) | ChangeMembershipError::LearnerNotFound(_),
            )) => {
                // When Raft refused a conflicting write, even a commit that kept the same
                // member set can release it. A timed-out write must not release itself by
                // re-adding the same learner or address each time.
                self.progress = CommittedProgress::NewEntry;
                self.peer = None;
                Some(self)
            }
            _ => None,
        }
    }

    fn matched_index(metrics: &RaftMetrics<TypeConfig>, peer: &ClusterNodeName) -> Option<u64> {
        metrics
            .replication
            .as_ref()?
            .get(peer)?
            .as_ref()
            .map(|matched| matched.index)
    }

    fn progressed(&self, metrics: &RaftMetrics<TypeConfig>) -> bool {
        let current = &metrics.committed_membership_config;
        let committed = match self.progress {
            CommittedProgress::ChangedMembership => {
                current.membership() != self.committed.membership()
            }
            CommittedProgress::NewEntry => current.log_id() != self.committed.log_id(),
        };
        committed
            || self
                .peer
                .as_ref()
                .is_some_and(|peer| Self::matched_index(metrics, &peer.name) > peer.matched)
    }

    /// A changed or departed run invalidates the plan that was waiting for that run's progress.
    pub fn candidate_changed(
        &self,
        before: &MembershipCandidates,
        now: &MembershipCandidates,
    ) -> bool {
        self.peer
            .as_ref()
            .is_some_and(|peer| before.0.get(&peer.name) != now.0.get(&peer.name))
    }
}

impl Administrator {
    /// Capture progress before the write, so a commit or catch-up that races the deadline
    /// remains visible when reconciliation starts waiting again.
    pub(super) fn observe_membership_attempt(
        &self,
        peer: Option<&ClusterNodeName>,
    ) -> MembershipRetry {
        let peer = peer.map(|peer| (peer.clone(), self.inner.interconnect.link(peer).current()));
        MembershipRetry::before_attempt(&self.inner.raft.metrics().borrow_watched(), peer)
    }

    /// Wait for a committed membership change, the affected learner's replication, or a newly
    /// established replication link to that learner. Advancing the log tip alone cannot release it.
    pub async fn wait_for_membership_progress(&self, retry: &MembershipRetry) -> bool {
        let mut metrics = self.inner.raft.metrics();
        let mut link = retry
            .peer
            .as_ref()
            .map(|peer| self.inner.interconnect.link(&peer.name));
        loop {
            nervix_primitives::task::consume_budget().await;
            if retry.progressed(&metrics.borrow_and_update()) {
                return true;
            }
            let open = if let Some((peer, link)) = retry.peer.as_ref().zip(link.as_mut()) {
                let current = link.current();
                if current.is_usable(PoolClass::Replication)
                    && (!peer.link_at_attempt.is_usable(PoolClass::Replication)
                        || current.established_since(&peer.link_at_attempt, PoolClass::Replication))
                {
                    return true;
                }
                nervix_primitives::select! {
                    updated = metrics.changed() => updated.is_ok(),
                    open = link.changed() => open,
                }
            } else {
                metrics.changed().await.is_ok()
            };
            if !open {
                return false;
            }
        }
    }

    pub(super) fn membership_write_failure(
        &self,
        cause: RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
        proposed_under: Option<LeaderTenure>,
        progress: MembershipRetry,
    ) -> Report<ConsensusError> {
        let retry = progress.after_conflict(&cause);
        let report = self.inner.write_failure(cause, proposed_under);
        match retry {
            Some(retry) => report.attach(retry),
            None => report,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use meticulous::ResultExt as _;
    use openraft::{
        BasicNode, LogId, Membership, StoredMembership, type_config::alias::CommittedLeaderIdOf,
        vote::RaftLeaderId as _,
    };

    use super::*;

    #[test]
    fn a_joint_config_committed_during_the_attempt_releases_a_timed_out_promotion() {
        let leader = ClusterNodeName::parse("node-1").assured("the test leader name is valid");
        let joining = ClusterNodeName::parse("node-2").assured("the test learner name is valid");
        let mut metrics = RaftMetrics::<TypeConfig>::new_initial(leader.clone());
        let entry = |index| {
            LogId::new(
                CommittedLeaderIdOf::<TypeConfig>::new(1, leader.clone()),
                index,
            )
        };
        let nodes = BTreeMap::from([
            (leader.clone(), BasicNode::new("127.0.0.1:7001")),
            (joining.clone(), BasicNode::new("127.0.0.1:7002")),
        ]);
        let current = BTreeSet::from([leader.clone()]);
        let membership = Membership::new(vec![current.clone()], nodes.clone())
            .assured("the fixture supplies both member addresses");
        metrics.committed_membership_config =
            StdArc::new(StoredMembership::new(Some(entry(3)), membership.clone()));
        let retry = MembershipRetry::before_attempt(&metrics, None);

        metrics.committed_membership_config =
            StdArc::new(StoredMembership::new(Some(entry(4)), membership));
        assert!(
            !retry.progressed(&metrics),
            "re-adding the same learner does not permit a retry"
        );

        let target = BTreeSet::from([leader.clone(), joining]);
        let joint = Membership::new(vec![current, target], nodes)
            .assured("the fixture supplies both voter addresses");
        metrics.committed_membership_config =
            StdArc::new(StoredMembership::new(Some(entry(5)), joint));
        assert!(
            retry.progressed(&metrics),
            "the committed joint stage lets reconciliation finish it"
        );
    }
}
