//! Consensus progress that can clear a placement proposal's refusal.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Waiting for a new quorum acknowledgement, leadership or retained log room after a
//!   refused write. Each wait observes retained state before it attempts the write.
//! - **Depends on.** Raft metrics, the write lease they show and the store's retained log
//!   accounting.
//! - **Must not know.** Why a proposal is needed, or how a caller decides what to propose.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns consensus proposal progress")
)]

use openraft::type_config::alias::WatchReceiverOf;

use super::*;
use crate::write_readiness::WriteLeaseSignal;

/// A refusal that can clear while the same node still leads.
#[derive(Clone, Copy)]
pub enum PlacementProposalBlock {
    Quorum,
    LogRoom,
}

impl PlacementProposalBlock {
    pub fn for_error(error: &ConsensusError) -> Option<Self> {
        match error {
            ConsensusError::LeadershipLost {
                observed: LeadershipObservation::UnconfirmedLease { .. },
            } => Some(Self::Quorum),
            ConsensusError::LogRetentionSaturated { .. } => Some(Self::LogRoom),
            _ => None,
        }
    }
}

impl ConsensusState {
    /// Placement owners wait on durable purge progress themselves when the log is full.
    pub(super) async fn try_placement_write(
        &self,
        command: ConsensusCommand,
    ) -> error_stack::Result<openraft::raft::ClientWriteResponse<TypeConfig>, ConsensusError> {
        let retained = self.store.retained_log_bytes();
        let cap = self.raft_retention.retained_log_cap_bytes;
        if retained > cap {
            return Err(Report::new(ConsensusError::LogRetentionSaturated {
                retained,
                cap,
                waited: Duration::ZERO,
            }));
        }
        self.propose_client_write(command).await
    }
}

/// A subscription to the consensus progress that can make another attempt useful.
pub struct PlacementProposalProgress {
    store: FjallStore,
    retained_log_cap: u64,
    metrics: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
    tenure: Option<LeaderTenure>,
    lease: WriteLeaseSignal,
    purged: Option<u64>,
}

impl Observer {
    pub fn subscribe_placement_proposal_progress(&self) -> PlacementProposalProgress {
        PlacementProposalProgress::new(
            self.inner.raft.metrics(),
            self.inner.store.clone(),
            self.inner.raft_retention.retained_log_cap_bytes,
        )
    }
}

impl PlacementProposalProgress {
    pub(super) fn new(
        metrics: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
        store: FjallStore,
        retained_log_cap: u64,
    ) -> Self {
        let mut progress = Self {
            store,
            retained_log_cap,
            metrics,
            tenure: None,
            lease: WriteLeaseSignal::NotLeading,
            purged: None,
        };
        progress.before_attempt();
        progress
    }

    /// Observe before attempting a proposal or a read, so progress during it counts.
    pub fn before_attempt(&mut self) {
        let metrics = self.metrics.borrow_and_update();
        self.tenure = LeaderTenure::observed(&metrics);
        self.lease = WriteLeaseSignal::observed(&metrics, &metrics.id);
        self.purged = metrics.purged.as_ref().map(|log_id| log_id.index);
    }

    /// Wait for the release of this block or another leader. Returns false once Raft stops.
    pub async fn changed(&mut self, block: PlacementProposalBlock) -> bool {
        loop {
            nervix_primitives::task::consume_budget().await;
            {
                let metrics = self.metrics.borrow_and_update();
                if metrics.running_state.is_err() {
                    return false;
                }
                if LeaderTenure::observed(&metrics) != self.tenure {
                    return true;
                }
                let unblocked = match block {
                    PlacementProposalBlock::Quorum => {
                        WriteLeaseSignal::observed(&metrics, &metrics.id)
                            .clears_refusal_under(self.lease)
                    }
                    // Raft reports the durable purge after the store updates its byte count.
                    // Truncation on another leader leaves this tenure and wakes the branch above.
                    PlacementProposalBlock::LogRoom => {
                        let purged = metrics.purged.as_ref().map(|log_id| log_id.index);
                        let advanced = purged != self.purged;
                        self.purged = purged;
                        advanced && self.store.retained_log_bytes() <= self.retained_log_cap
                    }
                };
                if unblocked {
                    return true;
                }
            }
            if self.metrics.changed().await.is_err() {
                return false;
            }
        }
    }
}
