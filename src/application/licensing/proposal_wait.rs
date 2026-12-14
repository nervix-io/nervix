//! Consensus events that can make a refused licensing proposal useful again.
//!
//! Layer: control plane.
//! - **Owns.** The recovery condition of a refused licensing write.
//! - **Depends on.** Consensus write and log-space observations.
//! - **Must not know.** The content of a licensing decision or the runtime application of a stop.

use std::future::pending;

use nervix_consensus::{ConsensusError, LeadershipObservation, Proposer, WritableTenure};

pub(super) enum ProposalWait {
    Majority {
        term: u64,
        attempted_under: Option<WritableTenure>,
    },
    LogRoom,
    Leadership,
}

impl ProposalWait {
    /// A committed conflict is evaluated against the next relevant application state by the
    /// caller. Other refusals need a writable tenure or space to propose in it.
    pub(super) fn after_refusal(
        error: &ConsensusError,
        attempted_under: Option<WritableTenure>,
    ) -> Option<Self> {
        match error {
            ConsensusError::LeadershipLost {
                observed: LeadershipObservation::UnconfirmedLease { term },
            } => Some(Self::Majority {
                term: *term,
                attempted_under,
            }),
            ConsensusError::LogRetentionSaturated { .. } => Some(Self::LogRoom),
            ConsensusError::Conflict(_) => None,
            _ => Some(Self::Leadership),
        }
    }

    /// Returns when the current tenure can retry, or returns false if that tenure ends first.
    /// The caller observes new leadership alongside this wait and drops it with its tenure.
    pub(super) async fn ready(&self, consensus: &Proposer) -> bool {
        match self {
            Self::Majority {
                term,
                attempted_under,
            } => consensus
                .wait_for_write_after_refusal(*term, attempted_under.as_ref())
                .await
                .is_ok(),
            Self::LogRoom => {
                consensus.wait_for_log_room().await;
                true
            }
            Self::Leadership => pending().await,
        }
    }
}
