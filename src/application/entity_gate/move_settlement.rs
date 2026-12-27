//! The settlement of a planned move this node proposed: the revision that follows every entry of
//! the move that is ever recorded.
//!
//! Layer: control plane.
//!
//! - **Owns.** When the node that proposed a move records the barrier that settles it, and what a
//!   refused barrier waits for before it is proposed again.
//! - **Depends on.** Consensus: the revision this node applied, the leadership it observes, and its
//!   announcements that it can write and that its log has room.
//! - **Must not know.** What the move moves, or who waits for its settlement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::future::Future;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_consensus::{
    ConsensusError, LeaderTenure, LeadershipObservation, Proposer, RaftTopologyWatcher,
    WritableTenure,
};
use nervix_primitives::sync::{CancellationToken, watch};
use tracing::debug;

use super::EntityGateControlError;
use crate::application::session_service::SessionServiceImpl;

/// Why consensus refused the barrier, and what can clear the refusal.
#[derive(Debug)]
pub(super) enum BarrierRefusal<C> {
    /// A refusal the consensus announcement `C` clears.
    Clears(C),
    /// Another node leads, or none is known: only a change of leadership or membership can clear
    /// it.
    Leadership,
    /// No later proposal under the tenure avoids the refusal.
    Final,
}

/// Consensus as the settlement of one proposed move reads it.
pub(super) trait MoveConsensus {
    /// What clears a refusal that a consensus announcement clears.
    type Clearing: Send + Sync;

    /// The revision the move is settled at once this node applied an entry a later leadership
    /// wrote, or nothing yet.
    fn settled_revision(&self) -> impl Future<Output = Option<u64>> + Send;

    /// Whether this node still leads the tenure that proposed the move, as far as it observed.
    fn leads(&self) -> bool;

    /// Records the barrier that follows everything this node proposed, and answers its revision.
    fn record_barrier(
        &self,
    ) -> impl Future<Output = Result<u64, BarrierRefusal<Self::Clearing>>> + Send;

    /// Resolves with `true` once the announcement that clears `clearing` came, or with `false` once
    /// it cannot come under the tenure.
    fn cleared(&self, clearing: &Self::Clearing) -> impl Future<Output = bool> + Send;
}

/// The revisions this node applies, as the settlement follows them.
pub(super) trait AppliedRevisions {
    /// Marks every revision so far seen, so [`Self::next_applied`] waits for a later one.
    fn mark_seen(&mut self);

    /// Resolves at the first revision applied after the last one marked seen.
    fn next_applied(&mut self) -> impl Future<Output = ()> + Send;
}

/// Leadership and membership, as the settlement follows them.
pub(super) trait LeadershipChanges {
    /// Resolves once leadership or membership changed, with `false` once consensus stopped.
    fn leadership_changed(&mut self) -> impl Future<Output = bool> + Send;
}

impl AppliedRevisions for watch::Receiver<u64> {
    fn mark_seen(&mut self) {
        drop(self.borrow_and_update());
    }

    async fn next_applied(&mut self) {
        self.changed().await.assured(
            "the consensus observer retains its applied-revision sender for the server lifetime",
        );
    }
}

impl LeadershipChanges for RaftTopologyWatcher {
    fn leadership_changed(&mut self) -> impl Future<Output = bool> + Send {
        self.changed()
    }
}

/// What woke the settlement while it waited.
enum Woken {
    /// This node applied another revision.
    Applied,
    /// Leadership or membership changed, or consensus stopped publishing them.
    Leadership { published: bool },
    /// The announcement a refusal waited for came, or can no longer come under the tenure.
    Cleared(bool),
}

/// Waits until the move `consensus` reads is settled and answers the revision it is settled at, or
/// nothing once `stop` is cancelled first.
///
/// While this node leads the tenure that proposed the move, it records a barrier after what it
/// proposed. A refused barrier is proposed again only once what can clear its refusal happened:
/// the announcement the refusal waits for, or, for a refusal because another node leads or none is
/// known, a change of leadership or membership. Nothing clears a final refusal. Once another leadership follows, its first entry settles
/// the move, on this node as on every other, so the settlement waits for that entry to apply.
/// `wakes` are subscribed before this reads consensus, so an entry applied or a leadership change
/// made after a read wakes the wait that follows it.
pub(super) async fn settle<C, A, L>(
    consensus: &C,
    applied: &mut A,
    leadership: &mut L,
    stop: &CancellationToken,
) -> Option<u64>
where
    C: MoveConsensus,
    A: AppliedRevisions,
    L: LeadershipChanges,
{
    let mut refusal: Option<BarrierRefusal<C::Clearing>> = None;
    let mut leadership_published = true;
    loop {
        nervix_primitives::task::consume_budget().await;
        // Marked seen before the reads below, so an entry applied after them wakes the wait.
        applied.mark_seen();
        if let Some(revision) = consensus.settled_revision().await {
            return Some(revision);
        }
        if refusal.is_none() && consensus.leads() {
            match consensus.record_barrier().await {
                Ok(revision) => return Some(revision),
                Err(refused) => refusal = Some(refused),
            }
        }
        let clearing = match &refusal {
            Some(BarrierRefusal::Clears(clearing)) => Some(clearing),
            Some(BarrierRefusal::Leadership | BarrierRefusal::Final) | None => None,
        };
        let woken = nervix_primitives::select! {
            biased;
            _ = stop.cancelled() => return None,
            () = applied.next_applied() => Woken::Applied,
            published = leadership.leadership_changed(), if leadership_published => {
                Woken::Leadership { published }
            }
            cleared = until_cleared(consensus, clearing) => Woken::Cleared(cleared),
        };
        match woken {
            Woken::Applied => {}
            Woken::Leadership { published } => {
                leadership_published = published;
                // Only a refusal for another leadership waits for a change of leadership or
                // membership. The announcement that clears any other refusal ends with the tenure,
                // and a final refusal stays.
                if matches!(refusal, Some(BarrierRefusal::Leadership)) {
                    refusal = None;
                }
            }
            Woken::Cleared(true) => refusal = None,
            // The tenure ended under the wait: the change of leadership that ended it clears the
            // refusal, if this node still has a barrier to record then.
            Woken::Cleared(false) => refusal = Some(BarrierRefusal::Leadership),
        }
    }
}

/// Waits for what clears `clearing`, or forever when there is nothing to clear.
async fn until_cleared<C: MoveConsensus>(consensus: &C, clearing: Option<&C::Clearing>) -> bool {
    match clearing {
        Some(clearing) => consensus.cleared(clearing).await,
        None => std::future::pending().await,
    }
}

/// What clears a barrier refusal that a consensus announcement clears.
#[derive(Debug)]
pub(super) enum BarrierClearing {
    /// The lease of the tenure was unconfirmed: this node can write again once a majority
    /// acknowledged it after the refused proposal, in the same term.
    WriteLease {
        term: u64,
        attempted_under: Option<WritableTenure>,
    },
    /// The retained log was above its cap: the store announces room.
    LogRoom,
}

/// The node that proposed a move under `tenure`, settling it.
pub(super) struct ProposingNode<'a> {
    pub(super) service: &'a SessionServiceImpl,
    pub(super) tenure: &'a LeaderTenure,
}

impl ProposingNode<'_> {
    fn consensus(&self) -> &Proposer {
        &self.service.inner.consensus
    }

    /// What clears the refusal `error` reports, as the consensus chapter's table of refusals has
    /// it: an unconfirmed lease clears once this node can write in its term, and a full log once
    /// the store announces room. Another leader or no known leader clears only with a change of
    /// leadership. A conflict, an unexpected response, a stopped Raft and an exhausted sequence of
    /// coordination identities meet every later proposal under the tenure the same way.
    fn refusal(
        error: &Report<EntityGateControlError>,
        attempted_under: Option<WritableTenure>,
    ) -> BarrierRefusal<BarrierClearing> {
        match error.downcast_ref::<ConsensusError>() {
            Some(ConsensusError::LeadershipLost {
                observed: LeadershipObservation::UnconfirmedLease { term },
            }) => BarrierRefusal::Clears(BarrierClearing::WriteLease {
                term: *term,
                attempted_under,
            }),
            Some(ConsensusError::LogRetentionSaturated { .. }) => {
                BarrierRefusal::Clears(BarrierClearing::LogRoom)
            }
            Some(ConsensusError::LeadershipLost { .. }) => BarrierRefusal::Leadership,
            Some(_) | None => BarrierRefusal::Final,
        }
    }
}

impl MoveConsensus for ProposingNode<'_> {
    type Clearing = BarrierClearing;

    async fn settled_revision(&self) -> Option<u64> {
        if !self.consensus().has_applied_past(self.tenure) {
            return None;
        }
        Some(self.consensus().current_revision().await)
    }

    fn leads(&self) -> bool {
        self.consensus().observed_end_of(self.tenure).is_none()
    }

    async fn record_barrier(&self) -> Result<u64, BarrierRefusal<BarrierClearing>> {
        // Captured before the proposal, so a lease refusal waits for an acknowledgement newer than
        // the one this proposal used.
        let attempted_under = self.consensus().current_writable_tenure();
        match self.service.record_proposal_barrier().await {
            Ok(revision) => Ok(revision),
            Err(error) => {
                let refusal = Self::refusal(&error, attempted_under);
                debug!(
                    error = %format_args!("{error:#}"),
                    ?refusal,
                    "consensus refused the barrier that settles a proposed planned move"
                );
                Err(refusal)
            }
        }
    }

    async fn cleared(&self, clearing: &BarrierClearing) -> bool {
        match clearing {
            BarrierClearing::WriteLease {
                term,
                attempted_under,
            } => self
                .consensus()
                .wait_for_write_after_refusal(*term, attempted_under.as_ref())
                .await
                .is_ok(),
            BarrierClearing::LogRoom => {
                self.consensus().wait_for_log_room().await;
                true
            }
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "move_settlement_shuttle_tests.rs"]
mod shuttle_tests;
