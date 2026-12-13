//! A leader's wait until a majority acknowledges it again, after Raft refused its write for an
//! unconfirmed lease.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** When a leader whose write Raft refused for its lease may propose again, and the wait
//!   until it may.
//! - **Depends on.** Leader tenures and leadership observations, and the leadership, voters and last
//!   majority acknowledgement a node's Raft publishes in one report.
//! - **Must not know.** What the refused write was, or how a wait that ended is answered.
//!
//! A leader may write only while a majority of the voters acknowledged it recently: its lease.
//! When none has, as for a moment on a slow network, Raft refuses its write before storing anything
//! and the node still leads. Nothing a waiter on the leadership or on the record observes changes
//! when the majority answers again. So the lease has its own wait: Raft publishes the moment of the
//! last majority acknowledgement, and a later one renews the lease. A write refused for its lease
//! waits for an acknowledgement later than the one it was refused under, so a step never proposes
//! twice under one acknowledgement. A leader that is a majority alone needs no acknowledgement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::Report;
use nervix_models::ClusterNodeName;
use openraft::{
    RaftMetrics,
    type_config::{
        alias::{SerdeInstantOf, WatchReceiverOf},
        async_runtime::watch::WatchReceiver as _,
    },
};

use crate::{
    ConsensusError, LeaderTenure, LeadershipObservation, NervixRaft, Proposer, TypeConfig,
};

/// The majority acknowledgement a leader's lease rests on, as its Raft last reported it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseAcknowledgement {
    /// When a majority last acknowledged this node, or none while no majority acknowledged its
    /// tenure or it does not lead.
    acknowledged: Option<SerdeInstantOf<TypeConfig>>,
}

/// What a node's Raft reported about its lease, all from one report.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LeaseReport<Acknowledgement> {
    /// The leadership the node knows.
    leadership: Option<LeaderTenure>,
    /// The last majority acknowledgement of the node as the leader, or none while there is none.
    acknowledgement: Option<Acknowledgement>,
    /// Whether the node alone is every voter, so it is a majority whose lease needs no
    /// acknowledgement.
    alone_a_majority: bool,
}

/// What a wait observes of its node.
trait LeaseObservations {
    /// What identifies one majority acknowledgement.
    type Acknowledgement: PartialEq;

    /// What the node's Raft reported last.
    fn report(&self) -> LeaseReport<Self::Acknowledgement>;

    /// Completes once the report may have changed since it was last seen. It answers `false` once
    /// the node's consensus stopped, so it changes no more.
    async fn changed(&mut self) -> bool;
}

/// How a wait for a renewed lease ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LeaseRenewal {
    /// A majority acknowledged this node after the refusal, or it is a majority alone.
    Renewed,
    /// This node does not lead the tenure any more, or its consensus stopped.
    NotLeading(LeadershipObservation),
}

/// Waits until `local`, leading `tenure`, holds a majority acknowledgement other than `refused`,
/// which renews its lease, or is a majority alone.
///
/// The wait has no limit of its own. It ends with the renewal, with the tenure, once the node's
/// consensus stopped, or when its caller drops it. `observations` begin before this reads them, so
/// no report between a read and the wait for the next one is missed.
async fn renewal<Observations: LeaseObservations>(
    observations: &mut Observations,
    local: &ClusterNodeName,
    tenure: &LeaderTenure,
    refused: Option<&Observations::Acknowledgement>,
) -> LeaseRenewal {
    loop {
        nervix_primitives::task::consume_budget().await;
        let report = observations.report();
        if let Some(observed) =
            LeadershipObservation::of_end(local, tenure, report.leadership.as_ref())
        {
            return LeaseRenewal::NotLeading(observed);
        }
        if report.alone_a_majority {
            return LeaseRenewal::Renewed;
        }
        // Acknowledgements only advance within one tenure, so one other than the refused one is
        // later than it.
        if let Some(acknowledged) = report.acknowledgement.as_ref()
            && Some(acknowledged) != refused
        {
            return LeaseRenewal::Renewed;
        }
        if !observations.changed().await {
            return LeaseRenewal::NotLeading(LeadershipObservation::NoLeader);
        }
    }
}

/// What a running node's Raft reports, from its complete metrics: the last of one report's
/// publications, which hold the leadership, the voters and the last majority acknowledgement
/// together.
struct NodeObservations<'a> {
    local: &'a ClusterNodeName,
    metrics: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
}

impl<'a> NodeObservations<'a> {
    fn begin(raft: &NervixRaft, local: &'a ClusterNodeName) -> Self {
        Self {
            local,
            metrics: raft.metrics(),
        }
    }
}

impl LeaseObservations for NodeObservations<'_> {
    type Acknowledgement = SerdeInstantOf<TypeConfig>;

    fn report(&self) -> LeaseReport<Self::Acknowledgement> {
        let metrics = self.metrics.borrow_watched();
        let mut voters = metrics.membership_config.voter_ids();
        let alone_a_majority =
            voters.next().is_some_and(|voter| voter == *self.local) && voters.next().is_none();
        LeaseReport {
            leadership: LeaderTenure::observed(&metrics),
            acknowledgement: metrics.last_quorum_acked,
            alone_a_majority,
        }
    }

    async fn changed(&mut self) -> bool {
        self.metrics.changed().await.is_ok()
    }
}

impl Proposer {
    /// The majority acknowledgement this node's lease rests on now. A step whose write Raft refused
    /// for an unconfirmed lease reads it after the refusal and waits, with it, for a later one
    /// ([`Proposer::renewed_lease`]).
    pub fn lease_acknowledgement(&self) -> LeaseAcknowledgement {
        LeaseAcknowledgement {
            acknowledged: self.inner.raft.metrics().borrow_watched().last_quorum_acked,
        }
    }

    /// Waits until this node, which leads `tenure`, holds a majority acknowledgement later than
    /// `refused`, which renews the lease a refused write lacked, or is a majority alone.
    ///
    /// It grants nothing: a write proposed after it is still refused if the lease lapses again in
    /// between, and the step then waits again under the acknowledgement it read. The wait has no
    /// limit of its own: it ends with the renewal, with the tenure, with this node's consensus or
    /// with its caller. A node that does not lead the tenure, or stops leading it first, is answered
    /// with [`ConsensusError::LeadershipLost`].
    pub async fn renewed_lease(
        &self,
        tenure: &LeaderTenure,
        refused: &LeaseAcknowledgement,
    ) -> error_stack::Result<(), ConsensusError> {
        let local = &self.inner.local_node_id;
        let mut observations = NodeObservations::begin(&self.inner.raft, local);
        let ended = renewal(
            &mut observations,
            local,
            tenure,
            refused.acknowledged.as_ref(),
        )
        .await;
        match ended {
            LeaseRenewal::Renewed => Ok(()),
            LeaseRenewal::NotLeading(observed) => {
                Err(Report::new(ConsensusError::LeadershipLost { observed }))
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
