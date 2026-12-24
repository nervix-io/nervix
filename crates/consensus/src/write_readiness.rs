//! A leader's write readiness, observed from Raft's quorum and leadership publications.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** How a local leader observes its write lease and waits for confirmation.
//! - **Depends on.** OpenRaft metrics and the configured leader lease.
//! - **Must not know.** Which command was refused or how a caller decides what to propose.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::time::Duration;

use error_stack::Report;
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::watch;
use openraft::{
    RaftMetrics, ServerState,
    type_config::{alias::InstantOf, async_runtime::watch::WatchReceiver as _},
};

use crate::{ConsensusError, LeaderTenure, LeadershipObservation, Proposer, TypeConfig};

type RaftInstant = InstantOf<TypeConfig>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Confirmation {
    SoleVoter,
    Majority(RaftInstant),
}

impl Confirmation {
    fn is_current(self, duration: Duration) -> bool {
        use openraft::type_config::async_runtime::instant::Instant as _;

        match self {
            Self::SoleVoter => true,
            Self::Majority(acknowledged) => acknowledged.elapsed() < duration,
        }
    }

    fn advances(self, preceding: Self) -> bool {
        match (self, preceding) {
            (Self::Majority(current), Self::Majority(preceding)) => current > preceding,
            // A sole voter needs no acknowledgement, and a majority that replaces a sole voter
            // has to confirm the lease under its new membership.
            _ => true,
        }
    }
}

/// The tenure and lease confirmation observed when a leader could propose a write. Raft still
/// checks the lease when the write reaches it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritableTenure {
    tenure: LeaderTenure,
    confirmation: Confirmation,
}

impl WritableTenure {
    /// The local leadership term the confirmation belongs to.
    pub fn tenure(&self) -> &LeaderTenure {
        &self.tenure
    }
}

/// The subset of Raft metrics that can unblock a local writer.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WriteLeaseSignal {
    NotLeading,
    Leading {
        term: u64,
        confirmation: Option<Confirmation>,
    },
}

impl WriteLeaseSignal {
    pub(super) fn observed(metrics: &RaftMetrics<TypeConfig>, local: &ClusterNodeName) -> Self {
        if metrics.running_state.is_err()
            || metrics.state != ServerState::Leader
            || metrics.current_leader.as_ref() != Some(local)
        {
            return Self::NotLeading;
        }

        // Each config is a set of voters. A joint configuration can name the same sole voter
        // in both sets. Borrow the sets so this check allocates nothing on a metrics report.
        let mut voters = metrics
            .membership_config
            .get_joint_config()
            .iter()
            .flatten();
        let confirmation = if voters.next() == Some(local) && voters.all(|voter| voter == local) {
            Some(Confirmation::SoleVoter)
        } else {
            metrics
                .last_quorum_acked
                .map(|acknowledged| Confirmation::Majority(acknowledged.into_inner()))
        };

        Self::Leading {
            term: metrics.current_term,
            confirmation,
        }
    }

    /// Whether a write that was refused for its lease under `refused` may succeed now, in the same
    /// tenure.
    pub(super) fn clears_refusal_under(self, refused: Self) -> bool {
        let Self::Leading {
            confirmation: Some(current),
            ..
        } = self
        else {
            return false;
        };
        match refused {
            Self::Leading {
                confirmation: Some(preceding),
                ..
            } => current.advances(preceding),
            Self::Leading {
                confirmation: None, ..
            }
            | Self::NotLeading => true,
        }
    }

    /// A full Raft report also carries log, snapshot and heartbeat counters. Their changes do
    /// not wake a write waiter.
    pub(super) fn publish(self, published: &mut Self, wake: &watch::Sender<()>) {
        if self != *published {
            *published = self;
            wake.send_replace(());
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum WriteLease {
    NotLeading(LeadershipObservation),
    Leading {
        tenure: LeaderTenure,
        confirmation: Option<Confirmation>,
    },
}

impl WriteLease {
    fn observed(metrics: &RaftMetrics<TypeConfig>, local: &ClusterNodeName) -> Self {
        match WriteLeaseSignal::observed(metrics, local) {
            WriteLeaseSignal::Leading { term, confirmation } => Self::Leading {
                tenure: LeaderTenure {
                    leader_id: local.clone(),
                    term,
                },
                confirmation,
            },
            WriteLeaseSignal::NotLeading => {
                let current =
                    if metrics.running_state.is_err() || metrics.state == ServerState::Shutdown {
                        None
                    } else {
                        LeaderTenure::observed(metrics)
                    };
                Self::NotLeading(LeadershipObservation::of_ended_tenure(
                    local,
                    current.as_ref(),
                ))
            }
        }
    }

    fn confirmed(&self, duration: Duration) -> Option<WritableTenure> {
        let Self::Leading {
            tenure,
            confirmation: Some(confirmation),
        } = self
        else {
            return None;
        };
        if !confirmation.is_current(duration) {
            return None;
        }
        Some(WritableTenure {
            tenure: tenure.clone(),
            confirmation: *confirmation,
        })
    }
}

enum WriteWait<'a> {
    CurrentTenure,
    Refused {
        term: u64,
        attempted_under: Option<&'a WritableTenure>,
    },
}

impl WriteWait<'_> {
    fn term(&self) -> Option<u64> {
        match self {
            Self::CurrentTenure => None,
            Self::Refused { term, .. } => Some(*term),
        }
    }

    fn accepts(&self, writable: &WritableTenure) -> bool {
        if let Self::Refused {
            attempted_under: Some(previous),
            ..
        } = self
            && previous.tenure == writable.tenure
        {
            return writable.confirmation.advances(previous.confirmation);
        }
        true
    }
}

async fn wait_for_write(
    mut updates: watch::Receiver<()>,
    request: WriteWait<'_>,
    duration: Duration,
    mut observe: impl FnMut() -> WriteLease,
) -> error_stack::Result<WritableTenure, ConsensusError> {
    let mut term = request.term();

    loop {
        nervix_primitives::task::consume_budget().await;
        if updates.has_changed().is_err() {
            break;
        }
        // Mark the subscribed watch before reading Raft. If another event races this read, the
        // wait below sees it. A notification is a reason to read again.
        updates.mark_unchanged();
        let lease = observe();
        match &lease {
            WriteLease::NotLeading(observed) => {
                return Err(Report::new(ConsensusError::LeadershipLost {
                    observed: observed.clone(),
                }));
            }
            WriteLease::Leading { tenure, .. } => {
                if *term.get_or_insert(tenure.term()) != tenure.term() {
                    break;
                }
            }
        }
        if let Some(writable) = lease.confirmed(duration)
            && request.accepts(&writable)
        {
            return Ok(writable);
        }
        if updates.changed().await.is_err() {
            break;
        }
    }

    Err(Report::new(ConsensusError::LeadershipLost {
        observed: LeadershipObservation::NoLeader,
    }))
}

impl Proposer {
    fn observe_write_lease(&self) -> WriteLease {
        let metrics = self.inner.raft.metrics();
        let metrics = metrics.borrow_watched();
        WriteLease::observed(&metrics, &self.inner.local_node_id)
    }

    fn write_lease_duration(&self) -> Duration {
        // At the pinned OpenRaft revision EngineConfig::new derives the leader lease from this
        // exact value in milliseconds. This is the node's effective Raft config after validation.
        Duration::from_millis(self.inner.raft.config().election_timeout_max)
    }

    /// The node's current lease observation, if it is the writable leader. Capture it before
    /// proposing so a refusal can wait for a later acknowledgement.
    pub fn current_writable_tenure(&self) -> Option<WritableTenure> {
        self.observe_write_lease()
            .confirmed(self.write_lease_duration())
    }

    /// Waits until this node may write in the tenure it leads. Answers immediately if the lease is
    /// confirmed and returns a typed leadership refusal if this node does not lead or its tenure
    /// or consensus ends. Dropping the caller ends the wait.
    pub async fn wait_for_writable_tenure(
        &self,
    ) -> error_stack::Result<WritableTenure, ConsensusError> {
        self.wait_for_write(WriteWait::CurrentTenure).await
    }

    /// Waits for a usable lease in the refused write's term. A retry never reuses the majority
    /// acknowledgement it had before the refusal.
    pub async fn wait_for_write_after_refusal(
        &self,
        term: u64,
        attempted_under: Option<&WritableTenure>,
    ) -> error_stack::Result<WritableTenure, ConsensusError> {
        self.wait_for_write(WriteWait::Refused {
            term,
            attempted_under,
        })
        .await
    }

    async fn wait_for_write(
        &self,
        request: WriteWait<'_>,
    ) -> error_stack::Result<WritableTenure, ConsensusError> {
        wait_for_write(
            self.inner.write_lease_updates.clone(),
            request,
            self.write_lease_duration(),
            || self.observe_write_lease(),
        )
        .await
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    #[test]
    fn unrelated_raft_reports_do_not_wake_a_waiting_writer() {
        let local = ClusterNodeName::parse("node-1").assured("the fixture node name is valid");
        let mut metrics = RaftMetrics::<TypeConfig>::new_initial(local.clone());
        metrics.current_term = 1;
        metrics.current_leader = Some(local.clone());
        metrics.state = ServerState::Leader;

        let mut published = WriteLeaseSignal::observed(&metrics, &local);
        let (wake, wait) = watch::channel(());
        for index in 1..=10_000 {
            metrics.last_log_index = Some(index);
            WriteLeaseSignal::observed(&metrics, &local).publish(&mut published, &wake);
        }
        assert_eq!(wait.has_changed().ok(), Some(false));
    }
}
