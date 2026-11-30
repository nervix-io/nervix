//! What a licensing operation decides from: the tenure it works under and the state it read in it.
//!
//! Layer: control plane.
//! - **Owns.** The wait for this node to catch up as the leader before a licensing operation reads
//!   its state, and whether a failed write decides anything about that operation.
//! - **Depends on.** Consensus leadership, licensing observations and the node's shutdown signal.
//! - **Must not know.** The licensing service, the request turn, or what an operation asks or
//!   writes.
//!
//! A node leads from the moment it is elected, and may not have applied yet what its predecessors
//! committed. A command its client repeats there, or a pending command it resumes, would decide from
//! a state without its own earlier effects, and the cluster would refuse the decision. So every
//! operation first waits until this node caught up, and reads the state after that.

use error_stack::Report;
use nervix_consensus::{
    ClusterLicensingState, ConsensusError, LeaderTenure, LeadershipObservation,
};

use super::LicensingOperationError;
use crate::application::session_service::SessionServiceImpl;

/// What a licensing operation decides from.
pub(super) struct OperationBasis {
    /// The tenure this node leads, which the operation works under.
    pub(super) tenure: LeaderTenure,
    /// The committed licensing state, with everything the tenure's predecessors committed applied.
    pub(super) state: ClusterLicensingState,
}

impl SessionServiceImpl {
    /// Waits until this node applied everything written before the tenure it leads, and reads the
    /// licensing state after that. A leader that caught up waits for nothing.
    ///
    /// The wait has no limit of its own. It ends with the tenure, and with this node's stop, as a
    /// request to the licensing service does; a node that leads next repeats or resumes the
    /// operation. It also ends with its caller.
    pub(super) async fn operation_basis(
        &self,
    ) -> Result<OperationBasis, Report<LicensingOperationError>> {
        let caught_up = nervix_primitives::select! {
            biased;
            caught_up = self.inner.consensus.caught_up_tenure() => caught_up,
            () = self.inner.drain_support_shutdown.cancelled() => {
                return Err(Report::new(LicensingOperationError::LeadershipLost {
                    observed: LeadershipObservation::NoLeader,
                }));
            }
        };
        let tenure = caught_up.map_err(LicensingOperationError::consensus)?;
        let state = self
            .inner
            .consensus
            .observer()
            .licensing_snapshot()
            .initialized
            .ok_or_else(|| Report::new(LicensingOperationError::Uninitialized))?;
        Ok(OperationBasis { tenure, state })
    }

    /// The report of a failed write of an operation that read its state in `tenure`.
    pub(super) fn unwritten(
        &self,
        tenure: &LeaderTenure,
        error: Report<ConsensusError>,
    ) -> Report<LicensingOperationError> {
        let context = match self.leadership_loss(tenure, &error) {
            Some(observed) => LicensingOperationError::LeadershipLost { observed },
            None => LicensingOperationError::Consensus,
        };
        error.change_context(context)
    }

    /// What this node observes about leadership when the failed write of an operation that read its
    /// state in `tenure` decides nothing about the operation, or nothing when it decides it.
    ///
    /// A write Raft refused decides nothing, and neither does any failure once the tenure ended. No
    /// other leader's change can precede a write of the tenure, but one can precede a later write,
    /// and a refusal may then only mean that it changed what the operation had read. A node that can
    /// write as the leader repeats or resumes such an operation.
    pub(super) fn leadership_loss(
        &self,
        tenure: &LeaderTenure,
        error: &Report<ConsensusError>,
    ) -> Option<LeadershipObservation> {
        if let ConsensusError::LeadershipLost { observed } = error.current_context() {
            return Some(observed.clone());
        }
        self.inner.consensus.observed_end_of(tenure)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_consensus::{ConsensusConflict, LicenseDecisionError};
    use nervix_recovery::Discarded as _;

    use super::{super::clock, *};
    use crate::application::test_fixtures::{TestService, build_test_service};

    /// The service of a cluster's only node, whose licensing record is installed.
    async fn leading_service() -> (SessionServiceImpl, PathBuf) {
        let TestService { service, path, .. } = build_test_service(false).await;
        service
            .inner
            .consensus
            .install_cluster_identity(clock::observe(service.inner.runtime.fault_injection()))
            .await
            .assured("the fixture's leader installs its identity");
        (service, path)
    }

    /// The cluster's refusal of a decision that was asked for from another committed decision.
    fn stale_decision() -> Report<ConsensusError> {
        let reason = LicenseDecisionError::StaleDecision;
        Report::new(reason).change_context(ConsensusError::Conflict(
            ConsensusConflict::LicenseDecision { reason },
        ))
    }

    /// The tenure the same node led one term before `tenure`.
    fn preceding(tenure: &LeaderTenure) -> LeaderTenure {
        let term = tenure
            .term()
            .checked_sub(1)
            .assured("an elected leader's term follows the initial one");
        serde_json::from_value(serde_json::json!({
            "leader_id": tenure.leader_id(),
            "term": term,
        }))
        .assured("a tenure is its leader and its term")
    }

    #[nervix_primitives::test]
    async fn a_failed_write_decides_an_operation_only_in_the_tenure_its_state_was_read_in() {
        let (service, path) = leading_service().await;
        let basis = service
            .operation_basis()
            .await
            .assured("the fixture's only node leads and caught up");

        let decided = service.unwritten(&basis.tenure, stale_decision());
        assert!(
            matches!(
                decided.current_context(),
                LicensingOperationError::Consensus
            ),
            "a refusal in the tenure is the cluster's decision: {decided:#}"
        );

        let undecided = service.unwritten(&preceding(&basis.tenure), stale_decision());
        assert!(
            matches!(
                undecided.current_context(),
                LicensingOperationError::LeadershipLost {
                    observed: LeadershipObservation::NoLeader
                }
            ),
            "a refusal after the tenure ended decides nothing: {undecided:#}"
        );

        // A write Raft refused decides nothing in any tenure, and keeps what it observed.
        let observed = LeadershipObservation::UnconfirmedLease {
            term: basis.tenure.term(),
        };
        let refused = Report::new(ConsensusError::LeadershipLost {
            observed: observed.clone(),
        });
        let unwritten = service.unwritten(&basis.tenure, refused);
        assert!(
            matches!(
                unwritten.current_context(),
                LicensingOperationError::LeadershipLost { observed: kept } if kept == &observed
            ),
            "{unwritten:#}"
        );
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[nervix_primitives::test]
    async fn a_leader_that_caught_up_takes_its_basis_while_its_node_stops() {
        let (service, path) = leading_service().await;
        service.inner.drain_support_shutdown.cancel();
        service
            .operation_basis()
            .await
            .assured("a leader that caught up waits for nothing, so nothing ends its wait");
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}
