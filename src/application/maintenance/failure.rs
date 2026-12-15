//! What can clear a failed maintenance step.
//!
//! Layer: control plane.
//! - **Owns.** The classification of a failed write, resumption or recovery of the leader's
//!   maintenance into the event that can clear it, including the failures that are broken
//!   invariants and are never retried.
//! - **Depends on.** Typed consensus, domain alteration and transaction commit errors.
//! - **Must not know.** The loops that wait, sessions, or how a node stops.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use error_stack::Report;
use nervix_consensus::{ConsensusError, LeadershipObservation};

use crate::application::{domain_lifecycle::DomainAlterError, transaction::TransactionCommitError};

/// Why a failed step is never tried again by the tenure that saw it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum FatalCause {
    /// Nervix broke one of its own invariants. The same inputs fail the same way, so a retry
    /// cannot succeed; the node is to stop instead (Fatal Stops 04).
    BrokenInvariant,
    /// The consensus store failed and accepts no later write in this process.
    Storage,
}

/// What can clear a failed maintenance step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum StepFailure {
    /// Consensus refused a write because this leader's lease in `term` was unconfirmed; the
    /// leader writes again once consensus confirms the lease.
    Refused { term: u64 },
    /// This node no longer leads; its next election resumes the work.
    Leadership,
    /// The retained log is full; room in it clears the failure.
    LogRoom,
    /// The registry could not be synchronized with the committed schedule; its declared retry or a
    /// newly committed schedule clears the failure.
    RegistrySync,
    /// Only a change can alter the outcome: a committed change, a new tenure or this node's
    /// application progress.
    Inputs,
    /// The step spent its own operation budget waiting, so it starts again at once.
    Again,
    /// Never retried by this tenure: reported once, and the work stays where it stopped until a
    /// later tenure or a restart takes it up.
    Fatal(FatalCause),
}

impl StepFailure {
    pub(in crate::application) fn of_consensus(error: &ConsensusError) -> Self {
        match error {
            ConsensusError::LeadershipLost {
                observed: LeadershipObservation::UnconfirmedLease { term },
            } => Self::Refused { term: *term },
            ConsensusError::LeadershipLost { .. } => Self::Leadership,
            ConsensusError::LogRetentionSaturated { .. } => Self::LogRoom,
            ConsensusError::Storage | ConsensusError::RaftStorage | ConsensusError::RaftWrite => {
                Self::Fatal(FatalCause::Storage)
            }
            ConsensusError::UnexpectedResponse => Self::Fatal(FatalCause::BrokenInvariant),
            _ => Self::Inputs,
        }
    }

    /// The failure a report records: the consensus failure beneath it where it has one, since
    /// that names what a retry waits for, and otherwise a change of inputs.
    pub(in crate::application) fn of_report<C>(report: &Report<C>) -> Self {
        match report.downcast_ref::<ConsensusError>() {
            Some(error) => Self::of_consensus(error),
            None => Self::Inputs,
        }
    }

    /// The failure of a resumed commit. Progress that contradicts its own plan and a panicked
    /// commit task are broken invariants; a drain that spent its budget starts again at once.
    pub(in crate::application) fn of_recovery(report: &Report<TransactionCommitError>) -> Self {
        match report.current_context() {
            TransactionCommitError::InvalidProgress { .. }
            | TransactionCommitError::MissingProgress { .. }
            | TransactionCommitError::TaskJoin { .. } => Self::Fatal(FatalCause::BrokenInvariant),
            TransactionCommitError::SynchronizeRegistry { .. } => Self::RegistrySync,
            TransactionCommitError::RecoverQuiescence { .. }
                if matches!(
                    report.downcast_ref::<DomainAlterError>(),
                    Some(DomainAlterError::QuiesceTimeout { .. })
                ) =>
            {
                Self::Again
            }
            _ => Self::of_report(report),
        }
    }

    /// Whether the step is never tried again by this tenure.
    pub(in crate::application) fn is_fatal(self) -> bool {
        matches!(self, Self::Fatal(_))
    }
}

#[cfg(test)]
#[path = "failure_tests.rs"]
mod tests;
