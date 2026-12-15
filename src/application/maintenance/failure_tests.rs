//! What clears a failed maintenance step, read from the typed failure beneath it.
//!
//! Layer: test harness.
//! - **Owns.** That each consensus failure of a maintenance or resumption write is classified by
//!   the event that can clear it, and that broken invariants and storage failures are never
//!   retried.
//! - **Depends on.** The production classification and typed consensus errors.
//! - **Must not know.** The loops that wait on the classification.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use error_stack::Report;
use nervix_consensus::{ConsensusError, LeadershipObservation};
use thiserror::Error;

use super::{ApplyingRefusal, FatalCause, StepFailure};

/// An operation above the consensus failure, as the caller of a write adds one.
#[derive(Debug, Error)]
#[error("the maintenance write failed")]
struct MaintenanceWrite;

fn log_full() -> ConsensusError {
    ConsensusError::LogRetentionSaturated {
        retained: 2,
        cap: 1,
        waited: Duration::from_secs(1),
    }
}

#[test]
fn each_consensus_failure_waits_for_the_event_that_clears_it() {
    let cases = [
        (
            ConsensusError::LeadershipLost {
                observed: LeadershipObservation::UnconfirmedLease { term: 7 },
            },
            StepFailure::Refused { term: 7 },
        ),
        (
            ConsensusError::LeadershipLost {
                observed: LeadershipObservation::NoLeader,
            },
            StepFailure::Leadership,
        ),
        (log_full(), StepFailure::LogRoom),
        (
            ConsensusError::Storage,
            StepFailure::Fatal(FatalCause::Storage),
        ),
        (
            ConsensusError::RaftStorage,
            StepFailure::Fatal(FatalCause::Storage),
        ),
        (
            ConsensusError::RaftWrite,
            StepFailure::Fatal(FatalCause::Storage),
        ),
        (
            ConsensusError::UnexpectedResponse,
            StepFailure::Fatal(FatalCause::BrokenInvariant),
        ),
        (ConsensusError::Transport, StepFailure::Inputs),
    ];
    for (error, expected) in cases {
        assert_eq!(
            StepFailure::of_consensus(&error),
            expected,
            "the failure of a write refused with {error:?}"
        );
    }
}

#[test]
fn a_report_is_classified_by_the_consensus_failure_beneath_its_operation() {
    let full = Report::new(log_full()).change_context(MaintenanceWrite);
    assert_eq!(
        StepFailure::of_report(&full),
        StepFailure::LogRoom,
        "a write refused for log room waits for log room, whatever operation reports it"
    );
    let unexpected =
        Report::new(ConsensusError::UnexpectedResponse).change_context(MaintenanceWrite);
    assert!(
        StepFailure::of_report(&unexpected).is_fatal(),
        "an unexpected consensus response is a broken invariant, never retried"
    );
    let local = Report::new(MaintenanceWrite);
    assert_eq!(
        StepFailure::of_report(&local),
        StepFailure::Inputs,
        "a failure without a consensus cause waits for a new input"
    );
}

#[test]
fn a_refusal_that_keeps_a_command_applying_names_only_what_no_committed_change_announces() {
    let refusals = [
        (ApplyingRefusal::LogFull, log_full()),
        (
            ApplyingRefusal::Fatal(FatalCause::Storage),
            ConsensusError::RaftWrite,
        ),
        (
            ApplyingRefusal::Fatal(FatalCause::BrokenInvariant),
            ConsensusError::UnexpectedResponse,
        ),
    ];
    for (refusal, error) in refusals {
        let report = Report::new(error).change_context(MaintenanceWrite);
        assert_eq!(
            ApplyingRefusal::of_report(&report),
            Some(refusal),
            "the refusal a still-applying command keeps"
        );
        assert_eq!(
            StepFailure::from(refusal),
            StepFailure::of_report(&report),
            "{refusal:?} waits for what clears the write it refused"
        );
    }
    let lease = Report::new(ConsensusError::LeadershipLost {
        observed: LeadershipObservation::UnconfirmedLease { term: 3 },
    });
    assert_eq!(
        ApplyingRefusal::of_report(&lease),
        None,
        "write readiness announces that a lease refusal cleared"
    );
    let conflict = Report::new(MaintenanceWrite);
    assert_eq!(
        ApplyingRefusal::of_report(&conflict),
        None,
        "a failure without a consensus cause waits for a new input"
    );
}
