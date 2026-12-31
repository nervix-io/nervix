//! Tests of what a move's takeover waits for after an attempt failed.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of which failures of a takeover wait for the leader's renewed lease, which
//!   are tried again at once and which wait for the takeover's other inputs.
//! - **Depends on.** The takeover's reading of a failed attempt and the consensus refusals a write
//!   meets.
//! - **Must not know.** How a move is taken over, or consensus itself.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_consensus::{ConsensusError, LeadershipObservation};
use nervix_models::{ClusterNodeName, MoveId};

use super::{MoveEndError, TakeoverAttempt};
use crate::runtime::OwnershipHandoffError;

fn move_id() -> MoveId {
    MoveId::from_u128(uuid::Uuid::now_v7().as_u128())
}

/// The report of a move's end that consensus refused with `cause`, as the end and the finish of a
/// switched move carry it.
fn refused_end(cause: ConsensusError) -> Report<OwnershipHandoffError> {
    let id = move_id();
    Report::new(cause)
        .change_context(MoveEndError::Refused { id })
        .change_context(OwnershipHandoffError::Schedule(format!(
            "failed to end move '{id}' once it switched"
        )))
}

#[test]
fn a_write_refused_for_an_unconfirmed_lease_waits_for_the_renewed_lease() {
    let refused = refused_end(ConsensusError::LeadershipLost {
        observed: LeadershipObservation::UnconfirmedLease { term: 3 },
    });
    assert_eq!(
        TakeoverAttempt::of_failure(&refused),
        TakeoverAttempt::LeaseUnconfirmed
    );
}

#[test]
fn a_write_that_found_the_log_full_is_tried_again_at_once() {
    let refused = refused_end(ConsensusError::LogRetentionSaturated {
        retained: 2048,
        cap: 1024,
        waited: Duration::from_secs(30),
    });
    assert_eq!(
        TakeoverAttempt::of_failure(&refused),
        TakeoverAttempt::LogFull
    );
}

#[test]
fn a_write_another_leader_refused_waits_for_the_takeovers_inputs() {
    let leader =
        ClusterNodeName::parse("node-3").assured("the literal follows the node-name grammar");
    let refused = refused_end(ConsensusError::LeadershipLost {
        observed: LeadershipObservation::Leader(leader),
    });
    assert_eq!(
        TakeoverAttempt::of_failure(&refused),
        TakeoverAttempt::Failed
    );
}

#[test]
fn a_failure_consensus_did_not_report_waits_for_the_takeovers_inputs() {
    let failed =
        OwnershipHandoffError::participant("the destination did not prepare the move's revision");
    assert_eq!(
        TakeoverAttempt::of_failure(&failed),
        TakeoverAttempt::Failed
    );
}
