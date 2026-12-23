//! The node's control-plane maintenance. Each loop sleeps until an event changes what it would do
//! or until the exact instant something becomes due, and never looks again on a period.
//!
//! Layer: control plane.
//! - **Owns.** The leader's maintenance, archive retention and restore staging maintenance loops,
//!   and the classification of a failed step into what can clear it.
//! - **Depends on.** The consensus observer and write readiness, the session service's
//!   transaction, command-execution, archive and stage owners, the runtime's staging signals and
//!   the interconnect's peer runs.
//! - **Must not know.** Wire protocols, client sessions or data-plane execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

mod archives;
mod failure;
mod leader;
mod staging;

pub(in crate::application) use archives::run_archive_retention;
#[cfg(test)]
pub(in crate::application) use failure::FatalCause;
pub(in crate::application) use failure::{ApplyingRefusal, StepFailure};
pub(in crate::application) use leader::{
    LeaderPass, LeaderWork, LeaderWorkKind, PassInputs, run_leader_maintenance,
};
pub(in crate::application) use staging::{StagingRound, run_restore_staging_maintenance};
