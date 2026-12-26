//! Where the runtime's stop of what it runs stands.
//!
//! Layer: data plane.
//!
//! - **Owns.** The step a stop of the runtime's domain executions and services is on, as a terminal
//!   teardown that outlives its node's shutdown timeout reports it.
//! - **Depends on.** The vocabulary of domains.
//! - **Must not know.** Which task runs a step, or what a step waits for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::fmt;

use nervix_models::DomainName;

/// Where a stop of what this runtime runs stands: the save's stop of its domain executions, or
/// terminal teardown's stop of the executions and then of the services behind them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeStopStep {
    /// No stop has begun.
    NotStopping,
    /// The client ingestor endpoints end.
    ClientIngestorEndpoints,
    /// The ingestors of `domain` stop, and the parametrized routes of their units with them.
    Ingestors { domain: DomainName },
    /// The execution of `domain` stops, and its branches and placements write their last
    /// snapshots.
    Execution { domain: DomainName },
    /// Every branch and placement writes its last snapshot.
    SnapshotWrites,
    /// The entity gates this node holds end.
    EntityGates,
    /// The remote acknowledgement watchers end.
    RemoteAcknowledgementWatchers,
    /// The checkpoint announcements end.
    CheckpointAnnouncements,
    /// Resources released by stopped tasks finish their blocking cleanup.
    BlockingCleanups,
    /// The stop ended.
    Stopped,
}

impl RuntimeStopStep {
    /// Whether every unit of the runtime has ended, so what its units publish changes no more.
    pub(in crate::runtime) fn every_unit_has_ended(&self) -> bool {
        match self {
            Self::NotStopping
            | Self::ClientIngestorEndpoints
            | Self::Ingestors { .. }
            | Self::Execution { .. } => false,
            Self::SnapshotWrites
            | Self::EntityGates
            | Self::RemoteAcknowledgementWatchers
            | Self::CheckpointAnnouncements
            | Self::BlockingCleanups
            | Self::Stopped => true,
        }
    }
}

impl fmt::Display for RuntimeStopStep {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotStopping => formatter.write_str("not stopping"),
            Self::ClientIngestorEndpoints => {
                formatter.write_str("ending the client ingestor endpoints")
            }
            Self::Ingestors { domain } => {
                write!(formatter, "stopping the ingestors of domain '{domain}'")
            }
            Self::Execution { domain } => {
                write!(formatter, "stopping the execution of domain '{domain}'")
            }
            Self::SnapshotWrites => formatter.write_str("writing the last snapshots"),
            Self::EntityGates => formatter.write_str("ending the entity gates"),
            Self::RemoteAcknowledgementWatchers => {
                formatter.write_str("ending the remote acknowledgement watchers")
            }
            Self::CheckpointAnnouncements => {
                formatter.write_str("ending the checkpoint announcements")
            }
            Self::BlockingCleanups => formatter.write_str("finishing blocking cleanups"),
            Self::Stopped => formatter.write_str("stopped"),
        }
    }
}
