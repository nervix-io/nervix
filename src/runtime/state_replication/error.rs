//! Typed failures for runtime-state capture, synchronization, persistence, and replica quorum.
//!
//! Layer: data plane.
//! - **Owns.** The semantic failure classes returned by runtime-state replication operations.
//! - **Depends on.** Runtime-state placements and typed interconnect failure envelopes.
//! - **Must not know.** Scheduling policy, Plexus parsing, or connector lifecycle.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_models::ConnectorKind;

use super::*;
use crate::runtime::state_checkpoint_transfer::CheckpointTransferError;

#[derive(Debug, Error)]
pub(crate) enum StateReplicationError {
    #[error(
        "{connector} start for {placement} is paused by ownership capture",
        connector = ConnectorKind::Kafka
    )]
    KafkaStartFrozen { placement: RuntimeStatePlacement },
    #[error(
        "failed to coordinate {connector} start for ingestor '{ingestor}' in domain \
         '{domain}'{suffix}",
        connector = ConnectorKind::Kafka,
        suffix = .unit.label_suffix()
    )]
    KafkaStart {
        domain: DomainName,
        ingestor: ModelName,
        unit: Unit,
    },
    #[error("failed to capture {placement}")]
    Capture { placement: RuntimeStatePlacement },
    #[error("the remote dispatcher is unavailable while synchronizing {placement} from '{target}'")]
    DispatcherUnavailable {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("failed to request {placement} from node '{target}'")]
    Request {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error(
        "node '{target}' answered a branch checkpoint listing of {placement} that does not decode"
    )]
    UndecodableListing {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
    },
    #[error("node '{target}' could not synchronize {placement}: {failure}")]
    RemoteFailure {
        target: ClusterNodeName,
        placement: RuntimeStatePlacement,
        failure: nervix_interconnect::RemoteOperationFailure,
    },
    #[error("failed to persist {placement} at lsm {lsm}")]
    Persist {
        placement: RuntimeStatePlacement,
        lsm: u64,
    },
    #[error("failed to open the stored copy of {placement}")]
    OpenStoredCopy { placement: RuntimeStatePlacement },
    #[error("failed to take the stored copy of {placement} into memory")]
    InstallStoredCopy { placement: RuntimeStatePlacement },
    #[error(
        "failed to commit {connector} offset {next_offset} for topic '{topic}' partition \
         {partition} in {placement}",
        connector = ConnectorKind::Kafka
    )]
    CommitKafkaOffset {
        placement: RuntimeStatePlacement,
        topic: String,
        partition: i32,
        next_offset: i64,
    },
    #[error("failed to replace the offsets in {placement}")]
    ReplaceKafkaOffsets { placement: RuntimeStatePlacement },
    #[error("this node no longer holds the lifetime or ownership of {placement}")]
    Superseded { placement: RuntimeStatePlacement },
    #[error("the unit of {placement} was dropped")]
    Dropped { placement: RuntimeStatePlacement },
    #[error("an enforced stop ended the wait for replicas of {placement}")]
    StopEnforced { placement: RuntimeStatePlacement },
}

impl StateReplicationError {
    /// Whether the node failed to write the state to its own store, rather than to synchronize it.
    pub(crate) const fn is_local_persistence(&self) -> bool {
        matches!(self, Self::Persist { .. })
    }

    /// Whether a replica's synchronization that failed with `report` ends its part in the
    /// placement's offers: a copy that arrived damaged, whose length or digest differs from what
    /// the owner described, or one this node's store did not take. The replica then refuses the
    /// owner's later offers, so that it does not fetch one copy after another it cannot keep.
    pub(crate) fn declines_later_offers(report: &Report<Self>) -> bool {
        if report.current_context().is_local_persistence()
            || report.downcast_ref::<RuntimePersistenceError>().is_some()
        {
            return true;
        }
        matches!(
            report.downcast_ref::<CheckpointTransferError>(),
            Some(
                CheckpointTransferError::StreamLength { .. }
                    | CheckpointTransferError::ExcessBytes { .. }
                    | CheckpointTransferError::Truncated { .. }
                    | CheckpointTransferError::DigestMismatch { .. }
            )
        )
    }

    pub(crate) fn as_remote_failure(
        &self,
        subject: nervix_interconnect::RemoteOperationSubject,
    ) -> nervix_interconnect::RemoteOperationFailure {
        nervix_interconnect::RemoteOperationFailure::failed(subject, self.to_string())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests state replication error rendering")
)]
mod tests {
    use nervix_models::{ModelKind, UnitKind};

    use super::*;
    use crate::runtime::test_fixtures::{domain, named};

    #[test]
    fn connector_diagnostics_name_the_replicated_kafka_start_and_offset() {
        let unit = Unit::try_from(UnitKind::Instance(2)).expect("instance 2 is representable");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("shop"),
            state: RuntimeState::KafkaOffset,
            kind: ModelKind::Ingestor,
            identifier: named("source"),
            unit,
            branch_key: None,
        };
        assert_eq!(
            StateReplicationError::KafkaStartFrozen {
                placement: placement.clone(),
            }
            .to_string(),
            format!("KAFKA start for {placement} is paused by ownership capture")
        );
        assert_eq!(
            StateReplicationError::KafkaStart {
                domain: domain("shop"),
                ingestor: named("source"),
                unit,
            }
            .to_string(),
            "failed to coordinate KAFKA start for ingestor 'source' in domain 'shop' instance 2"
        );
        let expected = format!(
            "failed to commit KAFKA offset 14 for topic 'events' partition 0 in {placement}"
        );
        assert_eq!(
            StateReplicationError::CommitKafkaOffset {
                placement: placement.clone(),
                topic: "events".to_owned(),
                partition: 0,
                next_offset: 14,
            }
            .to_string(),
            expected
        );
        assert_eq!(
            StateReplicationError::Dropped {
                placement: placement.clone(),
            }
            .to_string(),
            format!("the unit of {placement} was dropped")
        );
        assert_eq!(
            StateReplicationError::StopEnforced {
                placement: placement.clone(),
            }
            .to_string(),
            format!("an enforced stop ended the wait for replicas of {placement}")
        );
    }

    /// A replica declines later offers only when it cannot keep a copy: its own store did not take
    /// it, or it arrived damaged. A copy that is not where it was described, or a refusal by the
    /// owner, is answered by the owner's next offer instead.
    #[test]
    fn only_a_store_failure_or_a_damaged_copy_declines_later_offers() {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain("shop"),
            state: RuntimeState::KafkaOffset,
            kind: ModelKind::Ingestor,
            identifier: named("source"),
            unit: Unit::try_from(UnitKind::Instance(0)).expect("instance 0 is representable"),
            branch_key: None,
        };
        let request = || StateReplicationError::Request {
            target: named("owner"),
            placement: placement.clone(),
        };
        let transfer = |error: CheckpointTransferError| {
            StateReplicationError::declines_later_offers(
                &Report::new(error).change_context(request()),
            )
        };

        assert!(StateReplicationError::declines_later_offers(&Report::new(
            StateReplicationError::Persist {
                placement: placement.clone(),
                lsm: 3,
            }
        )));
        assert!(StateReplicationError::declines_later_offers(
            &Report::new(RuntimePersistenceError::ReadValue).change_context(request())
        ));
        assert!(transfer(CheckpointTransferError::StreamLength {
            lsm: 3,
            described: 10,
            opened: 9,
        }));
        assert!(transfer(CheckpointTransferError::ExcessBytes {
            lsm: 3,
            described: 10,
        }));
        assert!(transfer(CheckpointTransferError::Truncated {
            lsm: 3,
            described: 10,
            received: 9,
        }));
        assert!(transfer(CheckpointTransferError::DigestMismatch { lsm: 3 }));

        assert!(!transfer(CheckpointTransferError::Read { lsm: 3 }));
        assert!(!transfer(CheckpointTransferError::NoStore { lsm: 3 }));
        assert!(!StateReplicationError::declines_later_offers(&Report::new(
            request()
        )));
        assert!(!StateReplicationError::declines_later_offers(&Report::new(
            StateReplicationError::Superseded {
                placement: placement.clone(),
            }
        )));
        assert!(!StateReplicationError::declines_later_offers(&Report::new(
            StateReplicationError::Dropped {
                placement: placement.clone(),
            }
        )));
        assert!(!StateReplicationError::declines_later_offers(&Report::new(
            StateReplicationError::StopEnforced { placement }
        )));
    }
}
