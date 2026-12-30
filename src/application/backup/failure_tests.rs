//! Tests of the command outcome projected from a backup attempt's typed failure.
//!
//! Layer: test harness.
//! - **Owns.** Authority-loss recovery and definitive cut/storage refusal assertions.
//! - **Depends on.** The production cut/release join, response boundary and application fixtures.
//! - **Must not know.** Client retry scheduling or archive representations.

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{DomainReadConflict, LeadershipObservation};
use nervix_recovery::Discarded as _;

use super::*;
use crate::application::{
    domain_lifecycle::{CutOutstanding, DomainAlterError},
    entity_gate::{PendingPart, PendingReading},
    test_fixtures::{TestService, build_test_service, test_execution_reference},
};

#[nervix_primitives::test]
async fn a_consensus_refusal_beneath_capture_and_lifecycle_contexts_leaves_the_backup_applying() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let reference = test_execution_reference();
    let domain = DomainName::parse("capture").assured("the test domain is valid");
    let cause = || {
        Report::new(ConsensusError::LeadershipLost {
            observed: LeadershipObservation::UnconfirmedLease { term: 7 },
        })
    };
    let failures = [
        cause()
            .change_context(DomainAlterError::PauseDomain {
                domain: domain.clone(),
            })
            .change_context(BackupError::CaptureDomain {
                domain: domain.clone(),
                reason: "domain pause or drain failed".to_string(),
            }),
        cause()
            .change_context(DomainAlterError::ResumeDomain {
                domain: domain.clone(),
            })
            .change_context(BackupError::CaptureDomain {
                domain: domain.clone(),
                reason: "domain resume failed".to_string(),
            }),
        cause().change_context(BackupError::CaptureDomain {
            domain,
            reason: "mutation lease release failed".to_string(),
        }),
    ];
    for report in failures {
        nervix_primitives::task::consume_budget().await;
        let cause_chain = format!("{report:#}");
        let response = service.backup_error_response(&reference, report).await;
        assert_eq!(
            response.disposition,
            CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::LeadershipLost)
        );
        assert!(
            response
                .message
                .starts_with("the leader could not confirm its lease in term 7")
        );
        assert!(response.message.contains(reference.as_str()));
        assert!(response.message.contains(&cause_chain));
        assert!(
            response
                .message
                .contains("retry it with the same reference")
        );
        assert_eq!(response.diagnostics.len(), 1);
        assert_eq!(response.diagnostics[0].message, response.message);
    }
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

#[nervix_primitives::test]
async fn a_changed_coordinator_leaves_the_backup_applying() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let reference = test_execution_reference();
    let report = Report::new(BackupError::CoordinatorChanged {
        domain: DomainName::parse("capture").assured("the test domain is valid"),
    });
    let response = service.backup_error_response(&reference, report).await;
    assert_eq!(
        response.disposition,
        CommandDisposition::OutcomeUnknown(OutcomeUnknownCause::LeadershipLost)
    );
    assert!(response.message.contains("lost its leader tenure"));
    assert!(response.message.contains(reference.as_str()));
    assert!(
        response
            .message
            .contains("retry it with the same reference")
    );
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

#[nervix_primitives::test]
async fn a_cut_budget_expiry_keeps_its_terminal_failure_when_the_lease_was_last_refused() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let report = Report::new(ConsensusError::LeadershipLost {
        observed: LeadershipObservation::UnconfirmedLease { term: 7 },
    })
    .change_context(BackupError::CaptureTimeout {
        domain: DomainName::parse("capture").assured("the test domain is valid"),
        phase: CutPhase::MutationLease,
        elapsed: Duration::from_secs(30),
        phase_elapsed: Duration::from_secs(30),
        completed: CompletedPhases::default(),
    });
    let response = service
        .backup_error_response(&test_execution_reference(), report)
        .await;
    assert_eq!(response.disposition, CommandDisposition::Failed);
    assert!(
        response
            .message
            .contains("phase=mutation_lease, elapsed=30s")
    );
    assert!(response.message.contains("could not confirm its lease"));
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

#[nervix_primitives::test]
async fn a_live_cut_whose_domain_never_held_still_fails_with_the_last_change() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let domain = DomainName::parse("capture").assured("the test domain is valid");
    let report = Report::new(DomainReadConflict::Schedule(domain.clone())).change_context(
        BackupError::CaptureTimeout {
            domain,
            phase: CutPhase::DomainRecheck,
            elapsed: Duration::from_secs(60),
            phase_elapsed: Duration::from_millis(3),
            completed: CompletedPhases::default(),
        },
    );
    let response = service
        .backup_error_response(&test_execution_reference(), report)
        .await;
    assert_eq!(response.disposition, CommandDisposition::Failed);
    assert_eq!(
        response.message,
        "backup failed: timed out waiting to capture domain 'capture': phase=domain_recheck, \
         elapsed=60s, phase_elapsed=3ms, completed=[]: domain 'capture' schedule changed"
    );
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

#[nervix_primitives::test]
async fn a_storage_refusal_keeps_its_terminal_failure_and_complete_cause() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let cause = std::io::Error::from(std::io::ErrorKind::StorageFull);
    let cause_message = cause.to_string();
    let report = Report::new(cause)
        .change_context(ConsensusError::Storage)
        .change_context(BackupError::CaptureDomain {
            domain: DomainName::parse("capture").assured("the test domain is valid"),
            reason: "mutation lease release failed".to_string(),
        });
    let response = service
        .backup_error_response(&test_execution_reference(), report)
        .await;
    assert_eq!(response.disposition, CommandDisposition::Failed);
    assert!(response.message.contains("mutation lease release failed"));
    assert!(response.message.contains("storage"));
    assert!(response.message.contains(&cause_message));
    assert_eq!(response.diagnostics[0].message, response.message);
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

#[nervix_primitives::test]
async fn a_cut_budget_expiry_remains_terminal_when_lease_release_loses_authority() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let reference = test_execution_reference();
    let captured = Err(Report::new(BackupError::CaptureTimeout {
        domain: DomainName::parse("capture").assured("the test domain is valid"),
        phase: CutPhase::Capture,
        elapsed: Duration::from_secs(30),
        phase_elapsed: Duration::from_secs(12),
        completed: CompletedPhases::default(),
    }));
    let expected = format!("{:#}", captured.as_ref().err().assured("the cut timed out"));
    let report = finish_backup_cut::<()>(
        &reference,
        captured,
        Err(authority_loss("mutation lease release failed")),
    )
    .err()
    .assured("the failed cut cannot complete");
    let response = service.backup_error_response(&reference, report).await;
    assert_eq!(response.disposition, CommandDisposition::Failed);
    assert!(response.message.contains(&expected));
    assert_eq!(response.diagnostics[0].message, response.message);
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

#[nervix_primitives::test]
async fn a_cut_storage_failure_remains_terminal_when_lease_release_loses_authority() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let reference = test_execution_reference();
    let captured = Err(
        Report::new(std::io::Error::from(std::io::ErrorKind::StorageFull)).change_context(
            BackupError::CaptureDomain {
                domain: DomainName::parse("capture").assured("the test domain is valid"),
                reason: "owner capture failed".to_string(),
            },
        ),
    );
    let expected = format!(
        "{:#}",
        captured.as_ref().err().assured("the cut storage failed")
    );
    let report = finish_backup_cut::<()>(
        &reference,
        captured,
        Err(authority_loss("mutation lease release failed")),
    )
    .err()
    .assured("the failed cut cannot complete");
    let response = service.backup_error_response(&reference, report).await;
    assert_eq!(response.disposition, CommandDisposition::Failed);
    assert!(response.message.contains(&expected));
    assert_eq!(response.diagnostics[0].message, response.message);
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

#[nervix_primitives::test]
async fn a_release_storage_failure_remains_terminal_when_the_cut_loses_authority() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let reference = test_execution_reference();
    let released = Err(
        Report::new(std::io::Error::from(std::io::ErrorKind::StorageFull))
            .change_context(ConsensusError::Storage)
            .change_context(BackupError::CaptureDomain {
                domain: DomainName::parse("capture").assured("the test domain is valid"),
                reason: "mutation lease release failed".to_string(),
            }),
    );
    let expected = format!(
        "{:#}",
        released
            .as_ref()
            .err()
            .assured("the release storage failed")
    );
    let report = finish_backup_cut::<()>(
        &reference,
        Err(authority_loss("domain pause or drain failed")),
        released,
    )
    .err()
    .assured("the failed release cannot complete");
    let response = service.backup_error_response(&reference, report).await;
    assert_eq!(response.disposition, CommandDisposition::Failed);
    assert!(response.message.contains(&expected));
    assert_eq!(response.diagnostics[0].message, response.message);
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

fn authority_loss(reason: &str) -> Report<BackupError> {
    Report::new(ConsensusError::LeadershipLost {
        observed: LeadershipObservation::UnconfirmedLease { term: 7 },
    })
    .change_context(BackupError::CaptureDomain {
        domain: DomainName::parse("capture").assured("the test domain is valid"),
        reason: reason.to_string(),
    })
}

/// A backup that fell short of staging room starts over. Its domain has to run again first, so a
/// resume that failed is what the backup reports.
#[test]
fn a_cut_short_of_staging_room_yields_to_a_cleanup_that_failed() {
    let node = ClusterNodeName::parse("node-1").assured("the test node name is valid");
    let short = || {
        Err(Report::new(BackupError::StagingRoomShort {
            node: node.clone(),
        }))
    };
    let reference = test_execution_reference();

    let resumed = finish_backup_cut::<()>(&reference, short(), Ok(()))
        .err()
        .assured("the cut has nothing to complete with");
    assert!(matches!(
        resumed.current_context(),
        BackupError::StagingRoomShort { .. }
    ));

    let stuck = finish_backup_cut::<()>(
        &reference,
        short(),
        Err(authority_loss("domain resume failed")),
    )
    .err()
    .assured("the cut has nothing to complete with");
    assert!(matches!(
        backup_failure_kind(&stuck),
        BackupFailureKind::LeadershipLost(_)
    ));
}

#[nervix_primitives::test]
async fn a_pause_or_drain_expiry_remains_terminal_when_the_abandoned_pause_cannot_resume() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let reference = test_execution_reference();
    let domain = DomainName::parse("capture").assured("the test domain is valid");
    let failures = [
        Report::new(DomainAlterError::BackupPauseTimeout {
            domain: domain.clone(),
        }),
        Report::new(DomainAlterError::BackupQuiesceTimeout {
            domain: domain.clone(),
            outstanding: CutOutstanding {
                step: nervix_interconnect::backup::BackupCutDrainStep::Confirm,
                pending: Some(PendingPart {
                    node: nervix_models::ClusterNodeName::parse("pending_owner")
                        .assured("the node name is valid"),
                    reading: PendingReading::Unannounced,
                }),
            },
        }),
    ];
    for failure in failures {
        nervix_primitives::task::consume_budget().await;
        let compound = abandoned_pause(failure, &domain);
        let cause_chain = format!("{compound:#}");
        let progress = CutProgress::at(
            domain.clone(),
            CaptureContext::Coordinator {
                execution: reference.clone(),
            },
            CutPhase::Drain,
            nervix_primitives::time::Instant::now(),
        );
        let report =
            finish_backup_cut::<()>(&reference, Err(progress.drain_failure(compound)), Ok(()))
                .err()
                .assured("the expired cut cannot complete");
        let response = service.backup_error_response(&reference, report).await;
        assert_eq!(response.disposition, CommandDisposition::Failed);
        assert!(response.message.contains("phase=drain"));
        assert!(response.message.contains(&cause_chain));
        assert_eq!(response.diagnostics[0].message, response.message);
    }
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

#[nervix_primitives::test]
async fn an_application_failure_remains_terminal_when_the_abandoned_pause_cannot_resume() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let reference = test_execution_reference();
    let domain = DomainName::parse("capture").assured("the test domain is valid");
    let failure = Report::new(std::io::Error::from(std::io::ErrorKind::StorageFull))
        .change_context(DomainAlterError::StopIngestion {
            domain: domain.clone(),
        });
    let compound = abandoned_pause(failure, &domain);
    let cause_chain = format!("{compound:#}");
    let progress = CutProgress::at(
        domain,
        CaptureContext::Coordinator {
            execution: reference.clone(),
        },
        CutPhase::Drain,
        nervix_primitives::time::Instant::now(),
    );
    let report = finish_backup_cut::<()>(&reference, Err(progress.drain_failure(compound)), Ok(()))
        .err()
        .assured("the failed application cannot complete");
    let response = service.backup_error_response(&reference, report).await;
    assert_eq!(response.disposition, CommandDisposition::Failed);
    assert!(response.message.contains(&cause_chain));
    assert_eq!(response.diagnostics[0].message, response.message);
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}

fn abandoned_pause(
    mut failure: Report<DomainAlterError>,
    domain: &DomainName,
) -> Report<DomainAlterError> {
    failure.extend_one(
        Report::new(ConsensusError::LeadershipLost {
            observed: LeadershipObservation::UnconfirmedLease { term: 7 },
        })
        .change_context(DomainAlterError::ResumeDomain {
            domain: domain.clone(),
        }),
    );
    failure.change_context(DomainAlterError::ResumeAfterAbandonedAlter {
        domain: domain.clone(),
    })
}
