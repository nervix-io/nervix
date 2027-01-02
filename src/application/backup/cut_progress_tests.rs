//! Tests of cut-phase measurements and their typed timeout projection.

use std::time::Duration;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_models::{CommandExecutionReference, DomainName, ModelKind, ModelName, NodeRef, Unit};
use nervix_primitives::time::Instant;

use super::*;
use crate::application::{
    domain_lifecycle::CutOutstanding,
    entity_gate::{PendingPart, PendingReading},
};

fn progress_at(started: Instant) -> CutProgress {
    CutProgress::at(
        DomainName::parse("cut_measurement").assured("the test domain is valid"),
        CaptureContext::Coordinator {
            execution: CommandExecutionReference::parse("00000000-0000-7000-8000-000000000001")
                .assured("the execution reference is valid"),
        },
        CutPhase::MutationLease,
        started,
    )
}

#[test]
fn another_attempt_names_its_own_phases_and_the_age_of_the_whole_cut() {
    let started = Instant::now();
    let mut progress = progress_at(started);
    progress.enter_at(CutPhase::OwnerCapture, started + Duration::from_secs(1));
    progress.enter_at(CutPhase::DomainRecheck, started + Duration::from_secs(2));

    progress.start_over(CutPhase::ConfigurationRead);

    assert_eq!(progress.phase, CutPhase::ConfigurationRead);
    assert_eq!(progress.completed, CompletedPhases::default());
    progress.enter_at(CutPhase::OwnerCapture, started + Duration::from_secs(5));
    let error = progress.timeout_at(started + Duration::from_secs(10));
    let BackupError::CaptureTimeout {
        phase,
        elapsed,
        completed,
        ..
    } = &error
    else {
        panic!("a cut expiry is a typed capture timeout");
    };
    assert_eq!(*phase, CutPhase::OwnerCapture);
    assert_eq!(*elapsed, Duration::from_secs(10));
    let named: Vec<CutPhase> = completed
        .phases
        .iter()
        .map(|measurement| measurement.phase)
        .collect();
    assert_eq!(named, [CutPhase::ConfigurationRead]);
}

#[test]
fn a_timed_out_paused_backup_names_the_unit_that_has_yet_to_answer() {
    let mut progress = progress_at(Instant::now());
    progress.enter(CutPhase::OwnerCapture);
    let waits = CheckpointWaits::default();
    let owner = ClusterNodeName::parse("node-2").assured("the node name is valid");
    let deduplicator = NodeUnitRef::new(
        NodeRef::new(
            ModelKind::Deduplicator,
            ModelName::parse("recent").assured("the entity name is valid"),
        ),
        Unit::partition(4),
    );
    waits.update(&owner, Some(deduplicator.clone()));

    let timed_out = waits.timeout(&progress);
    assert!(matches!(
        timed_out.current_context(),
        BackupError::CaptureTimeout {
            phase: CutPhase::OwnerCapture,
            ..
        }
    ));
    assert!(format!("{timed_out:#}").contains(
        "the checkpoint of deduplicator 'recent' partition 4 on node 'node-2' did not answer"
    ));

    waits.update(&owner, None);
    let timed_out_after_checkpoint = waits.timeout(&progress);
    assert!(!format!("{timed_out_after_checkpoint:#}").contains("partition 4"));
}

#[test]
fn a_capture_timeout_retains_every_completed_phase_and_its_own_age() {
    let started = Instant::now();
    let mut progress = progress_at(started);
    progress.enter_at(
        CutPhase::ConfigurationRead,
        started + Duration::from_secs(1),
    );
    progress.enter_at(CutPhase::OpeningCounters, started + Duration::from_secs(3));
    progress.enter_at(CutPhase::Drain, started + Duration::from_secs(4));
    progress.enter_at(CutPhase::Capture, started + Duration::from_secs(7));

    let error = progress.timeout_at(started + Duration::from_secs(10));
    let BackupError::CaptureTimeout {
        domain,
        phase,
        elapsed,
        phase_elapsed,
        completed,
    } = &error
    else {
        panic!("a cut expiry is a typed capture timeout");
    };
    assert_eq!(domain.as_str(), "cut_measurement");
    assert_eq!(*phase, CutPhase::Capture);
    assert_eq!(*elapsed, Duration::from_secs(10));
    assert_eq!(*phase_elapsed, Duration::from_secs(3));
    assert_eq!(
        completed.phases,
        vec![
            PhaseTiming {
                phase: CutPhase::MutationLease,
                elapsed: Duration::from_secs(1)
            },
            PhaseTiming {
                phase: CutPhase::ConfigurationRead,
                elapsed: Duration::from_secs(2)
            },
            PhaseTiming {
                phase: CutPhase::OpeningCounters,
                elapsed: Duration::from_secs(1)
            },
            PhaseTiming {
                phase: CutPhase::Drain,
                elapsed: Duration::from_secs(3)
            },
        ]
    );
    assert_eq!(
        format!("{}", Report::new(error)),
        "timed out waiting to capture domain 'cut_measurement': phase=capture, elapsed=10s, \
         phase_elapsed=3s, completed=[mutation_lease=1s, configuration_read=2s, \
         opening_counters=1s, drain=3s]"
    );
}

#[test]
fn a_lease_timeout_has_no_completed_phase_and_keeps_its_typed_cause() {
    let started = Instant::now();
    let progress = progress_at(started);
    let cause = std::io::Error::from(std::io::ErrorKind::Interrupted);
    let report =
        Report::new(cause).change_context(progress.timeout_at(started + Duration::from_secs(5)));
    let BackupError::CaptureTimeout {
        phase,
        elapsed,
        phase_elapsed,
        completed,
        ..
    } = report.current_context()
    else {
        panic!("lease admission expiry carries the cut timeout");
    };
    assert_eq!(*phase, CutPhase::MutationLease);
    assert_eq!(*elapsed, Duration::from_secs(5));
    assert_eq!(*phase_elapsed, Duration::from_secs(5));
    assert!(completed.phases.is_empty());
    assert_eq!(
        report
            .downcast_ref::<std::io::Error>()
            .map(std::io::Error::kind),
        Some(std::io::ErrorKind::Interrupted)
    );
}

#[test]
fn a_drain_timeout_keeps_the_outstanding_work_report() {
    let mut progress = progress_at(Instant::now());
    progress.enter(CutPhase::Drain);
    let node = nervix_models::ClusterNodeName::parse("node-2").assured("the node name is valid");
    let holding = nervix_interconnect::backup::BackupDrainStatus {
        admitting_ingestors: 0,
        active_generators: 0,
        admitted_acks: 0,
        admitting_relays: 0,
        buffered_relay_batches: 0,
        node_work_items: 0,
        buffered_emitter_messages: 0,
        publishing_emitters: 1,
        parked_required_waits: 0,
        force_flush_obligations: 0,
    };
    let report = Report::new(DomainAlterError::BackupQuiesceTimeout {
        domain: progress.domain.clone(),
        outstanding: CutOutstanding {
            step: nervix_interconnect::backup::BackupCutDrainStep::Quiet,
            pending: Some(PendingPart {
                node: node.clone(),
                reading: PendingReading::Holds(holding.clone()),
            }),
        },
    });
    let report = progress.drain_failure(report);
    let BackupError::CaptureTimeout { phase, .. } = report.current_context() else {
        panic!("the drain's budget expiry is attributed to its phase");
    };
    assert_eq!(*phase, CutPhase::Drain);
    let Some(DomainAlterError::BackupQuiesceTimeout {
        domain,
        outstanding:
            CutOutstanding {
                pending:
                    Some(PendingPart {
                        node: pending,
                        reading: PendingReading::Holds(status),
                    }),
                ..
            },
    }) = report.downcast_ref::<DomainAlterError>()
    else {
        panic!("the typed drain report remains beneath the cut timeout");
    };
    assert_eq!(domain, &progress.domain);
    assert_eq!(pending, &node);
    assert_eq!(status, &holding);
    let rendered = format!("{report:#}");
    assert!(
        rendered.contains("node 'node-2' still held work"),
        "{rendered}"
    );
    assert!(rendered.contains("publishing_emitters=1"), "{rendered}");
}

#[test]
fn a_pause_failure_keeps_its_cause_and_failure_class() {
    let mut progress = progress_at(Instant::now());
    progress.enter(CutPhase::Drain);
    let report = Report::new(DomainAlterError::PauseDomain {
        domain: progress.domain.clone(),
    });
    let report = progress.drain_failure(report);
    let BackupError::CaptureDomain { domain, .. } = report.current_context() else {
        panic!("a refused pause remains a capture failure");
    };
    assert_eq!(domain, &progress.domain);
    let Some(DomainAlterError::PauseDomain { domain }) = report.downcast_ref::<DomainAlterError>()
    else {
        panic!("the typed pause cause remains available");
    };
    assert_eq!(domain, &progress.domain);
}

#[test]
fn a_pause_application_the_deadline_ended_is_the_cut_timeout_and_keeps_the_wait_it_ended() {
    let mut progress = progress_at(Instant::now());
    progress.enter(CutPhase::Drain);
    let wait = crate::runtime::ApplicationWait::Readiness { revision: 115 };
    let report = Report::new(crate::runtime::RuntimeError::ApplicationDeadline { wait })
        .change_context(DomainAlterError::BackupPauseTimeout {
            domain: progress.domain.clone(),
        });
    let report = progress.drain_failure(report);
    let BackupError::CaptureTimeout { phase, .. } = report.current_context() else {
        panic!("a pause application the cut's deadline ended is attributed to its drain phase");
    };
    assert_eq!(*phase, CutPhase::Drain);
    let Some(DomainAlterError::BackupPauseTimeout { domain }) =
        report.downcast_ref::<DomainAlterError>()
    else {
        panic!("the typed pause application report remains beneath the cut timeout");
    };
    assert_eq!(domain, &progress.domain);
    let Some(crate::runtime::RuntimeError::ApplicationDeadline { wait: ended }) =
        report.downcast_ref::<crate::runtime::RuntimeError>()
    else {
        panic!("the wait the deadline ended remains beneath the pause application");
    };
    assert_eq!(*ended, wait);
    assert!(
        format!("{report:#}").contains("every live node to ready runtime revision 115"),
        "the rendered refusal names the wait the deadline ended: {report:#}"
    );
}
