//! Tests of a live cut whose domain changes while its owner reads it.
//!
//! Layer: test harness.
//! - **Owns.** That a live cut answers with one attempt its domain held still for, and that it
//!   leaves nothing of an attempt a write overtook in staging.
//! - **Depends on.** A one-node service with a running domain, and the gate between an owner's
//!   schedule and the state it reads.
//! - **Must not know.** How an owner reads a state, or how the archive is assembled.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::backup::CapturedStateSectionKind;
use nervix_models::ModelName;
use nervix_recovery::Discarded as _;

use super::*;
use crate::{
    application::{
        subscription::SessionSubscriptions,
        test_fixtures::{
            TestService, build_test_service_with_fault_injection, named, test_command_request,
            test_execution_reference,
        },
    },
    fault_injection::BackupCutBoundary,
};

/// Runs `statement` in the default domain, as a client runs it.
async fn execute(service: &SessionServiceImpl, statement: &str) {
    let mut subscriptions = SessionSubscriptions::new();
    let result = service
        .test_command(
            test_command_request(statement, "default"),
            &mut subscriptions,
        )
        .await;
    assert!(result.succeeded(), "'{statement}' succeeds: {result:?}");
    subscriptions.stop_all().await;
}

/// The coordination every section staged on `service` belongs to, and the section's path.
fn staged(service: &SessionServiceImpl) -> Vec<(CoordinationIdentity, String)> {
    service
        .inner
        .captured_backup_sections
        .iter()
        .map(|stage| (stage.key().coordination.clone(), stage.key().path.clone()))
        .collect()
}

#[nervix_primitives::test]
async fn a_live_cut_is_taken_again_when_its_domain_changed_while_its_owner_read_it() {
    let faults = crate::FaultInjection::default();
    let TestService {
        service,
        registry,
        path,
    } = build_test_service_with_fault_injection(true, faults.clone()).await;
    let domain = DomainName::parse("default").assured("the fixture domain name is valid");
    for statement in [
        "CREATE SCHEMA event ( id I64 );",
        "CREATE RELAY kept SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;",
        "START;",
    ] {
        execute(&service, statement).await;
    }

    faults.pause_backup_cut_on(domain.clone(), BackupCutBoundary::OwnerCapture);
    let execution = test_execution_reference();
    let capture = service.capture_live_domain(&execution, &domain);
    let change = async {
        faults
            .wait_for_backup_cut_pause(&domain, BackupCutBoundary::OwnerCapture)
            .await;
        // The owner knows which state its schedule gives it and has read none of it.
        execute(
            &service,
            "CREATE RELAY added SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY \
             TIMESTAMP;",
        )
        .await;
        faults.release_backup_cut_pause(&domain, BackupCutBoundary::OwnerCapture);
    };
    let (captured, ()) = futures_util::future::join(capture, change).await;
    let captured = captured.assured("the domain held still for the second attempt");

    let [inventory] = captured.inventories.as_slice() else {
        panic!("one node owns the whole domain");
    };
    let mut described: Vec<&str> = inventory
        .sections
        .iter()
        .filter(|section| section.kind == CapturedStateSectionKind::MaterializedDescriptor)
        .map(|section| section.path.as_str())
        .collect();
    described.sort_unstable();
    assert_eq!(described.len(), 2, "{described:?}");
    assert!(described[0].contains("added"), "{described:?}");
    assert!(described[1].contains("kept"), "{described:?}");
    let scheduled = captured
        .configuration
        .schedule
        .domain(&domain)
        .assured("the captured domain has Models");
    let added = NodeRef::new(ModelKind::Relay, named::<ModelName>("added"));
    assert!(
        scheduled.schedule.nodes.get(&added).is_some(),
        "the configuration is the one the owner's state belongs to"
    );
    for (coordination, path) in staged(&service) {
        assert_eq!(
            coordination, inventory.coordination,
            "'{path}' stayed staged after the attempt it belongs to"
        );
    }

    service
        .release_captured_sections(&captured.inventories)
        .await;
    assert!(staged(&service).is_empty());
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}
