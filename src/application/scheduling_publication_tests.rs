//! Schedule-publication tests for captured planning inputs.
//!
//! Layer: test harness.
//!
//! - **Owns.** Regression coverage that publication uses the basis captured during preparation.
//! - **Depends on.** The scheduling control plane and the server test fixture.
//! - **Must not know.** Connector implementations or runtime execution details.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_client_wire::CommandRequest;
#[cfg(feature = "testing")]
use nervix_consensus::{ConsensusTestProbe, StorageBoundary};
use nervix_models::{DomainName, ScheduledDomain};
use nervix_recovery::Discarded as _;

#[cfg(feature = "testing")]
use super::super::test_fixtures::build_test_service_with_probe;
use super::super::{
    subscription::SessionSubscriptions,
    test_fixtures::{TestService, build_test_service, named, test_execution_reference},
};

#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn drain_reports_cordon_storage_failure_without_cordoning_the_node() {
    let probe = ConsensusTestProbe::default();
    let TestService {
        service,
        registry,
        path,
    } = build_test_service_with_probe(true, probe.clone()).await;
    let local_node = service.inner.consensus.local_node_id().clone();
    probe.storage_fault().fail_next(
        format!("cordon-node:{local_node}"),
        StorageBoundary::BeforeCommit,
    );

    let result = service.drain_node(local_node.clone(), None).await;
    assert!(!result.succeeded(), "{result:?}");
    assert!(result.message.contains("consensus storage"), "{result:?}");
    assert!(
        !service
            .inner
            .consensus
            .cordoned_node_ids()
            .await
            .contains(&local_node)
    );

    drop(service);
    drop(registry);
    let _ = std::fs::remove_dir_all(path);
}

#[nervix_primitives::test]
async fn schedule_publication_keeps_the_basis_it_prepared() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let domain = DomainName::parse("default").assured("the test domain name is valid");
    let inputs = service
        .inner
        .consensus
        .domain_planning_inputs(&domain)
        .await;
    service
        .inner
        .consensus
        .change_domain_schedule(
            inputs.placement_change(Some(&ScheduledDomain::new(domain.clone(), [], Vec::new()))),
            None,
        )
        .await
        .assured("the single-node test consensus accepts the initial schedule");

    let inputs = service
        .inner
        .consensus
        .domain_planning_inputs(&domain)
        .await;
    let prepared = service
        .prepare_domain_schedule(inputs, None)
        .await
        .assured("the empty graph has no unresolved topology");
    assert!(prepared.inputs.schedule().is_some());
    assert!(prepared.schedule.is_none());

    let relocations = service
        .publish_domain_schedule(&domain, None, None)
        .await
        .assured("the unchanged captured basis permits schedule publication");
    assert_eq!(relocations, 0);
    assert!(
        service
            .inner
            .consensus
            .current_schedule()
            .await
            .domain(&domain)
            .is_none()
    );

    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}

#[nervix_primitives::test]
async fn drain_reports_when_its_captured_eligibility_has_no_replacement() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();

    for command in [
        "CREATE SCHEMA event ( id I64 );",
        "CREATE RELAY events SCHEMA event UNPARAMETRIZED;",
    ] {
        let result = service
            .test_command(
                CommandRequest {
                    query: command.to_string(),
                    domain: Some(named("default")),
                    execution_reference: test_execution_reference(),
                    expected_transaction_position: None,
                    expected_preview: None,
                },
                &mut subscriptions,
            )
            .await;
        assert!(
            result.succeeded(),
            "test graph command must succeed: {command}: {}",
            result.message
        );
    }

    let local_node = service.inner.consensus.local_node_id().clone();
    let result = service.drain_node(local_node, None).await;
    assert!(!result.succeeded());
    assert!(
        result
            .message
            .contains("no live schedulable raft voters remain")
    );

    subscriptions.stop_all().await;
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}
