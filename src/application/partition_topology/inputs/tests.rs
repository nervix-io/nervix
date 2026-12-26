//! Tests of which changes of the committed inputs allow another try, and which do not.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of what a publication depends on in a committed schedule, and of the inputs
//!   this node reads for it.
//! - **Depends on.** The comparison under test, schedule fixtures and the server test fixture.
//! - **Must not know.** How a try is made, or how its failure is judged.

use std::collections::BTreeMap;

use futures_util::FutureExt as _;
use nervix_client_wire::CommandRequest;
use nervix_models::{
    CommandExecutionReference, EntityLabels, LabelAssignment, LabelKey, ModelKind, NodeUnitRef,
    OwnershipStateRecoveryOutcome, ParametrizerPartitionEpoch, PartitionEpochNumber,
    ResolvedParametrizerPartitions, WasmStateResetReason, WasmStateResetScope,
};

use super::*;
use crate::application::{
    subscription::SessionSubscriptions,
    test_fixtures::{
        TestService, build_test_service, named, node_named, placement_group, placement_member,
        scheduled_node, test_execution_reference,
    },
};

/// A domain of one ingestor and one WASM processor, each with its one unit on `node-1`.
fn committed() -> ScheduledDomain {
    ScheduledDomain::new(
        named("default"),
        [
            scheduled_node("reader", ModelKind::Ingestor),
            scheduled_node("guest", ModelKind::WasmProcessor),
        ],
        Vec::new(),
    )
}

/// The committed domain after `change`.
fn changed(change: impl FnOnce(&mut ScheduledDomain)) -> ScheduledDomain {
    let mut scheduled = committed();
    change(&mut scheduled);
    scheduled
}

/// The one instance the ingestor declares.
fn reader_unit() -> NodeUnitRef {
    NodeUnitRef::new(
        placement_member("reader", ModelKind::Ingestor),
        Unit::FIRST_INSTANCE,
    )
}

fn unit_of<'a>(scheduled: &'a mut ScheduledDomain, unit: &NodeUnitRef) -> &'a mut ScheduledUnit {
    scheduled
        .placement
        .unit_mut(unit)
        .expect("the fixture places this unit")
}

#[test]
fn a_change_of_what_a_publication_plans_or_hands_over_decides_otherwise() {
    let changes: BTreeMap<&str, ScheduledDomain> = BTreeMap::from([
        (
            "another definition",
            changed(|scheduled| {
                let reader = scheduled
                    .schedule
                    .nodes
                    .get_mut(&placement_member("reader", ModelKind::Ingestor))
                    .expect("the fixture schedules the ingestor");
                reader.schema_fingerprint = nervix_models::SchemaFingerprint::from_digest([2; 32]);
            }),
        ),
        (
            "another node of the graph",
            changed(|scheduled| {
                *scheduled = ScheduledDomain::new(
                    named("default"),
                    [scheduled_node("reader", ModelKind::Ingestor)],
                    Vec::new(),
                );
            }),
        ),
        (
            "another colocation",
            changed(|scheduled| {
                let member = placement_member("reader", ModelKind::Ingestor);
                scheduled
                    .schedule
                    .placement_groups
                    .push(placement_group(vec![member]));
            }),
        ),
        (
            "another epoch",
            changed(|scheduled| {
                scheduled.schedule.partition_epochs.insert(
                    named("by_region"),
                    ParametrizerPartitionEpoch {
                        number: PartitionEpochNumber::FIRST,
                        partitions: ResolvedParametrizerPartitions::ONE,
                        transition: None,
                    },
                );
            }),
        ),
        (
            "another owner",
            changed(|scheduled| {
                unit_of(scheduled, &reader_unit()).primary_node = Some(node_named("node-2"));
            }),
        ),
        (
            "another replica",
            changed(|scheduled| {
                unit_of(scheduled, &reader_unit())
                    .assigned_nodes
                    .push(node_named("node-2"));
            }),
        ),
        (
            "a move under way",
            changed(|scheduled| {
                unit_of(scheduled, &reader_unit()).ownership_transition =
                    Some(OwnershipTransition {
                        id: "a move".to_string(),
                        source: node_named("node-2"),
                        destination: node_named("node-1"),
                        state_recovery: OwnershipStateRecoveryOutcome::Complete,
                        resets: Vec::new(),
                    });
            }),
        ),
    ]);
    for (case, changed) in &changes {
        assert!(
            !schedules_decide_alike(Some(&committed()), Some(changed)),
            "{case}"
        );
        assert!(
            !schedules_decide_alike(Some(changed), Some(&committed())),
            "{case}, the other way round"
        );
        assert!(
            schedules_decide_alike(Some(changed), Some(&changed.clone())),
            "{case}, compared with itself"
        );
    }
    assert!(!schedules_decide_alike(None, Some(&committed())));
    assert!(!schedules_decide_alike(Some(&committed()), None));
    assert!(schedules_decide_alike(None, None));
}

/// A guest whose state is reset keeps its unit where it is. Its host commits the reset, and the
/// flush that a try asks for can make the guest ask for one: were it a change, each try would allow
/// the next.
#[test]
fn a_guest_that_resets_its_state_changes_no_decision() {
    let guest = placement_member("guest", ModelKind::WasmProcessor);
    let request =
        CommandExecutionReference::parse("reset-the-guest").expect("the reset reference is valid");
    let publishing = changed(|scheduled| {
        let placed = scheduled
            .placement
            .of_mut(&guest)
            .expect("the fixture places the guest");
        assert!(placed.begin_wasm_state_reset(
            request.clone(),
            WasmStateResetScope::Unparametrized,
            WasmStateResetReason::Operator,
            None,
        ));
    });
    let mut ready = publishing.clone();
    let placed = ready
        .placement
        .of_mut(&guest)
        .expect("the fixture places the guest");
    assert!(placed.complete_wasm_state_reset(&request));

    assert_ne!(publishing, committed());
    assert_ne!(ready, publishing);
    assert!(schedules_decide_alike(
        Some(&committed()),
        Some(&publishing)
    ));
    assert!(schedules_decide_alike(Some(&publishing), Some(&ready)));
}

#[test]
fn labels_change_no_decision() {
    let labelled = changed(|scheduled| {
        let reader = scheduled
            .schedule
            .nodes
            .get_mut(&placement_member("reader", ModelKind::Ingestor))
            .expect("the fixture schedules the ingestor");
        let team = LabelAssignment {
            key: LabelKey::try_from("team".to_string()).expect("the label key is valid"),
            value: "payments".to_string(),
        };
        *reader.config.labels_mut() =
            EntityLabels::try_from(vec![team]).expect("one key is given once");
    });

    assert_ne!(labelled, committed());
    assert!(schedules_decide_alike(Some(&committed()), Some(&labelled)));
}

/// An operator who finds a publication refused raises the deadline, and that must start a try. A
/// resource that changes meanwhile must not.
#[nervix_primitives::test]
async fn a_cluster_parameter_decides_and_a_resource_does_not() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let domain: DomainName = named("default");
    let mut subscriptions = SessionSubscriptions::new();
    let first = ClusterInputs::read(&service, &domain)
        .await
        .expect("the only node of the cluster leads it");

    for (command, decides_as_before) in [
        ("CREATE RESOURCE tls_bundle;", true),
        ("ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 41s;", false),
    ] {
        let result = service
            .test_command(
                CommandRequest {
                    query: command.to_string(),
                    domain: Some(domain.clone()),
                    execution_reference: test_execution_reference(),
                    expected_transaction_position: None,
                    expected_preview: None,
                },
                &mut subscriptions,
            )
            .await;
        assert!(result.succeeded(), "{command}: {result:?}");
        let read = ClusterInputs::read(&service, &domain)
            .await
            .expect("the only node of the cluster leads it");
        assert_eq!(read.decide_as(&first), decides_as_before, "{command}");
    }

    drop(service);
    drop(registry);
    let _ = std::fs::remove_dir_all(path);
}

/// No plan counts on a node that runs no graph, so a publication refused with that node can succeed
/// without it. No commit and no probe tells the leader about it, only the progress a node reports.
#[nervix_primitives::test]
async fn a_node_that_runs_no_graph_is_announced_as_a_changed_input() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let mut changes = ClusterInputChanges::subscribe(&service).await;
    changes.mark_seen();
    assert_eq!(changes.changed().now_or_never(), None);

    service.inner.application_progress.refuse_graphs(7);
    assert_eq!(changes.changed().now_or_never(), Some(()));

    changes.mark_seen();
    assert_eq!(
        changes.changed().now_or_never(),
        None,
        "a change that was marked seen is not announced again"
    );

    drop(changes);
    drop(service);
    drop(registry);
    let _ = std::fs::remove_dir_all(path);
}
