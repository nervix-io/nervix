//! Layer: test harness.
//! Owns: focused verification of runtime state persistence and replication.
//! May depend on: runtime internals and test-only storage fixtures.
//! Must not know: production control-plane orchestration or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use ahash::HashMap;
use fjall::Database;
use nervix_interconnect::{
    ActivateOwnershipHandoffStateRequest, EntityGatePurpose, PrepareOwnershipHandoffStateRequest,
};
use nervix_models::{
    ClusterNodeIncarnation, ClusterNodeName, ClusterSchedule, CoordinationIdentity, CreateRelay,
    CreateSchema, DomainNodeRef, DomainStatus, MaterializedRelayState, ModelKind, ModelName,
    NodeRef, NodeSchedule, NodeUnitRef, OwnershipStateRecoveryOutcome, OwnershipStateReset,
    OwnershipStateResetCause, OwnershipTransition, ParseAsType, RelayName, RelayParametrization,
    ResolvedParametrization, ScheduledDomain, SchemaField, SchemaFingerprint, SchemaName,
    SettingDefinition as _, Timestamp,
};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc, watch,
    },
    time::timeout,
};
use nonzero_ext::nonzero;
use tempfile::tempdir;

use super::*;
use crate::{
    metrics::RuntimeMetrics,
    runtime::{
        RestoreStagingMaxBytes,
        branch_checkpoint_catalog::{CatalogedCheckpoint, CheckpointListing},
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

struct EmptyRelayHandoffFixture {
    domain: DomainName,
    source: ClusterNodeName,
    destination: ClusterNodeName,
    entity: NodeRef,
    base_schedule: ScheduledDomain,
    target_schedule: ScheduledDomain,
    base_schedule_fingerprint: [u8; 32],
    target_schedule_fingerprint: [u8; 32],
    operation_id: String,
}

impl EmptyRelayHandoffFixture {
    fn new(operation_id: &str) -> Self {
        let domain = domain("default");
        let source = named::<ClusterNodeName>("node-1");
        let destination = named::<ClusterNodeName>("node-2");
        let identifier = named::<ModelName>("moving_relay");
        let entity = NodeRef::new(ModelKind::Relay, identifier.clone());
        let schema = SchemaName::from(&identifier);
        let schema_node = NodeSchedule::new(
            nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: schema.clone(),
                fields: Vec::new(),
            }),
            SchemaFingerprint::from_digest([1; 32]),
        );
        let relay = NodeSchedule::new(
            nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                name: RelayName::from(&identifier),
                schema,
                buffer: nonzero!(4usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            }),
            SchemaFingerprint::from_digest([1; 32]),
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
        .placed_on(Some(source.clone()), vec![source.clone()]);
        let base_schedule = ScheduledDomain::new(
            domain.clone(),
            vec![schema_node.clone(), relay.clone()],
            Vec::new(),
        );
        let mut moved = relay.placed_on(Some(destination.clone()), vec![destination.clone()]);
        moved.placement.single_unit_mut().ownership_transition = Some(OwnershipTransition {
            id: operation_id.to_string(),
            source: source.clone(),
            destination: destination.clone(),
            state_recovery: OwnershipStateRecoveryOutcome::Complete,
            resets: Vec::new(),
        });
        let target_schedule =
            ScheduledDomain::new(domain.clone(), vec![schema_node, moved], Vec::new());
        let base_schedule_fingerprint = single_unit_base(&base_schedule, &entity);
        let target_schedule_fingerprint = single_unit_target(&target_schedule, &entity);
        Self {
            domain,
            source,
            destination,
            entity,
            base_schedule,
            target_schedule,
            base_schedule_fingerprint,
            target_schedule_fingerprint,
            operation_id: operation_id.to_string(),
        }
    }

    async fn rebuild_destination(&self, runtime: &Runtime, schedule: ScheduledDomain) {
        let mut domain_state = unpaced_domain_state(self.domain.as_str());
        domain_state.status = DomainStatus::Stopped;
        runtime.sync_domains(&BTreeMap::from([(self.domain.clone(), domain_state)]));
        runtime
            .rebuild_domain_from_schedule(&self.destination, &self.domain, Some(schedule), false)
            .await
            .expect("handoff test schedule should build on the destination");
    }

    /// Engages the moved relay's ownership-handoff gate for `coordination` and waits until it is
    /// drained, as the coordinator does on every participant before it prepares the move.
    async fn engage_gate(&self, runtime: &Runtime, coordination: &CoordinationIdentity) {
        runtime
            .engage_entity_gate_operation(
                coordination,
                &self.domain,
                &[],
                &nervix_models::EntityGateTargets::Entities(
                    (std::slice::from_ref(&self.entity)).to_vec(),
                ),
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: nervix_primitives::time::Instant::now() + Duration::from_secs(30),
                    reason: "prepare ownership handoff test fixture",
                },
            )
            .await
            .expect("ownership handoff gate should engage");
        assert!(
            runtime
                .entity_gate_operation_drain_status(
                    coordination,
                    &self.domain,
                    &[],
                    &nervix_models::EntityGateTargets::Entities(
                        (std::slice::from_ref(&self.entity)).to_vec()
                    ),
                    EntityGatePurpose::OwnershipHandoff,
                )
                .expect("the empty relay should publish its capture freeze after draining")
                .is_drained()
        );
    }

    async fn prepare(
        &self,
        runtime: &Runtime,
        coordination: CoordinationIdentity,
        source_incarnation: ClusterNodeIncarnation,
        destination_incarnation: ClusterNodeIncarnation,
    ) {
        self.engage_gate(runtime, &coordination).await;
        runtime
            .prepare_ownership_handoff_state(PrepareOwnershipHandoffStateRequest {
                coordination,
                operation_id: self.operation_id.clone(),
                source: self.source.clone(),
                destination: self.destination.clone(),
                source_incarnation,
                destination_incarnation,
                domain: self.domain.clone(),
                unit: nervix_models::Unit::SINGLE,
                entity: self.entity.clone(),
                base_schedule_fingerprint: self.base_schedule_fingerprint,
                target_schedule_fingerprint: self.target_schedule_fingerprint,
                input: nervix_interconnect::OwnershipHandoffInput::Unit(Vec::new()),
            })
            .await
            .expect("ownership handoff preparation should persist");
    }
}

/// `prepared`, written to `store` as the held copy of `placement` a stored preparation references.
fn held(
    store: &RuntimeStateStore,
    placement: &RuntimeStatePlacement,
    prepared: &PersistedRuntimeStateEntry,
) -> HeldCopy {
    store
        .held_copy_of(placement, prepared)
        .expect("the prepared copy should be written")
}

#[nervix_primitives::test]
async fn restarted_destination_reclaims_an_uncommitted_handoff_preparation() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let abandoned = EmptyRelayHandoffFixture::new("abandoned-operation");
    let source_incarnation = ClusterNodeIncarnation::new(31);
    {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should open");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("runtime should open persisted state");
        let destination_incarnation =
            attach_loopback_cluster(&runtime, &abandoned.destination).await;
        abandoned
            .rebuild_destination(&runtime, abandoned.base_schedule.clone())
            .await;
        abandoned
            .prepare(
                &runtime,
                CoordinationIdentity::new(named("coordinator-a"), 11, 1),
                source_incarnation,
                destination_incarnation,
            )
            .await;
    }

    let db = Database::builder(dir.path())
        .open()
        .expect("database should reopen after destination restart");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("restarted runtime should restore persisted state");
    let replacement = EmptyRelayHandoffFixture::new("replacement-operation");
    let destination_incarnation = attach_loopback_cluster(&runtime, &replacement.destination).await;
    replacement
        .rebuild_destination(&runtime, replacement.base_schedule.clone())
        .await;
    let coordination = CoordinationIdentity::new(named("coordinator-b"), 12, 1);
    replacement
        .prepare(
            &runtime,
            coordination.clone(),
            source_incarnation,
            destination_incarnation,
        )
        .await;

    let prepared = runtime
        .inner
        .prepared_runtime_state_handoffs
        .get(&DomainNodeUnitRef::single(
            replacement.entity.in_domain(&replacement.domain),
        ))
        .expect("replacement preparation should be cached");
    assert_eq!(prepared.coordination, coordination);
    assert_eq!(prepared.operation_id, replacement.operation_id);
    let persisted = runtime
        .inner
        .state_store
        .as_ref()
        .expect("runtime should own a state store")
        .handoff_preparations()
        .expect("preparations should remain readable");
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].operation_id, replacement.operation_id);
}

#[nervix_primitives::test]
async fn surviving_authority_reconciles_a_dead_coordinators_preparation() {
    let fixture = EmptyRelayHandoffFixture::new("abandoned-operation");
    let runtime = Runtime::new();
    let source_incarnation = ClusterNodeIncarnation::new(31);
    let destination_incarnation = attach_loopback_cluster(&runtime, &fixture.destination).await;
    fixture
        .rebuild_destination(&runtime, fixture.base_schedule.clone())
        .await;
    let abandoned_coordination = CoordinationIdentity::new(named("coordinator-a"), 11, 1);
    fixture
        .prepare(
            &runtime,
            abandoned_coordination.clone(),
            source_incarnation,
            destination_incarnation,
        )
        .await;
    runtime
        .release_entity_gate_operation(&abandoned_coordination, &fixture.domain)
        .await
        .expect("the abandoned gate should release");
    assert!(
        runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&DomainNodeUnitRef::single(
                fixture.entity.in_domain(&fixture.domain)
            )),
        "gate release alone is not durable preparation cleanup"
    );

    let surviving_authority = CoordinationIdentity::new(named("coordinator-b"), 12, 1);
    let schedule = ClusterSchedule::from_iter([fixture.base_schedule.clone()]);
    let revision_plan = PlannedClusterRevision::of(&schedule)
        .assured("the handoff fixture has a complete cluster revision");
    assert_eq!(
        runtime
            .reconcile_prepared_ownership_handoffs(&surviving_authority, &revision_plan)
            .expect("the surviving authority should reconcile the abandoned operation"),
        1
    );
    assert_eq!(
        runtime
            .reconcile_prepared_ownership_handoffs(&surviving_authority, &revision_plan)
            .expect("duplicate reconciliation should be idempotent"),
        0
    );

    let replacement = EmptyRelayHandoffFixture::new("replacement-operation");
    let replacement_coordination = CoordinationIdentity::new(named("coordinator-b"), 12, 2);
    replacement
        .prepare(
            &runtime,
            replacement_coordination.clone(),
            source_incarnation,
            destination_incarnation,
        )
        .await;
    runtime
        .discard_prepared_ownership_handoff_state(
            &abandoned_coordination,
            &fixture.operation_id,
            &fixture.domain,
            &fixture.entity,
            nervix_models::Unit::SINGLE,
        )
        .expect("a reordered stale discard should remain idempotent");
    let prepared = runtime
        .inner
        .prepared_runtime_state_handoffs
        .get(&DomainNodeUnitRef::single(
            fixture.entity.in_domain(&fixture.domain),
        ))
        .expect("the replacement preparation should remain cached");
    assert_eq!(prepared.coordination, replacement_coordination);
    assert_eq!(prepared.operation_id, replacement.operation_id);
}

#[nervix_primitives::test]
async fn committed_preparation_survives_coordinator_failure_and_destination_restart() {
    let fixture = EmptyRelayHandoffFixture::new("committed-operation");
    let dir = tempdir().expect("temporary runtime state directory should open");
    let coordination = CoordinationIdentity::new(named("coordinator-a"), 11, 1);
    let source_incarnation = ClusterNodeIncarnation::new(31);
    let prepared_destination_incarnation = {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should open");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("runtime should open persisted state");
        let destination_incarnation = attach_loopback_cluster(&runtime, &fixture.destination).await;
        fixture
            .rebuild_destination(&runtime, fixture.base_schedule.clone())
            .await;
        fixture
            .prepare(
                &runtime,
                coordination.clone(),
                source_incarnation,
                destination_incarnation,
            )
            .await;
        destination_incarnation
    };

    let db = Database::builder(dir.path())
        .open()
        .expect("database should reopen after destination restart");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("restarted runtime should restore persisted state");
    let restarted_destination_incarnation =
        attach_loopback_cluster(&runtime, &fixture.destination).await;
    assert_ne!(
        restarted_destination_incarnation,
        prepared_destination_incarnation
    );
    let committed_schedule = ClusterSchedule::from_iter([fixture.target_schedule.clone()]);
    let committed_revision = PlannedClusterRevision::of(&committed_schedule)
        .assured("the committed handoff fixture has a complete cluster revision");
    let surviving_authority = CoordinationIdentity::new(named("coordinator-b"), 12, 1);
    assert_eq!(
        runtime
            .reconcile_prepared_ownership_handoffs(&surviving_authority, &committed_revision)
            .expect("committed preparation should survive reconciliation"),
        0
    );
    assert!(runtime.inner.prepared_runtime_state_handoffs.contains_key(
        &DomainNodeUnitRef::single(fixture.entity.in_domain(&fixture.domain))
    ));

    let mut domain_state = unpaced_domain_state(fixture.domain.as_str());
    domain_state.status = DomainStatus::Stopped;
    runtime.sync_domains(&BTreeMap::from([(fixture.domain.clone(), domain_state)]));
    runtime
        .rebuild_domain_from_schedule(
            &fixture.destination,
            &fixture.domain,
            Some(fixture.target_schedule.clone()),
            false,
        )
        .await
        .expect("the committed restored preparation should activate");
    assert!(!runtime.inner.prepared_runtime_state_handoffs.contains_key(
        &DomainNodeUnitRef::single(fixture.entity.in_domain(&fixture.domain))
    ));
    runtime
        .wait_for_ownership_handoff_activation(&ActivateOwnershipHandoffStateRequest {
            coordination: coordination.clone(),
            operation_id: fixture.operation_id.clone(),
            source: fixture.source.clone(),
            destination: fixture.destination.clone(),
            source_incarnation,
            destination_incarnation: prepared_destination_incarnation,
            domain: fixture.domain.clone(),
            unit: nervix_models::Unit::SINGLE,
            entity: fixture.entity.clone(),
            base_schedule_fingerprint: fixture.base_schedule_fingerprint,
            target_schedule_fingerprint: fixture.target_schedule_fingerprint,
            activation_budget: Duration::from_secs(1),
        })
        .await
        .expect("duplicate activation should be idempotent");
    assert_eq!(
        runtime
            .reconcile_prepared_ownership_handoffs(&surviving_authority, &committed_revision)
            .expect("reconciliation reordered after activation should be idempotent"),
        0
    );
    let activated = runtime
        .inner
        .activated_runtime_state_handoffs
        .get(&DomainNodeUnitRef::single(
            fixture.entity.in_domain(&fixture.domain),
        ))
        .expect("committed handoff should be activated after restart");
    assert_eq!(activated.coordination, coordination);
    assert_eq!(activated.operation_id, fixture.operation_id);
    let persisted = runtime
        .inner
        .state_store
        .as_ref()
        .expect("runtime should own a state store")
        .handoff_activation(
            &coordination,
            &fixture.operation_id,
            &fixture.domain,
            fixture.entity.kind,
            &fixture.entity.identifier,
            nervix_models::Unit::SINGLE,
        )
        .expect("activation should remain readable")
        .expect("activation should be durable");
    assert_eq!(persisted.destination, fixture.destination);
}

#[path = "handoff_activation_tests.rs"]
mod handoff_activation_tests;

#[path = "handoff_reconciliation_tests.rs"]
mod handoff_reconciliation_tests;

#[nervix_primitives::test]
async fn stopped_wasm_ownership_recovery_preserves_the_complete_checkpoint_inventory() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let domain = domain("stopped_guest");
    let source = named::<ClusterNodeName>("node-1");
    let destination = named::<ClusterNodeName>("node-2");
    let destination_incarnation = attach_loopback_cluster(&runtime, &destination).await;
    let mut state = unpaced_domain_state(domain.as_str());
    state.status = DomainStatus::Stopped;
    runtime.sync_domains(&BTreeMap::from([(domain.clone(), state)]));
    let mut nodes = vec![NodeSchedule::new(
        nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named("counted_event"),
            fields: Vec::new(),
        }),
        unchanged_schema_fingerprint(),
    )];
    for name in ["counted_input", "counted_output"] {
        nodes.push(
            NodeSchedule::new(
                nervix_models::Model::Relay(CreateRelay {
                    labels: Default::default(),
                    name: named(name),
                    schema: named("counted_event"),
                    buffer: nonzero!(4usize),
                    parametrization: RelayParametrization::unparametrized(),
                    materialized_state: None,
                }),
                unchanged_schema_fingerprint(),
            )
            .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized())),
        );
    }
    let processor = wasm_processor_node()
        .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
        .placed_on(
            Some(source.clone()),
            vec![source.clone(), destination.clone()],
        );
    let entity = processor.identity();
    nodes.push(processor);
    let schedule = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
    let base_schedule_fingerprint = single_unit_forced_recovery_base(&schedule, &entity);
    let target_schedule_fingerprint = single_unit_target(&schedule, &entity);
    runtime
        .rebuild_domain_from_schedule(&destination, &domain, Some(schedule), false)
        .await
        .expect("a stopped WASM domain should install its passive revision");
    let entries = [BranchSnapshotEntry {
        key: None,
        last_ingestion: Timestamp::from_unix_nanos(42),
        incarnation: 7,
    }];
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("runtime should own state storage");
    let mut checkpoints = Vec::new();
    for (kind, payload) in [
        (
            RuntimeStateKind::BranchLru,
            encode_branch_lru_snapshot(&entries, None)
                .expect("the complete lifecycle should encode"),
        ),
        (
            RuntimeStateKind::WasmProcessor,
            b"durable guest save".to_vec(),
        ),
    ] {
        let placement = runtime
            .state_placement(&domain, kind, entity.kind, &entity.identifier, None)
            .expect("the installed revision should publish the state identity");
        let checkpoint = PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 9,
            payload,
        };
        store
            .persist_latest_snapshot(&placement, checkpoint.lsm, &checkpoint.payload)
            .expect("the replica's checkpoint should persist");
        checkpoints.push((placement, checkpoint));
    }
    let metrics = runtime
        .state_placement(
            &domain,
            RuntimeStateKind::BranchAggregated,
            entity.kind,
            &entity.identifier,
            None,
        )
        .expect("the processor metrics should have a placement");
    let checkpoint = runtime
        .empty_ownership_handoff_snapshot(&metrics)
        .expect("the complete metrics checkpoint should encode");
    store
        .persist_latest_snapshot(&metrics, checkpoint.lsm, &checkpoint.payload)
        .expect("the replica's metrics should persist");
    checkpoints.push((metrics, checkpoint));
    let result = runtime
        .prepare_forced_ownership_recovery(
            nervix_interconnect::PrepareForcedOwnershipRecoveryRequest {
                round: nervix_interconnect::ForcedOwnershipRecoveryRound {
                    leader_term: 1,
                    coordination: CoordinationIdentity::new(source.clone(), 1, 1),
                },
                recovery_budget: nervix_models::ClusterParameterDuration::try_from(
                    nervix_models::ClusterParameterValues::default().forced_recovery_budget(),
                )
                .expect("the declared recovery default fits the transport value"),
                operation_id: "stopped-wasm-recovery".to_string(),
                source,
                destination,
                destination_incarnation,
                domain: domain.clone(),
                unit: nervix_models::Unit::SINGLE,
                entity: entity.clone(),
                base_schedule_fingerprint,
                target_schedule_fingerprint,
            },
            Instant::now() + Duration::from_secs(10),
        )
        .await
        .expect("passive recovery should preserve saves without executing a guest");
    assert_eq!(
        result.state_recovery,
        OwnershipStateRecoveryOutcome::Unverified
    );
    assert!(result.resets.is_empty());
    let prepared = runtime
        .inner
        .prepared_forced_runtime_state_recoveries
        .get(&DomainNodeUnitRef::single(entity.in_domain(&domain)))
        .expect("the complete recovery should be retained");
    assert_eq!(prepared.checkpoints.len(), checkpoints.len());
    for (placement, checkpoint) in checkpoints {
        let (_, retained) = prepared
            .checkpoints
            .iter()
            .find(|(retained, _)| retained == &placement)
            .expect("every state component should be retained");
        assert_eq!(retained.lsm(), checkpoint.lsm);
        assert_eq!(
            retained.metadata().digest,
            *blake3::hash(&checkpoint.payload).as_bytes(),
            "the retained copy holds the checkpoint's exact bytes"
        );
    }
    assert!(matches!(
        runtime
            .inner
            .executions
            .get(&domain)
            .expect("the passive revision should remain")
            .domain_clock
            .snapshot()
            .expect_err("recovery must leave the stopped clock unreadable")
            .current_context(),
        DomainClockAccessError::Stopped { .. }
    ));
}

#[nervix_primitives::test]
async fn forced_recovery_completion_survives_runtime_restart_and_schedule_rebuild() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let domain = domain("default");
    let identifier = named::<ModelName>("latest_orders");
    let source = named::<ClusterNodeName>("node-1");
    let destination = named::<ClusterNodeName>("node-2");
    let operation_id = "forced-recovery";
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain.clone(),
        state: RuntimeState::MaterializedRelay {
            schema: SchemaFingerprint::from_digest([7; 32]),
        },
        kind: ModelKind::Relay,
        identifier: identifier.clone(),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let payload = empty_sealed_container().expect("empty materialized state should seal");
    let prepared = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 5,
        payload: payload.clone(),
    };
    let schema = SchemaName::from(&identifier);
    let schema_node = NodeSchedule::new(
        nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: schema.clone(),
            fields: vec![SchemaField {
                name: named("order_id"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            }],
        }),
        SchemaFingerprint::from_digest([1; 32]),
    );
    let mut scheduled = NodeSchedule::new(
        nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            name: RelayName::from(&identifier),
            schema,
            buffer: nonzero!(4usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: Some(MaterializedRelayState::LastByTimestamp),
        }),
        SchemaFingerprint::from_digest([7; 32]),
    )
    .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
    .placed_on(Some(destination.clone()), vec![destination.clone()]);
    scheduled.placement.single_unit_mut().ownership_transition = Some(OwnershipTransition {
        id: operation_id.to_string(),
        source: source.clone(),
        destination: destination.clone(),
        state_recovery: OwnershipStateRecoveryOutcome::Unverified,
        resets: Vec::new(),
    });
    let initial_schedule = ScheduledDomain::new(
        domain.clone(),
        vec![schema_node.clone(), scheduled.clone()],
        Vec::new(),
    );
    let initial_fingerprint = single_unit_target(&initial_schedule, &scheduled.identity());
    let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, identifier.clone());

    {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should open");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("runtime should open persisted state");
        let destination_incarnation = attach_loopback_cluster(&runtime, &destination).await;
        let mut domain_state = unpaced_domain_state(domain.as_str());
        domain_state.status = DomainStatus::Stopped;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), domain_state)]));
        let recovery = ForcedRuntimeStateRecoveryTransition {
            operation_id,
            source: &source,
            destination: &destination,
            destination_incarnation,
            entity: &entity,
            unit: nervix_models::Unit::SINGLE,
            target_schedule_fingerprint: initial_fingerprint,
        };
        let store = runtime
            .inner
            .state_store
            .as_ref()
            .expect("runtime should own a state store");
        store
            .persist_forced_recovery_preparation(
                &recovery,
                &[(placement.clone(), held(store, &placement, &prepared))],
            )
            .expect("forced recovery preparation should persist");
        runtime
            .rebuild_domain_from_schedule(
                &destination,
                &domain,
                Some(initial_schedule.clone()),
                false,
            )
            .await
            .expect("the initial forced-recovery schedule should build");
        store
            .persist_latest_snapshot(&placement, 6, &payload)
            .expect("new owner checkpoint should persist");
    }

    {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should reopen after the owner restart");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("restarted runtime should open persisted state");
        attach_loopback_cluster(&runtime, &destination).await;
        let mut domain_state = unpaced_domain_state(domain.as_str());
        domain_state.status = DomainStatus::Stopped;
        runtime.sync_domains(&BTreeMap::from([(domain.clone(), domain_state)]));
        let unrelated_schema = NodeSchedule::new(
            nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: named("unrelated_event"),
                fields: vec![SchemaField {
                    name: named("event_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            }),
            SchemaFingerprint::from_digest([1; 32]),
        );
        let nervix_models::Model::Relay(relay) = scheduled.node.config.as_mut() else {
            unreachable!("the recovered node is a relay");
        };
        relay.buffer = nonzero!(8usize);
        let rebuilt_schedule = ScheduledDomain::new(
            domain.clone(),
            vec![schema_node, scheduled, unrelated_schema],
            Vec::new(),
        );
        assert_ne!(
            initial_fingerprint,
            single_unit_target(&rebuilt_schedule, &entity.node),
            "a node defined otherwise is another target"
        );
        runtime
            .rebuild_domain_from_schedule(
                &destination,
                &domain,
                Some(rebuilt_schedule.clone()),
                false,
            )
            .await
            .expect("retained recovery should survive the owner restart and domain rebuild");
        runtime
            .rebuild_domain_from_schedule(&destination, &domain, Some(rebuilt_schedule), false)
            .await
            .expect("retained recovery should survive another schedule rebuild");

        let current = runtime
            .inner
            .state_store
            .as_ref()
            .expect("runtime should own a state store")
            .latest_snapshot(&placement)
            .expect("checkpoint should load")
            .expect("new owner checkpoint should remain");
        assert_eq!(current.lsm, 6);
    }
}

#[nervix_primitives::test]
async fn forced_recovery_reopens_a_stateless_relay_after_destination_restart() {
    let fixture = EmptyRelayHandoffFixture::new("recover-stateless-relay");
    let mut schedule = fixture.target_schedule.clone();
    schedule
        .placement
        .of_mut(&fixture.entity)
        .expect("the target schedule includes the moved relay")
        .single_unit_mut()
        .ownership_transition
        .as_mut()
        .expect("the relay has a committed owner change")
        .state_recovery = OwnershipStateRecoveryOutcome::Unverified;
    let fingerprint = single_unit_target(&schedule, &fixture.entity);

    let dir = tempdir().expect("temporary runtime state directory should open");
    let prepared_incarnation = {
        let database = Database::builder(dir.path()).open().expect("open state");
        let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
            .expect("runtime should open persisted state");
        let incarnation = attach_loopback_cluster(&runtime, &fixture.destination).await;
        let entity = fixture.entity.in_domain(&fixture.domain);
        let recovery = ForcedRuntimeStateRecoveryTransition {
            operation_id: &fixture.operation_id,
            source: &fixture.source,
            destination: &fixture.destination,
            destination_incarnation: incarnation,
            entity: &entity,
            unit: nervix_models::Unit::SINGLE,
            target_schedule_fingerprint: fingerprint,
        };
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("runtime should own a state store")
            .persist_forced_recovery_preparation(&recovery, &[])
            .expect("the relay's empty preparation should persist");
        incarnation
    };

    let database = Database::builder(dir.path()).open().expect("reopen state");
    let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
        .expect("restarted runtime should open persisted state");
    let restarted_incarnation = attach_loopback_cluster(&runtime, &fixture.destination).await;
    assert_ne!(prepared_incarnation, restarted_incarnation);
    fixture.rebuild_destination(&runtime, schedule).await;
}

#[nervix_primitives::test]
async fn forced_recovery_recreates_state_only_for_a_complete_reset_decision() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let domain = domain("default");
    let identifier = named::<ModelName>("latest_orders");
    let source = named::<ClusterNodeName>("node-1");
    let destination = named::<ClusterNodeName>("node-2");
    attach_loopback_cluster(&runtime, &destination).await;
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain.clone(),
        state: RuntimeState::MaterializedRelay {
            schema: SchemaFingerprint::from_digest([7; 32]),
        },
        kind: ModelKind::Relay,
        identifier: identifier.clone(),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let payload = empty_sealed_container().expect("empty materialized state should seal");
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("runtime should own a state store");
    store
        .persist_latest_snapshot(&placement, 6, &payload)
        .expect("current checkpoint should persist");
    let schema_node = NodeSchedule::new(
        nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: SchemaName::from(&identifier),
            fields: vec![SchemaField {
                name: named("order_id"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            }],
        }),
        SchemaFingerprint::from_digest([1; 32]),
    );
    let mut scheduled = NodeSchedule::new(
        nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            name: RelayName::from(&identifier),
            schema: SchemaName::from(&identifier),
            buffer: nonzero!(4usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: Some(MaterializedRelayState::LastByTimestamp),
        }),
        SchemaFingerprint::from_digest([7; 32]),
    )
    .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
    .placed_on(Some(destination.clone()), vec![destination.clone()]);
    scheduled.placement.single_unit_mut().ownership_transition = Some(OwnershipTransition {
        id: "forced-reset".to_string(),
        source,
        destination: destination.clone(),
        state_recovery: OwnershipStateRecoveryOutcome::Reset,
        resets: Vec::new(),
    });

    let activate = |scheduled: &NodeSchedule| {
        let nodes = vec![schema_node.clone(), scheduled.clone()];
        let revision = test_execution_revision(&domain, nodes);
        runtime.activate_prepared_forced_ownership_recovery_state(
            &revision,
            &revision.nodes[&scheduled.identity()],
            &destination,
            false,
        )
    };

    let incomplete =
        activate(&scheduled).expect_err("a reset without its state-component outcome should fail");
    assert!(matches!(
        incomplete.current_context(),
        RuntimePersistenceError::InvalidForcedRecoveryDecision
    ));
    assert_eq!(
        store
            .latest_snapshot(&placement)
            .expect("current checkpoint should load")
            .expect("an invalid reset must preserve the checkpoint")
            .lsm,
        6
    );

    scheduled
        .placement
        .single_unit_mut()
        .ownership_transition
        .as_mut()
        .expect("scheduled recovery should exist")
        .resets
        .push(OwnershipStateReset {
            component: OwnershipStateComponent::MaterializedRelay,
            cause: OwnershipStateResetCause::MissingCheckpoint,
        });
    activate(&scheduled).expect("a complete reset decision should recreate state");
    assert!(
        store
            .latest_snapshot(&placement)
            .expect("checkpoint lookup should succeed")
            .is_none(),
        "the complete reset decision should remove the prior checkpoint"
    );
}

#[test]
fn forced_recovery_replay_preserves_source_offsets_and_branch_processor_state() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let domain = domain("default");
    let source = named::<ClusterNodeName>("node-1");
    let destination = named::<ClusterNodeName>("node-2");
    let kafka_placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain.clone(),
        state: RuntimeState::KafkaOffset,
        kind: ModelKind::Ingestor,
        identifier: named("orders_source"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let kafka_state = Arc::new(
        ReplicatedKafkaOffsetState::new(kafka_placement.clone(), None)
            .expect("Kafka offset state should initialize"),
    );
    let mut kafka_assignment = ReplicatedKafkaOffsetState::bind(
        &kafka_state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    );
    let kafka_originator = kafka_assignment
        .originator
        .take()
        .expect("local Kafka state should grant authoritative access");
    let (_, kafka_payload) = kafka_originator
        .apply_start(
            1,
            vec![DomainOffsetPosition {
                topic: "orders".to_string(),
                partition: 3,
                offset: 42,
            }],
        )
        .expect("Kafka offset should update");
    let deduplicator_placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain.clone(),
        state: RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([7; 32]),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("deduplicate_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };
    let sibling_branch_placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "globex"),
        ..deduplicator_placement.clone()
    };
    let deduplicator_state = Arc::new(
        ReplicatedDeduplicatorState::new(deduplicator_placement.clone(), None)
            .expect("deduplicator state should initialize"),
    );
    let deduplicator_key =
        DeduplicatorKey::new(vec![ReorderKeyPart::Utf8("order-123".to_string())]);
    let mut deduplicator_keyspace = ReplicatedDeduplicatorState::keyspace(&deduplicator_state, 1);
    assert!(deduplicator_keyspace.reserve_new_key(
        deduplicator_key.clone(),
        Timestamp::from_unix_nanos(1),
        Duration::from_secs(600),
    ));
    deduplicator_keyspace.publish();
    let deduplicator_payload = deduplicator_state
        .latest_snapshot()
        .expect("deduplicator state should snapshot")
        .payload;
    let other_entity_placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        identifier: named("other_deduplicator"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
        ..deduplicator_placement.clone()
    };
    let kafka_entity = DomainNodeRef::node_in(
        domain.clone(),
        ModelKind::Ingestor,
        kafka_placement.identifier.clone(),
    );
    let deduplicator_entity = DomainNodeRef::node_in(
        domain.clone(),
        ModelKind::Deduplicator,
        deduplicator_placement.identifier.clone(),
    );
    let kafka_recovery = ForcedRuntimeStateRecoveryTransition {
        operation_id: "recover-kafka-source",
        source: &source,
        destination: &destination,
        destination_incarnation: ClusterNodeIncarnation::new(42),
        entity: &kafka_entity,
        unit: nervix_models::Unit::SINGLE,
        target_schedule_fingerprint: [9; 32],
    };
    let deduplicator_recovery = ForcedRuntimeStateRecoveryTransition {
        operation_id: "recover-deduplicator",
        source: &source,
        destination: &destination,
        destination_incarnation: ClusterNodeIncarnation::new(42),
        entity: &deduplicator_entity,
        unit: nervix_models::Unit::SINGLE,
        target_schedule_fingerprint: [9; 32],
    };
    let kafka_prepared = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 5,
        payload: kafka_payload.clone(),
    };
    let deduplicator_prepared = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 5,
        payload: deduplicator_payload.clone(),
    };

    {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should open");
        let store = RuntimeStateStore::from_database(
            db,
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .expect("state store should open");
        store
            .persist_forced_recovery_preparation(
                &kafka_recovery,
                &[(
                    kafka_placement.clone(),
                    held(&store, &kafka_placement, &kafka_prepared),
                )],
            )
            .expect("Kafka recovery preparation should persist");
        store
            .persist_forced_recovery_preparation(
                &deduplicator_recovery,
                &[
                    (
                        deduplicator_placement.clone(),
                        held(&store, &deduplicator_placement, &deduplicator_prepared),
                    ),
                    (
                        sibling_branch_placement.clone(),
                        held(&store, &sibling_branch_placement, &deduplicator_prepared),
                    ),
                ],
            )
            .expect("branch recovery preparation should persist");
        assert!(
            store
                .activate_forced_recovery(
                    &kafka_recovery,
                    ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                    None,
                )
                .expect("Kafka recovery should activate")
                .is_some()
        );
        assert!(
            store
                .activate_forced_recovery(
                    &deduplicator_recovery,
                    ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                    None,
                )
                .expect("branch recovery should activate")
                .is_some()
        );
        store
            .persist_latest_snapshot(&kafka_placement, 6, &kafka_payload)
            .expect("new Kafka offset checkpoint should persist");
        store
            .persist_latest_snapshot(&deduplicator_placement, 6, &deduplicator_payload)
            .expect("new branch checkpoint should persist");
        store
            .persist_latest_snapshot(&sibling_branch_placement, 7, &deduplicator_payload)
            .expect("new sibling branch checkpoint should persist");
        store
            .persist_latest_snapshot(&other_entity_placement, 8, &deduplicator_payload)
            .expect("other entity checkpoint should persist");
    }

    {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should reopen");
        let store = RuntimeStateStore::from_database(
            db,
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .expect("state store should reopen");
        let replayed_kafka_recovery = ForcedRuntimeStateRecoveryTransition {
            destination_incarnation: ClusterNodeIncarnation::new(43),
            target_schedule_fingerprint: [10; 32],
            ..kafka_recovery
        };
        let replayed_deduplicator_recovery = ForcedRuntimeStateRecoveryTransition {
            destination_incarnation: ClusterNodeIncarnation::new(43),
            target_schedule_fingerprint: [10; 32],
            ..deduplicator_recovery
        };
        store
            .persist_forced_recovery_preparation(
                &replayed_kafka_recovery,
                &[(
                    kafka_placement.clone(),
                    held(&store, &kafka_placement, &kafka_prepared),
                )],
            )
            .expect("completed Kafka recovery should accept a repeated preparation request");
        store
            .persist_forced_recovery_preparation(
                &replayed_deduplicator_recovery,
                &[(
                    deduplicator_placement.clone(),
                    held(&store, &deduplicator_placement, &deduplicator_prepared),
                )],
            )
            .expect("completed branch recovery should accept a repeated preparation request");
        assert!(
            store
                .activate_forced_recovery(
                    &replayed_kafka_recovery,
                    ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                    None,
                )
                .expect("completed Kafka recovery should replay")
                .is_none()
        );
        assert!(
            store
                .activate_forced_recovery(
                    &replayed_deduplicator_recovery,
                    ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                    None,
                )
                .expect("completed branch recovery should replay")
                .is_none()
        );

        let kafka_snapshot = store
            .latest_snapshot(&kafka_placement)
            .expect("Kafka checkpoint should load")
            .expect("Kafka checkpoint should remain");
        assert_eq!(kafka_snapshot.lsm, 6);
        let restored_kafka = Arc::new(
            ReplicatedKafkaOffsetState::new(kafka_placement, Some(kafka_snapshot))
                .expect("preserved Kafka checkpoint should decode"),
        );
        assert_eq!(
            ReplicatedKafkaOffsetState::read(&restored_kafka).next_offset("orders", 3),
            Some(42)
        );
        let deduplicator_snapshot = store
            .latest_snapshot(&deduplicator_placement)
            .expect("branch checkpoint should load")
            .expect("branch checkpoint should remain");
        assert_eq!(deduplicator_snapshot.lsm, 6);
        let restored_deduplicator = Arc::new(
            ReplicatedDeduplicatorState::new(deduplicator_placement, Some(deduplicator_snapshot))
                .expect("preserved branch checkpoint should decode"),
        );
        let mut restored_keyspace =
            ReplicatedDeduplicatorState::keyspace(&restored_deduplicator, 1);
        assert!(!restored_keyspace.reserve_new_key(
            deduplicator_key,
            Timestamp::from_unix_nanos(2),
            Duration::from_secs(600),
        ));
        assert_eq!(
            store
                .latest_snapshot(&sibling_branch_placement)
                .expect("sibling branch checkpoint should load")
                .expect("sibling branch checkpoint should remain")
                .lsm,
            7
        );
        assert_eq!(
            store
                .latest_snapshot(&other_entity_placement)
                .expect("other entity checkpoint should load")
                .expect("other entity checkpoint should remain")
                .lsm,
            8
        );
    }
}

#[test]
fn runtime_state_store_persists_latest_snapshot_with_monotonic_lsm() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let store = RuntimeStateStore::from_database(
        db,
        Executor::default(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
        nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
    )
    .expect("state store should open");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };

    let first_lsm = 1;
    store
        .persist_latest_snapshot(&placement, first_lsm, b"first")
        .expect("first snapshot should persist");
    let second_lsm = 2;
    store
        .persist_latest_snapshot(&placement, second_lsm, b"second")
        .expect("second snapshot should persist");

    assert_eq!(first_lsm, 1);
    assert_eq!(second_lsm, 2);
    assert_eq!(
        store
            .latest_snapshot(&placement)
            .expect("latest snapshot should load")
            .expect("latest snapshot should exist")
            .payload,
        b"second".to_vec()
    );
}

#[nervix_primitives::test]
async fn deduplicator_snapshot_task_persists_published_keys_on_interval() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_millis(10))
        .expect("runtime should open persisted state");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };
    let state = runtime
        .replicated_deduplicator_state(placement.clone())
        .expect("deduplicator state should initialize");
    let (shutdown_tx, _) = watch::channel(false);
    let (snapshot_request_tx, mut snapshot_requests) = mpsc::channel(1);
    let task = runtime
        .spawn_published_branch_state_snapshot_task(
            &shutdown_tx,
            PublishedBranchState::Deduplicator(state.clone()),
            Some(snapshot_request_tx),
            (),
        )
        .expect("persisted runtime should spawn a snapshot task");
    let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 1);
    assert!(keyspace.reserve_new_key(
        DeduplicatorKey::new(vec![ReorderKeyPart::Utf8("txn-1".to_string())]),
        Timestamp::from_unix_nanos(1),
        Duration::from_secs(600),
    ));
    let snapshot_owner = nervix_primitives::task::spawn(async move {
        let response = timeout(Duration::from_secs(1), snapshot_requests.recv())
            .await
            .expect("snapshot task should ask the branch task to publish")
            .expect("snapshot request channel should remain open");
        keyspace.publish();
        response
            .send(Ok(()))
            .expect("the snapshot task waits for the publication it asked for");
    });
    let expected_lsm = 1;

    wait_for_persisted_runtime_state_lsm(&runtime, &placement, expected_lsm).await;
    snapshot_owner
        .await
        .expect("snapshot owner should stop cleanly");
    assert_eq!(state.generations.last_persisted_lsm(), expected_lsm);
    assert!(!state.generations.is_live_dirty());

    shutdown_tx.send_replace(true);
    task.await.expect("snapshot task should stop cleanly");
}

/// A branch task that is gone, such as one an enforced stop ended, can no longer publish.
/// What it published before is then the newest state anyone can restore, so the snapshot task still
/// persists it.
#[nervix_primitives::test]
async fn deduplicator_snapshot_task_persists_published_keys_after_the_branch_task_is_gone() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };
    let state = runtime
        .replicated_deduplicator_state(placement.clone())
        .expect("deduplicator state should initialize");
    let (shutdown_tx, _) = watch::channel(false);
    let (snapshot_request_tx, snapshot_requests) = mpsc::channel(1);
    let task = runtime
        .spawn_published_branch_state_snapshot_task(
            &shutdown_tx,
            PublishedBranchState::Deduplicator(state.clone()),
            Some(snapshot_request_tx),
            (),
        )
        .expect("persisted runtime should spawn a snapshot task");
    let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 1);
    assert!(keyspace.reserve_new_key(
        DeduplicatorKey::new(vec![ReorderKeyPart::Utf8("txn-1".to_string())]),
        Timestamp::from_unix_nanos(1),
        Duration::from_secs(600),
    ));
    keyspace.publish();
    assert!(keyspace.reserve_new_key(
        DeduplicatorKey::new(vec![ReorderKeyPart::Utf8("txn-2".to_string())]),
        Timestamp::from_unix_nanos(2),
        Duration::from_secs(600),
    ));
    drop(keyspace);
    drop(snapshot_requests);

    shutdown_tx.send_replace(true);
    task.await.expect("snapshot task should stop cleanly");

    let persisted = runtime
        .inner
        .state_store
        .as_ref()
        .expect("test runtime should have a state store")
        .latest_snapshot(&placement)
        .expect("snapshot lookup should succeed")
        .expect("the keys the branch task published should be persisted after it is gone");
    assert_eq!(persisted.lsm, 1);
}

#[nervix_primitives::test]
async fn materialized_relay_snapshot_task_owns_persistence() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::MaterializedRelay {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Relay,
        identifier: named("latest_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let schema = test_schema(&[("status", ParseAsType::String)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        placement.clone(),
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let mut state = assignment
        .originator
        .take()
        .expect("branch-local state should grant authoritative access");
    let persistence = assignment.persistence;
    let writer = runtime
        .spawn_materialized_stream_snapshot_task(persistence.clone())
        .expect("persisted runtime should spawn a snapshot task");
    let record = test_runtime_row([(
        "status".to_string(),
        RuntimeValue::String("ready".to_string()),
    )]);

    runtime
        .apply_materialized_stream_records(&mut state, &None, [record])
        .await
        .expect("the materialized state assignment should remain authoritative");

    assert_eq!(state.read().current_lsm(), 1);
    assert!(persistence.is_dirty());
    assert_eq!(
        persistence.last_persisted_revision(),
        nervix_models::CheckpointRevision::new(nervix_models::CheckpointLineage::new(0), 0)
    );
    assert!(
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("test runtime should have a state store")
            .latest_snapshot(&placement)
            .expect("snapshot lookup should succeed")
            .is_none(),
        "the relay-state hot path must not persist a snapshot"
    );

    writer.write_last();
    runtime
        .inner
        .state_snapshot_tasks
        .wait_for_domain(&placement.domain)
        .await;
    assert_eq!(
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("test runtime should have a state store")
            .latest_snapshot(&placement)
            .expect("snapshot lookup should succeed")
            .expect("shutdown should flush the dirty snapshot")
            .lsm,
        1
    );
}

/// A relay is saved once more as its domain stops, whatever room the staging area has. Giving that
/// save up would lose rows whose senders were told they are kept, and the stop would hold back
/// every other change of its node if the save waited for room.
#[nervix_primitives::test]
async fn a_stop_saves_its_relays_last_rows_while_the_staging_area_is_full() {
    use meticulous::{OptionExt as _, ResultExt as _};

    let dir = tempdir().assured("the state directory opens");
    let db = Database::builder(dir.path())
        .open()
        .assured("the state database opens");
    let runtime = Runtime::with_staging_area(1, Some(db));
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::MaterializedRelay {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Relay,
        identifier: named("latest_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let schema = test_schema(&[("status", ParseAsType::String)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        placement.clone(),
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let mut state = assignment
        .originator
        .take()
        .assured("a relay without an assignment originates locally");
    let writer = runtime
        .spawn_materialized_stream_snapshot_task(assignment.persistence)
        .assured("a runtime with a database saves its relays");
    let record = test_runtime_row([(
        "status".to_string(),
        RuntimeValue::String("ready".to_string()),
    )]);
    runtime
        .apply_materialized_stream_records(&mut state, &None, [record])
        .await
        .assured("the relay takes the row");
    let _held = runtime
        .snapshot_staging()
        .stage(1)
        .await
        .assured("an empty staging area has room for one file");

    writer.write_last();
    let stopped = runtime
        .inner
        .state_snapshot_tasks
        .wait_for_domain(&placement.domain);
    timeout(Duration::from_secs(20), stopped)
        .await
        .expect("the last save waits for no room another file holds");
    let stored = runtime
        .inner
        .state_store
        .as_ref()
        .assured("the runtime was given a database")
        .latest_snapshot(&placement)
        .assured("the stored checkpoint reads")
        .assured("the last save stored the relay's newest row");
    assert_eq!(stored.lsm, 1);
}

#[nervix_primitives::test]
async fn kafka_offset_snapshot_task_owns_persistence() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::KafkaOffset,
        kind: ModelKind::Ingestor,
        identifier: named("orders_source"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let mut assignment = runtime
        .replicated_kafka_offset_state(placement.clone(), None, Vec::new(), 0, None)
        .expect("Kafka offset state should initialize");
    let originator = assignment
        .originator
        .take()
        .expect("local Kafka state should grant authoritative access");
    let persistence = assignment.persistence;
    let writer = runtime
        .spawn_kafka_offset_snapshot_task(persistence.clone())
        .expect("persisted runtime should spawn a snapshot task");
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("test runtime should have a state store")
        .clone();

    runtime
        .commit_domain_kafka_offset(
            &UnitOffsetOriginator::new(originator.clone()),
            DomainOffsetPosition {
                topic: "orders".to_string(),
                partition: 3,
                offset: 43,
            },
        )
        .await
        .expect("the Kafka offset assignment should remain authoritative");

    assert!(
        store
            .latest_snapshot(&placement)
            .expect("snapshot lookup should succeed")
            .is_none(),
        "the offset commit path must not encode or persist a snapshot"
    );
    assert_eq!(originator.read().current_lsm(), 1);
    assert_eq!(
        persistence.last_persisted_revision(),
        nervix_models::CheckpointRevision::new(nervix_models::CheckpointLineage::new(0), 0)
    );

    writer.write_last();
    runtime
        .inner
        .state_snapshot_tasks
        .wait_for_domain(&placement.domain)
        .await;
    let flushed = store
        .latest_snapshot(&placement)
        .expect("snapshot lookup should succeed")
        .expect("shutdown should flush the committed offset");
    assert_eq!(flushed.lsm, 1);
    let restored = Arc::new(
        ReplicatedKafkaOffsetState::new(placement, Some(flushed))
            .expect("the flushed offset snapshot should decode"),
    );
    assert_eq!(
        ReplicatedKafkaOffsetState::read(&restored).next_offset("orders", 3),
        Some(43)
    );
}

#[test]
fn runtime_state_store_purges_only_stale_schema_fingerprints() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let store = RuntimeStateStore::from_database(
        db,
        Executor::default(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
        nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
    )
    .expect("state store should open");
    let base = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([1; 32]),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let current_schema = SchemaFingerprint::from_digest([2; 32]);
    let current = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        state: RuntimeState::Deduplicator {
            schema: current_schema,
        },
        ..base.clone()
    };
    store
        .persist_latest_snapshot(&base, 1, b"old")
        .expect("old snapshot should persist");
    store
        .persist_latest_snapshot(&current, 2, b"current")
        .expect("current snapshot should persist");

    store
        .purge_stale_state_identities(
            &base.domain,
            &HashMap::from_iter([(
                NodeUnitRef::new(
                    NodeRef {
                        kind: base.kind,
                        identifier: base.identifier.clone(),
                    },
                    nervix_models::Unit::SINGLE,
                ),
                ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: current_schema,
                    wasm_state_generations: None,
                },
            )]),
        )
        .expect("stale snapshots should purge");

    assert!(
        store
            .latest_snapshot(&base)
            .expect("old snapshot lookup should succeed")
            .is_none()
    );
    assert_eq!(
        store
            .latest_snapshot(&current)
            .expect("current snapshot lookup should succeed")
            .expect("current snapshot should remain")
            .payload,
        b"current".to_vec()
    );
}

#[test]
fn runtime_state_store_purges_only_the_requested_entity() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let store = RuntimeStateStore::from_database(
        db,
        Executor::default(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
        nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
    )
    .expect("state store should open");
    let removed = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::MaterializedRelay {
            schema: SchemaFingerprint::from_digest([1; 32]),
        },
        kind: ModelKind::Relay,
        identifier: named("events"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let retained = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        identifier: named("audit"),
        ..removed.clone()
    };
    store
        .persist_latest_snapshot(&removed, 1, b"removed")
        .expect("removed snapshot should persist");
    store
        .persist_latest_snapshot(&retained, 2, b"retained")
        .expect("retained snapshot should persist");

    store
        .purge_entity(
            &removed.domain,
            removed.state.kind(),
            removed.kind,
            &removed.identifier,
        )
        .expect("entity snapshots should purge");

    assert!(
        store
            .latest_snapshot(&removed)
            .expect("removed snapshot lookup should succeed")
            .is_none()
    );
    assert_eq!(
        store
            .latest_snapshot(&retained)
            .expect("retained snapshot lookup should succeed")
            .expect("unrelated entity snapshot should remain")
            .payload,
        b"retained".to_vec()
    );
}

#[test]
fn kafka_offset_state_roundtrips_partition_schedule_through_fjall() {
    let dir = tempdir().expect("temp dir should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("db should open");
    let store = RuntimeStateStore::from_database(
        db,
        Executor::default(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
        nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
    )
    .expect("state store should open");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::KafkaOffset,
        kind: ModelKind::Ingestor,
        identifier: named("kafka_notifications"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let state = Arc::new(
        ReplicatedKafkaOffsetState::new(placement.clone(), None)
            .expect("kafka state should initialize"),
    );
    let mut assignment =
        ReplicatedKafkaOffsetState::bind(&state, StateReplicationRoles::owned_by(None), None, 2);
    let originator = assignment
        .originator
        .take()
        .expect("local Kafka state should grant authoritative access");
    let (offset_lsm, offset_payload) = originator
        .apply_start(
            1,
            vec![
                DomainOffsetPosition {
                    topic: "notifications".to_string(),
                    partition: 0,
                    offset: 12,
                },
                DomainOffsetPosition {
                    topic: "notifications".to_string(),
                    partition: 1,
                    offset: 18,
                },
            ],
        )
        .expect("offsets should update");
    store
        .persist_latest_snapshot(&placement, offset_lsm, &offset_payload)
        .expect("offset snapshot should persist");

    let restored = Arc::new(
        ReplicatedKafkaOffsetState::new(
            placement.clone(),
            store
                .latest_snapshot(&placement)
                .expect("snapshot should load"),
        )
        .expect("restored kafka state should initialize"),
    );
    let read = ReplicatedKafkaOffsetState::read(&restored);
    assert_eq!(read.next_offset("notifications", 0), Some(12));
    assert_eq!(read.next_offset("notifications", 1), Some(18));
}

#[test]
fn branch_aggregated_state_snapshot_roundtrips_metrics() {
    let metrics = RuntimeMetrics::default();
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::BranchAggregated,
        kind: ModelKind::Ingestor,
        identifier: named("redis_notifications"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let relay = named("notifications");
    let state = ReplicatedBranchAggregatedState::new(
        placement.clone(),
        Some(ClusterNodeName::parse("node-1").expect("valid name")),
        &metrics,
        None,
    )
    .expect("branch-aggregated state should initialize");
    metrics
        .resolve_node_batch_metrics(NodeBatchMetricsSpec {
            unit: Unit::SINGLE,
            domain: &placement.domain,
            kind: placement.kind,
            node: &placement.identifier,
            relay: &relay,
            physical_node_id: Some(&ClusterNodeName::parse("node-1").expect("valid name")),
            direction: "sent",
            branch: None,
        })
        .observe(2, 64, None);
    let lsm = state.mark_metrics_updated();
    let snapshot = state
        .latest_snapshot(&metrics)
        .expect("metrics snapshot should encode");
    assert_eq!(snapshot.lsm, lsm);

    let restored_metrics = RuntimeMetrics::default();
    let _restored = ReplicatedBranchAggregatedState::new(
        placement.clone(),
        Some(ClusterNodeName::parse("node-1").expect("valid name")),
        &restored_metrics,
        Some(snapshot),
    )
    .expect("branch-aggregated state should restore");

    let rendered = restored_metrics.describe_global_target(
        &placement.domain,
        "INGESTOR",
        &placement.identifier,
    );
    assert!(
        rendered.iter().any(
            |line| line.contains("messages_total sent relay=notifications")
                && line.contains("total=2")
        ),
        "expected restored metrics total in {rendered:?}"
    );
}

/// Metrics a batch records after a flush took its snapshot, and before that flush recorded the
/// snapshot persisted, are persisted by the next flush rather than forgotten.
#[test]
fn a_metrics_update_after_a_flush_took_its_snapshot_is_persisted_by_the_next_flush() {
    let metrics = RuntimeMetrics::default();
    let node = ClusterNodeName::parse("node-1").assured("a literal node name");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::BranchAggregated,
        kind: ModelKind::Ingestor,
        identifier: named("redis_notifications"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    let relay = named("notifications");
    let state =
        ReplicatedBranchAggregatedState::new(placement.clone(), Some(node.clone()), &metrics, None)
            .assured("a state without a persisted snapshot initializes");
    let batch_metrics = metrics.resolve_node_batch_metrics(NodeBatchMetricsSpec {
        unit: Unit::SINGLE,
        domain: &placement.domain,
        kind: placement.kind,
        node: &placement.identifier,
        relay: &relay,
        physical_node_id: Some(&node),
        direction: "sent",
        branch: None,
    });
    batch_metrics.observe(2, 64, None);
    state.mark_metrics_updated();
    let first = state
        .snapshot_to_persist(&metrics)
        .assured("the metrics snapshot encodes")
        .verified("the batch above marked the metrics updated");

    batch_metrics.observe(3, 96, None);
    state.mark_metrics_updated();
    state.persisted(first.revision());

    let next = state
        .snapshot_to_persist(&metrics)
        .assured("the metrics snapshot encodes");
    assert!(
        next.is_some(),
        "metrics recorded after a flush took its snapshot were never persisted"
    );
}

#[nervix_primitives::test]
async fn state_sync_request_returns_latest_snapshot_only_when_lsm_advances() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime with persistence should open");
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };
    let state = runtime
        .replicated_deduplicator_state(placement.clone())
        .expect("deduplicator state should initialize");
    let initial = runtime
        .capture_state_checkpoint(&placement, None)
        .await
        .expect("initial state sync request should succeed")
        .expect("an explicit empty checkpoint should be returned");
    assert_eq!(initial.describe().await.lsm, 0);
    let unchanged_initial = runtime
        .capture_state_checkpoint(&placement, Some(0))
        .await
        .expect("state sync request at the initial LSM should succeed");
    assert!(unchanged_initial.is_none());
    let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 1);
    assert!(keyspace.reserve_new_key(
        DeduplicatorKey::new(vec![ReorderKeyPart::Utf8("txn-1".to_string())]),
        Timestamp::from_unix_nanos(1),
        Duration::from_secs(600),
    ));
    let unpublished = runtime
        .capture_state_checkpoint(&placement, Some(0))
        .await
        .expect("state sync request before the branch publishes should succeed");
    assert!(
        unpublished.is_none(),
        "a state sync request serves only what the branch task published"
    );
    keyspace.publish();
    let lsm = state.generations.load().revision;

    let first = runtime
        .capture_state_checkpoint(&placement, Some(0))
        .await
        .expect("state sync request should succeed")
        .expect("snapshot should be returned");
    assert_eq!(first.describe().await.lsm, lsm);

    let none = runtime
        .capture_state_checkpoint(&placement, Some(lsm))
        .await
        .expect("state sync request should succeed");
    assert!(none.is_none());
}

/// A placement of `state` of the deduplicator or window processor `identifier` for `branch`.
fn owned_placement(
    state: RuntimeState,
    kind: ModelKind,
    identifier: &str,
    branch: Option<BranchKey>,
) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state,
        kind,
        identifier: named(identifier),
        unit: nervix_models::Unit::SINGLE,
        branch_key: branch,
    }
}

/// The owner answers a replica from the registry that keeps the placement's kind of state, and
/// reads its storage only for a placement it holds no state for: a window branch with nothing
/// newer than the replica's revision is answered with nothing even while storage holds a newer
/// revision, and so is a branch lifecycle the owner holds.
#[nervix_primitives::test]
async fn an_owner_reads_storage_only_for_a_placement_it_holds_no_state_for() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("runtime state database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let store = runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store");
    let window = RuntimeState::WindowProcessor {
        schema: unchanged_schema_fingerprint(),
    };
    let held = owned_placement(
        window,
        ModelKind::WindowProcessor,
        "window_orders",
        string_branch_key("tenant", "acme"),
    );
    runtime
        .replicated_window_processor_state(held.clone())
        .expect("window state should initialize");
    store
        .persist_latest_snapshot(&held, 5, &[5])
        .expect("a newer checkpoint persists");
    let unheld = owned_placement(
        window,
        ModelKind::WindowProcessor,
        "window_orders",
        string_branch_key("tenant", "beta"),
    );
    store
        .persist_latest_snapshot(&unheld, 3, &[3])
        .expect("a checkpoint of a branch without state persists");

    let answered = runtime
        .capture_state_checkpoint(&held, Some(0))
        .await
        .expect("a held window answers");
    assert!(
        answered.is_none(),
        "a placement with state is answered from that state, not from storage"
    );
    let stored = runtime
        .capture_state_checkpoint(&unheld, Some(1))
        .await
        .expect("a stored checkpoint answers")
        .expect("storage holds a newer checkpoint of a placement without state");
    assert_eq!(stored.describe().await.lsm, 3);
    let nothing_newer = runtime
        .capture_state_checkpoint(&unheld, Some(3))
        .await
        .expect("a stored checkpoint answers");
    assert!(nothing_newer.is_none());

    let lifecycle = owned_placement(
        RuntimeState::BranchLru {
            schema: unchanged_schema_fingerprint(),
        },
        ModelKind::WindowProcessor,
        "window_orders",
        None,
    );
    runtime
        .replicated_branch_lifecycle(&lifecycle)
        .publish(PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 2,
            payload: encode_branch_lru_snapshot(&[], None).expect("an empty lifecycle encodes"),
        });
    store
        .persist_latest_snapshot(&lifecycle, 7, &[7])
        .expect("a newer lifecycle persists");
    let held_lifecycle = runtime
        .capture_state_checkpoint(&lifecycle, Some(2))
        .await
        .expect("a held lifecycle answers");
    assert!(
        held_lifecycle.is_none(),
        "a held lifecycle is answered from its own revision, not from storage"
    );
}

#[nervix_primitives::test]
async fn a_returning_former_owner_serves_its_stored_history_as_a_replica() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("runtime state database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let store = runtime
        .inner
        .state_store
        .clone()
        .expect("the runtime has a state store");
    let placement = owned_placement(
        RuntimeState::WindowProcessor {
            schema: unchanged_schema_fingerprint(),
        },
        ModelKind::WindowProcessor,
        "former_owner",
        string_branch_key("tenant", "alpha"),
    );
    let former = nervix_models::CheckpointLineage::new(10);
    let current = nervix_models::CheckpointLineage::new(11);
    store
        .persist_captured_snapshot(
            &placement,
            &PersistedRuntimeStateEntry {
                lineage: former,
                lsm: 50,
                payload: b"former owner's copy".to_vec(),
            },
        )
        .expect("the former owner saves its copy");
    placement.checkpoint_lineage.store(current);

    let source = runtime
        .answer_state_sync_request(
            StateReplicationRequest {
                placement: placement.clone(),
                state: None,
                owner: false,
                asked_by: None,
            },
            None,
        )
        .await
        .expect("the replica can describe its saved copy")
        .expect("the saved copy is available");
    let described = source.describe().await;
    assert_eq!(described.lineage, former);
    assert_eq!(described.lsm, 50);
    let recovered = runtime
        .forced_recovery_checkpoint(
            &placement,
            None,
            &[],
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("local recovery can inspect the saved former-owner copy");
    assert_eq!(
        recovered
            .copy
            .expect("the local copy remains available")
            .metadata()
            .lineage,
        former,
        "local recovery cannot relabel the former owner's stored bytes"
    );

    let after_current = runtime
        .answer_state_sync_request(
            StateReplicationRequest {
                placement,
                state: None,
                owner: false,
                asked_by: None,
            },
            Some(nervix_models::CheckpointRevision::new(current, 2)),
        )
        .await
        .expect("a later owner history rejects the former owner's copy");
    assert!(after_current.is_none());
}

#[test]
fn a_replaced_owners_in_flight_state_keeps_its_original_history() {
    let runtime = Runtime::new();
    let placement = owned_placement(
        RuntimeState::WindowProcessor {
            schema: unchanged_schema_fingerprint(),
        },
        ModelKind::WindowProcessor,
        "replaced_owner",
        string_branch_key("tenant", "alpha"),
    );
    let former = nervix_models::CheckpointLineage::new(10);
    let current = nervix_models::CheckpointLineage::new(11);
    let unit = placement.unit_ref();
    placement.checkpoint_lineage.store(former);
    runtime
        .inner
        .checkpoint_lineages
        .insert(unit.clone(), placement.checkpoint_lineage.clone().into());
    let revision_plan = PlannedClusterRevision::of(&ClusterSchedule::default())
        .expect("an empty schedule has a complete revision plan");
    let local = ClusterNodeName::parse("node-1").expect("the local node name is valid");

    runtime.install_checkpoint_lineages(
        &BTreeMap::from([(unit.clone(), current)]),
        &revision_plan,
        &local,
    );
    assert_eq!(placement.checkpoint_lineage.current(), former);
    let histories = runtime
        .inner
        .checkpoint_lineages
        .get(&unit)
        .expect("the node keeps the histories of a unit it lost");
    assert_eq!(
        histories.of(UnitHistory::CommittedOwner).current(),
        current,
        "whatever this node keeps for the new owner is in the new owner's history"
    );
    assert_eq!(
        histories.of(UnitHistory::LocalRun).current(),
        former,
        "whatever the replaced run still forms or looks up is in its own history"
    );
}

/// On a restarted replica, a durable branch lifecycle can already exist when the newly installed
/// replica task has published its empty handle and has yet to load the copy from disk.
#[nervix_primitives::test]
async fn forced_recovery_reads_a_durable_lifecycle_before_the_replica_task_loads_it() {
    let directory = tempdir().expect("temporary runtime state directory should open");
    let database = Database::builder(directory.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3_600))
        .expect("runtime with persistence should open");
    let placement = owned_placement(
        RuntimeState::BranchLru {
            schema: unchanged_schema_fingerprint(),
        },
        ModelKind::WasmProcessor,
        "counting_guest",
        None,
    );
    let revision = 7;
    let payload = encode_branch_lru_snapshot(&[], None).expect("the lifecycle checkpoint encodes");
    runtime
        .inner
        .state_store
        .as_ref()
        .expect("the runtime has stable storage")
        .persist_latest_snapshot(&placement, revision, &payload)
        .expect("the earlier replica run persisted its lifecycle");
    let lifecycle = runtime.replicated_branch_lifecycle(&placement);
    assert!(lifecycle.latest().is_none());

    let recovered = runtime
        .forced_recovery_checkpoint(
            &placement,
            None,
            &[],
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("the forced recovery can read this replica's state");
    let copy = recovered
        .copy
        .expect("forced recovery selects the durable copy before the replica task restores it");
    assert_eq!(copy.metadata().lsm, revision);
    assert!(lifecycle.latest().is_none());
    runtime.shutdown().await;
}

/// The owner lists the branch checkpoints of the branch states it owns for an entity, and answers
/// that it holds none for an entity whose branch state it never held.
#[rstest::rstest]
#[case::deduplicator(ModelKind::Deduplicator)]
#[case::window(ModelKind::WindowProcessor)]
fn an_owner_lists_the_branch_checkpoints_of_the_states_it_owns(#[case] kind: ModelKind) {
    let runtime = Runtime::default();
    let state_kind = match kind {
        ModelKind::Deduplicator => RuntimeState::Deduplicator {
            schema: unchanged_schema_fingerprint(),
        },
        ModelKind::WindowProcessor => RuntimeState::WindowProcessor {
            schema: unchanged_schema_fingerprint(),
        },
        _ => panic!("the cases select a periodically snapshotted processor"),
    };
    let lifecycle = owned_placement(
        RuntimeState::BranchLru {
            schema: unchanged_schema_fingerprint(),
        },
        kind,
        "orders",
        None,
    );
    assert_eq!(
        runtime.branch_checkpoint_listing(&lifecycle, None),
        OwnerCheckpointListing::Absent
    );

    let acme = string_branch_key("tenant", "acme");
    let placement = owned_placement(state_kind, kind, "orders", acme.clone());
    let state = match kind {
        ModelKind::Deduplicator => PublishedBranchState::Deduplicator(
            runtime
                .replicated_deduplicator_state(placement)
                .expect("deduplicator state should initialize"),
        ),
        ModelKind::WindowProcessor => PublishedBranchState::WindowProcessor(
            runtime
                .replicated_window_processor_state(placement)
                .expect("window state should initialize"),
        ),
        _ => panic!("the cases select a periodically snapshotted processor"),
    };
    let OwnerCheckpointListing::Listed(CheckpointListing::Restarted(first)) =
        runtime.branch_checkpoint_listing(&lifecycle, None)
    else {
        panic!("a first read lists the catalog from its beginning");
    };
    assert_eq!(
        first.revised,
        vec![CatalogedCheckpoint {
            branch: acme.clone(),
            state: state_kind,
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 0,
            awaited: false,
        }]
    );

    let revision = match &state {
        PublishedBranchState::Inferencer(_)
        | PublishedBranchState::Reorderer(_)
        | PublishedBranchState::WasmProcessor(_) => {
            unreachable!("this fixture constructs deduplicator and window publications")
        }
        PublishedBranchState::Deduplicator(state) => {
            let mut keyspace = ReplicatedDeduplicatorState::keyspace(state, 1);
            assert!(keyspace.reserve_new_key(
                DeduplicatorKey::new(vec![ReorderKeyPart::Utf8("txn-1".to_string())]),
                Timestamp::from_unix_nanos(1),
                Duration::from_secs(600),
            ));
            keyspace.publish();
            state.generations.load().revision
        }
        PublishedBranchState::WindowProcessor(state) => {
            let plan = window_plan(
                "SET count = COUNT(input.latency)",
                ParseAsType::I64,
                &[("count", ParseAsType::I64)],
            );
            let window = WindowProcessorState::new(&plan, 1);
            state
                .replace_state(&window, WindowCopy::Final, WindowSavePace::Interval)
                .expect("the window publishes");
            state.generations.load().revision
        }
    };
    let OwnerCheckpointListing::Listed(CheckpointListing::Continued(next)) =
        runtime.branch_checkpoint_listing(&lifecycle, Some(first.cursor))
    else {
        panic!("a read from the previous cursor lists what changed after it");
    };
    assert_eq!(revision, 1);
    assert_eq!(
        next.revised,
        vec![CatalogedCheckpoint {
            branch: acme,
            state: state_kind,
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: revision,
            awaited: false,
        }]
    );
}

#[test]
fn deduplicator_key_reservation_reports_new_and_duplicate_keys() {
    let placement = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: unchanged_schema_fingerprint(),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };
    let state = Arc::new(
        ReplicatedDeduplicatorState::new(placement, None)
            .expect("deduplicator state should initialize"),
    );
    let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 1);
    let seen_at = Timestamp::from_unix_nanos(1);
    let max_time = Duration::from_secs(600);

    let key = DeduplicatorKey::new(vec![ReorderKeyPart::Utf8("txn-1".to_string())]);
    assert!(keyspace.reserve_new_key(key.clone(), seen_at, max_time));
    keyspace.publish();
    assert!(!keyspace.reserve_new_key(key, seen_at, max_time));
    assert!(
        !state.generations.is_live_dirty(),
        "a duplicate key changed the keyspace"
    );
    assert_eq!(state.generations.load().revision, 1);
}

#[test]
fn runtime_state_placement_storage_key_includes_branch_key() {
    let tenant_beta = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([1; 32]),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "beta"),
    };
    let tenant = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([1; 32]),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", "acme"),
    };

    assert_ne!(tenant_beta.as_storage_key(), tenant.as_storage_key());
    let branch_aggregated = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::BranchAggregated,
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    assert_ne!(
        tenant_beta.as_storage_key(),
        branch_aggregated.as_storage_key()
    );
    let deduplicator_global = RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([1; 32]),
        },
        kind: ModelKind::Deduplicator,
        identifier: named("dedup_orders"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    };
    assert_ne!(
        deduplicator_global.as_storage_key(),
        branch_aggregated.as_storage_key()
    );
}

/// Reinstalling a schedule must never leave a scheduled node without its fingerprint, even
/// for an instant. `state_placement` keys every schema-bound runtime state by that fingerprint, so
/// a reader that resolves a placement while the map is being rebuilt would find no identity for the
/// node and could not address the state it owns. Relocation rebuilds the fingerprints while the
/// relay's own state task is still running, which is exactly when that read happens.
#[test]
fn reinstalling_schema_fingerprints_never_exposes_a_node_without_one() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let identifier = named::<ModelName>("moving_state");
    let schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            NodeSchedule::new(
                nervix_models::Model::Relay(nervix_models::CreateRelay {
                    labels: Default::default(),
                    name: nervix_models::RelayName::from(&identifier.clone()),
                    schema: nervix_models::SchemaName::from(&identifier.clone()),
                    buffer: nonzero!(4usize),
                    parametrization: nervix_models::RelayParametrization::unparametrized(),
                    materialized_state: Some(
                        nervix_models::MaterializedRelayState::LastByTimestamp,
                    ),
                }),
                SchemaFingerprint::from_digest([1; 32]),
            )
            .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
            .placed_on(
                Some(ClusterNodeName::parse("node-1").expect("valid name")),
                vec![ClusterNodeName::parse("node-1").expect("valid name")],
            ),
        ],
        Vec::new(),
    );

    let resolve = || {
        runtime.state_placement(
            &domain,
            RuntimeStateKind::MaterializedRelay,
            ModelKind::Relay,
            &identifier,
            None,
        )
    };
    runtime.install_schedule_state_identities(&schedule);
    let installed = resolve().expect("the installed schedule publishes the relay's fingerprint");

    let reads_stopped = AtomicBool::new(false);
    let missed = AtomicBool::new(false);
    nervix_primitives::thread::scope(|scope| {
        scope.spawn(|| {
            while !reads_stopped.load(Ordering::Relaxed) {
                match resolve() {
                    Ok(placement) if placement == installed => {}
                    Ok(_) | Err(_) => missed.store(true, Ordering::Relaxed),
                }
            }
        });
        for _ in 0..2_000 {
            runtime.install_schedule_state_identities(&schedule);
        }
        reads_stopped.store(true, Ordering::Release);
    });

    assert!(
        !missed.load(Ordering::Relaxed),
        "a placement resolved during a reinstall addressed a different runtime state"
    );
}

#[test]
fn schema_fingerprints_reuse_unaffected_state_and_isolate_changed_state() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let identifier = named::<ModelName>("dedup_orders");
    let schedule = |fingerprint| {
        ScheduledDomain::new(
            domain.clone(),
            vec![deduplicator_node(&identifier, fingerprint)],
            Vec::new(),
        )
    };

    runtime.install_schedule_state_identities(&schedule(SchemaFingerprint::from_digest([1; 32])));
    let original_placement = runtime
        .state_placement(
            &domain,
            RuntimeStateKind::Deduplicator,
            ModelKind::Deduplicator,
            &identifier,
            None,
        )
        .expect("the installed schedule publishes the deduplicator's fingerprint");
    let original = runtime
        .replicated_deduplicator_state(original_placement.clone())
        .expect("state should initialize");

    runtime.install_schedule_state_identities(&schedule(SchemaFingerprint::from_digest([1; 32])));
    let unchanged = runtime
        .replicated_deduplicator_state(
            runtime
                .state_placement(
                    &domain,
                    RuntimeStateKind::Deduplicator,
                    ModelKind::Deduplicator,
                    &identifier,
                    None,
                )
                .expect("the installed schedule publishes the deduplicator's fingerprint"),
        )
        .expect("unchanged state should initialize");
    assert!(Arc::ptr_eq(&original, &unchanged));

    runtime.install_schedule_state_identities(&schedule(SchemaFingerprint::from_digest([2; 32])));
    let changed = runtime
        .replicated_deduplicator_state(
            runtime
                .state_placement(
                    &domain,
                    RuntimeStateKind::Deduplicator,
                    ModelKind::Deduplicator,
                    &identifier,
                    None,
                )
                .expect("the installed schedule publishes the deduplicator's fingerprint"),
        )
        .expect("changed state should initialize");
    assert!(!Arc::ptr_eq(&original, &changed));
    runtime
        .purge_stale_runtime_state(&domain)
        .expect("stale state should purge");
    assert!(
        !runtime
            .inner
            .replicated_deduplicator_states
            .contains_key(&original_placement)
    );
}

/// Materialized relay state belongs to the domain start that began it, so a START resets it. An
/// execution built from a domain's graph keys that state exactly as the schedule of the same graph
/// does; otherwise the state one of them writes is purged as stale by the other.
#[test]
fn graph_and_schedule_key_materialized_relay_state_alike() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut restarted = unpaced_domain_state(domain.as_str());
    restarted.start_version = 2;
    runtime.sync_domains(&BTreeMap::from([(domain.clone(), restarted)]));
    let relay = named::<RelayName>("events");
    let schema = named::<SchemaName>("event");
    let models = vec![
        nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: schema.clone(),
            fields: vec![SchemaField {
                name: named("seq"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            }],
        }),
        nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            name: relay.clone(),
            schema,
            buffer: nonzero!(4usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: Some(MaterializedRelayState::LastByTimestamp),
        }),
    ];
    let unscheduled = models
        .into_iter()
        .map(|model| NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32])));
    let graph = ActiveGraph::from_scheduled_models(&ScheduledDomain::new(
        domain.clone(),
        unscheduled,
        Vec::new(),
    ))
    .expect("a schema and the relay it lays out form a valid graph");
    let nodes = graph.unplaced_schedule_nodes();
    let schedule = ScheduledDomain::new(domain.clone(), nodes.clone(), Vec::new());
    let placement = || {
        runtime
            .state_placement(
                &domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                &relay,
                None,
            )
            .expect("both installs publish the relay's schema fingerprint")
    };

    runtime.install_state_identities_from_graph(&domain, &nodes);
    let from_graph = placement();
    runtime.install_schedule_state_identities(&schedule);
    let from_schedule = placement();

    assert_eq!(from_graph, from_schedule);
}

/// A swap that stops a part before it installs every identity publishes that part's identity
/// alone first, so the part's last state lands where its replacement reads it, and every other
/// node keeps the identity it had until the swap installs them all.
#[test]
fn installing_one_nodes_identities_leaves_every_other_node_as_installed() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let schema = named::<SchemaName>("event");
    let scheduled = |fingerprint: u8| {
        let mut nodes = vec![NodeSchedule::new(
            nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: schema.clone(),
                fields: vec![SchemaField {
                    name: named("seq"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            }),
            SchemaFingerprint::from_digest([fingerprint; 32]),
        )];
        for relay in ["replaced", "kept"] {
            let mut node = NodeSchedule::new(
                nervix_models::Model::Relay(CreateRelay {
                    labels: Default::default(),
                    name: named(relay),
                    schema: schema.clone(),
                    buffer: nonzero!(4usize),
                    parametrization: RelayParametrization::unparametrized(),
                    materialized_state: None,
                }),
                SchemaFingerprint::from_digest([fingerprint; 32]),
            );
            node.node.resolved_parametrization = Some(ResolvedParametrization::unparametrized());
            nodes.push(node);
        }
        nodes
    };
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain.clone(),
        scheduled(1),
        Vec::new(),
    ));
    let desired = crate::runtime::test_fixtures::test_execution_revision(&domain, scheduled(2));
    let lifecycle_schema = |relay: &str| {
        let placement = runtime
            .state_placement(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Relay,
                named::<RelayName>(relay),
                None,
            )
            .expect("every relay of the schedule has a published identity");
        match placement.state {
            RuntimeState::BranchLru { schema } => schema,
            other => panic!("a branch lifecycle is placed as one, got {other:?}"),
        }
    };

    runtime.install_state_identities_of(
        &desired,
        &NodeRef::new(ModelKind::Relay, named::<ModelName>("replaced")),
    );

    assert_eq!(
        lifecycle_schema("replaced"),
        SchemaFingerprint::from_digest([2; 32]),
        "the stopping part takes the identity the swap gives it"
    );
    assert_eq!(
        lifecycle_schema("kept"),
        SchemaFingerprint::from_digest([1; 32]),
        "every other node keeps its installed identity"
    );
}

/// Every replicated state needs a published owner history. Branch-aggregated metrics and Kafka
/// offsets need no schema in that history. Other state also needs the schema fingerprint the
/// committed schedule publishes, and WASM guest state needs its named generation.
#[test]
fn schema_bound_state_is_placed_only_under_a_published_identity() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let identifier = named::<ModelName>("counting_guest");
    let place = |state| {
        runtime.state_placement(&domain, state, ModelKind::WasmProcessor, &identifier, None)
    };
    for state in [
        RuntimeStateKind::BranchAggregated,
        RuntimeStateKind::KafkaOffset,
        RuntimeStateKind::Correlator,
        RuntimeStateKind::Deduplicator,
        RuntimeStateKind::MaterializedRelay,
        RuntimeStateKind::WasmProcessor,
        RuntimeStateKind::WindowProcessor,
        RuntimeStateKind::BranchLru,
        RuntimeStateKind::Reorderer,
    ] {
        let unpublished =
            place(state).expect_err("replicated state needs a published owner history");
        assert!(matches!(
            unpublished.current_context(),
            StateIdentityError::SchemaFingerprint { .. }
        ));
    }

    let node = wasm_processor_node();
    runtime.install_state_identities_from_graph(&domain, std::slice::from_ref(&node));
    for (state, placed) in [
        (
            RuntimeStateKind::BranchAggregated,
            RuntimeState::BranchAggregated,
        ),
        (RuntimeStateKind::KafkaOffset, RuntimeState::KafkaOffset),
    ] {
        let placement = place(state).expect("the owner history needs no state schema");
        assert_eq!(placement.state, placed);
    }
    let lifecycle = place(RuntimeStateKind::BranchLru).expect("a graph publishes the fingerprint");
    assert_eq!(
        lifecycle.state,
        RuntimeState::BranchLru {
            schema: node.node.schema_fingerprint
        }
    );
    let ungenerated = place(RuntimeStateKind::WasmProcessor)
        .expect_err("a graph publishes no guest-state generation");
    assert!(matches!(
        ungenerated.current_context(),
        StateIdentityError::GuestGeneration { .. }
    ));

    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain.clone(),
        vec![node.clone()],
        Vec::new(),
    ));
    let guest = place(RuntimeStateKind::WasmProcessor)
        .expect("a committed schedule publishes the guest-state generation");
    assert_eq!(
        guest.state,
        RuntimeState::WasmProcessor {
            schema: node.node.schema_fingerprint,
            generation: nervix_models::WasmStateGeneration::FIRST,
        }
    );
}

/// A schema change publishes a new fingerprint for the node, so a checkpoint written under the
/// replaced one no longer names current state: no replica installs or serves it and no ownership
/// handoff carries it. State that depends on no schema keeps its placement and stays current.
#[test]
fn a_schema_change_leaves_only_schema_bound_checkpoints_stale() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let identifier = named::<ModelName>("dedup_orders");
    let schedule = |fingerprint| {
        ScheduledDomain::new(
            domain.clone(),
            vec![deduplicator_node(&identifier, fingerprint)],
            Vec::new(),
        )
    };
    let place = |state, branch_key| {
        runtime
            .state_placement(
                &domain,
                state,
                ModelKind::Deduplicator,
                &identifier,
                branch_key,
            )
            .expect("the installed schedule publishes the deduplicator's identity")
    };
    let acme = string_branch_key("tenant", "acme");

    runtime.install_schedule_state_identities(&schedule(SchemaFingerprint::from_digest([1; 32])));
    let replaced = place(RuntimeStateKind::Deduplicator, acme.clone());
    let metrics = place(RuntimeStateKind::BranchAggregated, None);
    assert!(runtime.runtime_state_placement_is_current(&replaced));

    runtime.install_schedule_state_identities(&schedule(SchemaFingerprint::from_digest([2; 32])));
    let current = place(RuntimeStateKind::Deduplicator, acme);

    assert_ne!(current, replaced);
    assert!(!runtime.runtime_state_placement_is_current(&replaced));
    assert!(runtime.runtime_state_placement_is_current(&current));
    assert_eq!(place(RuntimeStateKind::BranchAggregated, None), metrics);
    assert!(runtime.runtime_state_placement_is_current(&metrics));
}

fn deduplicator_node(identifier: &ModelName, fingerprint: SchemaFingerprint) -> NodeSchedule {
    NodeSchedule::new(
        nervix_models::Model::Deduplicator(nervix_models::CreateDeduplicator {
            labels: Default::default(),
            name: nervix_models::DeduplicatorName::from(identifier),
            from: nervix_models::ProcessorInputs::new(Vec::new(), Vec::new()),
            output_routes: nervix_models::ProcessorOutputs::new(Vec::new()),
            parametrized_by: nervix_models::NodeParametrization::unparametrized(),
            deduplicate_on: nervix_models::ProcessorKey {
                schema: named("test_key"),
                inherit: Some(nervix_models::Inheritance::All),
                assignments: Vec::new(),
            },
            max_time: "1m".to_string(),
            mode: nervix_models::AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: nervix_models::ErrorArms::NONE,
        }),
        fingerprint,
    )
    .placed_on(
        Some(ClusterNodeName::parse("node-1").expect("valid name")),
        vec![ClusterNodeName::parse("node-1").expect("valid name")],
    )
}

/// The fingerprint of a schema a test never changes.
pub(super) fn unchanged_schema_fingerprint() -> SchemaFingerprint {
    SchemaFingerprint::from_digest([7; 32])
}

fn wasm_processor_node() -> NodeSchedule {
    NodeSchedule::new(
        nervix_models::Model::WasmProcessor(nervix_models::CreateWasmProcessor {
            labels: Default::default(),
            name: named("counting_guest"),
            from: nervix_models::ProcessorInputs::single(named("counted_input")),
            output_routes: nervix_models::ProcessorOutputs::single(named("counted_output")),
            parametrized_by: nervix_models::NodeParametrization::unparametrized(),
            resource: named("counting_bundle"),
            resource_version: 1,
            file: "processors/counting.wasm".to_string(),
            limits: nervix_models::WasmProcessorLimits {
                max_fuel: nonzero!(1_000_000u64),
                max_memory_bytes: nonzero!(67_108_864u64),
                max_table_elements: 4_096,
            },
            error_arms: nervix_models::ErrorArms::NONE,
            rejected_state_policy: Default::default(),
            mode: nervix_models::AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
        }),
        SchemaFingerprint::from_digest([5; 32]),
    )
}

fn guest_state_placement(
    runtime: &Runtime,
    domain: &DomainName,
    branch: Option<BranchKey>,
) -> RuntimeStatePlacement {
    runtime
        .state_placement(
            domain,
            RuntimeStateKind::WasmProcessor,
            ModelKind::WasmProcessor,
            named::<ModelName>("counting_guest"),
            branch,
        )
        .expect("the installed schedule publishes the processor's generations")
}

#[path = "recovery_lifetime_tests.rs"]
mod recovery_lifetime_tests;

#[path = "returned_identity_tests.rs"]
mod returned_identity_tests;

#[path = "tests/placement_tests.rs"]
mod placement_tests;
