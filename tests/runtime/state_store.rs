//! Test harness, outside the product layer order.
//! Owns: regressions for the enclosing runtime state owner.
//! Depends on: that owner, typed vocabulary and the primitive boundary.
//! Must not know: product decisions beyond the behavior exercised by these tests.

use nervix_models::SettingDefinition as _;

use super::*;
use crate::runtime::RestoreStagingMaxBytes;

/// Called only after the diagnostic process installed its detector, covering the other writers
/// and purges that select the same physical generation under the installation barrier.
#[cfg(feature = "deloxide")]
pub(super) fn diagnostic_installation_writers_and_purges() {
    ownership_handoff_preparation_retains_exact_coordination_identity_across_reopen();
    forced_recovery_preparation_survives_reopen_and_activation_is_idempotent();
    forced_recovery_preserves_checkpoint_after_incarnation_change();
    forced_recovery_preserves_checkpoint_after_fingerprint_change();
    purging_removes_only_guest_state_of_superseded_generations();
    a_schema_change_replaces_only_schema_bound_state();
    guest_checkpoints_and_replica_installs_return_once_synchronized();
    forced_recovery_publishes_staged_guest_state_in_the_committed_generation();
}

#[test]
fn ownership_handoff_preparation_retains_exact_coordination_identity_across_reopen() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let domain = DomainName::parse("testing").expect("valid domain name");
    let identifier = ModelName::parse("moving_state").expect("valid model name");
    let coordinator = ClusterNodeName::parse("leader-a").expect("valid coordinator name");
    let source = ClusterNodeName::parse("node-1").expect("valid cluster node name");
    let destination = ClusterNodeName::parse("node-2").expect("valid cluster node name");
    let coordination = CoordinationIdentity::new(coordinator.clone(), 22, 1);
    let prior_incarnation = CoordinationIdentity::new(coordinator, 21, 1);
    let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, identifier.clone());
    let operation_id = "handoff-operation";
    let transition = RuntimeStateHandoffTransition {
        coordination: &coordination,
        operation_id,
        source: &source,
        destination: &destination,
        source_incarnation: ClusterNodeIncarnation::new(31),
        destination_incarnation: ClusterNodeIncarnation::new(32),
        entity: &entity,
        unit: nervix_models::Unit::SINGLE,
        base_schedule_fingerprint: [4; 32],
        target_schedule_fingerprint: [5; 32],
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
            .persist_handoff_preparation(&transition, &[])
            .expect("ownership handoff preparation should persist");
    }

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
    let preparations = store
        .handoff_preparations()
        .expect("persisted handoff preparation should load");
    assert_eq!(preparations.len(), 1);
    assert_eq!(preparations[0].coordination, coordination);

    store
        .activate_handoff_preparation(&transition, &[])
        .expect("the exact preparation should activate");
    assert!(
        store
            .handoff_activation(
                &prior_incarnation,
                operation_id,
                &domain,
                ModelKind::Relay,
                &identifier,
                nervix_models::Unit::SINGLE,
            )
            .expect("a stale activation lookup should be readable")
            .is_none()
    );
    store
        .discard_handoff_preparation(
            &prior_incarnation,
            operation_id,
            &domain,
            ModelKind::Relay,
            &identifier,
            nervix_models::Unit::SINGLE,
        )
        .expect("stale cleanup should remain idempotent");
    assert!(
        store
            .handoff_activation(
                &coordination,
                operation_id,
                &domain,
                ModelKind::Relay,
                &identifier,
                nervix_models::Unit::SINGLE,
            )
            .expect("the exact activation should remain readable")
            .is_some()
    );
    store
        .discard_handoff_preparation(
            &coordination,
            operation_id,
            &domain,
            ModelKind::Relay,
            &identifier,
            nervix_models::Unit::SINGLE,
        )
        .expect("the exact coordination identity should discard its activation");
    assert!(
        store
            .handoff_activation(
                &coordination,
                operation_id,
                &domain,
                ModelKind::Relay,
                &identifier,
                nervix_models::Unit::SINGLE,
            )
            .expect("discarded activation lookup should be readable")
            .is_none()
    );
}

#[test]
fn forced_recovery_preparation_survives_reopen_and_activation_is_idempotent() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let domain = DomainName::parse("testing").expect("valid domain name");
    let identifier = ModelName::parse("moving_state").expect("valid model name");
    let source = ClusterNodeName::parse("node-1").expect("valid cluster node name");
    let destination = ClusterNodeName::parse("node-2").expect("valid cluster node name");
    let destination_incarnation = ClusterNodeIncarnation::new(42);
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
    let payload = crate::runtime::empty_sealed_container()
        .expect("an empty materialized generation should seal");
    let prepared = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 5,
        payload: payload.clone(),
    };
    let operation_id = "handoff-operation";
    let target_schedule_fingerprint = [9; 32];
    let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, identifier.clone());
    let transition = ForcedRuntimeStateRecoveryTransition {
        operation_id,
        source: &source,
        destination: &destination,
        destination_incarnation,
        entity: &entity,
        unit: nervix_models::Unit::SINGLE,
        target_schedule_fingerprint,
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
            .persist_latest_snapshot(&placement, 4, &payload)
            .expect("earlier state should persist");
        store
            .persist_forced_recovery_preparation(
                &transition,
                &[(
                    placement.clone(),
                    store
                        .held_copy_of(&placement, &prepared)
                        .expect("the prepared copy should be written"),
                )],
            )
            .expect("forced recovery preparation should persist");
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
        let activated = store
            .activate_forced_recovery(
                &transition,
                ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                None,
            )
            .expect("persisted forced recovery should activate")
            .expect("the first activation should apply its checkpoint");
        assert_eq!(
            activated
                .iter()
                .map(|(placement, copy)| (placement.clone(), copy.lsm, copy.length))
                .collect::<Vec<_>>(),
            vec![(
                placement.clone(),
                prepared.lsm,
                u64::try_from(prepared.payload.len()).expect("the payload length fits")
            )]
        );
        assert_eq!(
            store
                .latest_snapshot(&placement)
                .expect("the activated checkpoint should load"),
            Some(prepared)
        );
        store
            .persist_latest_snapshot(&placement, 6, &payload)
            .expect("post-activation state should persist");
    }

    {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should reopen again");
        let store = RuntimeStateStore::from_database(
            db,
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .expect("state store should reopen");
        let activated = store
            .activate_forced_recovery(
                &transition,
                ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                None,
            )
            .expect("repeated forced recovery activation should be readable");
        assert!(activated.is_none());
        let current = store
            .latest_snapshot(&placement)
            .expect("current state should load")
            .expect("post-activation state should remain");
        assert_eq!(current.lsm, 6);
    }
}

#[test]
fn forced_recovery_preserves_checkpoint_after_incarnation_change() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let domain = DomainName::parse("testing").expect("valid domain name");
    let identifier = ModelName::parse("moving_state").expect("valid model name");
    let source = ClusterNodeName::parse("node-1").expect("valid cluster node name");
    let destination = ClusterNodeName::parse("node-2").expect("valid cluster node name");
    let destination_incarnation = ClusterNodeIncarnation::new(42);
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
    let payload = crate::runtime::empty_sealed_container()
        .expect("an empty materialized generation should seal");
    let prepared = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 5,
        payload: payload.clone(),
    };
    let operation_id = "handoff-operation";
    let target_schedule_fingerprint = [9; 32];
    let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, identifier.clone());
    let transition = ForcedRuntimeStateRecoveryTransition {
        operation_id,
        source: &source,
        destination: &destination,
        destination_incarnation,
        entity: &entity,
        unit: nervix_models::Unit::SINGLE,
        target_schedule_fingerprint,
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
            .persist_latest_snapshot(&placement, 4, &payload)
            .expect("earlier state should persist");
        store
            .persist_forced_recovery_preparation(
                &transition,
                &[(
                    placement.clone(),
                    store
                        .held_copy_of(&placement, &prepared)
                        .expect("the prepared copy should be written"),
                )],
            )
            .expect("forced recovery preparation should persist");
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
        let activated = store
            .activate_forced_recovery(
                &transition,
                ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                None,
            )
            .expect("persisted forced recovery should activate")
            .expect("the first activation should apply its checkpoint");
        assert_eq!(
            activated
                .iter()
                .map(|(placement, copy)| (placement.clone(), copy.lsm, copy.length))
                .collect::<Vec<_>>(),
            vec![(
                placement.clone(),
                prepared.lsm,
                u64::try_from(prepared.payload.len()).expect("the payload length fits")
            )]
        );
        assert_eq!(
            store
                .latest_snapshot(&placement)
                .expect("the activated checkpoint should load"),
            Some(prepared)
        );
        store
            .persist_latest_snapshot(&placement, 6, &payload)
            .expect("post-activation state should persist");
    }

    {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should reopen again");
        let store = RuntimeStateStore::from_database(
            db,
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .expect("state store should reopen");
        let transition = ForcedRuntimeStateRecoveryTransition {
            destination_incarnation: ClusterNodeIncarnation::new(43),
            ..transition
        };
        store
            .activate_forced_recovery(
                &transition,
                ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                None,
            )
            .expect("repeated forced recovery activation should be readable");
        let current = store
            .latest_snapshot(&placement)
            .expect("current state should load")
            .expect("post-activation state should remain");
        assert_eq!(current.lsm, 6);
    }
}

#[test]
fn forced_recovery_preserves_checkpoint_after_fingerprint_change() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let domain = DomainName::parse("testing").expect("valid domain name");
    let identifier = ModelName::parse("moving_state").expect("valid model name");
    let source = ClusterNodeName::parse("node-1").expect("valid cluster node name");
    let destination = ClusterNodeName::parse("node-2").expect("valid cluster node name");
    let destination_incarnation = ClusterNodeIncarnation::new(42);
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
    let payload = crate::runtime::empty_sealed_container()
        .expect("an empty materialized generation should seal");
    let prepared = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 5,
        payload: payload.clone(),
    };
    let operation_id = "handoff-operation";
    let target_schedule_fingerprint = [9; 32];
    let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, identifier.clone());
    let transition = ForcedRuntimeStateRecoveryTransition {
        operation_id,
        source: &source,
        destination: &destination,
        destination_incarnation,
        entity: &entity,
        unit: nervix_models::Unit::SINGLE,
        target_schedule_fingerprint,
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
            .persist_latest_snapshot(&placement, 4, &payload)
            .expect("earlier state should persist");
        store
            .persist_forced_recovery_preparation(
                &transition,
                &[(
                    placement.clone(),
                    store
                        .held_copy_of(&placement, &prepared)
                        .expect("the prepared copy should be written"),
                )],
            )
            .expect("forced recovery preparation should persist");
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
        let activated = store
            .activate_forced_recovery(
                &transition,
                ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                None,
            )
            .expect("persisted forced recovery should activate")
            .expect("the first activation should apply its checkpoint");
        assert_eq!(
            activated
                .iter()
                .map(|(placement, copy)| (placement.clone(), copy.lsm, copy.length))
                .collect::<Vec<_>>(),
            vec![(
                placement.clone(),
                prepared.lsm,
                u64::try_from(prepared.payload.len()).expect("the payload length fits")
            )]
        );
        assert_eq!(
            store
                .latest_snapshot(&placement)
                .expect("the activated checkpoint should load"),
            Some(prepared)
        );
        store
            .persist_latest_snapshot(&placement, 6, &payload)
            .expect("post-activation state should persist");
    }

    {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should reopen again");
        let store = RuntimeStateStore::from_database(
            db,
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .expect("state store should reopen");
        let transition = ForcedRuntimeStateRecoveryTransition {
            target_schedule_fingerprint: [10; 32],
            ..transition
        };
        store
            .activate_forced_recovery(
                &transition,
                ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                None,
            )
            .expect("repeated forced recovery activation should be readable");
        let current = store
            .latest_snapshot(&placement)
            .expect("current state should load")
            .expect("post-activation state should remain");
        assert_eq!(current.lsm, 6);
    }
}

fn tenant_branch(tenant: &str) -> BranchKey {
    BranchKey::from_fields([(
        nervix_models::FieldName::parse("tenant").expect("valid field name"),
        crate::runtime_schema::RuntimeValue::String(tenant.to_string()),
    )])
    .expect("a tenant branch key is not empty")
}

fn generation(value: u64) -> WasmStateGeneration {
    WasmStateGeneration::try_from(value).expect("test generations are non-zero")
}

fn guest_schema() -> SchemaFingerprint {
    SchemaFingerprint::from_digest([4; 32])
}

fn wasm_guest_placement(tenant: &str, value: u64) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: DomainName::parse("testing").expect("valid domain name"),
        state: RuntimeState::WasmProcessor {
            schema: guest_schema(),
            generation: generation(value),
        },
        kind: ModelKind::WasmProcessor,
        identifier: ModelName::parse("counting_guest").expect("valid model name"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: Some(tenant_branch(tenant)),
    }
}

pub(super) fn open_store(dir: &tempfile::TempDir) -> RuntimeStateStore {
    open_store_on(dir, Executor::default())
}

/// Opens a store whose storage work runs on `executor`.
pub(super) fn open_store_on(dir: &tempfile::TempDir, executor: Executor) -> RuntimeStateStore {
    open_reporting_store(
        dir,
        executor,
        nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
    )
    .expect("state store should open")
}

/// Opens a store whose genuine database failures `failures` reports.
pub(super) fn open_reporting_store(
    dir: &tempfile::TempDir,
    executor: Executor,
    failures: nervix_models::LocalDatabaseFailures,
) -> error_stack::Result<RuntimeStateStore, RuntimePersistenceError> {
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    RuntimeStateStore::from_database(
        db,
        executor,
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
        failures,
    )
}

/// The one failure `recorded` heard, as the store, operation and cause it names.
fn reported_once(
    recorded: &crate::local_database::testing::RecordedFailures,
) -> nervix_models::LocalDatabaseFailure {
    let failures = recorded.failures();
    let [failure] = failures[..] else {
        panic!("the store reports exactly one failure: {failures:?}");
    };
    assert_eq!(failure.database, nervix_models::LocalDatabase::Node);
    assert_eq!(
        failure.store,
        nervix_models::LocalDatabaseStore::RuntimeState
    );
    failure
}

/// A checkpoint write the database fails is reported with its store and operation where it
/// happens, and its caller still gets the write's error: whether it reached the disk is unknown.
#[test]
fn a_failed_checkpoint_write_is_reported_where_it_happens() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let recorded = crate::local_database::testing::RecordedFailures::new();
    let store = open_reporting_store(
        &dir,
        Executor::default(),
        recorded.handle(nervix_models::LocalDatabase::Node),
    )
    .expect("state store should open");
    recorded.fail_next(
        nervix_models::LocalDatabase::Node,
        nervix_models::LocalDatabaseStore::RuntimeState,
        nervix_models::LocalDatabaseOperation::Write,
    );

    let error = store
        .persist_latest_snapshot(&wasm_guest_placement("acme", 1), 4, b"state")
        .expect_err("the failed write fails the checkpoint");
    assert!(matches!(
        error.current_context(),
        RuntimePersistenceError::WriteValue
    ));
    let failure = reported_once(&recorded);
    assert_eq!(
        failure.operation,
        nervix_models::LocalDatabaseOperation::Write
    );
    assert_eq!(
        failure.fault,
        nervix_models::LocalDatabaseFault::Io {
            kind: std::io::ErrorKind::StorageFull,
            code: Some(libc::ENOSPC),
        }
    );
}

/// A read that finds no checkpoint is an answer; a read the database fails is a failure.
#[test]
fn a_failed_read_is_reported_and_a_missing_checkpoint_is_not() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let recorded = crate::local_database::testing::RecordedFailures::new();
    let store = open_reporting_store(
        &dir,
        Executor::default(),
        recorded.handle(nervix_models::LocalDatabase::Node),
    )
    .expect("state store should open");
    let placement = wasm_guest_placement("acme", 1);
    store
        .persist_latest_snapshot(&placement, 4, b"state")
        .expect("the checkpoint persists");

    assert!(
        store
            .latest_snapshot(&wasm_guest_placement("absent", 1))
            .expect("a missing checkpoint is an ordinary read")
            .is_none()
    );
    assert_eq!(recorded.failures(), []);

    recorded.fail_next(
        nervix_models::LocalDatabase::Node,
        nervix_models::LocalDatabaseStore::RuntimeState,
        nervix_models::LocalDatabaseOperation::Read,
    );
    let error = store
        .latest_snapshot(&placement)
        .expect_err("the failed read fails the lookup");
    assert!(matches!(
        error.current_context(),
        RuntimePersistenceError::ReadValue
    ));
    assert_eq!(
        reported_once(&recorded).operation,
        nervix_models::LocalDatabaseOperation::Read
    );
}

/// A store whose database fails as it opens reports the failure before the runtime sees it.
#[test]
fn a_failed_open_of_runtime_state_is_reported() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let recorded = crate::local_database::testing::RecordedFailures::new();
    recorded.fail_next(
        nervix_models::LocalDatabase::Node,
        nervix_models::LocalDatabaseStore::RuntimeState,
        nervix_models::LocalDatabaseOperation::Open,
    );
    let error = open_reporting_store(
        &dir,
        Executor::default(),
        recorded.handle(nervix_models::LocalDatabase::Node),
    )
    .err()
    .expect("the failed open fails the store");
    assert!(matches!(
        error.current_context(),
        RuntimePersistenceError::OpenKeyspace
    ));
    assert_eq!(
        reported_once(&recorded).operation,
        nervix_models::LocalDatabaseOperation::Open
    );
}

fn current_identity(
    generations: WasmStateGenerations,
) -> HashMap<NodeUnitRef, ScheduledStateIdentity> {
    HashMap::from_iter([(
        NodeUnitRef::new(
            NodeRef::new(
                ModelKind::WasmProcessor,
                ModelName::parse("counting_guest").expect("valid model name"),
            ),
            nervix_models::Unit::SINGLE,
        ),
        ScheduledStateIdentity {
            schema_fingerprint: guest_schema(),
            inferencer_model: None,
            wasm_state_generations: Some(generations),
        },
    )])
}

/// A snapshot saved in an earlier generation keeps its own key, so no revision it carries, however
/// high, can replace or stand in for the guest state of the generation that succeeded it.
#[test]
fn an_earlier_generation_never_addresses_the_current_guest_state() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let store = open_store(&dir);
    let earlier = wasm_guest_placement("acme", 1);
    let current = wasm_guest_placement("acme", 2);

    store
        .persist_latest_snapshot(&current, 1, b"current")
        .expect("current guest state should persist");
    store
        .persist_latest_snapshot(&earlier, 9, b"earlier")
        .expect("a late save of the earlier generation writes only its own key");

    let restored = store
        .latest_snapshot(&current)
        .expect("current guest state should load")
        .expect("current guest state should remain");
    assert_eq!(
        (restored.lsm, restored.payload.as_slice()),
        (1, b"current".as_slice())
    );
    let decoded =
        stored_placement(&current.as_storage_key()).expect("a current-shape WASM key decodes");
    assert_eq!(decoded.state, current.state);
    assert_eq!(decoded.branch, Some(tenant_branch("acme").fingerprint()));
}

/// Purging a domain against its committed identities removes exactly the guest state of the
/// generations every branch left: a generation one branch began leaves every generation still
/// admitted in place, as the reset that began it ends the one it replaced itself, and a transition
/// of every branch fences all of them at once, including branches that exist only as persisted
/// state. The purge survives a restart of the store.
#[test]
fn purging_removes_only_guest_state_of_superseded_generations() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let mut generations = WasmStateGenerations::first();
    {
        let store = open_store(&dir);
        for (tenant, value) in [("acme", 1), ("beta", 1)] {
            store
                .persist_latest_snapshot(&wasm_guest_placement(tenant, value), 3, b"state")
                .expect("first-generation guest state should persist");
        }
        generations.begin_branch();
        store
            .persist_latest_snapshot(&wasm_guest_placement("acme", 2), 1, b"reset")
            .expect("the transitioned branch saves in its new generation");
        store
            .purge_stale_state_identities(
                &DomainName::parse("testing").expect("valid domain name"),
                &current_identity(generations.clone()),
            )
            .expect("stale guest state should purge");
    }

    let store = open_store(&dir);
    let loaded = |tenant: &str, value: u64| {
        store
            .latest_snapshot(&wasm_guest_placement(tenant, value))
            .expect("guest state should load")
            .map(|snapshot| snapshot.lsm)
    };
    assert_eq!(loaded("acme", 1), Some(3));
    assert_eq!(loaded("acme", 2), Some(1));
    assert_eq!(loaded("beta", 1), Some(3));

    let every_branch = generations.begin_every_branch();
    store
        .purge_stale_state_identities(
            &DomainName::parse("testing").expect("valid domain name"),
            &current_identity(generations),
        )
        .expect("stale guest state should purge");
    assert_eq!(every_branch, generation(3));
    assert_eq!(loaded("acme", 1), None);
    assert_eq!(loaded("acme", 2), None);
    assert_eq!(loaded("beta", 1), None);
}

#[test]
fn checkpoint_header_decodes_from_unaligned_storage() {
    let expected = StoredCheckpoint::Inline(PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 7,
        payload: vec![1, 2, 3],
    });
    let encoded = expected.encode().assured("the checkpoint header encodes");
    let mut unaligned = vec![0];
    unaligned.extend_from_slice(&encoded);

    let decoded = StoredCheckpoint::decode(&unaligned[1..])
        .assured("the checkpoint header decodes from an unaligned database buffer");

    assert_eq!(decoded, expected);
}

/// Guest checkpoints and replica installations run as ordinary blocking calls of the store and
/// return only once a synchronization covered them. A replica installation hands back the
/// checkpoint it wrote, and refuses one that is not newer than the checkpoint already stored for
/// that generation.
#[nervix_primitives::test]
async fn guest_checkpoints_and_replica_installs_return_once_synchronized() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let store = open_store(&dir);
    let placement = wasm_guest_placement("acme", 1);
    let guest = super::super::ReplicatedWasmProcessorState::new(
        placement.clone(),
        None,
        Default::default(),
    )
    .expect("a branch without a save opens");
    let captured = guest.capture(
        vec![1, 2, 3],
        nervix_branches::BranchLifetime::new(Some(1)),
        super::super::WasmCheckpointBoundary::LocalStorage,
    );

    store
        .persist_wasm_checkpoint(&placement, captured.saved())
        .await
        .expect("the guest checkpoint should reach stable storage");
    assert_eq!(store.durability.rounds(), 1);
    let stored = store
        .latest_snapshot(&placement)
        .expect("guest state should load")
        .expect("the checkpointed guest state is stored");
    let sealed = crate::runtime::wasm_guest_save::GuestSave::new(
        nervix_branches::BranchLifetime::new(Some(1)),
        vec![1, 2, 3],
    )
    .encode();
    assert_eq!((stored.lsm, stored.payload), (1, sealed));

    let older = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 1,
        payload: vec![9],
    };
    assert_eq!(
        store
            .persist_replica_snapshot_if_newer(&placement, older)
            .await
            .expect("the replica installation should run"),
        None
    );
    let newer = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 5,
        payload: vec![7],
    };
    let installed = store
        .persist_replica_snapshot_if_newer(&placement, newer.clone())
        .await
        .expect("the replica installation should run");
    assert_eq!(installed, Some(newer));
    assert_eq!(
        store.durability.rounds(),
        2,
        "only the installation that wrote a checkpoint synchronizes"
    );
}

#[nervix_primitives::test]
async fn a_new_owner_run_replaces_a_higher_numbered_old_checkpoint() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let store = open_store(&dir);
    let placement = wasm_guest_placement("acme", 1);
    let former = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(10),
        lsm: 50,
        payload: vec![1],
    };
    store
        .persist_replica_snapshot_if_newer(&placement, former)
        .await
        .expect("the former owner copy is stored");
    let current = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(11),
        lsm: 2,
        payload: vec![2],
    };
    assert_eq!(
        store
            .persist_replica_snapshot_if_newer(&placement, current.clone())
            .await
            .expect("the new owner copy can replace the former one"),
        Some(current.clone()),
    );
    assert_eq!(
        store
            .latest_snapshot(&placement)
            .expect("the selected copy loads"),
        Some(current),
    );
    let late_former = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(10),
        lsm: 100,
        payload: vec![3],
    };
    assert_eq!(
        store
            .persist_replica_snapshot_if_newer(&placement, late_former)
            .await
            .expect("the late former owner copy is compared"),
        None,
    );
}

#[test]
fn a_delayed_storage_write_keeps_the_lineage_captured_with_its_bytes() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let store = open_store(&dir);
    let placement = wasm_guest_placement("acme", 1);
    let former = nervix_models::CheckpointLineage::new(10);
    let current = nervix_models::CheckpointLineage::new(11);
    placement.checkpoint_lineage.store(former);
    let captured = PersistedRuntimeStateEntry {
        lineage: former,
        lsm: 50,
        payload: vec![1],
    };

    // The schedule can advance while a blocking storage job still holds the captured bytes.
    placement.checkpoint_lineage.store(current);
    store
        .persist_captured_snapshot(&placement, &captured)
        .expect("the delayed former owner write completes");
    assert_eq!(
        store
            .latest_snapshot(&placement)
            .expect("the delayed snapshot loads"),
        Some(captured)
    );

    let next = PersistedRuntimeStateEntry {
        lineage: current,
        lsm: 1,
        payload: vec![2],
    };
    store
        .persist_captured_snapshot(&placement, &next)
        .expect("the new owner write completes");
    store
        .persist_captured_snapshot(
            &placement,
            &PersistedRuntimeStateEntry {
                lineage: former,
                lsm: 51,
                payload: vec![3],
            },
        )
        .expect("the late former owner write is ignored");
    assert_eq!(
        store
            .latest_snapshot(&placement)
            .expect("the current snapshot loads"),
        Some(next)
    );
}

/// Activating a forced recovery publishes the checkpoints it staged in the generation the
/// committed schedule names, and replaying the same recovery publishes nothing again.
#[test]
fn forced_recovery_publishes_staged_guest_state_in_the_committed_generation() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let store = open_store(&dir);
    let staged = wasm_guest_placement("acme", 1);
    let snapshot = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 6,
        payload: vec![2],
    };
    let entity = DomainNodeRef::node_in(
        staged.domain.clone(),
        ModelKind::WasmProcessor,
        staged.identifier.clone(),
    );
    let source = ClusterNodeName::parse("node-1").expect("valid cluster node name");
    let destination = ClusterNodeName::parse("node-2").expect("valid cluster node name");
    let transition = ForcedRuntimeStateRecoveryTransition {
        operation_id: "owner-replacement",
        source: &source,
        destination: &destination,
        destination_incarnation: ClusterNodeIncarnation::new(7),
        entity: &entity,
        unit: nervix_models::Unit::SINGLE,
        target_schedule_fingerprint: [8; 32],
    };
    store
        .persist_forced_recovery_preparation(
            &transition,
            &[(
                staged.clone(),
                store
                    .held_copy_of(&staged, &snapshot)
                    .expect("the prepared copy should be written"),
            )],
        )
        .expect("the recovery preparation should persist");
    let mut committed = WasmStateGenerations::first();
    committed.begin_every_branch();

    let activated = store
        .activate_forced_recovery(
            &transition,
            ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
            Some(&committed),
        )
        .expect("the recovery should activate")
        .expect("the first activation publishes its checkpoints");

    let published = wasm_guest_placement("acme", 2);
    assert_eq!(
        activated
            .iter()
            .map(|(placement, copy)| (placement.clone(), copy.lsm))
            .collect::<Vec<_>>(),
        vec![(published.clone(), snapshot.lsm)]
    );
    assert_eq!(
        store
            .latest_snapshot(&published)
            .expect("guest state should load")
            .map(|stored| stored.lsm),
        Some(6)
    );
    assert_eq!(
        store
            .latest_snapshot(&staged)
            .expect("guest state should load"),
        None
    );
    assert_eq!(
        store
            .activate_forced_recovery(
                &transition,
                ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                Some(&committed),
            )
            .expect("a replayed activation should be readable"),
        None
    );
}

/// A stored key is bytes read back from the database, so decoding one that ends where the
/// separator after its state kind or after its Model kind belongs must report a decode error
/// rather than index past the key.
#[test]
fn truncated_state_key_reports_a_decode_error() {
    let mut key = b"acme".to_vec();
    key.push(0);
    key.push(u8::from(RuntimeStateKind::Deduplicator));
    assert_truncated_key_names(&key, StoredStateIssue::KeyStateKindSeparator);

    key.push(0);
    key.extend_from_slice(b"deduplicator");
    assert_truncated_key_names(&key, StoredStateIssue::KeyModelKindSeparator);
}

fn assert_truncated_key_names(key: &[u8], missing: StoredStateIssue) {
    let error = stored_placement(key)
        .err()
        .expect("a key that ends inside its state-kind prefix must not decode");
    assert!(
        matches!(
            error.current_context(),
            RuntimePersistenceError::DecodeState
        ) && error.downcast_ref::<StoredStateIssue>() == Some(&missing),
        "unexpected error for a truncated state key: {error:?}"
    );
}

fn orders_placement(state: RuntimeState, branch_key: Option<BranchKey>) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: DomainName::parse("testing").expect("valid domain name"),
        state,
        kind: ModelKind::Deduplicator,
        identifier: ModelName::parse("orders").expect("valid model name"),
        unit: nervix_models::Unit::SINGLE,
        branch_key,
    }
}

/// Every runtime state keeps its whole identity in its storage key: state that depends on no
/// schema is keyed by its kind alone, schema-bound state also by its schema fingerprint, and
/// WASM guest state also by its generation, for unparametrized execution and a branch.
#[test]
fn every_runtime_state_round_trips_through_its_storage_key() {
    let schema = SchemaFingerprint::from_digest([3; 32]);
    let states = [
        RuntimeState::BranchAggregated,
        RuntimeState::KafkaOffset,
        RuntimeState::Correlator { schema },
        RuntimeState::Deduplicator { schema },
        RuntimeState::MaterializedRelay { schema },
        RuntimeState::Inferencer {
            schema,
            model: InferencerModelFingerprint::from_digest([9; 32]),
        },
        RuntimeState::WasmProcessor {
            schema,
            generation: generation(2),
        },
        RuntimeState::WindowProcessor { schema },
        RuntimeState::BranchLru { schema },
        RuntimeState::Reorderer { schema },
    ];
    for state in states {
        for branch_key in [None, Some(tenant_branch("acme"))] {
            let placement = orders_placement(state, branch_key.clone());

            let decoded = stored_placement(&placement.as_storage_key())
                .expect("a current-shape runtime state key decodes");

            assert_eq!(decoded.state, state);
            assert_eq!(decoded.kind, placement.kind);
            assert_eq!(decoded.identifier, placement.identifier);
            assert_eq!(
                decoded.branch,
                branch_key.as_ref().map(BranchKey::fingerprint)
            );
        }
    }
}

/// A schema change starts a new lifetime for schema-bound state and leaves state that depends on
/// no schema where it is: purging against the new identity removes only the checkpoints written
/// under the replaced fingerprint, and everything that remains loads again after a restart.
#[test]
fn a_schema_change_replaces_only_schema_bound_state() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory should open");
    let replaced = SchemaFingerprint::from_digest([1; 32]);
    let current = SchemaFingerprint::from_digest([2; 32]);
    let independent = [RuntimeState::BranchAggregated, RuntimeState::KafkaOffset];
    let replaced_branch = orders_placement(
        RuntimeState::Deduplicator { schema: replaced },
        Some(tenant_branch("acme")),
    );
    let current_branch = orders_placement(
        RuntimeState::Deduplicator { schema: current },
        Some(tenant_branch("beta")),
    );
    {
        let store = open_store(&dir);
        for state in independent {
            store
                .persist_latest_snapshot(&orders_placement(state, None), 3, b"kept")
                .expect("schema-independent state should persist");
        }
        store
            .persist_latest_snapshot(&replaced_branch, 4, b"replaced")
            .expect("state of the replaced schema should persist");
        store
            .persist_latest_snapshot(&current_branch, 5, b"current")
            .expect("state of the current schema should persist");
        store
            .purge_stale_state_identities(
                &current_branch.domain,
                &HashMap::from_iter([(
                    NodeUnitRef::new(
                        NodeRef::new(ModelKind::Deduplicator, current_branch.identifier.clone()),
                        nervix_models::Unit::SINGLE,
                    ),
                    ScheduledStateIdentity {
                        schema_fingerprint: current,
                        inferencer_model: None,
                        wasm_state_generations: None,
                    },
                )]),
            )
            .expect("state of the replaced schema should purge");
    }

    let store = open_store(&dir);
    let loaded = |placement: &RuntimeStatePlacement| {
        store
            .latest_snapshot(placement)
            .expect("runtime state should load")
    };
    for state in independent {
        assert_eq!(
            loaded(&orders_placement(state, None)),
            Some(PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 3,
                payload: b"kept".to_vec(),
            })
        );
    }
    assert_eq!(loaded(&replaced_branch), None);
    assert_eq!(
        loaded(&current_branch),
        Some(PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 5,
            payload: b"current".to_vec(),
        })
    );
}

/// Schema-bound state is addressed only through its whole fingerprint, so a key that ends
/// inside the fingerprint reports a decode error instead of naming some other state.
#[test]
fn a_key_that_ends_inside_its_schema_fingerprint_does_not_decode() {
    let placement = orders_placement(
        RuntimeState::Deduplicator {
            schema: SchemaFingerprint::from_digest([3; 32]),
        },
        None,
    );
    let mut key = placement.as_storage_key();
    let inside_fingerprint = key
        .len()
        .checked_sub(20)
        .expect("the key is longer than the tail of its fingerprint");
    key.truncate(inside_fingerprint);

    let error = stored_placement(&key)
        .err()
        .expect("a key that ends inside its schema fingerprint must not decode");

    assert_eq!(
        error.downcast_ref::<StoredStateIssue>(),
        Some(&StoredStateIssue::KeySchemaFingerprintTruncated),
        "unexpected error for a truncated schema fingerprint: {error:?}"
    );
    assert_eq!(
        format!("{error:#}"),
        "failed to decode runtime state: runtime state key has a truncated schema fingerprint"
    );
}

/// An unparametrized key ends with its scope, so bytes after it are refused rather than ignored.
#[test]
fn an_unparametrized_key_that_continues_after_its_scope_does_not_decode() {
    let mut key = orders_placement(RuntimeState::KafkaOffset, None).as_storage_key();
    key.push(7);

    let error = stored_placement(&key)
        .err()
        .expect("an unparametrized key with trailing bytes must not decode");

    assert_eq!(
        error.downcast_ref::<StoredStateIssue>(),
        Some(&StoredStateIssue::KeyAfterUnparametrizedScope),
        "unexpected error for trailing key bytes: {error:?}"
    );
}

/// Each malformed segment of a stored key names its issue beneath the decoding failure: an unknown
/// state kind, an identifier without its separator, an unknown branch scope, and a WASM guest key
/// whose generation is missing, cut short or not followed by its separator.
#[test]
fn a_malformed_key_segment_names_its_issue() {
    let mut unknown_state_kind = b"acme".to_vec();
    unknown_state_kind.extend_from_slice(&[0, u8::MAX]);

    let mut unterminated_identifier = b"acme".to_vec();
    unterminated_identifier.extend_from_slice(&[0, u8::from(RuntimeStateKind::KafkaOffset), 0]);
    unterminated_identifier.extend_from_slice(b"deduplicator\0orders");

    let mut unknown_scope = orders_placement(RuntimeState::KafkaOffset, None).as_storage_key();
    let scope = unknown_scope
        .last_mut()
        .expect("an unparametrized key ends with its scope");
    *scope = 2;

    let guest = orders_placement(
        RuntimeState::WasmProcessor {
            schema: guest_schema(),
            generation: generation(2),
        },
        None,
    )
    .as_storage_key();
    // An unparametrized guest key ends with its generation marker, the eight bytes of its
    // generation, the generation separator and its scope.
    let generation_marker = guest
        .len()
        .checked_sub(11)
        .expect("an unparametrized guest key ends with its generation segment and scope");
    let mut without_generation = guest.clone();
    without_generation.truncate(generation_marker);
    let mut cut_generation = guest.clone();
    cut_generation.truncate(
        generation_marker
            .checked_add(5)
            .expect("the generation segment lies inside the key"),
    );
    let mut unseparated_generation = guest.clone();
    let separator = unseparated_generation
        .iter_mut()
        .rev()
        .nth(1)
        .expect("the generation separator precedes the scope");
    *separator = 9;

    let keys = [
        (unknown_state_kind, StoredStateIssue::KeyStateKind),
        (
            unterminated_identifier,
            StoredStateIssue::KeyIdentifierSeparator,
        ),
        (unknown_scope, StoredStateIssue::KeyBranchScope),
        (without_generation, StoredStateIssue::KeyStateGeneration),
        (
            cut_generation,
            StoredStateIssue::KeyStateGenerationTruncated,
        ),
        (
            unseparated_generation,
            StoredStateIssue::KeyStateGenerationSeparator,
        ),
    ];
    for (key, issue) in keys {
        let error = stored_placement(&key)
            .err()
            .expect("a key with a malformed segment must not decode");
        assert_eq!(
            error.downcast_ref::<StoredStateIssue>(),
            Some(&issue),
            "{error:?}"
        );
        assert_eq!(
            format!("{error:#}"),
            format!("failed to decode runtime state: {issue}")
        );
    }
}

#[test]
fn an_operation_under_a_replaced_assignment_is_refused() {
    let authority = StateAssignmentAuthority::default();
    let replaced = authority
        .rebind(StateReplicationRoles::owned_by(None), None, 2)
        .token_for(StateCapability::Originate)
        .assured("a state without roles is originated locally");
    let current = authority
        .rebind(StateReplicationRoles::owned_by(None), None, 2)
        .token_for(StateCapability::Originate)
        .assured("a state without roles is originated locally");

    assert!(
        authority
            .authorize(replaced, StateCapability::Originate, || ())
            .is_err()
    );
    assert!(
        authority
            .authorize_exclusive(replaced, StateCapability::Originate, || ())
            .is_err()
    );
    assert!(
        authority
            .authorize(current, StateCapability::Originate, || ())
            .is_ok()
    );
    assert!(
        authority
            .authorize_exclusive(current, StateCapability::Originate, || ())
            .is_ok()
    );
    assert!(
        authority
            .authorize(current, StateCapability::InstallSnapshot, || ())
            .is_err()
    );
}

/// A complete section stays bounded through the owned storage path, retains one revision index,
/// and cannot be replaced by a late writer with a smaller revision.
#[nervix_primitives::test]
async fn inferencer_checkpoint_selects_the_newest_complete_bounded_generation() {
    let dir = tempfile::tempdir().expect("temporary runtime state directory");
    let executor = Executor::default();
    let mut placement = orders_placement(
        RuntimeState::Inferencer {
            schema: SchemaFingerprint::from_digest([7; 32]),
            model: InferencerModelFingerprint::from_digest([9; 32]),
        },
        Some(tenant_branch("acme")),
    );
    placement.kind = ModelKind::Inferencer;
    let limit = executor.limits().snapshot_section_bytes.as_u64();
    let payload = vec![0xA5; usize::try_from(limit).expect("a section fits usize")];
    let snapshot = PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 7,
        payload,
    };
    {
        let store = open_store_on(&dir, executor.clone());
        let charge = executor
            .reserve(
                MemoryClass::Bulk,
                RuntimeStateStore::bounded_snapshot_working_bytes(limit)
                    .expect("bounded storage buffers"),
            )
            .await
            .expect("a complete section is admitted");
        assert!(
            store
                .persist_owned_snapshot(&placement, snapshot.clone(), charge)
                .await
                .expect("owned checkpoint persists")
        );
        let charge = executor
            .reserve(
                MemoryClass::Bulk,
                RuntimeStateStore::bounded_snapshot_working_bytes(limit)
                    .expect("bounded storage buffers"),
            )
            .await
            .expect("a late writer is admitted");
        assert!(
            !store
                .persist_owned_snapshot(
                    &placement,
                    PersistedRuntimeStateEntry {
                        lineage: nervix_models::CheckpointLineage::new(0),
                        lsm: 6,
                        payload: vec![1]
                    },
                    charge
                )
                .await
                .expect("late writer is ignored")
        );
        assert_eq!(
            store
                .select_latest_snapshot(&placement, limit)
                .expect("bounded checkpoint selection"),
            Some(snapshot.clone())
        );
        assert!(
            store.select_latest_snapshot(&placement, limit - 1).is_err(),
            "a stored value above the section bound is refused before decoding"
        );
        let view = store.db.snapshot();
        let prefix = generation::StateNamespace::Initial.prefix(&placement.domain);
        let counts = [&store.latest, &store.lsm_index].map(|keyspace| {
            let mut count = 0;
            for entry in view.prefix(keyspace, &prefix) {
                entry.key().expect("the current key can be read");
                count += 1;
            }
            count
        });
        assert_eq!(counts, [1, 1], "one index per selected checkpoint");
    }
    let store = open_store_on(&dir, executor);
    assert_eq!(
        store
            .select_latest_snapshot(&placement, limit)
            .expect("complete checkpoint survives reopen"),
        Some(snapshot)
    );
    let mut replaced = placement.clone();
    replaced.state = RuntimeState::Inferencer {
        schema: SchemaFingerprint::from_digest([7; 32]),
        model: InferencerModelFingerprint::from_digest([10; 32]),
    };
    assert_eq!(
        store
            .select_latest_snapshot(&replaced, limit)
            .expect("replacement identity is isolated"),
        None
    );
    store
        .purge_stale_state_identities(
            &placement.domain,
            &HashMap::from_iter([(
                NodeUnitRef::new(
                    NodeRef::new(placement.kind, placement.identifier.clone()),
                    placement.unit,
                ),
                ScheduledStateIdentity {
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    inferencer_model: Some(InferencerModelFingerprint::from_digest([10; 32])),
                    wasm_state_generations: None,
                },
            )]),
        )
        .expect("schedule application removes the replaced identity");
    assert_eq!(
        store
            .select_latest_snapshot(&placement, limit)
            .expect("replaced identity is purged"),
        None
    );
}
