//! Regression tests for materialized relay state replication and publication.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Unit and concurrency tests for materialized relay state updates, standing,
//!   replication, snapshot installation, and held-memory accounting.
//! - **Depends on.** The parent `materialized_state` module, materialized snapshots, and runtime
//!   test fixtures.
//! - **Must not know.** Network transport or control-plane scheduling.

use futures_util::FutureExt as _;
use nervix_models::{DomainName, ModelKind, ModelName, RelayName};

use super::{
    super::{Runtime, branch_listing::ListConfirmations, materialized_snapshot::SealedSource},
    *,
};
use crate::runtime_schema::{RuntimeValue, test_runtime_row};

fn test_placement(relay: &str) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: DomainName::parse("default")
            .assured("the test domain name satisfies the domain grammar"),
        state: super::super::RuntimeState::MaterializedRelay {
            schema: nervix_models::SchemaFingerprint::from_digest([7; 32]),
        },
        kind: ModelKind::Relay,
        identifier: ModelName::from(
            &RelayName::parse(relay).assured("the test relay name satisfies the relay grammar"),
        ),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    }
}

fn timestamped_row(value: i64) -> RuntimeRow {
    let row = test_runtime_row([("value".into(), RuntimeValue::I64(value))]);
    RuntimeRow::new(
        Arc::new(row.one_row_batch()),
        0,
        crate::runtime_schema::RuntimeRecordMetadata::from_remote(
            nervix_models::RemoteRuntimeRecordMetadata {
                ingested_at_low_watermark: nervix_models::Timestamp::from_unix_nanos(value),
                ingested_at_high_watermark: nervix_models::Timestamp::from_unix_nanos(value),
            },
        ),
    )
    .assured("timestamped row exists")
}

fn captured_revision(
    executor: &Executor,
    state: &Arc<ReplicatedMaterializedRelayState>,
) -> RestoredMaterializedSnapshot {
    RestoredMaterializedSnapshot::from_captured_generation(
        executor,
        ReplicatedMaterializedRelayState::read(state).capture(),
    )
}

fn replica_race_preserves_the_restored_revision() {
    let executor = Executor::default();
    let row = timestamped_row(1);
    let schema = row.arrow_schema();
    let owner = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        test_placement("state"),
        schema.clone(),
    ));
    let mut originator = ReplicatedMaterializedRelayState::bind(
        &owner,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    )
    .originator
    .assured("owner originates");
    let alpha = super::super::string_branch_key("tenant", "alpha");
    let beta = super::super::string_branch_key("tenant", "beta");
    originator
        .update_last_by_timestamp(&alpha, row)
        .assured("alpha starts");
    originator
        .update_last_by_timestamp(&beta, timestamped_row(2))
        .assured("beta starts");
    let earlier = captured_revision(&executor, &owner);
    originator
        .update_last_by_timestamp(&alpha, timestamped_row(3))
        .assured("alpha advances");
    let restored = captured_revision(&executor, &owner);
    let replica = Arc::new(ReplicatedMaterializedRelayState::restored(
        1,
        test_placement("state"),
        schema,
        restored,
    ));
    let local = ClusterNodeName::parse("replica").assured("node is valid");
    let installer = ReplicatedMaterializedRelayState::bind(
        &replica,
        StateReplicationRoles::new(
            Some(ClusterNodeName::parse("owner").assured("node is valid")),
            vec![local.clone()],
            0,
        ),
        Some(&local),
        2,
    )
    .installer
    .assured("replica installs");
    originator
        .update_last_by_timestamp(&alpha, timestamped_row(4))
        .assured("restored owner advances");
    let latest = captured_revision(&executor, &owner);
    #[cfg(feature = "shuttle")]
    {
        let delayed = nervix_primitives::thread::spawn({
            let installer = installer.clone();
            move || {
                assert!(installer.install(earlier).is_err());
            }
        });
        installer
            .install(latest)
            .assured("latest owner revision installs");
        delayed
            .join()
            .assured("delayed replica synchronization completes");
    }
    #[cfg(not(feature = "shuttle"))]
    {
        assert!(installer.install(earlier).is_err());
        installer
            .install(latest)
            .assured("latest owner revision installs");
    }
    let read = ReplicatedMaterializedRelayState::read(&replica);
    assert_eq!(read.current_lsm(), 4);
    assert_eq!(
        read.record(&alpha)
            .assured("alpha remains")
            .row
            .value_at(0)
            .assured("value loads"),
        Some(RuntimeValue::I64(4))
    );
    assert_eq!(
        read.record(&beta)
            .assured("beta remains")
            .row
            .value_at(0)
            .assured("value loads"),
        Some(RuntimeValue::I64(2))
    );
}

#[test]
fn replica_synchronization_preserves_a_restored_materialized_revision() {
    replica_race_preserves_the_restored_revision();
}

#[test]
fn snapshot_installation_keeps_the_newest_revision_of_one_branch_generation() {
    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .assured("valid executor budgets");
    let first = test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]);
    let schema = first.arrow_schema();
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        test_placement("tenant_state"),
        schema.clone(),
    ));
    let local = ClusterNodeName::try_from("node-2".to_string())
        .assured("the test node satisfies the node grammar");
    let mut assignment = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::new(
            Some(
                ClusterNodeName::try_from("node-1".to_string())
                    .assured("the test node satisfies the node grammar"),
            ),
            vec![local.clone()],
            0,
        ),
        Some(&local),
        2,
    );
    let installer = assignment
        .installer
        .take()
        .assured("the local node is a replica");
    let earlier = RestoredMaterializedSnapshot::from_captured_generation(
        &executor,
        MaterializedGeneration::new(
            1,
            1,
            schema.clone(),
            vec![MaterializedGenerationRecord {
                _identity: None,
                branch: None,
                row: first,
                standing: Default::default(),
            }],
        ),
    );
    let generation = |revision: u64, branch_generation: u64| {
        RestoredMaterializedSnapshot::from_captured_generation(
            &executor,
            MaterializedGeneration::new(
                revision,
                branch_generation,
                schema.clone(),
                vec![MaterializedGenerationRecord {
                    _identity: None,
                    branch: None,
                    row: test_runtime_row([("value".to_string(), RuntimeValue::I64(2))]),
                    standing: Default::default(),
                }],
            ),
        )
    };
    installer
        .install(generation(2, 3))
        .assured("a newer snapshot is admissible");

    let refusal = installer
        .install(earlier)
        .expect_err("an earlier revision must not replace newer rows");
    assert!(
        matches!(
            refusal.current_context(),
            RuntimeStateOperationError::MaterializedSnapshotRevision {
                received: 1,
                current: 2
            }
        ),
        "{refusal:?}"
    );
    let refusal = installer
        .install(generation(4, 2))
        .expect_err("a snapshot from an earlier branch lifecycle is refused");
    assert!(
        matches!(
            refusal.current_context(),
            RuntimeStateOperationError::MaterializedSnapshotBranchGeneration {
                received: 2,
                current: 3
            }
        ),
        "{refusal:?}"
    );
    assert_eq!(
        installer
            .read()
            .record(&None)
            .assured("the current row exists")
            .row
            .value_at(0)
            .assured("the current column is valid"),
        Some(RuntimeValue::I64(2))
    );
}

#[test]
fn materialized_relay_accepts_a_lower_number_from_a_later_owner_run() {
    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .assured("valid executor budgets");
    let old_row = test_runtime_row([("value".to_string(), RuntimeValue::I64(50))]);
    let schema = old_row.arrow_schema();
    let placement = test_placement("owner_runs");
    placement
        .checkpoint_lineage
        .store(nervix_models::CheckpointLineage::new(11));
    let generation = |lineage: u64, revision: u64, row: RuntimeRow| {
        let mut restored = RestoredMaterializedSnapshot::from_captured_generation(
            &executor,
            MaterializedGeneration::new(
                revision,
                revision,
                schema.clone(),
                vec![MaterializedGenerationRecord {
                    _identity: None,
                    branch: None,
                    row,
                    standing: Default::default(),
                }],
            ),
        );
        restored.lineage = nervix_models::CheckpointLineage::new(lineage);
        restored
    };
    let state = Arc::new(ReplicatedMaterializedRelayState::restored(
        1,
        placement,
        schema.clone(),
        generation(10, 50, old_row),
    ));
    let local = ClusterNodeName::parse("node-2").assured("valid node name");
    let installer = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::new(
            Some(ClusterNodeName::parse("node-1").assured("valid node name")),
            vec![local.clone()],
            0,
        ),
        Some(&local),
        2,
    )
    .installer
    .assured("the local node can install a replica checkpoint");
    installer
        .install(generation(
            11,
            2,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(2))]),
        ))
        .assured("a later owner run wins despite lower local counters");
    assert_eq!(
        installer.read().current_revision(),
        nervix_models::CheckpointRevision::new(nervix_models::CheckpointLineage::new(11), 2)
    );
    assert!(
        installer
            .install(generation(
                10,
                100,
                test_runtime_row([("value".to_string(), RuntimeValue::I64(100))])
            ))
            .is_err()
    );
}

/// The records of a relay that no schedule placed, as the one task that changes them has them.
fn unplaced_records(relay: &str, row: &RuntimeRow) -> MaterializedRelayStateOriginator {
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        test_placement(relay),
        row.arrow_schema(),
    ));
    ReplicatedMaterializedRelayState::bind(&state, StateReplicationRoles::owned_by(None), None, 2)
        .originator
        .assured("an unplaced test relay holds its authoritative assignment")
}

/// The newest record of a branch can have been here all along, with older ones in other units.
/// The unit knows of those until the last of them is gone, whatever arrives for the branch
/// meanwhile.
#[test]
fn a_record_remembers_the_older_ones_elsewhere_until_the_last_of_them_is_gone() {
    let row = timestamped_row(1);
    let mut originator = unplaced_records("newest", &row);
    let beta = super::super::string_branch_key("tenant", "beta");
    originator
        .update_last_by_timestamp(&beta, row)
        .assured("the assignment remains authoritative")
        .assured("the record is the first one here");
    let [oldest, last] = [2, 1].map(nervix_models::Unit::partition);
    originator.note_move(&beta, RecordMove::Newest { last });

    originator.note_forgotten(&beta, oldest);
    originator
        .update_last_by_timestamp(&beta, timestamped_row(2))
        .assured("the assignment remains authoritative")
        .assured("a newer record replaces the one before");
    assert_eq!(
        originator.record_move(&beta),
        Some(RecordMove::Newest { last }),
        "one of the older records is left"
    );
    originator.note_forgotten(&beta, last);
    assert_eq!(originator.record_move(&beta), None);
}

/// A record a partition transition moved here is known by the unit it came from until that unit
/// forgets its own copy, whatever arrives for the branch meanwhile.
#[test]
fn a_claimed_record_remembers_its_origin_until_exactly_that_holder_forgets_it() {
    let row = timestamped_row(1);
    let mut originator = unplaced_records("claimed", &row);
    let beta = super::super::string_branch_key("tenant", "beta");
    let origin = ClaimOrigin {
        holder: nervix_models::Unit::partition(1),
        start: super::super::holder_start(3),
    };
    let claimed = |forgotten| Some(RecordMove::Claimed { origin, forgotten });

    // Without a record there is nothing to note.
    originator.note_move(&beta, RecordMove::Released);
    originator.note_forgotten(&beta, origin.holder);
    assert_eq!(originator.record_move(&beta), None);

    originator
        .update_last_by_timestamp(&beta, row)
        .assured("the assignment remains authoritative")
        .assured("the claimed record is the first one here");
    assert_eq!(originator.record_move(&beta), None);
    originator.note_move(
        &beta,
        RecordMove::Claimed {
            origin,
            forgotten: false,
        },
    );
    originator
        .update_last_by_timestamp(&beta, timestamped_row(2))
        .assured("the assignment remains authoritative")
        .assured("a newer record replaces the claimed one");
    originator.note_forgotten(&beta, nervix_models::Unit::partition(2));
    assert_eq!(
        originator.record_move(&beta),
        claimed(false),
        "another unit's copy says nothing about the one this record came from"
    );
    originator.note_forgotten(&beta, origin.holder);
    assert_eq!(originator.record_move(&beta), claimed(true));

    // The note ends with the record, and a unit's own record has none.
    originator
        .remove_key(&beta)
        .assured("the assignment remains authoritative")
        .assured("the branch has a record");
    assert_eq!(originator.record_move(&beta), None);
    originator
        .update_last_by_timestamp(&beta, timestamped_row(3))
        .assured("the assignment remains authoritative")
        .assured("the branch has no record before");
    assert_eq!(originator.record_move(&beta), None);
    originator.note_move(&beta, RecordMove::Released);
    originator.note_forgotten(&beta, origin.holder);
    assert_eq!(originator.record_move(&beta), Some(RecordMove::Released));
}

/// A record whose branch no list names remembers the confirmation it waits for, whatever a
/// transition does with it, until a list names the branch or the record ends.
#[test]
fn a_record_of_an_unlisted_branch_remembers_the_confirmation_it_waits_for() {
    let row = timestamped_row(1);
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        test_placement("unlisted"),
        row.arrow_schema(),
    ));
    let mut originator = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    )
    .originator
    .assured("an unplaced test relay holds its authoritative assignment");
    let beta = super::super::string_branch_key("tenant", "beta");
    let awaited = ListConfirmations::of_empty_unit().await_next();

    // Without a record there is nothing to note.
    originator.note_unlisted(&beta, awaited);
    assert_eq!(originator.awaited_listing(&beta), None);

    originator
        .update_last_by_timestamp(&beta, row)
        .assured("the assignment remains authoritative")
        .assured("the record is the first one here");
    assert_eq!(originator.awaited_listing(&beta), None);
    originator.note_unlisted(&beta, awaited);
    originator.note_move(&beta, RecordMove::Released);
    originator
        .update_last_by_timestamp(&beta, timestamped_row(2))
        .assured("the assignment remains authoritative")
        .assured("a newer record replaces the first one");
    assert_eq!(originator.awaited_listing(&beta), Some(awaited));

    originator.note_listed(&beta);
    assert_eq!(originator.awaited_listing(&beta), None);
    assert_eq!(originator.record_move(&beta), Some(RecordMove::Released));

    originator.note_unlisted(&beta, awaited);
    originator
        .remove_key(&beta)
        .assured("the assignment remains authoritative")
        .assured("the branch has a record");
    originator
        .update_last_by_timestamp(&beta, timestamped_row(3))
        .assured("the assignment remains authoritative")
        .assured("the branch has no record before");
    assert_eq!(originator.awaited_listing(&beta), None);
}

/// A snapshot of a later owner run may number its branches with a generation this node has
/// seen already. The waiters of the state's branches still wake for it, since they wait on
/// this node's count of changes, while a newer revision of the same run and generation, which
/// holds the same branches, wakes none.
#[nervix_primitives::test]
async fn a_later_owner_run_wakes_branch_waiters_with_a_branch_generation_seen_before() {
    use futures_util::FutureExt as _;

    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .assured("valid executor budgets");
    let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]);
    let schema = row.arrow_schema();
    let placement = test_placement("owner_run_branches");
    placement
        .checkpoint_lineage
        .store(nervix_models::CheckpointLineage::new(11));
    let generation = |lineage: u64, revision: u64, branch_generation: u64, tenant: &str| {
        let branch = BranchKey::from_fields([(
            nervix_models::FieldName::try_from("tenant".to_string())
                .assured("the test branch field name satisfies the field grammar"),
            RuntimeValue::String(tenant.to_string()),
        )])
        .assured("a one-field branch key is well formed");
        let mut restored = RestoredMaterializedSnapshot::from_captured_generation(
            &executor,
            MaterializedGeneration::new(
                revision,
                branch_generation,
                schema.clone(),
                vec![MaterializedGenerationRecord {
                    _identity: None,
                    branch: Some(branch),
                    row: row.clone(),
                    standing: Default::default(),
                }],
            ),
        );
        restored.lineage = nervix_models::CheckpointLineage::new(lineage);
        restored
    };
    let state = Arc::new(ReplicatedMaterializedRelayState::restored(
        1,
        placement,
        schema.clone(),
        generation(10, 50, 5, "acme"),
    ));
    let local = ClusterNodeName::parse("node-2").assured("valid node name");
    let installer = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::new(
            Some(ClusterNodeName::parse("node-1").assured("valid node name")),
            vec![local.clone()],
            0,
        ),
        Some(&local),
        2,
    )
    .installer
    .assured("the local node can install a replica checkpoint");
    let read = installer.read().clone();
    let before = read.held_branches();
    let seen = read.held_branch_changes();

    installer
        .install(generation(11, 2, 5, "globex"))
        .assured("a later owner run wins despite lower local counters");
    assert_eq!(
        state.branch_generation.load(Ordering::SeqCst),
        5,
        "the later run's branches carry the number the earlier run's did"
    );
    assert_ne!(read.held_branches(), before);
    assert!(
        read.held_branches_changed_since(seen)
            .now_or_never()
            .is_some(),
        "another owner run's branches wake the waiters"
    );

    let seen = read.held_branch_changes();
    installer
        .install(generation(11, 3, 5, "globex"))
        .assured("a newer revision of the same run installs");
    assert!(
        read.held_branches_changed_since(seen)
            .now_or_never()
            .is_none(),
        "a newer revision of the same run and branch generation holds the same branches"
    );
    installer
        .install(generation(11, 4, 6, "initech"))
        .assured("a newer branch generation of the same run installs");
    assert!(
        read.held_branches_changed_since(seen)
            .now_or_never()
            .is_some(),
        "a newer branch generation of the same run wakes the waiters"
    );
}

#[nervix_primitives::test]
async fn unparametrized_materialized_state_snapshot_restores_entries() {
    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .assured("the default execution configuration is internally consistent");
    let placement = test_placement("notifications");
    let record = test_runtime_row([(
        "value".to_string(),
        RuntimeValue::String("ready".to_string()),
    )]);
    let schema = record.arrow_schema();
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement.clone(),
        schema.clone(),
    ));
    let mut assignment = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    );
    let mut originator = assignment
        .originator
        .take()
        .assured("branch-local state is authoritative in this process");

    originator
        .update_last_by_timestamp(&None, record)
        .assured("the assignment remains authoritative")
        .assured("the first record should update state");
    let sealed = originator
        .read()
        .seal_after(&executor, &Runtime::new().inner.snapshot_staging, None)
        .await
        .assured("unparametrized materialized state should seal")
        .assured("a sealed generation should exist");

    let restored = RestoredMaterializedSnapshot::open_relay(
        &executor,
        &schema,
        SealedSource::artifact(sealed.artifact)
            .await
            .assured("the artifact opens"),
    )
    .await
    .assured("the sealed generation should open");
    let restored = Arc::new(ReplicatedMaterializedRelayState::restored(
        1, placement, schema, restored,
    ));
    let read = ReplicatedMaterializedRelayState::read(&restored);

    assert_eq!(
        read.record(&None)
            .assured("restored record should exist")
            .row
            .value_at(0)
            .assured("restored field should load"),
        Some(RuntimeValue::String("ready".to_string()))
    );
}

#[nervix_primitives::test]
async fn materialized_state_reads_selected_arrow_columns_by_index() {
    let record = test_runtime_row([
        (
            "status".to_string(),
            RuntimeValue::String("ready".to_string()),
        ),
        ("score".to_string(), RuntimeValue::I64(42)),
    ]);
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        test_placement("profiles"),
        record.arrow_schema(),
    ));
    let mut assignment = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    );
    let mut originator = assignment
        .originator
        .take()
        .assured("branch-local state is authoritative in this process");
    assert!(
        originator
            .update_last_by_timestamp(&None, record)
            .assured("the assignment remains authoritative")
            .is_some()
    );

    let row = originator
        .read()
        .record(&None)
        .assured("the materialized record should exist")
        .row;
    assert_eq!(
        [
            row.value_at(1).assured("the score column should load"),
            row.value_at(0).assured("the status column should load"),
        ],
        [
            Some(RuntimeValue::I64(42)),
            Some(RuntimeValue::String("ready".to_string())),
        ]
    );
}

#[nervix_primitives::test]
async fn a_sealed_generation_matches_the_revision_it_was_captured_at() {
    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .assured("the default execution configuration is internally consistent");
    let placement = test_placement("tenant_state");
    let first = test_runtime_row([(
        "value".to_string(),
        RuntimeValue::String("first".to_string()),
    )]);
    let schema = first.arrow_schema();
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement.clone(),
        schema.clone(),
    ));
    let mut assignment = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    );
    let mut originator = assignment
        .originator
        .take()
        .assured("branch-local state is authoritative in this process");
    let branch = BranchKey::from_fields([(
        nervix_models::FieldName::try_from("tenant".to_string())
            .assured("the test branch field name satisfies the field grammar"),
        RuntimeValue::String("acme".to_string()),
    )])
    .assured("a one-field branch key is well formed");
    originator
        .update_last_by_timestamp(&Some(branch.clone()), first)
        .assured("the assignment remains authoritative")
        .assured("the first record should update state");

    let captured = originator.read().capture();
    // Everything the live state does after the capture is invisible to it.
    originator
        .remove_key(&Some(branch))
        .assured("the assignment remains authoritative")
        .assured("removing the only branch should advance the revision");

    assert_eq!(captured.records().len(), 1);
    let sealed = captured
        .seal(&executor, &Runtime::new().inner.snapshot_staging)
        .await
        .assured("a captured generation should seal");
    assert_eq!(sealed.descriptor.revision, captured.revision());
    assert!(sealed.descriptor.revision < originator.read().current_lsm());
}

/// A unit that took a row over, or gave one away, reads from this whether its node has stored
/// that and told its replicas. An owner whose history moves on goes on with the rows it saved,
/// so what it saved of them still counts. The rows of another owner, which a replica installs
/// in their place, are numbered on their own: an earlier save of a higher number holds none of
/// them.
#[test]
fn a_save_counts_for_the_rows_it_was_made_of() {
    let executor = Executor::default();
    let placement = test_placement("tenant_state");
    let local = ClusterNodeName::parse("node-2").assured("the literal node name is valid");
    let owner = ClusterNodeName::parse("node-1").assured("the literal node name is valid");
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement.clone(),
        timestamped_row(1).arrow_schema(),
    ));
    let assign = |owner: &ClusterNodeName, replicas: Vec<ClusterNodeName>| {
        ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::new(Some(owner.clone()), replicas, 0),
            Some(&local),
            2,
        )
    };
    let persistence = assign(&owner, vec![local.clone()]).persistence;
    let read = persistence.read().clone();
    let install = |lineage: CheckpointLineage, revision: u64| {
        let mut snapshot =
            RestoredMaterializedSnapshot::from_captured_generation(&executor, read.capture());
        snapshot.lineage = lineage;
        snapshot.revision = revision;
        assign(&owner, vec![local.clone()])
            .installer
            .assured("a replica installs its owner's snapshots")
            .install(snapshot)
            .assured("a newer revision of the owner's rows is installed");
    };
    let first = CheckpointLineage::new(3);
    let later = CheckpointLineage::new(9);
    let next_owner = CheckpointLineage::new(12);
    assert_eq!(read.persisted_lsm(), Some(0));

    install(first, 4);
    assert_eq!(read.persisted_lsm(), None);
    persistence.record_persisted(CheckpointRevision::new(first, 4), first);
    assert_eq!(read.persisted_lsm(), Some(4));
    assert_eq!(read.offered_lsm(), None);
    assert_eq!(persistence.unoffered_lsm(), Some(4));
    persistence.record_offered();
    assert_eq!(read.offered_lsm(), Some(4));
    assert_eq!(persistence.unoffered_lsm(), None);

    placement.checkpoint_lineage.store(later);
    assert!(
        !persistence.is_dirty(),
        "a replica's copy stays filed under the history it came from"
    );
    let originator = assign(&local, Vec::new()).originator;
    assert!(originator.is_some(), "the node owns the rows from now on");
    assert_eq!(
        (read.persisted_lsm(), read.offered_lsm()),
        (Some(4), Some(4)),
        "the rows are the same ones, whatever history their owner goes on in"
    );
    assert!(persistence.is_dirty());
    persistence.record_persisted(CheckpointRevision::new(later, 4), first);
    assert_eq!(
        persistence.unoffered_lsm(),
        Some(4),
        "a later history offers the same rows again"
    );
    persistence.record_offered();

    install(next_owner, 2);
    assert_eq!(
        (read.persisted_lsm(), read.offered_lsm()),
        (None, None),
        "a save of other rows holds none of these, however high its number"
    );
}

/// A replica stores the copy its owner sent while the relay's checkpoint writer may still save
/// what this node held before. The store keeps the newer copy whichever ends last, and so does
/// what counts as stored: a number of an ended history is no reason to take it back.
#[test]
fn a_save_that_ends_late_takes_no_newer_one_back() {
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        test_placement("tenant_state"),
        timestamped_row(1).arrow_schema(),
    ));
    let persistence = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    )
    .persistence;
    let copied = CheckpointRevision::new(CheckpointLineage::new(9), 2);
    persistence.record_persisted(copied, copied.lineage);

    for late in [
        CheckpointRevision::new(CheckpointLineage::new(3), 7),
        CheckpointRevision::new(CheckpointLineage::new(9), 1),
    ] {
        persistence.record_persisted(late, late.lineage);
        assert_eq!(persistence.last_persisted_revision(), copied);
    }

    let next = CheckpointRevision::new(CheckpointLineage::new(9), 3);
    persistence.record_persisted(next, next.lineage);
    assert_eq!(persistence.last_persisted_revision(), next);
}

/// The writer saves ahead of its interval only for a revision that nothing has saved, and one
/// such save serves everything asked for before it.
#[nervix_primitives::test]
async fn a_save_is_asked_for_once_and_only_until_one_served_it() {
    let placement = test_placement("tenant_state");
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement.clone(),
        timestamped_row(1).arrow_schema(),
    ));
    let assignment = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    );
    let originator = assignment
        .originator
        .assured("branch-local state is authoritative in this process");
    let persistence = assignment.persistence;
    let mut requested = persistence.requested_saves();
    let lineage = placement.checkpoint_lineage.current();
    let mut is_asked_for = || requested.next().now_or_never().is_some();

    for revision in [1, 2, 1] {
        originator.request_save(revision);
    }
    assert!(is_asked_for(), "a revision nothing saved is asked for");
    assert!(!is_asked_for(), "one save serves all three requests");

    persistence.record_persisted(CheckpointRevision::new(lineage, 2), lineage);
    originator.request_save(2);
    assert!(!is_asked_for(), "a saved revision asks for nothing");

    originator.request_save(3);
    persistence.record_persisted(CheckpointRevision::new(lineage, 3), lineage);
    assert!(
        !is_asked_for(),
        "a save that came first has served the request"
    );

    placement
        .checkpoint_lineage
        .store(CheckpointLineage::new(9));
    originator.request_save(3);
    assert!(
        !is_asked_for(),
        "the rows are saved, whatever history their owner goes on in"
    );
    originator.request_save(4);
    assert!(is_asked_for(), "a change since is not");
}

/// The replicas are offered a row ahead of the regular save when its former unit waits for
/// that. They never hear that way that this unit gave a row away: their copy of it can be the
/// last one beside its new unit.
#[nervix_primitives::test]
async fn an_offer_is_asked_for_unless_it_would_tell_of_a_row_given_away() {
    let placement = test_placement("tenant_state");
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement.clone(),
        timestamped_row(1).arrow_schema(),
    ));
    let assignment = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    );
    let mut originator = assignment
        .originator
        .assured("branch-local state is authoritative in this process");
    let persistence = assignment.persistence;
    let mut requested = persistence.requested_saves();
    let lineage = placement.checkpoint_lineage.current();
    let mut is_asked_for = || requested.next().now_or_never().is_some();
    let store = |revision| {
        persistence.record_persisted(CheckpointRevision::new(lineage, revision), lineage);
    };
    let branches = ["claimed", "given away", "ended"]
        .map(|name| crate::runtime::test_fixtures::string_branch_key("tenant", name));
    for branch in &branches {
        originator
            .update_last_by_timestamp(branch, timestamped_row(1))
            .assured("the state's own assignment writes its rows");
    }
    let [_, given_away, ended] = &branches;

    assert!(!persistence.offer_is_requested());
    originator.request_offer(3);
    assert!(is_asked_for(), "nothing stored or offered the row yet");
    store(3);
    assert!(persistence.offer_is_requested());
    persistence.record_offered();
    assert!(!persistence.offer_is_requested());
    originator.request_offer(3);
    assert!(!is_asked_for(), "an offered row asks for nothing");

    // A branch that ended leaves the replicas at once, as it always did.
    assert_eq!(
        originator
            .remove_key(ended)
            .assured("the state's own assignment removes its rows"),
        Some(4)
    );
    originator.request_offer(4);
    assert!(is_asked_for());
    store(4);
    assert!(persistence.offer_is_requested());
    persistence.record_offered();

    assert_eq!(
        originator
            .forget_key(given_away)
            .assured("the state's own assignment removes its rows"),
        Some(5)
    );
    assert!(!is_asked_for(), "a removal alone asks for no save");
    originator.request_offer(5);
    assert!(
        !is_asked_for(),
        "the regular save offers a row together with a row given away"
    );
    originator.request_save(5);
    assert!(is_asked_for(), "this node stores the removal at once");
    store(5);
    assert!(
        !persistence.offer_is_requested(),
        "the save that stored the removal tells the replicas nothing"
    );

    persistence.record_offered();
    originator.request_offer(6);
    assert!(
        is_asked_for(),
        "the replicas heard of the removal with the regular save"
    );
}

#[nervix_primitives::test]
async fn an_already_current_requester_is_answered_without_a_new_generation() {
    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .assured("the default execution configuration is internally consistent");
    let placement = test_placement("tenant_state");
    let record = test_runtime_row([(
        "value".to_string(),
        RuntimeValue::String("ready".to_string()),
    )]);
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement,
        record.arrow_schema(),
    ));
    let mut assignment = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    );
    let mut originator = assignment
        .originator
        .take()
        .assured("branch-local state is authoritative in this process");
    let revision = originator
        .update_last_by_timestamp(&None, record)
        .assured("the assignment remains authoritative")
        .assured("the first record should update state");

    assert!(
        originator
            .read()
            .seal_after(
                &executor,
                &Runtime::new().inner.snapshot_staging,
                Some(nervix_models::CheckpointRevision::new(
                    originator.read().placement().checkpoint_lineage.current(),
                    revision
                ))
            )
            .await
            .assured("an already-current requester is answered")
            .is_none()
    );
}

#[nervix_primitives::test]
async fn an_evicted_branch_is_not_resurrected_by_an_earlier_generation() {
    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .assured("the default execution configuration is internally consistent");
    let placement = test_placement("tenant_state");
    let record = test_runtime_row([(
        "value".to_string(),
        RuntimeValue::String("ready".to_string()),
    )]);
    let schema = record.arrow_schema();
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement.clone(),
        schema.clone(),
    ));
    let mut owner = ReplicatedMaterializedRelayState::bind(
        &state,
        StateReplicationRoles::owned_by(None),
        None,
        2,
    );
    let mut originator = owner
        .originator
        .take()
        .assured("branch-local state is authoritative in this process");
    let branch = BranchKey::from_fields([(
        nervix_models::FieldName::try_from("tenant".to_string())
            .assured("the test branch field name satisfies the field grammar"),
        RuntimeValue::String("acme".to_string()),
    )])
    .assured("a one-field branch key is well formed");
    originator
        .update_last_by_timestamp(&Some(branch.clone()), record)
        .assured("the assignment remains authoritative")
        .assured("the first record should update state");
    let earlier = originator
        .read()
        .seal_after(&executor, &Runtime::new().inner.snapshot_staging, None)
        .await
        .assured("the owner should seal")
        .assured("a sealed generation should exist");
    originator
        .remove_key(&Some(branch))
        .assured("the assignment remains authoritative")
        .assured("eviction should advance the revision");

    // A replica that already followed the eviction refuses the generation from before it.
    let replica_state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement.clone(),
        schema.clone(),
    ));
    replica_state.branch_generation.store(2, Ordering::SeqCst);
    let local = ClusterNodeName::try_from("node-2".to_string())
        .assured("the test node name satisfies the node grammar");
    let mut replica = ReplicatedMaterializedRelayState::bind(
        &replica_state,
        StateReplicationRoles::new(
            Some(
                ClusterNodeName::try_from("node-1".to_string())
                    .assured("the test node name satisfies the node grammar"),
            ),
            vec![local.clone()],
            0,
        ),
        Some(&local),
        2,
    );
    let installer = replica
        .installer
        .take()
        .assured("a replica may install snapshots");
    let restored = RestoredMaterializedSnapshot::open_relay(
        &executor,
        &schema,
        SealedSource::artifact(earlier.artifact)
            .await
            .assured("the artifact opens"),
    )
    .await
    .assured("the sealed generation should open");

    assert!(installer.install(restored).is_err());
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_interleavings;
    use nervix_primitives::{sync::blocking::mpsc, thread};

    use super::*;

    /// An originator replaces a branch's record while another thread holds the assignment
    /// barrier, which that thread releases only after the update has returned.
    fn originator_update_under_a_held_barrier() {
        let record = test_runtime_row([(
            "value".to_string(),
            RuntimeValue::String("ready".to_string()),
        )]);
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            test_placement("tenant_state"),
            record.arrow_schema(),
        ));
        let mut assignment = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        );
        let mut originator = assignment
            .originator
            .take()
            .assured("branch-local state is authoritative in this process");
        // A branch's first record adds the branch itself; the update after it only replaces
        // that branch's record.
        originator
            .update_last_by_timestamp(&None, record.clone())
            .assured("the assignment remains authoritative");
        let (held_tx, held_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let barrier = thread::spawn({
            let state = state.clone();
            move || {
                state.assignment.serialize(|| {
                    held_tx
                        .send(())
                        .assured("the model keeps the receiver until the barrier is held");
                    release_rx
                        .recv()
                        .assured("the model releases the barrier once the update returned");
                });
            }
        });
        held_rx
            .recv()
            .assured("the barrier thread reports once it holds the barrier");

        // The barrier stays held until the update returns, so an update that waited for it
        // would leave every thread blocked, which Shuttle reports as a deadlock.
        let updated = originator.update_last_by_timestamp(
            &None,
            record.with_ingested_at_watermarks(nervix_models::Timestamp::from_unix_nanos(1)),
        );
        release_tx
            .send(())
            .assured("the barrier thread waits for its release");
        barrier.join().assured(
            "Shuttle fails the whole execution when a model thread panics, so no join observes one",
        );

        assert!(
            matches!(updated, Ok(Some(2))),
            "the originator update was refused while the assignment barrier was held"
        );
    }

    /// A capture holds the assignment barrier while it reads every record. An originator update
    /// that queued behind that barrier would stall the relay-state task for the whole capture.
    #[test]
    fn shuttle_an_originator_update_proceeds_while_the_assignment_barrier_is_held() {
        check_interleavings(originator_update_under_a_held_barrier);
    }

    /// The task of a replica stores what the relay's owner sent while the relay's checkpoint
    /// writer ends a save of what this node held in an ended history. The replica names what
    /// counts as stored to the owner, so the late save must never take it back.
    #[test]
    fn shuttle_a_save_that_ends_beside_a_newer_one_never_takes_it_back() {
        check_interleavings(|| {
            let state = Arc::new(ReplicatedMaterializedRelayState::new(
                1,
                test_placement("state"),
                timestamped_row(1).arrow_schema(),
            ));
            let persistence = ReplicatedMaterializedRelayState::bind(
                &state,
                StateReplicationRoles::owned_by(None),
                None,
                2,
            )
            .persistence;
            let held_before = CheckpointRevision::new(CheckpointLineage::new(3), 7);
            let copied = CheckpointRevision::new(CheckpointLineage::new(9), 2);
            let writer = thread::spawn({
                let persistence = persistence.clone();
                move || persistence.record_persisted(held_before, held_before.lineage)
            });
            persistence.record_persisted(copied, copied.lineage);
            assert_eq!(persistence.last_persisted_revision(), copied);
            writer.join().assured("the checkpoint writer finishes");
            assert_eq!(persistence.last_persisted_revision(), copied);
        });
    }

    #[test]
    fn shuttle_replica_synchronization_preserves_the_restored_materialized_revision() {
        check_interleavings(replica_race_preserves_the_restored_revision);
    }

    #[test]
    fn shuttle_materialized_capture_names_exactly_its_branch_generation() {
        check_interleavings(|| {
            let row = timestamped_row(1);
            let state = Arc::new(ReplicatedMaterializedRelayState::new(
                1,
                test_placement("state"),
                row.arrow_schema(),
            ));
            let mut originator = ReplicatedMaterializedRelayState::bind(
                &state,
                StateReplicationRoles::owned_by(None),
                None,
                2,
            )
            .originator
            .assured("owner originates");
            let alpha = super::super::super::string_branch_key("tenant", "alpha");
            let beta = super::super::super::string_branch_key("tenant", "beta");
            originator
                .update_last_by_timestamp(&alpha, row)
                .assured("alpha starts");
            originator
                .update_last_by_timestamp(&beta, timestamped_row(2))
                .assured("beta starts");
            let writer = thread::spawn({
                let alpha = alpha.clone();
                let beta = beta.clone();
                move || {
                    originator
                        .update_last_by_timestamp(&alpha, timestamped_row(3))
                        .assured("existing branch updates during capture");
                    originator
                        .remove_key(&beta)
                        .assured("beta leaves its lifecycle");
                }
            });
            let generation = ReplicatedMaterializedRelayState::read(&state).capture();
            let branches = generation
                .records()
                .iter()
                .map(|record| record.branch.clone())
                .collect::<Vec<_>>();
            assert_eq!(
                branches,
                match generation.branch_generation() {
                    2 => vec![alpha.clone(), beta],
                    3 => vec![alpha],
                    other => panic!("unexpected branch generation {other}"),
                }
            );
            assert!(generation.revision() >= 2);
            writer.join().assured("writer finishes");
        });
    }
}
