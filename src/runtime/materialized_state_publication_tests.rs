//! Layer: test harness.
//! Owns: materialized owner selection, publication lifetimes and complete snapshot properties.
//! May depend on: the production materialized owner, Arrow carriers and shared model harness.
//! Must not know: control-plane transactions or publication backend internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use ahash::HashMap;
use nervix_models::{
    CreateSchema, DomainName, FieldName, ModelKind, ModelName, ParseAsType, SchemaField,
    SchemaFingerprint, SchemaName, SettingDefinition as _, Timestamp,
};

use super::{offers::OwnedRows, *};
use crate::{
    runtime::{
        CopySelection, PersistedRuntimeStateEntry, RestoreStagingMaxBytes, RetainedStateOpening,
        RuntimeState, RuntimeStateStore,
        materialized_snapshot::{LaidOutGeneration, SealedSource},
        snapshot_staging::{SnapshotStaging, StagedSnapshotWriter},
    },
    runtime_schema::{RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeValue, compile_schema},
};

fn placement() -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: DomainName::parse("publication").assured("valid test domain"),
        state: RuntimeState::MaterializedRelay {
            schema: SchemaFingerprint::from_digest([7; 32]),
        },
        kind: ModelKind::Relay,
        identifier: ModelName::parse("profiles").assured("valid test relay"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    }
}

fn key(tenant: &str) -> Option<BranchKey> {
    Some(
        BranchKey::from_fields([(
            FieldName::parse("tenant").assured("valid test field"),
            RuntimeValue::String(tenant.to_string()),
        )])
        .assured("one typed branch field is valid"),
    )
}

fn row(value: i64, low: i64, high: i64) -> RuntimeRow {
    row_of(&columns([value]), 0, low, high)
}

/// The columns of one batch with a row for each of `values`. Every third row has no note.
fn columns(values: impl IntoIterator<Item = i64>) -> Arc<RuntimeRecordBatch> {
    let schema = compile_schema(&CreateSchema {
        labels: Default::default(),
        name: SchemaName::parse("profiles").assured("valid fixture schema"),
        fields: [
            ("value", ParseAsType::I64, false, false),
            ("note", ParseAsType::String, true, true),
            ("enabled", ParseAsType::Bool, false, false),
        ]
        .into_iter()
        .map(|(name, ty, optional, sensitive)| SchemaField {
            name: FieldName::parse(name).assured("valid fixture field"),
            ty,
            optional,
            sensitive,
        })
        .collect(),
    });
    let rows = values.into_iter().map(|value| {
        let mut fields = vec![
            ("value".to_string(), RuntimeValue::I64(value)),
            ("enabled".to_string(), RuntimeValue::Bool(value % 2 == 0)),
        ];
        if value % 3 != 0 {
            fields.push((
                "note".to_string(),
                RuntimeValue::String(format!("row-{value}")),
            ));
        }
        fields
    });
    Arc::new(
        schema
            .batch_from_test_rows(rows)
            .assured("valid typed fixture columns"),
    )
}

/// Row `index` of `columns`, ingested between `low` and `high`.
fn row_of(columns: &Arc<RuntimeRecordBatch>, index: usize, low: i64, high: i64) -> RuntimeRow {
    RuntimeRow::new(
        columns.clone(),
        index,
        RuntimeRecordMetadata::from_ingested_at_watermarks(
            Timestamp::from_unix_nanos(low),
            Timestamp::from_unix_nanos(high),
        ),
    )
    .assured("the fixture has this row")
}

fn owner(state: &Arc<ReplicatedMaterializedRelayState>) -> MaterializedRelayStateOriginator {
    ReplicatedMaterializedRelayState::bind(state, StateReplicationRoles::owned_by(None), None, 2)
        .originator
        .assured("an unassigned branch originates locally")
}

fn assert_row(actual: &RuntimeRow, expected: &RuntimeRow) {
    assert_eq!(actual.arrow_schema(), expected.arrow_schema());
    assert_eq!(
        actual.metadata().to_remote(),
        expected.metadata().to_remote()
    );
    for index in 0..expected.arrow_schema().fields().len() {
        assert_eq!(
            actual.value_at(index).assured("valid restored column"),
            expected.value_at(index).assured("valid original column")
        );
    }
}

fn assert_records(
    actual: &[MaterializedGenerationRecord],
    expected: &HashMap<Option<BranchKey>, RuntimeRow>,
) {
    assert_eq!(actual.len(), expected.len());
    for record in actual {
        assert_row(
            &record.row,
            expected
                .get(&record.branch)
                .assured("exact branch identity"),
        );
    }
}

#[test]
fn established_updates_retain_membership_and_arrow_payloads_and_keep_timestamp_ties() {
    let first = row(1, -2, 4);
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement(),
        first.arrow_schema(),
    ));
    let mut originator = owner(&state);
    let branch = key("acme");
    assert_eq!(
        originator
            .update_last_by_timestamp(&branch, first.clone())
            .assured("current assignment"),
        Some(1)
    );
    let membership = state.publications.entries.load_full();
    let published = membership.get(&branch).assured("installed branch").clone();
    let captured = originator.read().capture();
    for rejected in [row(2, -1, 3), row(3, -3, 4), row(4, -2, 4)] {
        assert_eq!(
            originator
                .update_last_by_timestamp(&branch, rejected)
                .assured("current assignment"),
            None
        );
        assert_eq!(originator.read().current_lsm(), 1);
        assert_row(
            &originator.read().record(&branch).assured("live row").row,
            &first,
        );
    }
    let second = row(5, -1, 4);
    assert_eq!(
        originator
            .update_last_by_timestamp(&branch, second.clone())
            .assured("current assignment"),
        Some(2)
    );
    assert!(
        StdArc::ptr_eq(&membership, &state.publications.entries.load_full()),
        "replacement never republishes branch membership"
    );
    assert_eq!(state.branch_generation.load(Ordering::SeqCst), 1);
    let current = published.load_full().assured("published replacement");
    assert_row(&current.row, &second);
    assert!(
        Arc::ptr_eq(current.row.batch(), second.batch()),
        "publication shares the Arrow carrier"
    );
    assert_row(&captured.records()[0].row, &first);
    assert!(Arc::ptr_eq(
        captured.records()[0].row.batch(),
        first.batch()
    ));
    let third = row(6, -8, 5);
    assert_eq!(
        originator
            .update_last_by_timestamp(&branch, third.clone())
            .assured("current assignment"),
        Some(3)
    );
    assert_row(
        &originator.read().record(&branch).assured("live row").row,
        &third,
    );
}

#[nervix_primitives::test]
async fn materialized_branch_eviction_withdraws_its_record_before_recreation() {
    use crate::runtime::{Runtime, install_unpaced_test_domain, junction_branch_template};

    let runtime = Runtime::default();
    let placed = placement();
    install_unpaced_test_domain(&runtime, &placed.domain);
    let branch_key = key("acme");
    let mut branch = junction_branch_template("joining", "incoming")
        .instantiate(
            &runtime,
            &placed.domain,
            branch_key.clone(),
            1,
            crate::runtime::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the branch installs")
        .into_inner();
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placed.clone(),
        row(1, 1, 1).arrow_schema(),
    ));
    let mut originator = owner(&state);
    originator
        .update_last_by_timestamp(&branch_key, row(1, 1, 1))
        .assured("current assignment");
    let read = originator.read().clone();
    branch.materialized_states.insert(
        nervix_models::RelayName::from(&placed.identifier),
        originator,
    );
    branch.evict().await;
    assert!(
        read.record(&branch_key).is_none(),
        "branch eviction must withdraw its materialized publication"
    );
    let recreated = owner(&state);
    assert!(recreated.read().record(&branch_key).is_none());
}

#[test]
fn eviction_ends_retained_publications_and_recreation_gets_a_fresh_lifetime() {
    let first = row(1, 1, 1);
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement(),
        first.arrow_schema(),
    ));
    let mut originator = owner(&state);
    let (acme, beta) = (key("acme"), key("beta"));
    originator
        .update_last_by_timestamp(&acme, first.clone())
        .assured("current assignment");
    originator
        .update_last_by_timestamp(&beta, row(2, 2, 2))
        .assured("current assignment");
    let membership = state.publications.entries.load_full();
    let retained = membership.get(&acme).assured("installed branch").clone();
    let captured = originator.read().capture();
    assert_eq!(
        originator.remove_key(&acme).assured("current assignment"),
        Some(3)
    );
    assert!(retained.load_full().is_none());
    assert!(originator.read().record(&acme).is_none());
    assert!(originator.read().record(&beta).is_some());
    assert_eq!(
        originator.remove_key(&acme).assured("current assignment"),
        None
    );
    assert_eq!(state.branch_generation.load(Ordering::SeqCst), 3);
    let recreated = row(3, 0, 0);
    assert_eq!(
        originator
            .update_last_by_timestamp(&acme, recreated.clone())
            .assured("current assignment"),
        Some(4)
    );
    let current = state.publications.entries.load_full();
    assert!(!Arc::ptr_eq(
        &retained,
        current.get(&acme).assured("recreated branch")
    ));
    assert!(
        retained.load_full().is_none(),
        "an ended publication never attaches to a replacement"
    );
    assert_row(
        &originator.read().record(&acme).assured("recreated row").row,
        &recreated,
    );
    assert_row(
        &captured
            .records()
            .iter()
            .find(|record| record.branch == acme)
            .assured("captured branch")
            .row,
        &first,
    );
}

#[nervix_primitives::test]
async fn each_materialized_relay_installs_its_branch_owner_in_the_same_routing_epoch() {
    use crate::runtime::*;

    let runtime = Runtime::default();
    let placed = placement();
    install_unpaced_test_domain(&runtime, &placed.domain);
    let mut branch = junction_branch_template("joining", "incoming")
        .instantiate(
            &runtime,
            &placed.domain,
            key("acme"),
            1,
            crate::runtime::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the branch installs")
        .into_inner();
    let mut specs = HashMap::default();
    for name in ["profiles", "rules"] {
        let relay = RelayName::parse(name).assured("valid relay");
        publish_state_identity(
            &runtime,
            &placed.domain,
            ModelKind::Relay,
            ModelName::from(&relay),
        );
        specs.insert(
            relay,
            RuntimeMaterializedRelaySpec::new(
                row(1, 1, 1).arrow_schema(),
                VmSchemaSensitivity::default(),
                ResolvedParametrization::unparametrized(),
            ),
        );
    }
    // Reconciliation reads the routing the runtime publishes, as a schedule leaves it, so the test
    // publishes the routing it gives the branch.
    let published = StdArc::new(DomainRoutingSnapshot {
        materialized_stream_reads: runtime.materialized_relay_publications(
            &placed.domain,
            &specs,
            &HashMap::default(),
        ),
        materialized_stream_specs: specs,
        ..DomainRoutingSnapshot::default()
    });
    let routing = runtime
        .inner
        .domain_routings
        .get(&placed.domain)
        .verified("the test domain publishes its routing")
        .clone();
    routing.store(StdArc::clone(&published));
    branch.routing_snapshot = Some(published);
    for name in ["profiles", "rules"] {
        let relay = RelayName::parse(name).assured("valid relay");
        branch.reconcile_materialized_state_membership(&relay).await;
        assert!(
            branch.materialized_states.contains_key(&relay),
            "every relay must install its own originating branch capability"
        );
    }
    branch
        .reconcile_materialized_state_membership(
            &RelayName::parse("incoming").assured("valid relay"),
        )
        .await;
    assert_eq!(branch.materialized_states.len(), 2);
}

#[nervix_primitives::test]
async fn a_rebinding_keeps_the_sealed_bytes_of_the_current_revision() {
    let executor = Executor::new(nervix_execution::ExecutionConfig::default())
        .assured("valid executor budgets");
    let runtime = super::super::Runtime::new();
    let first = row(1, 1, 1);
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement(),
        first.arrow_schema(),
    ));
    let mut predecessor = owner(&state);
    predecessor
        .update_last_by_timestamp(&None, first.clone())
        .assured("current assignment");
    let sealed = predecessor
        .read()
        .seal_after(&executor, &runtime.inner.snapshot_staging, None)
        .await
        .assured("seal succeeds")
        .assured("one revision exists");
    let mut successor = owner(&state);
    assert!(
        predecessor
            .update_last_by_timestamp(&None, row(2, 2, 2))
            .is_err()
    );
    assert!(predecessor.remove_key(&None).is_err());
    let current = successor
        .read()
        .seal_after(&executor, &runtime.inner.snapshot_staging, None)
        .await
        .assured("seal succeeds")
        .assured("one revision exists");
    assert_eq!(
        current.descriptor, sealed.descriptor,
        "the retained copy of a revision answers under every assignment"
    );
    let mut sealed_again = successor
        .read()
        .capture()
        .seal(&executor, &runtime.inner.snapshot_staging)
        .await
        .assured("the successor's own capture seals");
    // Sealing a capture leaves naming the owner's history to its caller.
    sealed_again.descriptor.lineage = sealed.descriptor.lineage;
    assert_eq!(
        sealed_again.descriptor, sealed.descriptor,
        "a sealed copy says nothing about the assignment it was captured under"
    );
    successor
        .update_last_by_timestamp(&None, row(3, 3, 3))
        .assured("successor originates");
}

/// How long a test waits for an operation nothing holds back any more.
const PROGRESS: std::time::Duration = std::time::Duration::from_secs(20);

/// A staging area of `mebibytes`, each of which one staged file takes at least one of.
fn staging_of(
    executor: &Executor,
    mebibytes: u64,
) -> (tempfile::TempDir, crate::runtime::SnapshotStaging) {
    let directory = tempfile::tempdir().assured("the staging directory opens");
    let staging = crate::runtime::SnapshotStaging::new(
        directory.path().to_path_buf(),
        executor.clone(),
        crate::runtime::SnapshotStagingLimits {
            staging_bytes: mebibytes
                .checked_mul(1024 * 1024)
                .assured("a test staging area is small"),
        },
    );
    (directory, staging)
}

/// The state store of a node and its staging area, through which its relays are saved.
struct SavingNode {
    executor: Executor,
    staging: SnapshotStaging,
    store: Arc<RuntimeStateStore>,
    _directories: [tempfile::TempDir; 2],
}

impl SavingNode {
    /// A node whose staging area takes `mebibytes`.
    fn with_mebibytes(mebibytes: u64) -> Self {
        let executor = Executor::default();
        let (staging_directory, staging) = staging_of(&executor, mebibytes);
        let state_directory = tempfile::tempdir().assured("the state directory opens");
        let database = fjall::Database::builder(state_directory.path())
            .open()
            .assured("the state database opens");
        let store = RuntimeStateStore::from_database(
            database,
            executor.clone(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("an empty database opens as a state store");
        Self {
            executor,
            staging,
            store: Arc::new(store),
            _directories: [staging_directory, state_directory],
        }
    }

    /// Takes one mebibyte of the staging area for as long as the file is kept.
    async fn fill(&self) -> StagedSnapshotWriter {
        self.staging
            .stage(1)
            .await
            .assured("the staging area has a mebibyte left")
    }

    /// Saves what `relay` holds, and returns the copy the store selects afterwards.
    async fn save(
        &self,
        relay: &MaterializedRelayStateRead,
        when: CopySelection,
    ) -> PersistedRuntimeStateEntry {
        let save = relay.save_after(&self.store, &self.executor, &self.staging, None, when);
        let saved = nervix_primitives::time::timeout(PROGRESS, save)
            .await
            .expect("a save waits for no room another file holds")
            .assured("the save succeeds");
        assert_eq!(
            saved.map(|revision| revision.lsm),
            Some(relay.current_lsm()),
            "a save that names no earlier revision writes the current one"
        );
        self.store
            .latest_snapshot(relay.placement())
            .assured("the stored copy reads")
            .assured("the store holds a copy")
    }

    /// Saves what `relay` holds, and returns the stored payload bytes.
    async fn save_payload(
        &self,
        relay: &MaterializedRelayStateRead,
        when: CopySelection,
    ) -> Vec<u8> {
        self.save(relay, when).await.payload
    }
}

/// A relay that keeps one row for each of `count` branches.
fn relay_of_branches(count: i64) -> MaterializedRelayStateOriginator {
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement(),
        row(1, 1, 1).arrow_schema(),
    ));
    let mut originator = owner(&state);
    for value in 1..=count {
        originator
            .update_last_by_timestamp(&key(&format!("tenant-{value}")), row(value, value, value))
            .assured("current assignment");
    }
    originator
}

/// A relay that keeps one row, with the originator that may still change it.
fn relay_of_one_row(value: i64) -> MaterializedRelayStateOriginator {
    let first = row(value, 1, 1);
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement(),
        first.arrow_schema(),
    ));
    let mut originator = owner(&state);
    originator
        .update_last_by_timestamp(&None, first)
        .assured("current assignment");
    originator
}

/// A save that finds the staging area full stores the bytes its file would have held, whether they
/// fit one stored chunk or take several, and keeps nothing for other nodes.
#[nervix_primitives::test]
async fn rows_saved_while_the_staging_area_is_full_are_the_bytes_of_their_file() {
    for (branches, chunks) in [(1, 0), (2_000, 2)] {
        let through_file = SavingNode::with_mebibytes(8)
            .save(relay_of_branches(branches).read(), CopySelection::Newer)
            .await;
        assert!(
            through_file.payload.len() > chunks * 64 * 1024,
            "a container of {} bytes does not fill {chunks} chunks",
            through_file.payload.len()
        );

        let node = SavingNode::with_mebibytes(1);
        let _held = node.fill().await;
        let relay = relay_of_branches(branches);
        let direct = node.save(relay.read(), CopySelection::Newer).await;
        assert_eq!(direct.revision(), through_file.revision());
        assert!(
            direct.payload == through_file.payload,
            "both ways of saving {branches} rows store the same bytes"
        );
        assert!(
            relay.read().sealed_at(direct.revision()).is_none(),
            "a save without a file keeps none"
        );
    }
}

/// Rows described to another node without a file stay at hand for it only until the relay saves
/// newer ones, so they never keep replaced rows alive for longer than one save takes to come.
#[nervix_primitives::test]
async fn rows_described_without_a_file_are_kept_until_newer_ones_are_saved() {
    let node = SavingNode::with_mebibytes(1);
    let _held = node.fill().await;
    let mut relay = relay_of_one_row(1);
    let described = relay
        .read()
        .describe_after(&node.executor, &node.staging, None)
        .await
        .assured("one row is described")
        .assured("the other node holds nothing yet");
    let revision = CheckpointRevision::new(described.lineage, described.revision);

    node.save(relay.read(), CopySelection::Newer).await;
    let offered = relay
        .read()
        .offered_at(revision, &node.executor)
        .await
        .assured("the described rows are encoded again")
        .assured("a save of the same rows leaves them to the node that was told of them");
    assert_eq!(offered.length, described.length);
    assert!(matches!(offered.source, OfferedSource::Rows(_)));
    drop(offered);

    relay
        .update_last_by_timestamp(&None, row(2, 2, 2))
        .assured("current assignment");
    node.save(relay.read(), CopySelection::Newer).await;
    assert!(
        relay.read().state.offered.lock().is_none(),
        "a save of newer rows lets go of the described ones"
    );
}

/// A move's save replaces an existing copy of the same revision, which a periodic save keeps.
#[nervix_primitives::test]
async fn a_moves_save_replaces_the_copy_of_an_earlier_assignment() {
    for full in [false, true] {
        let node = SavingNode::with_mebibytes(1);
        let _held = if full { Some(node.fill().await) } else { None };
        let first = relay_of_one_row(1);
        let saved = node.save_payload(first.read(), CopySelection::Newer).await;
        let successor = relay_of_one_row(2);
        assert_eq!(
            successor.read().current_lsm(),
            first.read().current_lsm(),
            "both relays are at the same revision"
        );

        let kept = node
            .save_payload(successor.read(), CopySelection::Newer)
            .await;
        assert_eq!(kept, saved, "a periodic save keeps the copy it finds");
        let moved = node
            .save_payload(successor.read(), CopySelection::NotOlder)
            .await;
        assert_ne!(moved, saved, "a move's save replaces a same-revision copy");
    }
}

/// The assignment a save captured its rows under can end while they are encoded. Such a save
/// stores nothing, as this node no longer owns what it captured.
#[nervix_primitives::test]
async fn rows_of_an_ended_assignment_are_not_saved() {
    let node = SavingNode::with_mebibytes(1);
    let relay = relay_of_one_row(1);
    let assignment = relay.read().state.assignment.current_binding();
    let rows = LaidOutGeneration::of(relay.read().capture(), &node.executor)
        .assured("one row is laid out");
    let _successor = owner(&relay.read().state);
    let owned = OwnedRows {
        relay: relay.read(),
        assignment,
        rows: &rows,
    };
    let refused = RuntimeStateStore::save_in_chunks(
        &node.store,
        relay.read().placement(),
        CheckpointRevision::new(CheckpointLineage::new(0), relay.read().current_lsm()),
        &owned,
        CopySelection::Newer,
        &node.executor,
    )
    .await
    .expect_err("the captured assignment has ended");
    assert!(
        matches!(
            refused.downcast_ref::<MaterializedSnapshotError>(),
            Some(MaterializedSnapshotError::OwnershipChanged { .. })
        ),
        "{refused:?}"
    );
    assert!(
        node.store
            .latest_snapshot(relay.read().placement())
            .assured("the store reads")
            .is_none(),
        "nothing is stored for the ended assignment"
    );
}

/// A save needs the room of the one file it leaves, not that of its parts beside it.
#[nervix_primitives::test]
async fn a_save_takes_the_room_of_its_file_once() {
    let executor = Executor::default();
    let (_directory, staging) = staging_of(&executor, 1);
    let relay = relay_of_one_row(1);
    let sealed = nervix_primitives::time::timeout(
        PROGRESS,
        relay.read().seal_after(&executor, &staging, None),
    )
    .await
    .expect("nothing holds the save back")
    .assured("a file that fits the staging area is saved")
    .assured("the relay holds an unsaved revision");
    assert!(sealed.descriptor.length <= 1024 * 1024);
}

/// A relay keeps the copy it saved last for the next node that reads it. That copy never holds
/// another relay's save back: the area gives it up.
#[nervix_primitives::test]
async fn a_save_is_given_the_room_of_a_copy_another_relay_keeps() {
    let executor = Executor::default();
    let (_directory, staging) = staging_of(&executor, 1);
    let first = relay_of_one_row(1);
    let kept = nervix_primitives::time::timeout(
        PROGRESS,
        first.read().seal_after(&executor, &staging, None),
    )
    .await
    .expect("nothing holds the first save back")
    .assured("the first save succeeds")
    .assured("the first relay holds an unsaved revision");
    let revision =
        nervix_models::CheckpointRevision::new(kept.descriptor.lineage, kept.descriptor.revision);
    drop(kept);
    assert!(
        first.read().sealed_at(revision).is_some(),
        "the first relay keeps the copy it saved while nobody needs its room"
    );

    let second = relay_of_one_row(2);
    let sealed = nervix_primitives::time::timeout(
        PROGRESS,
        second.read().seal_after(&executor, &staging, None),
    )
    .await
    .expect("a kept copy never holds a save back")
    .assured("the second save succeeds")
    .assured("the second relay holds an unsaved revision");
    assert_eq!(sealed.descriptor.revision, second.read().current_lsm());
    assert!(
        first.read().sealed_at(revision).is_none(),
        "the first relay's copy gave its room to the second save"
    );
}

#[test]
fn bolero_materialized_sequences_preserve_selection_lifetimes_and_complete_snapshots() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .assured("a bounded test runtime builds");
            let executor = Executor::new(nervix_execution::ExecutionConfig::default())
                .assured("valid executor budgets");
            let snapshot_runtime = super::super::Runtime::new();
            let first = row(0, 0, 0);
            let state = Arc::new(ReplicatedMaterializedRelayState::new(
                1,
                placement(),
                first.arrow_schema(),
            ));
            let mut originator = owner(&state);
            // One relay is either unparametrized or has branch identities throughout its
            // lifecycle. Exercise both layouts while preserving that public container contract.
            let keys = if bytes.first().is_some_and(|byte| byte & 1 == 0) {
                vec![key("acme"), key("beta"), key("gamma")]
            } else {
                vec![None]
            };
            // Records that arrived together share the columns of their batch, and a record that
            // arrived alone has its own.
            let count = i64::try_from(bytes.len()).assured("bounded input");
            let arrived_together = bytes
                .first()
                .is_some_and(|byte| byte & 2 == 0)
                .then(|| columns(0..count));
            let mut expected = HashMap::<Option<BranchKey>, RuntimeRow>::default();
            let mut revision = 0;
            let mut branch_generation = 0;
            let mut captures = Vec::new();
            for (index, byte) in bytes.iter().enumerate() {
                let branch = &keys[usize::from(byte / 5) % keys.len()];
                match byte % 5 {
                    0 | 1 => {
                        let watermark = i64::from(byte / 16) - 8;
                        let low = watermark - i64::from(byte % 2);
                        let record = match &arrived_together {
                            Some(columns) => row_of(columns, index, low, watermark),
                            None => row(
                                i64::try_from(index).assured("bounded input"),
                                low,
                                watermark,
                            ),
                        };
                        let changes = expected.get(branch).is_none_or(|previous| {
                            (
                                record.metadata().ingested_at_high_watermark(),
                                record.metadata().ingested_at_low_watermark(),
                            ) > (
                                previous.metadata().ingested_at_high_watermark(),
                                previous.metadata().ingested_at_low_watermark(),
                            )
                        });
                        if changes {
                            revision += 1;
                            if !expected.contains_key(branch) {
                                branch_generation += 1;
                            }
                            expected.insert(branch.clone(), record.clone());
                        }
                        assert_eq!(
                            originator
                                .update_last_by_timestamp(branch, record)
                                .assured("current assignment"),
                            changes.then_some(revision)
                        );
                    }
                    2 => {
                        let changed = expected.remove(branch).is_some();
                        if changed {
                            revision += 1;
                            branch_generation += 1;
                        }
                        assert_eq!(
                            originator.remove_key(branch).assured("current assignment"),
                            changed.then_some(revision)
                        );
                    }
                    3 => {
                        captures.push((
                            originator.read().capture(),
                            expected.clone(),
                            branch_generation,
                        ));
                    }
                    _ => {
                        let mut successor = owner(&state);
                        assert!(
                            originator
                                .update_last_by_timestamp(branch, first.clone())
                                .is_err()
                        );
                        assert!(originator.remove_key(branch).is_err());
                        std::mem::swap(&mut originator, &mut successor);
                    }
                }
                assert_eq!(originator.read().current_lsm(), revision);
                assert_eq!(
                    state.branch_generation.load(Ordering::SeqCst),
                    branch_generation
                );
                assert_records(originator.read().capture().records(), &expected);
            }
            captures.push((originator.read().capture(), expected, branch_generation));
            for (captured, expected, branch_generation) in captures {
                assert_records(captured.records(), &expected);
                let sealed = runtime
                    .block_on(captured.seal(&executor, &snapshot_runtime.inner.snapshot_staging))
                    .assured("a current generation seals");
                assert_eq!(sealed.descriptor.revision, captured.revision());
                assert_eq!(sealed.descriptor.branch_generation, branch_generation);
                let measured = runtime
                    .block_on(async {
                        LaidOutGeneration::of(captured.clone(), &executor)?
                            .measure(&executor)
                            .await
                    })
                    .assured("a current generation is measured");
                assert_eq!(
                    measured, sealed.descriptor,
                    "a generation is the same bytes each time it is encoded"
                );
                let sent = sealed.descriptor;
                let restored = runtime
                    .block_on(async {
                        RestoredMaterializedSnapshot::open_relay(
                            &executor,
                            &first.arrow_schema(),
                            SealedSource::artifact(sealed.artifact)
                                .await
                                .assured("the retained sealed artifact opens"),
                        )
                        .await
                    })
                    .assured("a sealed generation opens");
                assert_eq!(restored.revision, captured.revision());
                assert_eq!(restored.branch_generation, branch_generation);
                assert_eq!(restored.records.len(), expected.len());
                for record in &restored.records {
                    assert_row(
                        &record.row,
                        expected
                            .get(&record.branch)
                            .assured("restored branch identity"),
                    );
                }
                let recovered = Arc::new(ReplicatedMaterializedRelayState::restored(
                    1,
                    placement(),
                    first.arrow_schema(),
                    restored,
                ));
                let recovered_owner = owner(&recovered);
                assert_eq!(recovered_owner.read().current_lsm(), captured.revision());
                assert_records(recovered_owner.read().capture().records(), &expected);
                let saved_by_the_receiver = runtime
                    .block_on(async {
                        LaidOutGeneration::of(recovered_owner.read().capture(), &executor)?
                            .measure(&executor)
                            .await
                    })
                    .assured("a generation that came as a copy is measured");
                assert_eq!(
                    saved_by_the_receiver, sent,
                    "every node that keeps the rows of one revision saves the same bytes"
                );
            }
        });
}

#[cfg(feature = "deloxide")]
#[test]
fn deloxide_materialized_publications() {
    let directory = std::env::var_os("NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")
        .map(nervix_deadlock::EvidenceDirectory::new);
    nervix_deadlock::DiagnosticRun::start(directory)
        .assured("the materialized diagnostic process starts its detector once");
    established_updates_retain_membership_and_arrow_payloads_and_keep_timestamp_ties();
    eviction_ends_retained_publications_and_recreation_gets_a_fresh_lifetime();
    a_rebinding_keeps_the_sealed_bytes_of_the_current_revision();
    materialized_branch_eviction_withdraws_its_record_before_recreation();
    each_materialized_relay_installs_its_branch_owner_in_the_same_routing_epoch();
    bolero_materialized_sequences_preserve_selection_lifetimes_and_complete_snapshots();
    a_save_is_given_the_room_of_a_copy_another_relay_keeps();
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_interleavings;
    use nervix_primitives::{task, thread};

    use super::*;
    use crate::runtime::{materialized_wait::MaterializedStateWait, *};

    fn capture_update_eviction() {
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement(),
            row(1, 1, 1).arrow_schema(),
        ));
        let mut originator = owner(&state);
        let (acme, beta) = (key("acme"), key("beta"));
        originator
            .update_last_by_timestamp(&acme, row(1, 1, 1))
            .assured("current assignment");
        originator
            .update_last_by_timestamp(&beta, row(4, 4, 4))
            .assured("current assignment");
        let retained = state
            .publications
            .entries
            .load_full()
            .get(&acme)
            .assured("installed branch")
            .clone();
        let updater = thread::spawn({
            let acme = acme.clone();
            move || {
                originator
                    .update_last_by_timestamp(&acme, row(2, 2, 2))
                    .assured("current assignment");
                originator.remove_key(&acme).assured("current assignment");
                originator
                    .update_last_by_timestamp(&acme, row(3, 0, 0))
                    .assured("current assignment");
            }
        });
        let read = ReplicatedMaterializedRelayState::read(&state);
        let mut captures = Vec::new();
        for _ in 0..2 {
            let captured = read.capture();
            for record in captured.records() {
                if record.branch == acme {
                    let value = record
                        .row
                        .value_at(0)
                        .assured("valid column")
                        .assured("required column");
                    let expected = match value {
                        RuntimeValue::I64(1) => row(1, 1, 1),
                        RuntimeValue::I64(2) => row(2, 2, 2),
                        RuntimeValue::I64(3) => row(3, 0, 0),
                        _ => panic!("capture contains an unpublished value"),
                    };
                    assert_row(&record.row, &expected);
                } else {
                    assert_eq!(record.branch, beta);
                    assert_row(&record.row, &row(4, 4, 4));
                }
            }
            assert!(
                captured
                    .records()
                    .iter()
                    .any(|record| record.branch == beta)
            );
            let expected = captured
                .records()
                .iter()
                .map(|record| (record.branch.clone(), record.row.clone()))
                .collect();
            captures.push((captured, expected));
        }
        updater.join().assured("the branch owner completes");
        assert!(
            retained.load_full().is_none(),
            "eviction ends the exact published lifetime"
        );
        assert_row(
            &read.record(&acme).assured("recreated branch").row,
            &row(3, 0, 0),
        );
        for (captured, expected) in captures {
            assert_records(captured.records(), &expected);
        }
    }

    #[test]
    fn shuttle_materialized_captures_and_eviction_preserve_complete_row_lifetimes() {
        check_interleavings(capture_update_eviction);
    }

    fn assignment_swap() {
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement(),
            row(1, 1, 1).arrow_schema(),
        ));
        let mut predecessor = owner(&state);
        predecessor
            .update_last_by_timestamp(&None, row(1, 1, 1))
            .assured("current assignment");
        let retiring = thread::spawn(move || {
            let result = predecessor.update_last_by_timestamp(&None, row(2, 2, 2));
            assert!(
                matches!(result, Ok(Some(2)) | Err(_)),
                "only the predecessor's own generation authorizes its replacement"
            );
        });
        let mut successor = owner(&state);
        successor
            .update_last_by_timestamp(&None, row(3, 3, 3))
            .assured("successor assignment");
        let captured = successor.read().capture();
        assert_row(&captured.records()[0].row, &row(3, 3, 3));
        retiring
            .join()
            .assured("the predecessor's admitted operation finishes");
        assert_row(
            &successor.read().record(&None).assured("current row").row,
            &row(3, 3, 3),
        );
    }

    #[test]
    fn shuttle_materialized_rebinding_fences_the_previous_writer() {
        check_interleavings(assignment_swap);
    }

    fn required_wait_registration() {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let placed = placement();
            let relay = RelayName::parse("profiles").assured("valid relay");
            publish_state_identity(
                &runtime,
                &placed.domain,
                ModelKind::Relay,
                placed.identifier.clone(),
            );
            let state_schema = row(1, 1, 1).arrow_schema();
            let mut assignment = runtime.replicated_materialized_stream_state(
                placed.clone(),
                state_schema.clone(),
                None,
                Vec::new(),
                None,
            );
            let mut originator = assignment.originator.take().assured("local origination");
            let specs = HashMap::from_iter([(
                relay.clone(),
                RuntimeMaterializedRelaySpec::new(
                    state_schema,
                    VmSchemaSensitivity::default(),
                    ResolvedParametrization::unparametrized(),
                ),
            )]);
            let routing = DomainRoutingSnapshot {
                materialized_stream_reads: runtime.materialized_relay_publications(
                    &placed.domain,
                    &specs,
                    &HashMap::default(),
                ),
                materialized_stream_specs: specs,
                ..DomainRoutingSnapshot::default()
            };
            let publisher = task::spawn({
                let runtime = runtime.clone();
                async move {
                    runtime
                        .apply_materialized_stream_records(&mut originator, &None, [row(7, 7, 7)])
                        .await
                        .assured("current writer publishes");
                }
            });
            let dependencies = [nervix_models::MaterializedStateDependency {
                relay: relay.clone(),
                policy: nervix_models::MaterializedStatePolicy::RequiredWait,
            }];
            let mut registration = None;
            loop {
                let resolution = runtime
                    .resolve_materialized_dependencies(
                        &routing,
                        &placed.domain,
                        &None,
                        &dependencies,
                        Timestamp::from_unix_nanos(8),
                    )
                    .await
                    .assured("the required read succeeds");
                match resolution {
                    MaterializedDependencyResolution::Ready(values) => {
                        assert_eq!(
                            values.get("relay_state.profiles.value"),
                            Some(&RuntimeValue::I64(7))
                        );
                        break;
                    }
                    MaterializedDependencyResolution::Wait => {
                        let scope = runtime.materialized_wait_scope(
                            &routing,
                            &placed.domain,
                            &None,
                            &dependencies,
                        );
                        if let Some(registered) = MaterializedStateWait::covering(
                            &mut registration,
                            &runtime,
                            &placed.domain,
                            scope,
                        ) {
                            registered.changed().await;
                            registered.arm();
                        }
                    }
                    MaterializedDependencyResolution::Skip => {
                        panic!("REQUIRED WAIT must retain its input")
                    }
                }
            }
            publisher
                .await
                .assured("publication finishes without a polling timer");
        });
    }

    #[test]
    fn shuttle_materialized_required_wait_registers_before_reading_publications() {
        check_interleavings(required_wait_registration);
    }
}

#[test]
fn an_inspection_and_a_backup_capture_share_carriers_within_the_metadata_budget() {
    let executor = nervix_execution::Executor::default();
    let record = row(1, 1, 1);
    let state = Arc::new(ReplicatedMaterializedRelayState::new(
        1,
        placement(),
        record.arrow_schema(),
    ));
    let mut originator = owner(&state);
    let grouping_bytes = std::mem::size_of::<MaterializedGenerationRecord>()
        + std::mem::size_of::<std::ops::Range<usize>>();
    let count = usize::try_from(executor.budget_capacity(nervix_execution::DataKind::Quiesce) / 4)
        .expect("the fixture fits its node")
        / grouping_bytes
        + 1;
    let field = FieldName::parse("tenant").assured("fixture field");
    for index in 0..count {
        let branch = Some(
            BranchKey::from_fields([(
                field.clone(),
                RuntimeValue::I64(i64::try_from(index).assured("the bounded fixture fits i64")),
            )])
            .assured("one typed branch field"),
        );
        originator
            .update_last_by_timestamp(&branch, record.clone())
            .assured("the fixture owns the assignment")
            .assured("each branch is new");
    }
    let read = ReplicatedMaterializedRelayState::read(&state);
    let inspected = read.with_rows(|most, rows| {
        assert_eq!(most, count, "every branch of the publication has its row");
        let mut inspected = 0;
        for (_branch, row) in rows {
            assert!(
                Arc::ptr_eq(row.batch(), record.batch()),
                "an inspection shares every original Arrow carrier"
            );
            inspected += 1;
        }
        inspected
    });
    assert_eq!(inspected, count);
    let (backup, _charge) = read
        .capture_for_backup(&executor)
        .expect("the relay and state-read budgets admit the shared row views");
    assert_eq!(backup.records().len(), count);
    assert!(
        backup
            .records()
            .iter()
            .all(|captured| Arc::ptr_eq(captured.row.batch(), record.batch()))
    );
}

#[test]
fn materialized_memory_follows_replaced_and_removed_records_while_a_capture_holds_them() {
    use nervix_models::HeldMemoryHolder;

    use crate::{runtime::Runtime, runtime_schema::HeldArrowPool};

    let runtime = Runtime::new();
    let executor = runtime.executor();
    let pool = HeldArrowPool::of(executor);
    let state_bytes = || {
        runtime
            .held_memory_report()
            .bytes_of(HeldMemoryHolder::State)
            .assured("the executor reports a state line")
    };
    let total = || runtime.held_memory_report().total_bytes;
    let make = |value, time| {
        let row = row(value, time, time);
        row.batch().claim(&pool);
        row
    };
    let first = make(1, 1);
    let state = Arc::new(ReplicatedMaterializedRelayState::counted(
        1,
        placement(),
        first.arrow_schema(),
        &runtime,
    ));
    let mut originator = owner(&state);
    let east = key("east");
    let west = key("west");
    assert_eq!(state_bytes(), 0);
    originator
        .update_last_by_timestamp(&east, first)
        .assured("the assignment owns the relay");
    let east_only = state_bytes();
    originator
        .update_last_by_timestamp(&west, make(2, 2))
        .assured("the assignment owns the relay");
    assert!(state_bytes() > east_only);
    let capture = originator.read().capture();
    originator
        .update_last_by_timestamp(&east, make(3, 3))
        .assured("the assignment owns the relay");
    originator
        .remove_key(&west)
        .assured("the assignment owns the relay");
    originator
        .remove_key(&east)
        .assured("the assignment owns the relay");
    assert!(
        total() > 0,
        "the capture keeps the prior records and identities"
    );
    drop(capture);
    assert_eq!(state_bytes(), 0);
    assert_eq!(total(), 0);
}

/// A message that `REQUIRED WAIT` parks on a materialized relay unit wakes when a branch's first row
/// or its removal is published there, and not for a newer row of a branch that already holds one;
/// a burst of first rows wakes it once, and its registration stays armed for the next change.
#[nervix_primitives::test]
async fn a_required_wait_wakes_for_a_branch_that_appears_or_leaves_and_not_for_a_newer_row() {
    use futures_util::FutureExt as _;

    use crate::runtime::{materialized_wait::MaterializedStateWait, *};

    let runtime = Runtime::default();
    let placed = placement();
    let relay = RelayName::parse("profiles").assured("valid relay");
    publish_state_identity(
        &runtime,
        &placed.domain,
        ModelKind::Relay,
        placed.identifier.clone(),
    );
    let state_schema = row(1, 1, 1).arrow_schema();
    let mut assignment = runtime.replicated_materialized_stream_state(
        placed.clone(),
        state_schema.clone(),
        None,
        Vec::new(),
        None,
    );
    let mut originator = assignment.originator.take().assured("local origination");
    let specs = HashMap::from_iter([(
        relay.clone(),
        RuntimeMaterializedRelaySpec::new(
            state_schema,
            VmSchemaSensitivity::default(),
            ResolvedParametrization::unparametrized(),
        ),
    )]);
    let routing = DomainRoutingSnapshot {
        materialized_stream_reads: runtime.materialized_relay_publications(
            &placed.domain,
            &specs,
            &HashMap::default(),
        ),
        materialized_stream_specs: specs,
        ..DomainRoutingSnapshot::default()
    };
    runtime
        .apply_materialized_stream_records(&mut originator, &key("acme"), [row(1, 1, 1)])
        .await
        .assured("current writer publishes");
    let dependencies = [nervix_models::MaterializedStateDependency {
        relay,
        policy: nervix_models::MaterializedStatePolicy::RequiredWait,
    }];
    let scope = runtime.materialized_wait_scope(&routing, &placed.domain, &None, &dependencies);
    let mut registration = MaterializedStateWait::register(&runtime, &placed.domain, scope);

    runtime
        .apply_materialized_stream_records(&mut originator, &key("acme"), [row(2, 2, 2)])
        .await
        .assured("current writer publishes");
    assert!(
        registration.changed().now_or_never().is_none(),
        "a newer row of a branch that holds one wakes nobody"
    );

    for tenant in ["beta", "gamma", "delta"] {
        runtime
            .apply_materialized_stream_records(&mut originator, &key(tenant), [row(3, 3, 3)])
            .await
            .assured("current writer publishes");
    }
    assert!(
        registration.changed().now_or_never().is_some(),
        "a branch's first row wakes the unit's waiters"
    );
    registration.arm();
    assert!(
        registration.changed().now_or_never().is_none(),
        "a burst of first rows wakes a waiter once"
    );

    runtime
        .delete_materialized_stream_key(&mut originator, &key("beta"))
        .assured("current writer deletes");
    assert!(
        registration.changed().now_or_never().is_some(),
        "a branch's removal wakes the unit's waiters"
    );
}

/// The owner of a materialized relay unit answers a node that has learned nothing of the unit at
/// once, holds a question that names the branches it holds until a branch's first row is
/// published, holds it through a newer row of a branch that holds one, and answers a question it
/// holds while it stops with nothing, so the asking node asks the owner's next run instead.
#[nervix_primitives::test]
async fn the_owner_answers_a_held_unit_question_once_its_branches_change() {
    use std::time::Duration;

    use futures_util::FutureExt as _;
    use nervix_interconnect::{
        AwaitedMaterializedUnit, MaterializedUnitBranches, MaterializedUnitsAwaitedRequest,
    };
    use nervix_primitives::time::timeout;

    use crate::runtime::*;

    let runtime = Runtime::default();
    let placed = placement();
    publish_state_identity(
        &runtime,
        &placed.domain,
        ModelKind::Relay,
        placed.identifier.clone(),
    );
    let mut assignment = runtime.replicated_materialized_stream_state(
        placed.clone(),
        row(1, 1, 1).arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let mut originator = assignment.originator.take().assured("local origination");
    let question = |known| MaterializedUnitsAwaitedRequest {
        units: vec![AwaitedMaterializedUnit {
            domain: placed.domain.clone(),
            entity: nervix_models::NodeRef::new(ModelKind::Relay, placed.identifier.clone()),
            unit: placed.unit,
            known,
        }],
    };
    let only_answer = |response: nervix_interconnect::MaterializedUnitsAwaitedResponse| {
        let [changed] = <[_; 1]>::try_from(response.changed)
            .assured("the question names one unit, which changed");
        changed.branches
    };

    let first = runtime
        .materialized_units_changed(question(None))
        .now_or_never()
        .assured("a unit the asking node learned nothing of is answered at once");
    let empty = only_answer(first);
    let MaterializedUnitBranches::Held { instance, .. } = empty else {
        panic!("the owner holds the unit's state");
    };

    let mut held = Box::pin(runtime.materialized_units_changed(question(Some(empty))));
    assert!(
        (&mut held).now_or_never().is_none(),
        "nothing changed, so the owner holds the question"
    );
    runtime
        .apply_materialized_stream_records(&mut originator, &key("acme"), [row(2, 2, 2)])
        .await
        .assured("current writer publishes");
    let acme = only_answer(
        timeout(Duration::from_secs(30), held)
            .await
            .assured("a branch's first row answers the held question"),
    );
    assert_eq!(
        acme,
        MaterializedUnitBranches::Held {
            instance,
            branch_changes: 1,
        }
    );

    let mut held = Box::pin(runtime.materialized_units_changed(question(Some(acme))));
    runtime
        .apply_materialized_stream_records(&mut originator, &key("acme"), [row(3, 3, 3)])
        .await
        .assured("current writer publishes");
    assert!(
        (&mut held).now_or_never().is_none(),
        "a newer row of a branch that holds one changes nothing the question names"
    );
    runtime.mark_node_saving(DomainsElsewhere::Every);
    let stopping = timeout(Duration::from_secs(30), held)
        .await
        .assured("the owner's stop answers the held question");
    assert!(
        stopping.changed.is_empty(),
        "a stopping owner answers nothing, so the asking node asks its next run"
    );
}
