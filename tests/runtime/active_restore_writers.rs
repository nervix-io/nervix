//! Production replacement and purge boundaries within a selected restored generation.
//!
//! Layer: test harness.
//! - **Owns.** Replica, ownership handoff, forced recovery and queued writer regressions.
//! - **Depends on.** The production storage owners and one complete restored checkpoint.
//! - **Must not know.** Graph scheduling, record delivery or archive compatibility.

use super::*;

#[test]
pub(in super::super) fn replica_and_ownership_replacement_release_their_restored_chunks() {
    for replacement in [
        Replacement::Replica,
        Replacement::Handoff,
        Replacement::Recovery,
    ] {
        let directory = tempfile::tempdir().assured("the test directory opens");
        let store = store(
            directory.path(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
        );
        let checkpoint = placement("orders");
        let payload = vec![7; RESTORE_STATE_CHUNK_BYTES + 3];
        publish(&store, &checkpoint, &payload);
        let kept = replacement.stored_chunks();
        replacement.apply(&store, &checkpoint);
        assert_eq!(
            store.checkpoint_chunks.len().assured("chunk count reads"),
            kept,
            "the replacement removes the restored chunks it replaced"
        );
        store
            .reclaim_restore_staging(|_, _| false, || Ok(()))
            .assured("replacement maintenance completes");
        assert_eq!(
            store.checkpoint_chunks.len().assured("chunk count reads"),
            kept
        );
        assert_eq!(
            store
                .latest_snapshot(&checkpoint)
                .assured("current state reads")
                .assured("replacement exists"),
            PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 4,
                payload: b"replacement".to_vec()
            }
        );
    }
}

enum Replacement {
    Replica,
    Handoff,
    Recovery,
}

impl Replacement {
    /// The chunks the replacement itself is stored in: a replica's copy fits one value beside its
    /// header, and a prepared copy is selected where its preparation stored it, as one chunk.
    fn stored_chunks(&self) -> usize {
        match self {
            Self::Replica => 0,
            Self::Handoff | Self::Recovery => 1,
        }
    }

    fn apply(self, store: &RuntimeStateStore, placement: &RuntimeStatePlacement) {
        let snapshot = PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 4,
            payload: b"replacement".to_vec(),
        };
        let coordinator = ClusterNodeName::parse("leader").assured("the test coordinator is valid");
        let source = ClusterNodeName::parse("source").assured("the test source is valid");
        let destination =
            ClusterNodeName::parse("destination").assured("the test destination is valid");
        let entity = DomainNodeRef::node_in(
            placement.domain.clone(),
            placement.kind,
            placement.identifier.clone(),
        );
        match self {
            Self::Replica => {
                let installed = store
                    .latest_snapshot_writer()
                    .install_replica_if_newer(placement, snapshot.clone())
                    .assured("the ordinary replica path installs");
                assert_eq!(installed, Some(snapshot));
            }
            Self::Handoff => {
                let coordination = CoordinationIdentity::new(coordinator, 22, 1);
                let transition = RuntimeStateHandoffTransition {
                    coordination: &coordination,
                    operation_id: "handoff",
                    source: &source,
                    destination: &destination,
                    source_incarnation: ClusterNodeIncarnation::new(31),
                    destination_incarnation: ClusterNodeIncarnation::new(32),
                    entity: &entity,
                    unit: placement.unit,
                    base_schedule_fingerprint: [4; 32],
                    target_schedule_fingerprint: [5; 32],
                };
                let checkpoints = [(
                    placement.clone(),
                    store
                        .held_copy_of(placement, &snapshot)
                        .assured("the prepared copy is written"),
                )];
                store
                    .persist_handoff_preparation(&transition, &checkpoints)
                    .assured("handoff preparation persists");
                store
                    .activate_handoff_preparation(&transition, &checkpoints)
                    .assured("handoff activation replaces the selected checkpoint");
            }
            Self::Recovery => {
                let transition = ForcedRuntimeStateRecoveryTransition {
                    operation_id: "recovery",
                    source: &source,
                    destination: &destination,
                    destination_incarnation: ClusterNodeIncarnation::new(32),
                    entity: &entity,
                    unit: placement.unit,
                    target_schedule_fingerprint: [5; 32],
                };
                store
                    .persist_forced_recovery_preparation(
                        &transition,
                        &[(
                            placement.clone(),
                            store
                                .held_copy_of(placement, &snapshot)
                                .assured("the prepared copy is written"),
                        )],
                    )
                    .assured("forced recovery preparation persists");
                assert!(
                    store
                        .activate_forced_recovery(
                            &transition,
                            ForcedRuntimeStateRecoveryAuthorization::PreparedCheckpoints,
                            None
                        )
                        .assured("forced recovery replaces the selected checkpoint")
                        .is_some()
                );
            }
        }
    }
}

#[test]
pub(in super::super) fn queued_writers_and_publication_retries_keep_only_current_references() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(
        directory.path(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
    );
    let checkpoint = placement("orders");
    let queued = store.latest_snapshot_writer();
    publish(&store, &checkpoint, b"selected");
    queued
        .write_latest_snapshot(&checkpoint, 99, b"queued-before-publication")
        .assured("the queued writer finishes fenced");
    store
        .reclaim_restore_staging(|_, _| false, || Ok(()))
        .assured("the live checkpoint is retained");
    assert_eq!(
        store
            .latest_snapshot(&checkpoint)
            .assured("selected state reads")
            .assured("selected state exists")
            .payload,
        b"selected"
    );
    let queued = store.latest_snapshot_writer();
    store
        .purge_entity(
            &checkpoint.domain,
            checkpoint.state.kind(),
            checkpoint.kind,
            checkpoint.identifier.clone(),
        )
        .assured("the selected entity purges");
    store
        .reclaim_restore_staging(|_, _| false, || Ok(()))
        .assured("maintenance reclaims before the queued writer runs");
    queued
        .write_latest_snapshot(&checkpoint, 4, b"queued-after-purge")
        .assured("the writer stays in its current namespace");
    store
        .reclaim_restore_staging(|_, _| false, || Ok(()))
        .assured("a later sweep preserves the inline checkpoint");
    assert_eq!(
        store
            .latest_snapshot(&checkpoint)
            .assured("current state reads")
            .assured("current state exists")
            .payload,
        b"queued-after-purge"
    );
    assert_eq!(
        store.checkpoint_chunks.len().assured("chunk count reads"),
        0
    );
}

#[test]
pub(in super::super) fn retiring_a_scheduled_identity_reclaims_only_its_checkpoint_chunks() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(
        directory.path(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
    );
    let checkpoint = placement("orders");
    publish(&store, &checkpoint, b"retired");
    store
        .purge_stale_state_identities(&checkpoint.domain, &HashMap::default())
        .assured("the production schedule purge retires its checkpoint");
    let swept = store
        .reclaim_restore_staging(|_, _| true, || Ok(()))
        .assured("active chunks follow their headers independently of execution retention");
    assert!(swept.reclaimed_bytes > 0);
    assert_eq!(
        store.checkpoint_chunks.len().assured("chunk count reads"),
        0
    );
    assert!(
        store
            .latest_snapshot(&checkpoint)
            .assured("the retired checkpoint reads")
            .is_none()
    );
}

/// A purge announces exactly the chunk sets whose headers it removed, and their reclamation lets
/// every other checkpoint writer in between two of them. A set something still holds goes once its
/// hold ends, a checkpoint that lay beside its header leaves nothing to announce, and the checkpoint
/// of a node that is still scheduled stays whole.
#[test]
pub(in super::super) fn a_purge_announces_exactly_the_chunk_sets_it_left() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(
        directory.path(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
    );
    let scheduled = placement("orders");
    let [dropped, offered, small] =
        ["dropped", "offered", "small"].map(|name| RuntimeStatePlacement {
            identifier: ModelName::parse(name).assured("the test name is valid"),
            ..placement("orders")
        });
    let chunked = vec![7; RESTORE_STATE_CHUNK_BYTES * 2 + 3];
    for (checkpoint, payload) in [
        (&scheduled, chunked.as_slice()),
        (&dropped, chunked.as_slice()),
        (&offered, chunked.as_slice()),
        (&small, b"beside its header".as_slice()),
    ] {
        store
            .persist_latest_snapshot(checkpoint, 3, payload)
            .assured("the checkpoint is stored");
    }
    let metadata = CheckpointMetadata {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: 3,
        length: u64::try_from(chunked.len()).verified("test payload fits u64"),
        digest: *blake3::hash(&chunked).as_bytes(),
    };
    let address = |checkpoint: &RuntimeStatePlacement| {
        let key = StateNamespace::Initial
            .key(checkpoint)
            .assured("the placement fits");
        chunk_prefix(&key, &metadata)
    };
    let offer = store
        .hold_selected(&offered, metadata)
        .assured("the offered copy holds")
        .assured("the offered copy is selected");
    assert!(
        store.staging_signals().take().released.is_empty(),
        "storing checkpoints leaves nothing to reclaim"
    );

    store
        .purge_stale_state_identities(
            &scheduled.domain,
            &HashMap::from_iter([(
                NodeUnitRef::new(
                    NodeRef::new(scheduled.kind, scheduled.identifier.clone()),
                    scheduled.unit,
                ),
                ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([1; 32]),
                    wasm_state_generations: None,
                },
            )]),
        )
        .assured("the purge of the dropped nodes completes");

    let announced = store.staging_signals().take();
    assert!(!announced.sweep, "a purge owes no sweep of the whole store");
    assert_eq!(
        announced.released,
        BTreeSet::from([address(&dropped), address(&offered)])
    );
    // One check precedes the barrier of each chunk set, and one precedes the removal of each of
    // its three chunks. The set that is still offered loses none.
    let mut checks = 0;
    let reclaimed = store
        .reclaim_released_copies(&announced.released, || {
            if checks % 4 == 0 {
                assert!(
                    store.replica_installs.try_lock().is_some(),
                    "a checkpoint writer gets its turn before each chunk set"
                );
            }
            checks += 1;
            Ok(())
        })
        .assured("the maintenance reclaims what the purge left");
    assert_eq!(checks, 5);
    assert!(reclaimed > metadata.length);
    assert_eq!(
        store.checkpoint_chunks.len().assured("chunk count reads"),
        6,
        "the scheduled checkpoint and the copy still offered keep their chunks"
    );

    drop(offer);
    let announced = store.staging_signals().take().released;
    assert_eq!(announced, BTreeSet::from([address(&offered)]));
    store
        .reclaim_released_copies(&announced, || Ok(()))
        .assured("the maintenance reclaims the copy nobody reads any more");
    assert_eq!(
        store.checkpoint_chunks.len().assured("chunk count reads"),
        3
    );
    assert_eq!(
        store
            .latest_snapshot(&scheduled)
            .assured("the scheduled checkpoint reads")
            .assured("the scheduled checkpoint exists")
            .payload,
        chunked
    );
}

/// The purge of one entity announces its chunk sets too, in the namespace a restore published.
#[test]
pub(in super::super) fn an_entity_purge_announces_its_chunk_sets() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(
        directory.path(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
    );
    let checkpoint = placement("orders");
    let payload = vec![9; RESTORE_STATE_CHUNK_BYTES * 2];
    publish(&store, &checkpoint, &payload);
    assert!(
        store.staging_signals().take().sweep,
        "a restore owes a sweep"
    );

    store
        .purge_entity(
            &checkpoint.domain,
            checkpoint.state.kind(),
            checkpoint.kind,
            checkpoint.identifier.clone(),
        )
        .assured("the production entity purge completes");

    let announced = store.staging_signals().take();
    assert!(!announced.sweep, "a purge owes no sweep of the whole store");
    assert_eq!(announced.released.len(), 1);
    let reclaimed = store
        .reclaim_released_copies(&announced.released, || Ok(()))
        .assured("the maintenance reclaims what the purge left");
    assert!(reclaimed > u64::try_from(payload.len()).verified("test payload fits u64"));
    assert_eq!(
        store.checkpoint_chunks.len().assured("chunk count reads"),
        0
    );
}

/// A purge removes a header that does not decode, which refuses every later checkpoint of its
/// placement. Such a header names no chunk set, so the next whole sweep reclaims its chunks.
#[test]
pub(in super::super) fn a_purge_removes_a_header_that_does_not_decode() {
    let directory = tempfile::tempdir().assured("the test directory opens");
    let store = store(
        directory.path(),
        RestoreStagingMaxBytes::default_value(&()).as_u64(),
    );
    let checkpoint = placement("orders");
    store
        .persist_latest_snapshot(&checkpoint, 3, &[7; RESTORE_STATE_CHUNK_BYTES * 2])
        .assured("the checkpoint is stored");
    let key = StateNamespace::Initial
        .key(&checkpoint)
        .assured("the placement fits");
    store
        .latest
        .insert(&key, [0xff_u8; StoredCheckpoint::SEGMENTED_BYTES])
        .assured("the damaged header is stored");
    let Err(refused) = store.persist_latest_snapshot(&checkpoint, 4, b"refused") else {
        panic!("a header that does not decode refuses the next checkpoint");
    };
    assert!(matches!(
        refused.current_context(),
        RuntimePersistenceError::DecodeState
    ));

    store
        .purge_entity(
            &checkpoint.domain,
            checkpoint.state.kind(),
            checkpoint.kind,
            checkpoint.identifier.clone(),
        )
        .assured("the production entity purge completes");

    assert!(
        store.staging_signals().take().released.is_empty(),
        "the damaged header names no chunk set"
    );
    store
        .persist_latest_snapshot(&checkpoint, 1, b"a new start")
        .assured("the placement stores a checkpoint again");
    store
        .reclaim_restore_staging(|_, _| false, || Ok(()))
        .assured("the whole sweep completes");
    assert_eq!(
        store.checkpoint_chunks.len().assured("chunk count reads"),
        0
    );
    assert_eq!(
        store
            .latest_snapshot(&checkpoint)
            .assured("the new checkpoint reads")
            .assured("the new checkpoint exists")
            .payload,
        b"a new start"
    );
}
