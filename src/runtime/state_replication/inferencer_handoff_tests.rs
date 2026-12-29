//! Layer: test harness.
//! Owns: focused verification of how ownership handoffs and forced recovery carry a stateful
//! inferencer branch's tensors.
//! May depend on: runtime internals and test-only storage fixtures.
//! Must not know: production control-plane orchestration or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use fjall::Database;
use nervix_models::{ModelKind, OwnershipStateResetCause};
use nervix_primitives::sync::Arc;
use tempfile::tempdir;

use super::{tests::unchanged_schema_fingerprint, *};

fn inferencer_placement(tenant: &str) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: domain("default"),
        state: RuntimeState::Inferencer {
            schema: unchanged_schema_fingerprint(),
            model: nervix_models::InferencerModelFingerprint::from_digest([9; 32]),
        },
        kind: ModelKind::Inferencer,
        identifier: named("running"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: string_branch_key("tenant", tenant),
    }
}

/// The freeze makes a stateful inferencer branch publish its tensors, so its handoff carries that
/// publication even while the source's storage still holds an older periodic snapshot.
#[nervix_primitives::test]
async fn a_handoff_carries_an_inferencer_publication_newer_than_its_stored_snapshot() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let placement = inferencer_placement("acme");
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("the runtime persists runtime state");
    store
        .persist_latest_snapshot(&placement, 1, b"an older periodic snapshot")
        .expect("the periodic snapshot should persist");
    let state = Arc::new(ReplicatedInferencerState::from_generations(
        placement.clone(),
        crate::runtime::published_generation::PublishedGenerations::restored(1, None),
    ));
    state.publish(None);
    state.publish(None);
    runtime.publish_state_replication_route(&placement, ReplicatedState::Inferencer(state.clone()));

    let carried = runtime
        .store_inference_handoff_checkpoint(&placement)
        .await
        .expect("the frozen branch's publication should be stored")
        .expect("the frozen branch's publication should be carried");
    let stored = store
        .latest_snapshot(&placement)
        .expect("the store reads its own copy")
        .expect("the source keeps what its handoff carries");

    assert_eq!(carried.lsm, 3);
    assert_eq!(
        carried,
        crate::runtime::state_checkpoint_transfer::envelope_of(CheckpointMetadata::of(&stored)),
        "the handoff describes the copy the new owner fetches"
    );
}

#[nervix_primitives::test]
async fn stopped_inference_releases_its_native_copy_after_the_final_checkpoint() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let placement = inferencer_placement("acme");
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("a persisting runtime has a store");
    let routing = &runtime.inner.state_replication_routing;
    let state = Arc::new(ReplicatedInferencerState::from_generations(
        placement.clone(),
        crate::runtime::published_generation::PublishedGenerations::restored(0, None),
    ));
    runtime.publish_state_assignment(
        placement.entity(),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
            identity: ScheduledStateIdentity {
                inferencer_model: Some(nervix_models::InferencerModelFingerprint::from_digest(
                    [9; 32],
                )),
                schema_fingerprint: unchanged_schema_fingerprint(),
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );
    runtime.publish_state_replication_route(&placement, ReplicatedState::Inferencer(state.clone()));

    let save =
        || state.persist_published(store, runtime.executor(), &runtime.inner.snapshot_staging);
    state.publish(None);
    assert_eq!(save().await.expect("write the older copy"), Some(1));
    state.publish(None);
    runtime.release_stopped_graph_state(&placement.domain);
    assert!(routing.resolve(&placement).is_some());

    assert_eq!(save().await.expect("write the newest copy"), Some(2));
    let latest = store
        .latest_snapshot(&placement)
        .expect("the store reads its own copy")
        .expect("the newest copy is stored");
    store
        .purge_entity(
            &placement.domain,
            RuntimeStateKind::Inferencer,
            ModelKind::Inferencer,
            &placement.identifier,
        )
        .expect("remove the previously selected checkpoint");
    runtime.release_stopped_graph_state(&placement.domain);
    assert!(routing.resolve(&placement).is_some());

    store
        .persist_latest_snapshot(&placement, latest.lsm, &latest.payload)
        .expect("write the final copy");
    // A successor's newly committed assignment does not change the history of the former
    // owner's native copy or the final checkpoint it wrote before relinquishing the unit.
    runtime.publish_state_assignment(
        placement.entity(),
        ScheduledStateAssignment {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(42),
            identity: ScheduledStateIdentity {
                inferencer_model: Some(nervix_models::InferencerModelFingerprint::from_digest(
                    [9; 32],
                )),
                schema_fingerprint: unchanged_schema_fingerprint(),
                wasm_state_generations: None,
            },
            checkpoint_owners: None,
        },
    );
    runtime.release_stopped_graph_state(&placement.domain);
    assert!(routing.resolve(&placement).is_none());
    let stored = store
        .latest_snapshot(&placement)
        .expect("read the released state")
        .expect("the final checkpoint remains");
    assert_eq!(stored, latest);
}

/// A branch without a routed inference state, as in a stopped domain, carries the newest
/// checkpoint on the source's storage, like every other placement the frozen maps did not hold.
#[nervix_primitives::test]
async fn a_handoff_without_a_routed_inferencer_state_carries_the_stored_snapshot() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let placement = inferencer_placement("beta");
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("the runtime persists runtime state");
    store
        .persist_latest_snapshot(&placement, 4, b"the stopped branch's final snapshot")
        .expect("the final snapshot should persist");

    let carried = runtime
        .uncaptured_handoff_checkpoint(&placement)
        .await
        .expect("the stored snapshot should read")
        .expect("the stored snapshot should be carried");

    assert_eq!(carried.lsm, 4);
    assert_eq!(carried.payload, b"the stopped branch's final snapshot");
}

/// A forced recovery that finds no surviving tensors for an inferencer branch its recovered
/// lifecycle names resets that branch with the cause `missing_checkpoint`, and stages an empty
/// generation, so the branch restores its declared `INITIAL` tensors.
#[nervix_primitives::test]
async fn forced_recovery_resets_an_inferencer_branch_without_surviving_tensors_to_initial() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let placement = inferencer_placement("acme");
    let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(5);

    let recovered = runtime
        .forced_recovery_checkpoint(&placement, None, &[], deadline)
        .await
        .expect("a recovery without live sources to wait for prepares within its budget");
    assert!(recovered.copy.is_none());
    assert_eq!(
        recovered.reset_cause,
        OwnershipStateResetCause::MissingCheckpoint
    );

    let staged = runtime
        .empty_forced_branch_state_snapshot(&placement)
        .await
        .expect("the empty generation should encode");
    let executor = &runtime.inner.executor;
    let limit = executor.limits().snapshot_section_bytes.as_u64();
    let charge = executor
        .reserve(
            nervix_execution::MemoryClass::Bulk,
            crate::inferencer_state_snapshot::footprint([])
                .expect("an empty generation has a footprint"),
        )
        .await
        .expect("decoding the empty generation is admitted");
    let decoded = executor
        .run(
            nervix_execution::CpuForm::Inline,
            charge,
            move |_charge, cancellation| {
                crate::inferencer_state_snapshot::Snapshot::decode(
                    staged.payload,
                    staged.lsm,
                    limit,
                    cancellation,
                )
            },
        )
        .await
        .expect("the decode job should run")
        .expect("the staged generation should decode");
    assert!(
        decoded.branch.is_none(),
        "the staged generation must carry no tensors, so the branch restores INITIAL"
    );
}

/// An inferencer branch takes a batch between the questions of its two replicas, so the owner
/// stores a newer copy for the second one. The first still fetches the copy it was told of.
#[nervix_primitives::test]
async fn the_first_replica_fetches_the_copy_it_was_told_of_after_the_second_one_asked() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime should open persisted state");
    let placement = inferencer_placement("acme");
    let state = Arc::new(ReplicatedInferencerState::from_generations(
        placement.clone(),
        crate::runtime::published_generation::PublishedGenerations::restored(0, None),
    ));
    let request_of = |replica: &str| StateReplicationRequest {
        placement: placement.clone(),
        state: Some(nervix_primitives::sync::StdArc::new(
            ReplicatedState::Inferencer(state.clone()),
        )),
        owner: true,
        asked_by: Some(named(replica)),
    };
    state.publish(None);
    let first = runtime
        .answer_state_sync_request(request_of("node-2"), None)
        .await
        .expect("the owner answers its first replica")
        .expect("the owner has a publication")
        .describe()
        .await;
    state.publish(None);
    let second = runtime
        .answer_state_sync_request(request_of("node-3"), None)
        .await
        .expect("the owner answers its second replica")
        .expect("the owner has a publication")
        .describe()
        .await;
    assert_eq!((first.lsm, second.lsm), (1, 2));
    let fetched = runtime
        .owned_checkpoint_source(
            runtime.executor(),
            request_of("node-2"),
            nervix_interconnect::StateCheckpointRead::Published,
            nervix_models::CheckpointRevision::new(first.lineage, first.lsm),
        )
        .await
        .expect("the owner looks the revision up");
    assert!(
        fetched.is_some(),
        "the first replica is refused the revision it was described"
    );
}
