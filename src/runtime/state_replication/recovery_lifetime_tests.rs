//! Layer: test harness.
//! Owns: recovery generation and restored lifecycle state regressions.
//! May depend on: runtime state replication fixtures in the parent test module.
//! Must not know: edge protocols or production scheduling decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// A survivor may have published a branch lifecycle but not reached its periodic disk snapshot.
/// Forced recovery must keep that live, current-history checkpoint available for promotion.
#[nervix_primitives::test]
async fn forced_recovery_keeps_a_live_current_history_before_its_periodic_snapshot() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime with persistence should open");
    let domain = domain("default");
    let processor = named::<ModelName>("live_window");
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::WindowProcessor,
        processor.clone(),
    );
    let placement = runtime
        .state_placement(
            &domain,
            RuntimeStateKind::BranchLru,
            ModelKind::WindowProcessor,
            processor,
            None,
        )
        .expect("the processor's lifecycle is placed");
    let lifecycle = runtime.replicated_branch_lifecycle(&placement);
    lifecycle.publish(branch_lifecycle_snapshot(7, &[]));
    assert!(
        runtime
            .stored_runtime_state_snapshot(&placement)
            .expect("the store can be read")
            .is_none(),
        "the published lifecycle has not reached its periodic snapshot"
    );

    let recovered = runtime
        .forced_recovery_checkpoint(
            &placement,
            None,
            &[],
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("the live lifecycle can be captured for recovery");
    let copy = recovered
        .copy
        .expect("the survivor keeps its live checkpoint");
    assert_eq!(copy.metadata().lsm, 7);
    assert_eq!(
        copy.metadata().lineage,
        placement.checkpoint_lineage.current()
    );
    runtime.shutdown().await;
}

/// A returning former owner's route can still be visible when a newer owner history is being
/// recovered. The live bytes remain eligible only with the history that actually published them.
#[nervix_primitives::test]
async fn forced_recovery_keeps_the_history_of_a_live_former_owner() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime with persistence should open");
    let domain = domain("default");
    let processor = named::<ModelName>("former_window");
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::WindowProcessor,
        processor.clone(),
    );
    let former = runtime
        .state_placement(
            &domain,
            RuntimeStateKind::BranchLru,
            ModelKind::WindowProcessor,
            processor,
            None,
        )
        .expect("the former owner's lifecycle is placed");
    runtime
        .replicated_branch_lifecycle(&former)
        .publish(branch_lifecycle_snapshot(9, &[]));
    let mut current = former.clone();
    current.checkpoint_lineage = nervix_models::CheckpointLineage::new(11).into();

    let recovered = runtime
        .forced_recovery_checkpoint(&current, None, &[], Instant::now() + Duration::from_secs(5))
        .await
        .expect("recovery can inspect the former owner's live checkpoint");
    let copy = recovered
        .copy
        .expect("the former owner's checkpoint remains available");
    assert_eq!(copy.metadata().lsm, 9);
    assert_eq!(copy.metadata().lineage, former.checkpoint_lineage.current());
    assert_ne!(
        copy.metadata().lineage,
        current.checkpoint_lineage.current()
    );
    runtime.shutdown().await;
}

/// A local copy can change between being described and being held, especially while a restarted
/// node installs its schedule. The old description is stale, not proof that the current copy is
/// invalid; recovery must select again before it could publish a reset.
#[nervix_primitives::test]
async fn a_changed_local_checkpoint_retries_recovery_instead_of_resetting_guest_state() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime with persistence should open");
    let domain = domain("default");
    let branch = string_branch_key("tenant", "acme");
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain.clone(),
        vec![wasm_processor_node()],
        Vec::new(),
    ));
    let placement = guest_state_placement(&runtime, &domain, branch);
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("the runtime has a state store");
    store
        .persist_latest_snapshot(&placement, 1, &[1])
        .expect("the first guest save persists");
    let descriptor = runtime
        .capture_local_recovery_checkpoint(&placement)
        .await
        .expect("the first guest save can be described")
        .expect("the first guest save exists")
        .describe()
        .await;
    store
        .persist_latest_snapshot(&placement, 2, &[2])
        .expect("a newer guest save replaces the selected copy");

    let candidate = RecoveryCandidate {
        source: None,
        descriptor,
    };
    let error = runtime
        .forced_recovery_copy(
            &placement,
            &candidate,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect_err("the stale description cannot authorize a reset from the older copy");
    assert!(
        error.current_context().is_budget_expiry(),
        "a changed local selection retries recovery: {error:#}"
    );
    assert_eq!(
        runtime
            .stored_runtime_state_snapshot(&placement)
            .expect("the current guest save can be read")
            .expect("the current guest save still exists")
            .lsm,
        2
    );
    runtime.shutdown().await;
}

/// Forced recovery selects checkpoints only from the generation it recovers. A snapshot of a replaced
/// generation stays on disk with a higher revision than anything current, and is still never
/// selected.
#[nervix_primitives::test]
async fn forced_recovery_never_selects_a_checkpoint_of_a_replaced_generation() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(60))
        .expect("runtime with persistence should open");
    let domain = domain("default");
    let acme = string_branch_key("tenant", "acme");
    let mut node = wasm_processor_node();
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain.clone(),
        vec![node.clone()],
        Vec::new(),
    ));
    let replaced = guest_state_placement(&runtime, &domain, acme.clone());
    runtime
        .inner
        .state_store
        .as_ref()
        .expect("the runtime has a state store")
        .persist_latest_snapshot(&replaced, 9, &[7, 7])
        .expect("the replaced generation's guest state should persist");

    node.placement.begin_wasm_state_generation();
    runtime.install_schedule_state_identities(&ScheduledDomain::new(
        domain.clone(),
        vec![node],
        Vec::new(),
    ));
    let current = guest_state_placement(&runtime, &domain, acme);
    let deadline = nervix_primitives::time::Instant::now() + Duration::from_secs(5);

    let recovered = runtime
        .forced_recovery_checkpoint(&current, None, &[], deadline)
        .await
        .expect("a recovery without live sources to wait for prepares within its budget");
    assert!(recovered.copy.is_none());
    assert_eq!(
        recovered.reset_cause,
        OwnershipStateResetCause::MissingCheckpoint
    );
    let stale = runtime
        .forced_recovery_checkpoint(&replaced, None, &[], deadline)
        .await
        .expect("a recovery without live sources to wait for prepares within its budget");
    assert_eq!(stale.copy.map(|copy| copy.lsm()), Some(9));
}

/// A restore reads its entity's lifecycle without releasing it, so a failed attempt reads the same
/// checkpoint again. Releasing consumes a checkpoint a transfer left only while it is still the one
/// the restore read, and never the lifecycle the node holds.
#[nervix_primitives::test]
async fn a_restore_releases_only_the_transferred_lifecycle_it_read() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let db = Database::builder(dir.path())
        .open()
        .expect("database should open");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(60))
        .expect("runtime with persistence should open");
    let domain = domain("default");
    let processor = named::<ModelName>("open_windows");
    publish_state_identity(
        &runtime,
        &domain,
        ModelKind::WindowProcessor,
        processor.clone(),
    );
    let placement = runtime
        .state_placement(
            &domain,
            RuntimeStateKind::BranchLru,
            ModelKind::WindowProcessor,
            processor,
            None,
        )
        .expect("the processor's lifecycle is placed");
    let alpha = string_branch_key("tenant", "alpha");
    // A transfer selects its copy in the store and leaves this node a record of it.
    let transfer = |lsm| {
        let snapshot = branch_lifecycle_snapshot(lsm, std::slice::from_ref(&alpha));
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("the runtime has a store")
            .persist_latest_snapshot(&placement, lsm, &snapshot.payload)
            .expect("the transferred lifecycle is stored");
        PreparedRuntimeStateSnapshot {
            preparation: RuntimeStatePreparationIdentity::ForcedRecovery,
            copy: CheckpointMetadata {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm,
                length: u64::try_from(snapshot.payload.len()).expect("the length fits"),
                digest: *blake3::hash(&snapshot.payload).as_bytes(),
            },
        }
    };
    let restorable = |runtime: &Runtime| {
        runtime
            .restorable_branch_lru_snapshot(&placement)
            .expect("the lifecycle reads")
            .expect("the entity has a lifecycle")
    };
    runtime
        .inner
        .prepared_runtime_state_snapshots
        .insert(placement.clone(), transfer(5));

    let failed = restorable(&runtime);
    drop(failed);
    let read = restorable(&runtime);
    assert_eq!(
        read.lsm(),
        5,
        "a failed restore leaves the transfer to read again"
    );
    assert_eq!(
        read.branches()
            .expect("the transferred lifecycle decodes")
            .into_iter()
            .map(|branch| branch.key)
            .collect::<Vec<_>>(),
        vec![alpha.clone()]
    );

    runtime
        .inner
        .prepared_runtime_state_snapshots
        .insert(placement.clone(), transfer(7));
    runtime.release_restored_branch_lru_snapshot(read);
    let replacement = restorable(&runtime);
    assert_eq!(
        replacement.lsm(),
        7,
        "releasing an earlier read keeps the transfer that replaced it"
    );
    runtime.release_restored_branch_lru_snapshot(replacement);
    assert!(
        runtime
            .inner
            .prepared_runtime_state_snapshots
            .get(&placement)
            .is_none(),
        "releasing the transfer a restore installed consumes it"
    );

    runtime
        .persist_branch_lru_snapshot(
            placement.clone(),
            branch_lifecycle_snapshot(8, std::slice::from_ref(&alpha)),
        )
        .expect("the node holds its lifecycle");
    let held = restorable(&runtime);
    assert_eq!(held.lsm(), 8);
    runtime.release_restored_branch_lru_snapshot(held);
    assert_eq!(
        restorable(&runtime).lsm(),
        8,
        "the lifecycle the node holds outlives the restore that read it"
    );
}
