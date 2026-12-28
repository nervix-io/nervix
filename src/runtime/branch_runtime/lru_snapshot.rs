//! Branch lifecycle LRU snapshot placement, restoration, persistence, handoff, and publication.
//!
//! Layer: data plane.
//!
//! - **Owns.** Resolving a unit's [`RuntimeStateKind::BranchLru`] placement and encoding,
//!   restoring, checkpointing, persisting, handing off, and publishing its branch lifecycle
//!   snapshots.
//! - **Depends on.** [`BranchTemplate`], [`BranchRegistry`], [`Runtime`] state persistence, and
//!   branch LRU snapshot encoding.
//! - **Must not know.** Partition claim negotiation, batch routing, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

/// Where the run of a unit on this node keeps its lifecycle: under the identity the committed
/// schedule publishes for the unit, in the history that run forms its state in.
pub(in crate::runtime) fn branch_lru_placement(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
    runtime.run_state_placement_for_unit(
        domain,
        RuntimeStateKind::BranchLru,
        template.owner.node.kind,
        &template.owner.node.identifier,
        template.owner.unit,
        None,
    )
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "this operation installs, snapshots or retires retained execution state at an \
                  explicit lifetime boundary"
    )
)]
pub(in crate::runtime) async fn restore_branch_lru_snapshot(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &mut EntrypointBranches,
) -> error_stack::Result<u64, BranchLruSnapshotError> {
    /// One branch the lifecycle names, built and not installed yet.
    struct RestoredBranch {
        lifetime: BranchSnapshotEntry<Option<BranchKey>>,
        state: BranchLaneRuntime,
    }

    let placement = branch_lru_placement(runtime, domain, template)
        .change_context(BranchLruSnapshotError::Unplaced)?;
    let lifecycle = runtime
        .restorable_branch_lru_snapshot(&placement)
        .change_context(BranchLruSnapshotError::Read)?;
    let Some(lifecycle) = lifecycle else {
        return Ok(0);
    };
    // Every branch is built before any is installed, and the lifecycle is released only once all
    // of them are, so a failed restore leaves both as they were.
    let lifetimes = lifecycle.branches()?;
    let mut restored = Vec::with_capacity(lifetimes.len());
    for (entry, lifetime) in lifetimes.into_iter().enumerate() {
        nervix_primitives::task::consume_budget().await;
        if let (Some(parametrizer), Some(branch_key)) =
            (template.parametrizer.as_ref(), lifetime.key.as_ref())
            && runtime
                .entrypoint_branch_incarnation(domain, parametrizer, branch_key)
                .is_ok_and(|owner| owner != Some(lifetime.incarnation))
        {
            continue;
        }
        let state = template
            .instantiate(
                runtime,
                domain,
                lifetime.key.clone(),
                lifetime.incarnation,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .change_context(BranchLruSnapshotError::Restore { entry })?;
        restored.push(RestoredBranch { lifetime, state });
    }
    for branch in restored {
        let lifetime = branch.lifetime;
        if template.parametrizer.is_none() {
            runtime.observe_branch_created(domain, None, &lifetime.key);
        }
        instances.insert_restored(
            lifetime.key,
            lifetime.last_ingestion,
            lifetime.incarnation,
            branch.state,
        );
    }
    let lsm = lifecycle.lsm();
    instances.set_version(lsm);
    runtime.release_restored_branch_lru_snapshot(lifecycle);
    Ok(lsm)
}

/// Persist the branch lifecycle checkpoint `instances` form now and hand it to the ownership
/// handoff that asked for it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "this operation installs, snapshots or retires retained execution state at an \
                  explicit lifetime boundary"
    )
)]
pub(super) fn checkpoint_branch_lru_snapshot<V: ListedBranch>(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &BranchRegistry<Option<BranchKey>, V>,
) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
    let placement = branch_lru_placement(runtime, domain, template).change_context_lazy(|| {
        OwnershipHandoffError::StatePlacement {
            kind: template.owner.node.kind,
            identifier: ModelName::from(&template.owner.node.identifier),
        }
    })?;
    let _publication = runtime.backup_publication(domain);
    let mut snapshot = branch_lru_snapshot(template, instances)
        .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?;
    snapshot.lineage = placement.checkpoint_lineage.current();
    runtime
        .persist_branch_lru_snapshot(placement, snapshot.clone())
        .change_context(OwnershipHandoffError::Persistence)?;
    Ok(snapshot)
}

/// Stores the branch lifecycle of a unit where it changed since `last_persisted_lsm`, for the
/// unit's next start to restore. A released ingestor has no next start: it only answers its hostname
/// until the next owner does, so it stores nothing.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "this operation installs, snapshots or retires retained execution state at an \
                  explicit lifetime boundary"
    )
)]
pub(in crate::runtime) fn persist_branch_lru_snapshot<V: ListedBranch>(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &BranchRegistry<Option<BranchKey>, V>,
    last_persisted_lsm: &mut u64,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let lsm = instances.version();
    if lsm <= *last_persisted_lsm || runtime.is_released_ingestor(domain, &template.owner.node) {
        return Ok(());
    }
    let placement = branch_lru_placement(runtime, domain, template)
        .change_context(BranchLruSnapshotError::Unplaced)?;
    let _publication = runtime.backup_publication(domain);
    let snapshot = branch_lru_snapshot(template, instances)?;
    runtime.persist_branch_lru_snapshot(placement, snapshot)?;
    *last_persisted_lsm = lsm;
    Ok(())
}

/// Keeps the outgoing lifecycle of `template`'s unit available for rollback and makes it readable
/// by the successor. A unit still restoring already has its lifecycle at the previous identity.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an outgoing processor keeps the lifecycle for rollback and for its successor"
    )
)]
pub(in crate::runtime) fn handoff_branch_lru_snapshot<V: ListedBranch>(
    runtime: &Runtime,
    template: &BranchTemplate,
    previous: RuntimeStatePlacement,
    replacement: RuntimeStatePlacement,
    live_branches: Option<&BranchRegistry<Option<BranchKey>, V>>,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let Some(instances) = live_branches else {
        return runtime
            .copy_branch_lru_snapshot(&previous, replacement)
            .change_context(BranchLruSnapshotError::Handoff);
    };
    if instances.version() == 0 {
        return Ok(());
    }
    let _publication = runtime.backup_publication(&previous.domain);
    let snapshot = branch_lru_snapshot(template, instances)?;
    runtime.persist_branch_lru_snapshot(previous, snapshot.clone())?;
    runtime.persist_branch_lru_snapshot(replacement, snapshot)
}

/// The lifecycle that `instances` form in the unit that runs `template`.
///
/// Every copy of one revision of it has to be the same. A replica takes no second copy of a
/// revision it has, and a recovery that finds two copies of one revision that differ trusts neither
/// of them and goes on without any branch. So whatever changes something that the lifecycle says
/// also gives it its next revision: a branch that comes, goes or is active does, and so does a
/// partition transition that begins or ends, because the lifecycle names it.
pub(in crate::runtime) fn branch_lru_snapshot<V: ListedBranch>(
    template: &BranchTemplate,
    instances: &BranchRegistry<Option<BranchKey>, V>,
) -> error_stack::Result<PersistedRuntimeStateEntry, BranchLruSnapshotError> {
    let transition = template.stored_transition(instances);
    let payload = encode_branch_lru_snapshot(&instances.snapshot_entries(), transition)?;
    Ok(PersistedRuntimeStateEntry {
        lineage: nervix_models::CheckpointLineage::new(0),
        lsm: instances.version(),
        payload,
    })
}

/// Offer the branch lifecycle of `instances` to the node's replicas at once, without writing it to
/// storage: the periodic lifecycle snapshot persists it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a branch that appears offers the entity's lifecycle to its replicas once, as \
                  one branch lifetime begins"
    )
)]
pub(in crate::runtime) fn publish_branch_lru_snapshot<V: ListedBranch>(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &BranchRegistry<Option<BranchKey>, V>,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let placement = branch_lru_placement(runtime, domain, template)
        .change_context(BranchLruSnapshotError::Unplaced)?;
    let _publication = runtime.backup_publication(domain);
    let snapshot = branch_lru_snapshot(template, instances)?;
    runtime.publish_branch_lru_snapshot(placement, snapshot);
    Ok(())
}
