//! How a node saves the lifecycle of a unit, which is the list of the unit's branches.
//!
//! Layer: data plane.
//! - **Owns.** The order in which a lifecycle is stored, held for the unit's replicas and offered to
//!   them, the owner history it is saved in, and which answer of the store counts as stored.
//! - **Depends on.** State placements and the history they carry, the state store, the lifecycle
//!   this node holds and the offers of checkpoints to replicas.
//! - **Must not know.** When a unit saves its lifecycle, how a lifecycle is encoded, branch tasks,
//!   schedules or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::{Report, ResultExt as _};

use super::{
    BranchLruSnapshotError, PersistedRuntimeStateEntry, Runtime, RuntimePersistenceError,
    RuntimeStatePlacement, RuntimeStateStore,
};

impl Runtime {
    /// Persist the branch lifecycle an owner formed, hold it as the lifecycle replicas
    /// synchronize, and offer it to them.
    pub(in crate::runtime) fn persist_branch_lru_snapshot(
        &self,
        placement: RuntimeStatePlacement,
        mut snapshot: PersistedRuntimeStateEntry,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        snapshot.lineage = placement.checkpoint_lineage.current();
        let lsm = snapshot.lsm;
        if let Some(store) = self.inner.state_store.as_ref() {
            store.persist_captured_snapshot(&placement, &snapshot)?;
        }
        let lifecycle = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a changed partition registry publishes one lifecycle checkpoint to its retained \
             replicas",
            self.replicated_branch_lifecycle(&placement),
        );
        lifecycle.publish(snapshot);
        self.announce_checkpoint(&placement, lifecycle.replication(), lsm);
        Ok(())
    }

    /// Offer a branch lifecycle to this node's replicas at once, without writing it to storage:
    /// the periodic lifecycle snapshot persists it.
    pub(in crate::runtime) fn publish_branch_lru_snapshot(
        &self,
        placement: RuntimeStatePlacement,
        mut snapshot: PersistedRuntimeStateEntry,
    ) {
        snapshot.lineage = placement.checkpoint_lineage.current();
        let lsm = snapshot.lsm;
        let lifecycle = self.replicated_branch_lifecycle(&placement);
        lifecycle.publish(snapshot);
        self.announce_checkpoint(&placement, lifecycle.replication(), lsm);
    }

    /// Carries an unrestored lifecycle to a same-node replacement whose schema identity changed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an outgoing processor copies its unread lifecycle once for its replacement"
        )
    )]
    pub(in crate::runtime) fn copy_branch_lru_snapshot(
        &self,
        source: &RuntimeStatePlacement,
        destination: RuntimeStatePlacement,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let _publication = self.backup_publication(&destination.domain);
        if let Some(lifecycle) = self.restorable_branch_lru_snapshot(source)? {
            self.persist_branch_lru_snapshot(destination, lifecycle.snapshot)?;
        }
        Ok(())
    }
}

/// Checks that the lifecycle the store kept instead of the one of `revision` settles the same
/// claims, which only a later one of the same unit does. A lifecycle of a later owner history than
/// the unit's own is another owner's, which never learned of the claims that wait here, so their
/// holders keep their keys.
pub(in crate::runtime) fn require_later_own_lifecycle(
    store: &RuntimeStateStore,
    placement: &RuntimeStatePlacement,
    revision: u64,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let kept = store
        .latest_checkpoint_revision(placement)
        .change_context(BranchLruSnapshotError::Persist { lsm: revision })?;
    match kept {
        Some(kept)
            if kept.lineage <= placement.checkpoint_lineage.current() && kept.lsm >= revision =>
        {
            Ok(())
        }
        _ => Err(Report::new(BranchLruSnapshotError::Superseded {
            lsm: revision,
        })),
    }
}
