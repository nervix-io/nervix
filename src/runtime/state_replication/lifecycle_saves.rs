//! How a node saves the lifecycle of a unit, which is the list of the unit's branches.
//!
//! Layer: data plane.
//! - **Owns.** The order in which a lifecycle is stored, held for the unit's replicas, announced to
//!   what waits for one on this node and offered to the replicas, the owner history it is saved in,
//!   how it follows its owner into a later one, and which answer of the store counts as stored.
//! - **Depends on.** State placements and the history they carry, the state store, the lifecycle
//!   this node holds and the offers of checkpoints to replicas.
//! - **Must not know.** When a unit saves its lifecycle, how a lifecycle is encoded, branch tasks,
//!   schedules or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use nervix_models::{CheckpointLineage, DomainNodeUnitRef, ModelKind};
use nervix_primitives::sync::Arc;

use super::{
    BranchLruSnapshotError, PersistedRuntimeStateEntry, ReplicatedBranchLifecycle, Runtime,
    RuntimeStatePlacement, RuntimeStateStore,
};

#[cfg(test)]
#[path = "lifecycle_saves_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "lifecycle_saves_shuttle_tests.rs"]
mod shuttle_tests;

impl Runtime {
    /// Persist the branch lifecycle a run of a unit formed, hold it as the lifecycle replicas
    /// synchronize, wake the restores on this node that wait for one, and offer it to the replicas.
    ///
    /// The lifecycle is saved in the history `placement` carries, which is the history of the run
    /// that formed it ([`Self::run_state_placement_for_unit`]). A node learns that another node owns
    /// a unit before its own run of the unit has stopped, and what that run saves last must not pass
    /// for the new owner's. Once the store or the node keeps the new owner's lifecycle, that one
    /// stays, and this save fails: nothing of it is held, announced, offered or stored.
    pub(in crate::runtime) fn persist_branch_lru_snapshot(
        &self,
        placement: RuntimeStatePlacement,
        mut snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        snapshot.lineage = placement.checkpoint_lineage.current();
        let lsm = snapshot.lsm;
        if let Some(store) = self.inner.state_store.as_ref() {
            let written = store
                .persist_captured_snapshot(&placement, &snapshot)
                .change_context(BranchLruSnapshotError::Persist { lsm })?;
            if !written {
                require_later_own_lifecycle(store, &placement, lsm)?;
            }
        }
        let lifecycle = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a changed partition registry publishes one lifecycle checkpoint to its retained \
             replicas",
            self.replicated_branch_lifecycle(&placement),
        );
        let lineage = &placement.checkpoint_lineage;
        let held = match placement.kind {
            ModelKind::Ingestor | ModelKind::Reingestor => {
                lifecycle.publish_newest_own(snapshot, lineage)
            }
            _ => lifecycle.publish_own(snapshot, lineage),
        };
        if !held {
            return Err(Report::new(BranchLruSnapshotError::Superseded { lsm }));
        }
        self.announce_branch_lifecycles();
        self.announce_checkpoint(&placement, lifecycle.replication(), lsm);
        Ok(())
    }

    /// Offer the branch lifecycle a run of a unit formed to this node's replicas at once, without
    /// writing it to storage: the periodic lifecycle snapshot persists it. Its history is the one
    /// `placement` carries, as for [`Self::persist_branch_lru_snapshot`], and a node that keeps the
    /// lifecycle of a later owner by then goes on holding that one and offers nothing.
    pub(in crate::runtime) fn publish_branch_lru_snapshot(
        &self,
        placement: RuntimeStatePlacement,
        mut snapshot: PersistedRuntimeStateEntry,
    ) {
        snapshot.lineage = placement.checkpoint_lineage.current();
        let lsm = snapshot.lsm;
        let lifecycle = self.replicated_branch_lifecycle(&placement);
        if lifecycle.publish_own(snapshot, &placement.checkpoint_lineage) {
            self.announce_branch_lifecycles();
            self.announce_checkpoint(&placement, lifecycle.replication(), lsm);
        }
    }

    /// Take the lifecycles this node holds of the units in `lineages` into the later history each
    /// names, in which this node goes on owning the unit, and offer them to the units' replicas.
    ///
    /// The units' assignments, the histories their placements carry and their routes have gone on
    /// before. The held lifecycles are read only now, so none is left behind that a run saves at the
    /// same time: either it is held already and goes on here, or the save finds the later history as
    /// it holds the lifecycle. The replicas confirmed nothing in the later history yet, and an offer
    /// that was just starting ended with the earlier one, so each held lifecycle is offered again.
    pub(super) fn continue_held_lifecycles(
        &self,
        lineages: &BTreeMap<DomainNodeUnitRef, CheckpointLineage>,
    ) {
        struct ContinuingLifecycle {
            placement: RuntimeStatePlacement,
            lifecycle: Arc<ReplicatedBranchLifecycle>,
            history: CheckpointLineage,
        }

        let continuing = self
            .inner
            .replicated_branch_lifecycles
            .iter()
            .filter_map(|entry| {
                let history = lineages.get(&entry.key().unit_ref())?;
                Some(ContinuingLifecycle {
                    placement: entry.key().clone(),
                    lifecycle: entry.value().clone(),
                    history: *history,
                })
            })
            .collect::<Vec<_>>();
        for unit in continuing {
            unit.lifecycle.advance_lineage(unit.history);
            if let Some(held) = unit.lifecycle.latest() {
                self.announce_checkpoint(&unit.placement, unit.lifecycle.replication(), held.lsm());
            }
        }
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
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        let _publication = self.backup_publication(&destination.domain);
        let lifecycle = self
            .restorable_branch_lru_snapshot(source)
            .change_context(BranchLruSnapshotError::Read)?;
        if let Some(lifecycle) = lifecycle {
            self.persist_branch_lru_snapshot(destination, lifecycle.snapshot)?;
        }
        Ok(())
    }
}

/// Checks that the lifecycle the store kept instead of the one of `revision` counts as storing it,
/// which only a later one of the same run does.
///
/// A lifecycle of a later history than the run's own, which `placement` carries, is another owner's.
/// It can lack every branch that began here since, and it never learned of the claims that wait for
/// this one, so their holders keep their keys.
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
