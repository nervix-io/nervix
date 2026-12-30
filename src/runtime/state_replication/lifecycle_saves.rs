//! How a node saves the lifecycle of a unit, which is the list of the unit's branches.
//!
//! Layer: data plane.
//! - **Owns.** The order in which a lifecycle is stored, held for the unit's replicas, announced to
//!   what waits for one on this node and offered to the replicas, the owner history it is saved in,
//!   how it follows its owner into a later one, also while it is being stored, and which answer of
//!   the store counts as stored.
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
use nervix_models::{CheckpointLineage, CheckpointRevision, DomainNodeUnitRef, ModelKind};
use nervix_primitives::sync::{Arc, StdArc};

use super::{
    BranchLifecycleCheckpoint, BranchLruSnapshotError, PersistedRuntimeStateEntry,
    ReplicatedBranchLifecycle, Runtime, RuntimePersistenceError, RuntimeStatePlacement,
    RuntimeStateStore,
};

#[cfg(test)]
#[path = "lifecycle_saves_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "lifecycle_saves_shuttle_tests.rs"]
mod shuttle_tests;

/// Where a node keeps the lifecycle of a unit across a restart, as far as a save depends on it.
///
/// It is the node's state store. A model check of a save brings one of its own.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a unit's run stores each changed list of its branches, from its loop or beside \
                  it"
    )
)]
pub(in crate::runtime) trait LifecycleStore {
    /// The revision of the lifecycle it keeps for `placement`, if there is one.
    fn kept_revision(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<CheckpointRevision>, RuntimePersistenceError>;

    /// Keeps `lifecycle` for `placement`, unless it keeps one of a later revision. Returns whether
    /// it wrote `lifecycle`.
    fn keep(
        &self,
        placement: &RuntimeStatePlacement,
        lifecycle: &PersistedRuntimeStateEntry,
    ) -> error_stack::Result<bool, RuntimePersistenceError>;
}

impl LifecycleStore for RuntimeStateStore {
    fn kept_revision(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<CheckpointRevision>, RuntimePersistenceError> {
        self.latest_checkpoint_revision(placement)
    }

    fn keep(
        &self,
        placement: &RuntimeStatePlacement,
        lifecycle: &PersistedRuntimeStateEntry,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        self.persist_captured_snapshot(placement, lifecycle)
    }
}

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
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        self.save_branch_lru_snapshot(self.inner.state_store.as_deref(), placement, snapshot)
    }

    /// [`Self::persist_branch_lru_snapshot`] into `store`, if the node keeps anything across a
    /// restart.
    fn save_branch_lru_snapshot(
        &self,
        store: Option<&impl LifecycleStore>,
        placement: RuntimeStatePlacement,
        mut snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        snapshot.lineage = placement.checkpoint_lineage.current();
        let lsm = snapshot.lsm;
        let checkpoint = StdArc::new(BranchLifecycleCheckpoint::new(snapshot));
        if let Some(store) = store {
            let written = store
                .keep(&placement, checkpoint.snapshot())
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
                lifecycle.publish_newest_own(&checkpoint, lineage)
            }
            _ => lifecycle.publish_own(&checkpoint, lineage),
        };
        if !held {
            return Err(Report::new(BranchLruSnapshotError::Superseded { lsm }));
        }
        if let Some(store) = store {
            settle_stored_lifecycle(store, &placement, &lifecycle, checkpoint.revision(), true)?;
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
        let checkpoint = StdArc::new(BranchLifecycleCheckpoint::new(snapshot));
        let lifecycle = self.replicated_branch_lifecycle(&placement);
        if lifecycle.publish_own(&checkpoint, &placement.checkpoint_lineage) {
            self.announce_branch_lifecycles();
            self.announce_checkpoint(&placement, lifecycle.replication(), lsm);
        }
    }

    /// Take the lifecycles this node holds of the units in `lineages` into the later history each
    /// names, in which this node goes on owning the unit, and offer them to the units' replicas. A
    /// lifecycle that a unit saved only for this node stays unoffered.
    ///
    /// The units' assignments, the histories their placements carry and their routes have gone on
    /// before. The held lifecycles are read only now, so none is left behind that a run saves at the
    /// same time: either it is held already and goes on here, or the save finds the later history as
    /// it holds the lifecycle. The replicas confirmed nothing in the later history yet, and an offer
    /// that was just starting ended with the earlier one, so each held lifecycle is offered again.
    pub(super) fn continue_held_lifecycles(
        &self,
        units: &BTreeMap<DomainNodeUnitRef, super::routing::ContinuingUnitHistory>,
    ) {
        struct ContinuingLifecycle {
            placement: RuntimeStatePlacement,
            lifecycle: Arc<ReplicatedBranchLifecycle>,
            history: CheckpointLineage,
        }

        let mut continuing = self
            .inner
            .replicated_branch_lifecycles
            .iter()
            .filter_map(|entry| {
                let continuing = units.get(&entry.key().unit_ref())?;
                if !continuing.keeps_placement(entry.key()) {
                    return None;
                }
                Some(ContinuingLifecycle {
                    placement: entry.key().clone(),
                    lifecycle: entry.value().clone(),
                    history: continuing.lineage,
                })
            })
            .collect::<Vec<_>>();
        continuing.sort_unstable_by(|left, right| {
            super::routing::canonical_placement_order(&left.placement, &right.placement)
        });
        for unit in continuing {
            unit.lifecycle.advance_lineage(unit.history);
            if let Some(offered) = unit.lifecycle.offered() {
                self.announce_checkpoint(
                    &unit.placement,
                    unit.lifecycle.replication(),
                    offered.lsm(),
                );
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

/// Checks that the store keeps the lifecycle a run saved as `saved`, or a later one of that run, in
/// the history the run is in. The store has `written` the saved one or kept another one instead,
/// and `lifecycle` holds the saved one or a later one of the run by then.
///
/// The run's history can go on while the store writes. The lifecycle held before the saved one goes
/// on with it, and an answer to a replica or a backup that has just read that one may store it in
/// the later history, where it would replace the saved one: a crash would bring back a key whose
/// forget was confirmed. So what `lifecycle` holds by now is stored in the later history. Nothing
/// that is read from there after it was saved can replace it.
pub(in crate::runtime) fn settle_stored_lifecycle(
    store: &impl LifecycleStore,
    placement: &RuntimeStatePlacement,
    lifecycle: &ReplicatedBranchLifecycle,
    saved: CheckpointRevision,
    mut written: bool,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let lsm = saved.lsm;
    let superseded = || Report::new(BranchLruSnapshotError::Superseded { lsm });
    let mut stored_in = saved.lineage;
    loop {
        let history = placement.checkpoint_lineage.current();
        if history == stored_in {
            if written {
                return Ok(());
            }
            return require_later_own_lifecycle(store, placement, lsm);
        }
        let newest = lifecycle.latest().ok_or_else(superseded)?;
        if newest.revision().lineage > history {
            if placement.checkpoint_lineage.current() != history {
                // The held lifecycle has gone on into a still later history of the run.
                continue;
            }
            return Err(superseded());
        }
        if newest.lsm() < lsm {
            return Err(superseded());
        }
        let newest = BranchLifecycleCheckpoint::in_lineage(&newest, history);
        written = store
            .keep(placement, newest.snapshot())
            .change_context(BranchLruSnapshotError::Persist { lsm })?;
        stored_in = history;
    }
}

/// Checks that the lifecycle the store kept instead of the one of `revision` counts as storing it,
/// which only a later one of the same run does.
///
/// A lifecycle of a later history than the run's own, which `placement` carries, is another owner's.
/// It can lack every branch that began here since, and it never learned of the claims and forgets
/// that wait for this one: the holders of the claimed keys keep them, and no forget is confirmed.
fn require_later_own_lifecycle(
    store: &impl LifecycleStore,
    placement: &RuntimeStatePlacement,
    revision: u64,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let kept = store
        .kept_revision(placement)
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
