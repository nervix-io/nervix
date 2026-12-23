//! The saves of a unit's branch list that a sync or a finished restore asks for.
//!
//! Layer: data plane.
//!
//! - **Owns.** Waiting until a sync asks an entry point for a save of its branch list, saving a
//!   unit's list as it stands, and answering the entry point's request.
//! - **Depends on.** The branch registry, the list's placement and snapshot, the runtime's state
//!   storage and the shared save requests.
//! - **Must not know.** Which sync asks, replicas, connector protocols or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_checkpoint_replication::{SaveDue, SaveShare};

use super::*;

/// A save of an entry point's branch list that a sync asked for, and the share that answers it.
pub(super) struct AskedListSave<'a> {
    share: &'a mut SaveShare,
    due: SaveDue,
}

/// Wait until a sync asks an entry point to save its branch list. An entry point whose list belongs
/// to its parametrizer's partition has no share in such saves and is never asked.
pub(super) async fn wait_for_asked_list_save(share: &mut Option<SaveShare>) -> AskedListSave<'_> {
    let Some(share) = share else {
        return std::future::pending().await;
    };
    let due = share.asked().await;
    AskedListSave { share, due }
}

impl BranchExecutionRuntime {
    /// Answers the syncs that asked for a save of the branch record with its save as it stands,
    /// whatever hand-overs the entry point still holds: a save asks only for what the record holds
    /// now.
    pub(super) fn answer_asked_list_save(
        runtime_handle: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &EntrypointBranches,
        last_persisted_lru_lsm: &mut u64,
        asked: AskedListSave<'_>,
    ) {
        let AskedListSave { share, due } = asked;
        let saved = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a sync has the entry point save its branch list once; the record path does not \
             invoke it",
            save_branch_list(
                runtime_handle,
                domain,
                template,
                instances,
                last_persisted_lru_lsm,
            )
        );
        match saved {
            Ok(()) => share.saved(due),
            Err(error) => {
                warn!(
                    domain = domain.as_str(),
                    kind = template.owner.node.kind.as_str(),
                    name = template.owner.node.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to save a branch list for a sync"
                );
                share.failed(due);
            }
        }
    }
}

/// Saves the branch list `instances` form, for a sync or for the unit that just restored it. A unit
/// that never held a branch has none.
///
/// A list that changed since its last save is saved as the periodic snapshot saves it. So is one
/// the unit restored and has not published since, because a replica is only sent the list its owner
/// published.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "this operation installs, snapshots or retires retained execution state at an \
                  explicit lifetime boundary"
    )
)]
pub(in crate::runtime) fn save_branch_list<V>(
    runtime: &Runtime,
    domain: &DomainName,
    template: &BranchTemplate,
    instances: &BranchRegistry<Option<BranchKey>, V>,
    last_persisted_lsm: &mut u64,
) -> error_stack::Result<(), BranchLruSnapshotError> {
    let lsm = instances.version();
    if lsm == 0 {
        return Ok(());
    }
    let placement = branch_lru_placement(runtime, domain, template)
        .change_context(BranchLruSnapshotError::Unplaced)?;
    if lsm <= *last_persisted_lsm && runtime.publishes_branch_list(&placement, lsm) {
        return Ok(());
    }
    let _publication = runtime.backup_publication(domain);
    let snapshot = branch_lru_snapshot(instances)?;
    runtime
        .persist_branch_lru_snapshot(placement, snapshot)
        .change_context(BranchLruSnapshotError::Persist { lsm })?;
    *last_persisted_lsm = lsm;
    Ok(())
}

#[cfg(test)]
#[path = "list_saves_tests.rs"]
mod tests;
