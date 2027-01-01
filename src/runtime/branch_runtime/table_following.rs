//! Entry-point branch-table following and retained-branch observability.
//!
//! Layer: data plane.
//!
//! - **Owns.** Applying parametrizer-wide branch removal and rescan events to an entry-point
//!   route's retained branches, and keeping the route's retained-branch gauge in sync.
//! - **Depends on.** The parametrizer branch-change feed, installed partition views, the route's
//!   `EntrypointBranches` registry, and the retained metric handle.
//! - **Must not know.** Connector protocols, Plexus text, or schedule planning.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

/// Keeps the `nervix_entrypoint_branches` gauge and `DESCRIBE` entry-point branch count in sync
/// with a parametrized route's retained branches and withdraws the series when the route ends.
pub(super) struct EntrypointBranchMetricGuard {
    handle: Option<crate::metrics::EntrypointBranchMetricHandle>,
    last_reported: Option<usize>,
}

impl EntrypointBranchMetricGuard {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installs one retained entry-point branch gauge handle at route startup"
        )
    )]
    pub(super) fn new(runtime: &Runtime, domain: &DomainName, template: &BranchTemplate) -> Self {
        let handle = if template.parametrizer.is_some() {
            let physical_node_id = runtime.local_physical_node_id();
            Some(runtime.install_entrypoint_branches(
                crate::metrics::EntrypointBranchMetricKey {
                    domain: domain.clone(),
                    target_kind: template.owner.node.kind,
                    target: ModelName::from(&template.owner.node.identifier),
                    unit: template.owner.unit,
                    relay: template.root_relay.clone(),
                },
                physical_node_id,
            ))
        } else {
            None
        };
        Self {
            handle,
            last_reported: Some(0),
        }
    }

    pub(super) fn record(&mut self, count: usize) {
        let Some(handle) = &self.handle else {
            return;
        };
        if self.last_reported == Some(count) {
            return;
        }
        handle.set(count);
        self.last_reported = Some(count);
    }
}

pub(super) async fn wait_for_entrypoint_branch_table_change(
    receiver: &mut Option<super::super::parametrizer_partition::ParametrizerBranchChangesReceiver>,
) -> super::super::parametrizer_partition::ParametrizerBranchChange {
    match receiver {
        Some(receiver) => receiver.next_change().await,
        None => std::future::pending().await,
    }
}

impl BranchExecutionRuntime {
    /// Applies one parametrizer-wide branch-table change to the route's retained branches: an
    /// individual removal inspects only that key in O(1), while a rescan (after a partition
    /// replacement, whole-table install, or ring wrap) reconciles all retained branches in one
    /// linear pass.
    ///
    /// `lanes` is only read. Borrowing it mutably keeps the supervisor's task sendable: the
    /// dispatches in hand can move between threads, but no two threads can share them.
    pub(super) async fn handle_entrypoint_branch_table_change(
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &mut EntrypointBranches,
        lanes: &mut BranchDispatchLanes,
        change: super::super::parametrizer_partition::ParametrizerBranchChange,
    ) {
        match change {
            super::super::parametrizer_partition::ParametrizerBranchChange::Removed(branch_key) => {
                Self::remove_branch_if_absent_from_owner(
                    runtime,
                    domain,
                    template,
                    instances,
                    lanes,
                    &branch_key,
                )
                .await;
            }
            super::super::parametrizer_partition::ParametrizerBranchChange::Rescan => {
                Self::remove_branches_absent_from_owner(
                    runtime, domain, template, instances, lanes,
                )
                .await;
            }
        }
    }

    /// Ends one branch when its partition's owner no longer holds it in the lifetime this entry
    /// point runs, unless a dispatch in `lanes` still delivers it.
    async fn remove_branch_if_absent_from_owner(
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &mut EntrypointBranches,
        lanes: &mut BranchDispatchLanes,
        branch_key: &BranchKey,
    ) {
        let Some(parametrizer) = template.parametrizer.as_ref() else {
            return;
        };
        let key = Some(branch_key.clone());
        if !lanes.active.contains(&key)
            && Self::absent_from_owner(runtime, domain, parametrizer, instances, &key)
        {
            Self::end_branch(instances, &key).await;
        }
    }

    /// Ends every branch whose partition's owner no longer holds it in the lifetime this entry
    /// point runs, as the parametrizer's limit, its TTL or a claim retires it, unless a dispatch
    /// in `lanes` still delivers it. Ending a branch whose delivery is in hand would refuse that
    /// batch and the batches queued behind it, and an acknowledging source would send them all
    /// again. Such a branch ends when its last dispatch completes (`finish_dispatch`), or a batch
    /// for its key replaces it then.
    pub(super) async fn remove_branches_absent_from_owner(
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &mut EntrypointBranches,
        lanes: &mut BranchDispatchLanes,
    ) {
        let Some(parametrizer) = template.parametrizer.as_ref() else {
            return;
        };
        let removed = instances.remove_matching_states(|key, incarnation, _| {
            let Some(branch_key) = key.as_ref() else {
                return false;
            };
            !lanes.active.contains(key)
                && runtime
                    .kept_branch_incarnation(domain, parametrizer, branch_key)
                    .is_ok_and(|owner| owner != Some(incarnation))
        });
        for state in removed {
            Self::evict_branch_state(state).await;
        }
    }

    /// Whether the partition's owner holds `key`'s branch in another lifetime than the one this
    /// entry point runs, or in none. A view this node cannot read decides nothing.
    pub(super) fn absent_from_owner(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        instances: &EntrypointBranches,
        key: &Option<BranchKey>,
    ) -> bool {
        let Some(branch_key) = key.as_ref() else {
            return false;
        };
        // A draining branch still delivers what it has in motion.
        runtime
            .kept_branch_incarnation(domain, parametrizer, branch_key)
            .is_ok_and(|owner| owner != instances.incarnation_of(key))
    }

    /// Removes `key`'s branch from the route and ends it: its delivery lifetime, then its state.
    /// No dispatch holds it, so nothing it took is refused.
    pub(super) async fn end_branch(instances: &mut EntrypointBranches, key: &Option<BranchKey>) {
        let Some(state) = instances.remove(key) else {
            return;
        };
        Self::evict_branch_state(state).await;
    }

    async fn evict_branch_state(state: Arc<BranchLaneRuntime>) {
        state.delivery_lifetime.cancel();
        let mut branch = state.lock().await;
        branch.evict().await;
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "ending a retired entrypoint branch withdraws the exact per-branch metric series it \
             installed",
            branch.retire_branch_metrics()
        );
    }
}
