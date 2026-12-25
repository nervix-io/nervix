//! What this node's views of a parametrizer's partitions together say about a branch while the
//! partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** The look across the views of every partition of the present and the previous count.
//! - **Depends on.** The partition services with their views, and the change of the partition count.
//! - **Must not know.** What a unit keeps or ends, how one partition takes a key over from another,
//!   or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl Runtime {
    /// While a key moves to another partition, its former unit retains the old table entry until
    /// the owner drains or removes it. Followers keep their state for the partition claim while
    /// that entry exists. A missing service is unknown, so it cannot authorize state removal.
    /// During a repartition, an old processor unit keeps a key until its new unit has claimed
    /// the state. Read the already published views to distinguish that move from an eviction.
    /// An unknown view is conservative: it cannot authorize dropping the old state.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the committed partition count bounds one scan of immutable owner views"
        )
    )]
    fn branch_partition_views_hold_where(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        holds: impl Fn(BranchTableEntry) -> bool,
    ) -> Option<bool> {
        // A shrink keeps the previous count's extra units scheduled until their processor
        // state has moved. Their owner views still name live incarnations before a new
        // partition claims them; omitting those views would authorize an early removal.
        let units = transition.units();
        if units.is_empty() {
            return None;
        }
        let mut unknown = false;
        for unit in units {
            let subject = BranchPartitionSubject {
                domain: domain.clone(),
                parametrizer: parametrizer.clone(),
                unit,
                epoch: transition.epoch,
            };
            let Ok(service) = self.branch_partition_service(&subject) else {
                unknown = true;
                continue;
            };
            let Ok(owner) = self.branch_partition_owner(&subject) else {
                unknown = true;
                continue;
            };
            let view = service.view.load();
            if view.owner.as_ref() != Some(&owner) {
                unknown = true;
                continue;
            }
            if view.entry(key).is_some_and(&holds) {
                return Some(true);
            }
        }
        (!unknown).then_some(false)
    }

    /// Whether a published view of `parametrizer` under `transition` holds `key`'s branch in
    /// `incarnation`, read as [`Self::branch_partition_views_hold_where`] reads them.
    pub(in crate::runtime) fn branch_partition_views_hold_incarnation(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<bool> {
        self.branch_partition_views_hold_where(domain, parametrizer, transition, key, |entry| {
            entry.incarnation == incarnation
        })
    }

    /// Whether a published view of `parametrizer` under `transition` holds `key`'s branch in any
    /// incarnation, read as [`Self::branch_partition_views_hold_incarnation`] reads them. A
    /// materialized relay unit that holds a moved key's row deletes it only once no view does.
    pub(in crate::runtime) fn branch_partition_views_hold_key(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> Option<bool> {
        self.branch_partition_views_hold_where(domain, parametrizer, transition, key, |_| true)
    }
}

#[cfg(test)]
#[path = "moving_branches_tests.rs"]
mod tests;
