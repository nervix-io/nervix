//! How many branches the partitions this node owns hold.
//!
//! Layer: data plane.
//!
//! - **Owns.** Counting the branches of every partition whose owner runs on this node, for a node
//!   that describes the domain.
//! - **Depends on.** The installed partition services and the tables of their owners.
//! - **Must not know.** Which schedule the asking node goes by, how a count is shown, or the keys
//!   of the branches it counts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::PartitionBranchCount;

use super::*;

impl Runtime {
    /// How many branches each partition of `domain` holds that this node owns, in order of
    /// parametrizer, unit and epoch. While nodes change over to another partition epoch, a partition
    /// can have an owner of each, and both are counted.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "counts the branches of the partitions once per description of their domain"
        )
    )]
    pub(crate) async fn owned_branch_counts(
        &self,
        domain: &DomainName,
    ) -> Vec<PartitionBranchCount> {
        let installed = self.inner.parametrizer_partitions.all();
        let set_aside = self.inner.previous_parametrizer_partitions.all();
        let mut owned = Vec::new();
        for service in installed.values().chain(set_aside.values()) {
            if service.decides_here && service.subject.domain == *domain {
                owned.push(service.clone());
            }
        }
        // The installed services have no order of their own, and every run waits for the owners in
        // the same one.
        owned.sort_unstable_by(|a, b| {
            let (a, b) = (&a.subject, &b.subject);
            a.parametrizer
                .cmp(&b.parametrizer)
                .then_with(|| a.unit.cmp(&b.unit))
                .then_with(|| a.epoch.cmp(&b.epoch))
        });
        let mut counts = Vec::with_capacity(owned.len());
        for service in owned {
            nervix_primitives::task::consume_budget().await;
            let BranchPartitionSubject {
                domain: _,
                parametrizer,
                unit,
                epoch,
            } = &service.subject;
            // The lock admits in the order of arrival, and whoever holds it only reads or changes
            // the registry.
            let guard = service.owner.lock().await;
            let Some(owner) = guard.as_ref() else {
                continue;
            };
            counts.push(PartitionBranchCount {
                parametrizer: parametrizer.clone(),
                unit: *unit,
                epoch: *epoch,
                branches: owner.table.held().arch_into(),
            });
        }
        counts
    }
}
