//! How a node puts a domain's partition services back after a change of its schedule failed.
//!
//! Layer: data plane.
//!
//! - **Owns.** The services a domain had before the change, and the order in which they return.
//! - **Depends on.** The installed and the staged partition services of this node.
//! - **Must not know.** Why the change failed, or how its other steps are taken back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl Runtime {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule rollback captures installed partition services once"
        )
    )]
    pub(in crate::runtime) fn snapshot_parametrizer_partition_services(
        &self,
        domain: &DomainName,
    ) -> Vec<(DomainNodeUnitRef, Arc<ParametrizerPartitionService>)> {
        self.inner
            .parametrizer_partitions
            .iter()
            .filter(|service| &service.key().entity.domain == domain)
            .map(|service| (service.key().clone(), service.value().clone()))
            .collect()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule rollback restores installed partition services once"
        )
    )]
    pub(in crate::runtime) async fn restore_parametrizer_partition_services(
        &self,
        domain: &DomainName,
        previous: Vec<(DomainNodeUnitRef, Arc<ParametrizerPartitionService>)>,
    ) {
        // Units the failed swap left alone run on while their partitions' services come back, and
        // each reads its branches through its service. A service the swap kept therefore stays as
        // it is, one it replaced is replaced again in one step, and one it staged as the previous
        // epoch's is back in its place before it leaves the staged ones. So none is ever missing.
        let added = {
            let restored = previous.iter().map(|(key, _)| key).collect::<BTreeSet<_>>();
            self.inner
                .parametrizer_partitions
                .iter()
                .filter(|service| {
                    &service.key().entity.domain == domain && !restored.contains(service.key())
                })
                .map(|service| service.key().clone())
                .collect::<Vec<_>>()
        };
        for key in added {
            nervix_primitives::task::consume_budget().await;
            self.retire_parametrizer_partition_service(&key, false)
                .await;
        }
        for (key, service) in previous {
            nervix_primitives::task::consume_budget().await;
            let installed = self
                .inner
                .parametrizer_partitions
                .get(&key)
                .map(|installed| installed.value().clone());
            if let Some(installed) = &installed {
                if Arc::ptr_eq(installed, &service) {
                    continue;
                }
                // The branches' parts on this node stay with the branches, so the service that goes
                // back into place takes those the one it replaces holds now.
                service.adopt_parts_of(installed);
                self.retire_parametrizer_partition_service_handle(installed.clone(), false)
                    .await;
            }
            let staged = (key, service.subject.epoch);
            let was_staged = self
                .inner
                .previous_parametrizer_partitions
                .contains_key(&staged);
            if !was_staged && let Some(owner) = service.owner.lock().await.as_ref() {
                self.register_branch_lifecycle_metrics(domain, Some(&owner.subject.parametrizer));
                for entry in owner.registry.snapshot_entries() {
                    self.observe_owned_branch_created(
                        domain,
                        &owner.subject.parametrizer,
                        &entry.key,
                    );
                }
            }
            let has_owner = service.owner.lock().await.is_some();
            self.install_partition_service(&service, installed.as_deref());
            if was_staged {
                self.inner.previous_parametrizer_partitions.remove(&staged);
            }
            if has_owner && service.maintenance.lock().is_none() {
                self.start_parametrizer_partition_maintenance(&service);
            }
        }
    }
}
