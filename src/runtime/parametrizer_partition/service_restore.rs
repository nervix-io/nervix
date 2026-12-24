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
            .all()
            .iter()
            .filter(|(key, _)| &key.entity.domain == domain)
            .map(|(key, service)| (key.clone(), service.clone()))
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
        let installed = self.inner.parametrizer_partitions.all();
        let added = {
            let restored = previous.iter().map(|(key, _)| key).collect::<BTreeSet<_>>();
            installed
                .keys()
                .filter(|key| &key.entity.domain == domain && !restored.contains(key))
                .cloned()
                .collect::<Vec<_>>()
        };
        for key in added {
            nervix_primitives::task::consume_budget().await;
            self.retire_parametrizer_partition_service(&key, false)
                .await;
        }
        for (key, service) in previous {
            nervix_primitives::task::consume_budget().await;
            let replaced = installed.get(&key);
            if let Some(replaced) = replaced {
                if Arc::ptr_eq(replaced, &service) {
                    continue;
                }
                self.retire_parametrizer_partition_service_handle(replaced.clone(), false)
                    .await;
            }
            let staged = (key.clone(), service.subject.epoch);
            let was_staged = self
                .inner
                .previous_parametrizer_partitions
                .get(&staged)
                .is_some();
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
            let has_owner = match service.owner.lock().await.as_mut() {
                Some(owner) => {
                    // What the nodes said of a draining branch meanwhile may have reached the
                    // service that is taken back.
                    owner.expiry.ask_again();
                    true
                }
                None => false,
            };
            service.resume(replaced);
            self.inner
                .parametrizer_partitions
                .insert(key, service.clone());
            if was_staged {
                self.inner.previous_parametrizer_partitions.remove(&staged);
            }
            if service.maintenance.lock().is_none() {
                self.start_parametrizer_partition_tasks(&service, has_owner);
            }
        }
        // The services that were taken back let go of their branches only now, so that a branch the
        // restored ones hold as well lives on throughout.
        let restored = self.inner.parametrizer_partitions.all();
        for (key, service) in installed.iter() {
            let is_back = restored
                .get(key)
                .is_some_and(|restored| Arc::ptr_eq(restored, service));
            if &key.entity.domain == domain && !is_back {
                service.give_up();
            }
        }
    }
}
