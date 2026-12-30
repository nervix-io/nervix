//! How a node puts a domain's partition services back after a change of its schedule failed.
//!
//! Layer: data plane.
//!
//! - **Owns.** The services a domain had before the change, the order in which they return, and the
//!   first registry that each of their owners stores then.
//! - **Depends on.** The installed and the staged partition services of this node.
//! - **Must not know.** Why the change failed, or how its other steps are taken back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl Runtime {
    /// Has the owner of `service` store the partition's registry again, now that the change which
    /// had put `replaced` in its place has failed.
    ///
    /// The owner there counted the revisions of the registry on from this one's, in one history, and
    /// the replicas can have taken any that it stored. They take only a later one, so this owner
    /// goes on with a revision that neither of the two has used. It stores that one right away: no
    /// stored registry names the branches that began here while the other owner was in its place.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule rollback puts each replaced partition owner back once"
        )
    )]
    async fn return_partition_registry(
        &self,
        service: &ParametrizerPartitionService,
        replaced: &ParametrizerPartitionService,
    ) -> bool {
        let reached = match replaced.owner.lock().await.as_ref() {
            Some(replaced) => replaced.registry.version(),
            // The change had another node decide about the partition, in a history of its own.
            None => 0,
        };
        let mut guard = service.owner.lock().await;
        let Some(owner) = guard.as_mut() else {
            return false;
        };
        let latest = owner.registry.version().max(reached);
        owner.registry.set_version(latest);
        owner.renew_registry();
        let was_rested = std::mem::replace(&mut owner.has_successor, false);
        owner.successor = None;
        let _backup_publication = self.backup_publication(&owner.subject.domain);
        if let Err(error) = self.persist_partition_registry(owner) {
            // The partition's maintenance stores it.
            tracing::warn!(
                domain = owner.subject.domain.as_str(),
                parametrizer = owner.subject.parametrizer.as_str(),
                unit = ?owner.subject.unit,
                error = %format_args!("{error:#}"),
                "failed to store a parametrizer partition's branches after a failed change"
            );
        }
        was_rested
    }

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
        let mut services = self
            .inner
            .parametrizer_partitions
            .all()
            .iter()
            .filter(|(key, _)| &key.entity.domain == domain)
            .map(|(key, service)| (key.clone(), service.clone()))
            .collect::<Vec<_>>();
        services.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        services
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
        let mut added = {
            let restored = previous.iter().map(|(key, _)| key).collect::<BTreeSet<_>>();
            installed
                .keys()
                .filter(|key| &key.entity.domain == domain && !restored.contains(key))
                .cloned()
                .collect::<Vec<_>>()
        };
        added.sort_unstable();
        for key in added {
            nervix_primitives::task::consume_budget().await;
            self.retire_parametrizer_partition_service(&key, false)
                .await;
        }
        for (key, service) in previous {
            nervix_primitives::task::consume_budget().await;
            let replaced = installed.get(&key);
            let mut unrested = false;
            if let Some(replaced) = replaced {
                if Arc::ptr_eq(replaced, &service) {
                    continue;
                }
                self.retire_parametrizer_partition_service_handle(replaced.clone(), false)
                    .await;
                unrested |= self.return_partition_registry(&service, replaced).await;
            }
            let staged = (key, service.subject.epoch);
            let was_staged = self
                .inner
                .previous_parametrizer_partitions
                .get(&staged)
                .is_some();
            let has_owner = {
                let mut guard = service.owner.lock().await;
                if let Some(owner) = guard.as_mut() {
                    if !was_staged {
                        self.register_branch_lifecycle_metrics(
                            domain,
                            Some(&owner.subject.parametrizer),
                        );
                        for key in owner.active_branches() {
                            self.observe_owned_branch_created(
                                domain,
                                &owner.subject.parametrizer,
                                owner.subject.unit,
                                key,
                            );
                        }
                    } else if owner.has_successor {
                        owner.has_successor = false;
                        owner.successor = None;
                        unrested = true;
                    }
                    // What the nodes said of a draining branch meanwhile may have reached the
                    // service that is taken back.
                    owner.expiry.ask_again();
                    if let Some(transition) = owner.transition.as_ref() {
                        transition.restore_holdings();
                    }
                    true
                } else {
                    false
                }
            };
            // What the owner told this node while the other service was in this one's place can be
            // missing here. What a unit needed meanwhile, and what a statement had the owner
            // confirm, was about that other one's table.
            service.need_answer();
            service.resume(replaced);
            self.install_partition_service(&service);
            if was_staged {
                self.inner.previous_parametrizer_partitions.remove(&staged);
            }
            if unrested {
                self.inner
                    .handoff_releases
                    .announce(nervix_interconnect::HandoffRelease::HoldEnded);
            }
            if service.maintenance.lock().is_none() {
                self.start_parametrizer_partition_tasks(&service, has_owner);
            }
        }
        // The services that were taken back let go of their branches only now, so that a branch the
        // restored ones hold as well lives on throughout.
        let restored = self.inner.parametrizer_partitions.all();
        let mut given_up = installed
            .iter()
            .filter(|(key, service)| {
                &key.entity.domain == domain
                    && !restored
                        .get(*key)
                        .is_some_and(|restored| Arc::ptr_eq(restored, service))
            })
            .map(|(key, service)| (key.clone(), service.clone()))
            .collect::<Vec<_>>();
        given_up.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        for (_, service) in given_up {
            service.give_up();
        }
    }
}
