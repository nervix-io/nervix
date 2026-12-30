//! The partition owner's offers of its registry to its replicas as branches are created.
//!
//! Layer: data plane.
//!
//! - **Owns.** The task that stores and offers the registry of the parametrizer partition this
//!   node owns when the offer its new branches ask for is due, at once when a sync asks, and where
//!   that registry is placed.
//! - **Depends on.** The shared pacing of lifecycle offers, the partition's count of the branches
//!   its table created, the published state identities, the saves syncs ask of it and the
//!   store-then-offer path of its registry.
//! - **Must not know.** Plexus text, message payloads or another partition's registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{future::Future, time::Duration};

use nervix_checkpoint_replication::SaveShare;

use super::*;
use crate::runtime::{
    RuntimeStatePlacement, StateIdentityError, lifecycle_offers::LifecycleOffers,
    state_replication::LifecycleAudience,
};

/// What a partition owner's offers of its registry act on: whom an offer would reach, the store
/// and offer of the registry, and the publication interval that spaces the offers.
trait RegistryOffers {
    /// Whom an offer of the registry would reach now.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "read once for each offer the partition comes to owe, and once more when it \
                      has its first replica"
        )
    )]
    fn audience(&self) -> LifecycleAudience;

    /// Store the registry and offer it to the partition's replicas. Returns how many creations the
    /// registry names, or nothing once this node holds no owner of the partition.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition stores and offers its registry at most once every publication \
                      interval after branches were created"
        )
    )]
    fn offer(&self) -> impl Future<Output = Option<u64>> + Send;

    /// Store the registry for a sync and offer it to the partition's replicas, also when no branch
    /// appeared since this node restored it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a sync has the partition store and offer its registry once"
        )
    )]
    fn save(&self) -> impl Future<Output = AskedRegistrySave> + Send;

    /// The publication interval: the least time from one offer to the next.
    #[cfg_attr(
        nervix_lint,
        nervix::context(recurring, reason = "reads the node's resolved publication interval")
    )]
    fn interval(&self) -> Duration;
}

/// How the save of a registry that a sync asked for ended.
enum AskedRegistrySave {
    /// The registry is stored and offered, and names this many creations.
    Saved { entered: u64 },
    /// The registry is not stored, because the store failed or keeps the one of a later owner.
    Failed,
    /// This node holds no owner of the partition any more.
    Unowned,
}

/// The registry of the partition this node owns, as its offers act on it.
struct PartitionRegistry {
    runtime: Runtime,
    service: Arc<ParametrizerPartitionService>,
    placement: RuntimeStatePlacement,
}

impl RegistryOffers for PartitionRegistry {
    fn audience(&self) -> LifecycleAudience {
        self.runtime.replica_audience(&self.placement)
    }

    async fn offer(&self) -> Option<u64> {
        let mut guard = self.service.owner.lock().await;
        let owner = guard.as_mut()?;
        // The owner publishes each creation while it holds this lock, so the registry stored
        // below names exactly the creations counted here.
        let entered = *self.service.created.borrow();
        let _backup_publication = self.runtime.backup_publication(&owner.subject.domain);
        if let Err(error) = self.runtime.persist_partition_registry(owner) {
            // The next branch the partition creates, or its maintenance, offers them.
            tracing::warn!(
                domain = owner.subject.domain.as_str(),
                parametrizer = owner.subject.parametrizer.as_str(),
                error = %format_args!("{error:#}"),
                "failed to offer new parametrizer partition branches to its replicas"
            );
        }
        Some(entered)
    }

    async fn save(&self) -> AskedRegistrySave {
        let mut guard = self.service.owner.lock().await;
        let Some(owner) = guard.as_mut() else {
            return AskedRegistrySave::Unowned;
        };
        // As in an offer, the registry stored below names exactly the creations counted here.
        let entered = *self.service.created.borrow();
        let _backup_publication = self.runtime.backup_publication(&owner.subject.domain);
        match self.runtime.save_partition_registry(owner) {
            Ok(RegistrySave::Stored) => AskedRegistrySave::Saved { entered },
            // Another node owns the partition by now, and the sync looks it up again.
            Ok(RegistrySave::Superseded) => AskedRegistrySave::Failed,
            Err(error) => {
                tracing::warn!(
                    domain = owner.subject.domain.as_str(),
                    parametrizer = owner.subject.parametrizer.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to save a parametrizer partition's branches for a sync"
                );
                AskedRegistrySave::Failed
            }
        }
    }

    fn interval(&self) -> Duration {
        *self.runtime.inner.state_publication_interval.value()
    }
}

impl Runtime {
    /// Places the registry of the partition `subject`, as its schema's published identity names it.
    pub(super) fn partition_registry_placement(
        &self,
        subject: &BranchPartitionSubject,
    ) -> error_stack::Result<RuntimeStatePlacement, StateIdentityError> {
        self.owner_state_placement_for_unit(
            &subject.domain,
            RuntimeStateKind::BranchLru,
            ModelKind::Parametrizer,
            ModelName::from(&subject.parametrizer),
            subject.unit,
            None,
        )
    }

    /// Start the task that stores and offers the registry of the partition `service` holds to the
    /// partition's replicas as branches are created, at most once every publication interval.
    ///
    /// Since a partition alone decides which of its branches live, a replica it promotes keeps
    /// only the branches the registry it holds names, and every unit of the partition's processors
    /// removes the others with their state. So the registry, like a processor's lifecycle, is
    /// offered as branches appear rather than on the maintenance cadence alone. The task wakes on
    /// the creations the partition publishes, takes the owner only when an offer is due, and holds
    /// no timer while it owes none. A sync that asks for the registry has it stored and offered at
    /// once, apart from that pace. Nothing starts for a partition whose registry has no placement,
    /// which no owner can be built for.
    pub(super) fn start_partition_lifecycle_offers(
        &self,
        service: &Arc<ParametrizerPartitionService>,
    ) -> Option<AbortOnDropHandle<()>> {
        let placement = self.partition_registry_placement(&service.subject).ok()?;
        let created = service.created.subscribe();
        let registry = PartitionRegistry {
            runtime: self.clone(),
            service: service.clone(),
            placement,
        };
        let asked = service.saves.join();
        let follow = follow_partition_creations(created, registry, asked);
        Some(AbortOnDropHandle::new(nervix_primitives::task::spawn(
            follow,
        )))
    }
}

/// Follow the count of the branches a partition's table created, which `created` carries, and make
/// the offers of the partition's `registry` they ask for: at once for the first creation, and at
/// most once every publication interval after an offer. A save a sync asks for through `asked` is
/// made at once and counts as an offer. The follow ends once the partition has no owner here.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a partition owner's offers of its registry follow the branches its table \
                  creates, at most once every publication interval, and the syncs that ask for it"
    )
)]
async fn follow_partition_creations(
    mut created: watch::Receiver<u64>,
    registry: impl RegistryOffers,
    mut asked: SaveShare,
) {
    // The count starts at zero with the service, so every creation it counts is owed, those
    // published before this follow first runs included. The registry the owner began with owes no
    // offer, as the lifecycle a processor unit restored owes none.
    let mut offers = LifecycleOffers::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        // The creations seen so far are marked before they are compared, so one that lands after
        // this read wakes the wait below.
        let entered = *created.borrow_and_update();
        if offers.asks_audience(entered) {
            let audience = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the partition learns whom an offer reaches once for each offer it comes to owe; \
                 a further creation while one is owed asks nothing",
                registry.audience(),
            );
            offers.follow(entered, audience);
        }
        if offers.is_due() {
            let offered = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "creations share one stored offer of the partition's registry every publication \
                 interval",
                registry.offer(),
            )
            .await;
            let Some(named) = offered else {
                return;
            };
            offers.published(named, registry.interval());
            continue;
        }
        let due = offers.due();
        // A first replica, a due offer and a sync come before a further creation, so none of them
        // waits while branches keep being created. A creation cannot wait for ever either: the
        // offer a timer or a sync brings owes nothing more, so the next pass waits for creations
        // and further syncs alone.
        nervix_primitives::select! {
            biased;
            () = offers.until_replicated(), if offers.awaits_replica() => {}
            () = nervix_primitives::declare_timer!(
                pacing,
                "a partition offers the registry its new branches changed at most once every \
                 runtime-state-publication-interval",
                nervix_primitives::time::sleep_until(due.unwrap_or_else(Instant::now))
            ), if due.is_some() => {}
            save = asked.asked() => {
                let saved = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a sync has the partition store and offer its registry once",
                    registry.save(),
                )
                .await;
                match saved {
                    AskedRegistrySave::Saved { entered } => {
                        asked.saved(save);
                        offers.published(entered, registry.interval());
                    }
                    AskedRegistrySave::Failed => asked.failed(save),
                    // Dropping the share tells the sync to look the partition up again.
                    AskedRegistrySave::Unowned => return,
                }
            }
            changed = created.changed() => {
                if changed.is_err() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "lifecycle_offers_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "lifecycle_offers_shuttle_tests.rs"]
mod shuttle_tests;
