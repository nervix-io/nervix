//! The partition owner's offers of its registry to its replicas as branches are created.
//!
//! Layer: data plane.
//!
//! - **Owns.** The task that stores and offers the registry of the parametrizer partition this
//!   node owns when the offer its new branches ask for is due.
//! - **Depends on.** The shared pacing of lifecycle offers, the partition's count of the branches
//!   its table created, its state placement and the store-then-offer path of its registry.
//! - **Must not know.** Plexus text, message payloads or another partition's registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{future::Future, time::Duration};

use super::*;
use crate::runtime::{lifecycle_offers::LifecycleOffers, state_replication::LifecycleAudience};

impl Runtime {
    /// Start the task that stores and offers the registry of the partition `service` holds to the
    /// partition's replicas as branches are created, at most once every publication interval.
    ///
    /// Since a partition alone decides which of its branches live, a replica it promotes keeps
    /// only the branches the registry it holds names, and every unit of the partition's processors
    /// removes the others with their state. So the registry, like a processor's lifecycle, is
    /// offered as branches appear rather than on the maintenance cadence alone. The task wakes on
    /// the creations the partition publishes, takes the owner only when an offer is due, and holds
    /// no timer while it owes none. Nothing starts for a partition whose registry has no placement,
    /// which no owner can be built for.
    pub(super) fn start_partition_lifecycle_offers(
        &self,
        service: &Arc<ParametrizerPartitionService>,
    ) -> Option<AbortOnDropHandle<()>> {
        let subject = &service.subject;
        let placement = self
            .state_placement_for_unit(
                &subject.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                ModelName::from(&subject.parametrizer),
                subject.unit,
                None,
            )
            .ok()?;
        let created = service.created.subscribe();
        let audience = {
            let runtime = self.clone();
            move || runtime.replica_audience(&placement)
        };
        let offer = {
            let runtime = self.clone();
            let service = service.clone();
            move || {
                let runtime = runtime.clone();
                let service = service.clone();
                async move { runtime.offer_partition_registry(&service).await }
            }
        };
        let interval = {
            let runtime = self.clone();
            move || *runtime.inner.state_publication_interval.value()
        };
        let task = nervix_primitives::task::spawn(follow_partition_creations(
            created, audience, offer, interval,
        ));
        Some(AbortOnDropHandle::new(task))
    }

    /// Store the registry of the partition `service` holds and offer it to the partition's
    /// replicas. Returns how many creations the partition had published when the registry was
    /// read, which the registry names, or nothing once this node holds no owner of it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition stores and offers its registry at most once every publication \
                      interval after branches were created"
        )
    )]
    async fn offer_partition_registry(
        &self,
        service: &ParametrizerPartitionService,
    ) -> Option<u64> {
        let mut guard = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "the owner lock is taken at most once every publication interval, to store and offer \
             the registry its new branches changed",
            service.owner.lock().await,
        );
        let owner = guard.as_mut()?;
        // The owner publishes each creation while it holds this lock, so the registry stored
        // below names exactly the creations counted here.
        let entered = *service.created.borrow();
        let _backup_publication = self.backup_publication(&owner.subject.domain);
        if let Err(error) = self.persist_partition_registry(owner) {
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
}

/// Follow the count of the branches a partition's table created, which `created` carries, and make
/// through `offer` the offers of the partition's registry they ask for: at once for the first
/// creation, and at most once every `interval` after an offer. `audience` says whom an offer would
/// reach, and `offer` stores and offers the registry and returns the count of creations it names,
/// or nothing once the partition has no owner here, which ends the follow.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a partition owner's offers of its registry follow the branches its table \
                  creates, at most once every publication interval"
    )
)]
async fn follow_partition_creations<Offer, Offered>(
    mut created: watch::Receiver<u64>,
    audience: impl Fn() -> LifecycleAudience,
    mut offer: Offer,
    interval: impl Fn() -> Duration,
) where
    Offer: FnMut() -> Offered,
    Offered: Future<Output = Option<u64>>,
{
    // The count starts at zero with the service, so every creation it counts is owed, those
    // published before this follow first runs included. The registry the owner began with owes no
    // offer, as the lifecycle a processor unit restored owes none.
    let mut offers = LifecycleOffers::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        // The creations seen so far are marked before they are compared, so one that lands after
        // this read wakes the wait below.
        offers.follow(*created.borrow_and_update(), &audience);
        if offers.is_due() {
            let Some(entered) = offer().await else {
                return;
            };
            offers.published(entered, interval());
            continue;
        }
        let due = offers.due();
        // A first replica and a due offer come before a further creation, so neither waits while
        // branches keep being created. A creation cannot wait for ever either: the offer a timer
        // brings owes nothing more, so the next pass waits for creations alone.
        nervix_primitives::select! {
            biased;
            () = offers.until_replicated(), if offers.awaits_replica() => {}
            () = nervix_primitives::declare_timer!(
                pacing,
                "a partition offers the registry its new branches changed at most once every \
                 runtime-state-publication-interval",
                nervix_primitives::time::sleep_until(due.unwrap_or_else(Instant::now))
            ), if due.is_some() => {}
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
