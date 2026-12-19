//! A partition owner's offers of its registry, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that every branch a partition's table creates is named by a later
//!   offer of its registry, whenever the creation lands against the follow's read, offer and wait.
//! - **Depends on.** The production follow of a partition's creations and the Shuttle runner of
//!   the model harness.
//! - **Must not know.** How the registry is stored or reaches a replica.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::OptionExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::{StdArc, watch};

use super::{LifecycleAudience, RegistryOffers, follow_partition_creations};

/// How many branches the partition creates while its offers follow.
const CREATIONS: u64 = 2;

/// The registry of a model partition that always has a replica. Each offer names the creations
/// counted when it is made and tells the check how many that is, and a zero publication interval
/// makes every offer owed due at once, so no timer takes part.
struct ModelRegistry {
    count: StdArc<watch::Sender<u64>>,
    offered: watch::Sender<u64>,
}

impl RegistryOffers for ModelRegistry {
    fn audience(&self) -> LifecycleAudience {
        LifecycleAudience::Replicas
    }

    async fn offer(&self) -> Option<u64> {
        let named = *self.count.borrow();
        self.offered.send_replace(named);
        Some(named)
    }

    fn interval(&self) -> Duration {
        Duration::ZERO
    }
}

/// The partition creates two branches, one after the other, while its offers follow from their
/// start. However the creations land against the follow's read, offer and wait, an offer names
/// both: a follow that compared the count before it marked what it saw could miss the second one
/// and wait for ever, which Shuttle reports as a deadlock.
fn creations_racing_the_partition_offers() {
    shuttle::future::block_on(async {
        let (count, created) = watch::channel(0_u64);
        let count = StdArc::new(count);
        let (offered, mut offers) = watch::channel(0_u64);
        let follow = nervix_primitives::task::spawn(follow_partition_creations(
            created,
            ModelRegistry {
                count: count.clone(),
                offered,
            },
        ));
        for _ in 0..CREATIONS {
            count.send_modify(|created| {
                *created = created
                    .checked_add(1)
                    .assured("a model partition creates two branches");
            });
        }
        while *offers.borrow_and_update() < CREATIONS {
            offers
                .changed()
                .await
                .expect("the follow keeps offering while the partition counts creations");
        }
        follow.abort();
    });
}

#[test]
fn shuttle_a_creation_racing_the_partition_offers_is_never_left_unoffered() {
    check_interleavings(creations_racing_the_partition_offers);
}
