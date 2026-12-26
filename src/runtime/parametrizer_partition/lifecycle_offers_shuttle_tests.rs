//! A partition owner's offers of its registry, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that every branch a partition's table creates is named by a later
//!   offer of its registry, whenever the creation lands against the follow's read, offer and wait,
//!   and that a registry a sync asked for names every branch created before the sync asked.
//! - **Depends on.** The production follow of a partition's creations, the save requests of a
//!   unit's writers and the Shuttle runner of the model harness.
//! - **Must not know.** How the registry is stored or reaches a replica.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::OptionExt as _;
use nervix_checkpoint_replication::SaveAnswer;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::sync::{StdArc, watch};

use super::{AskedRegistrySave, LifecycleAudience, RegistryOffers, follow_partition_creations};
use crate::runtime::unit_sync::UnitSaves;

/// How many branches the partition creates while its offers follow.
const CREATIONS: u64 = 2;

/// The registry of a model partition that always has a replica. Each offer and each save names the
/// creations counted when it is made and tells the check how many that is, and a zero publication
/// interval makes every offer owed due at once, so no timer takes part.
struct ModelRegistry {
    count: StdArc<watch::Sender<u64>>,
    offered: watch::Sender<u64>,
}

/// Count one more branch the model partition created.
fn create(count: &watch::Sender<u64>) {
    count.send_modify(|created| {
        *created = created
            .checked_add(1)
            .assured("a model partition creates two branches");
    });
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

    async fn save(&self) -> AskedRegistrySave {
        let entered = *self.count.borrow();
        // A branch the partition creates while a registry is on its way to the disk is not in it.
        nervix_primitives::task::yield_now().await;
        self.offered.send_replace(entered);
        AskedRegistrySave::Saved { entered }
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
            UnitSaves::default().join(),
        ));
        for _ in 0..CREATIONS {
            create(&count);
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

/// Two syncs ask for the registry, each once the partition created a branch, while the partition
/// makes the offers both branches ask for. However a request lands against an offer or a save in
/// hand, the sync is answered, and by then a stored registry names the branch created before it
/// asked: an answer taken from a save that began before the request would not have to.
fn syncs_racing_the_partition_offers() {
    shuttle::future::block_on(async {
        let (count, created) = watch::channel(0_u64);
        let count = StdArc::new(count);
        let (offered, offers) = watch::channel(0_u64);
        let saves = UnitSaves::default();
        let follow = nervix_primitives::task::spawn(follow_partition_creations(
            created,
            ModelRegistry {
                count: count.clone(),
                offered,
            },
            saves.join(),
        ));
        let beside = nervix_primitives::task::spawn(sync_after_a_creation(
            count.clone(),
            saves.clone(),
            offers.clone(),
        ));
        sync_after_a_creation(count, saves, offers).await;
        beside
            .await
            .expect("a panicking check task fails its Shuttle execution");
        follow.abort();
    });
}

/// Has the partition create a branch and a sync ask for the registry that names it.
async fn sync_after_a_creation(
    count: StdArc<watch::Sender<u64>>,
    saves: UnitSaves,
    offers: watch::Receiver<u64>,
) {
    create(&count);
    let created_before = *count.borrow();
    assert_eq!(saves.ask().answer().await, SaveAnswer::Saved);
    let named = *offers.borrow();
    assert!(
        named >= created_before,
        "the sync was answered with {named} of the {created_before} branches created before it"
    );
}

#[test]
fn shuttle_a_sync_racing_the_partition_offers_gets_every_branch_created_before_it() {
    check_interleavings(syncs_racing_the_partition_offers);
}
