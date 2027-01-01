//! How an owner paces its offers of what changed among an entity's branches, and which signals send
//! the entity's replicas nothing.
//!
//! Layer: test harness.
//! - **Owns.** Tests, on the paused clock, of when the task behind these offers makes one: at once
//!   after a quiet interval, once for all that changed within one, not at all for a signal without
//!   news, and again for news that no replica took.
//! - **Depends on.** The production loop of that task over a production branch lifecycle.
//! - **Must not know.** How an offer reaches a replica's node, or what a replica does with it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        watch,
    },
    task::JoinHandle,
    time::{Instant, sleep},
};

use super::{ChangeOfferHooks, offer_changes_until_ended};
use crate::runtime::{
    branch_lifecycle_state::ReplicatedBranchLifecycle, test_fixtures::branch_lifecycle_snapshot,
};

/// How long the task leaves between two offers.
const INTERVAL: Duration = Duration::from_secs(1);

/// An offer the task made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MadeOffer {
    /// The list of branches it named.
    list: u64,
    /// How long the task had run by then.
    after: Duration,
}

/// An entity whose changes the production loop offers. The test stores its lists, and stands for its
/// replicas.
struct OfferingEntity {
    lifecycle: Arc<ReplicatedBranchLifecycle>,
    /// Whether a replica takes the entity's offers.
    has_taker: Arc<AtomicBool>,
    made: watch::Receiver<Vec<MadeOffer>>,
    offers: JoinHandle<()>,
}

impl OfferingEntity {
    fn start() -> Self {
        let lifecycle = Arc::new(ReplicatedBranchLifecycle::default());
        let has_taker = Arc::new(AtomicBool::new(true));
        let (making, made) = watch::channel(Vec::new());
        let offers = nervix_primitives::task::spawn({
            let lifecycle = Arc::clone(&lifecycle);
            let has_taker = Arc::clone(&has_taker);
            async move {
                let began = Instant::now();
                offer_changes_until_ended(
                    lifecycle.catalog(),
                    &lifecycle.offers_ended(),
                    INTERVAL,
                    ChangeOfferHooks {
                        changes: || Some(lifecycle.changed_branches()),
                        offer: || {
                            let named = lifecycle.changed_branches().lifecycle;
                            let named = named.expect("each test stores a list before it signals");
                            making.send_modify(|made| {
                                made.push(MadeOffer {
                                    list: named.lsm,
                                    after: began.elapsed(),
                                });
                            });
                            has_taker.load(Ordering::Acquire)
                        },
                    },
                )
                .await;
            }
        });
        Self {
            lifecycle,
            has_taker,
            made,
            offers,
        }
    }

    /// Stores the list of revision `list` for the replicas, as a save beside the unit's loop does.
    fn store_list(&self, list: u64) {
        self.lifecycle.publish(branch_lifecycle_snapshot(list, &[]));
        self.signal();
    }

    fn signal(&self) {
        self.lifecycle.catalog().signal_news();
    }

    /// Ends the task, as the node does when it lets go of the lifecycle, and returns every offer the
    /// task made.
    async fn end(self) -> Vec<MadeOffer> {
        self.lifecycle.offers_ended().cancel();
        self.offers
            .await
            .expect("the task ends with the lifecycle it offers");
        self.made.borrow().clone()
    }
}

/// A signal can stay behind an offer that named everything there was. It sends the replicas nothing,
/// and what changes afterwards goes out as soon as if that signal had not come.
#[nervix_primitives::test(start_paused = true)]
async fn a_signal_without_news_sends_nothing_and_holds_no_later_change_back() {
    let entity = OfferingEntity::start();
    entity.store_list(5);
    sleep(INTERVAL / 4).await;
    entity.signal();
    sleep(INTERVAL).await;
    entity.store_list(6);
    sleep(INTERVAL * 2).await;

    let made = entity.end().await;
    let expected = [
        MadeOffer {
            list: 5,
            after: Duration::ZERO,
        },
        MadeOffer {
            list: 6,
            after: INTERVAL * 5 / 4,
        },
    ];
    assert_eq!(made, expected);
}

/// A unit that gives up many keys at once stores a list for each group of them. The replicas hear of
/// the first at once and of all the others together, so they copy two lists however many there
/// were.
#[nervix_primitives::test(start_paused = true)]
async fn every_list_stored_within_an_interval_goes_out_with_one_offer() {
    let entity = OfferingEntity::start();
    for list in 5..=8 {
        entity.store_list(list);
        sleep(INTERVAL / 5).await;
    }
    sleep(INTERVAL * 2).await;

    let made = entity.end().await;
    let expected = [
        MadeOffer {
            list: 5,
            after: Duration::ZERO,
        },
        MadeOffer {
            list: 8,
            after: INTERVAL,
        },
    ];
    assert_eq!(made, expected);
}

/// An offer that no replica took leaves its news to be told. The next signal makes the offer again,
/// no sooner than an interval later.
#[nervix_primitives::test(start_paused = true)]
async fn news_that_no_replica_took_goes_out_with_the_next_signal() {
    let entity = OfferingEntity::start();
    entity.has_taker.store(false, Ordering::Release);
    entity.store_list(5);
    sleep(INTERVAL / 4).await;
    entity.has_taker.store(true, Ordering::Release);
    entity.signal();
    sleep(INTERVAL * 2).await;

    let made = entity.end().await;
    let expected = [
        MadeOffer {
            list: 5,
            after: Duration::ZERO,
        },
        MadeOffer {
            list: 5,
            after: INTERVAL,
        },
    ];
    assert_eq!(made, expected);
}
