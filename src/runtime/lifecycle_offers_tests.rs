//! When an owner owes its replicas the lifecycle that names a new branch.
//!
//! Layer: test harness.
//! - **Owns.** The pacing and settling of the offers new branches ask for, shared by a processor
//!   unit and a parametrizer partition.
//! - **Depends on.** The production owner of those offers and paused monotonic time.
//! - **Must not know.** What a lifecycle holds or how an offer reaches a replica.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_primitives::{sync::oneshot, time::Instant};

use super::{LifecycleAudience, LifecycleOffers};

const INTERVAL: Duration = Duration::from_secs(1);

#[nervix_primitives::test(start_paused = true)]
async fn the_first_branch_is_offered_at_once_and_later_ones_share_one_offer_an_interval() {
    let mut offers = LifecycleOffers::new();
    assert!(
        !offers.asks_audience(0),
        "a unit without a new branch looks for no one"
    );
    assert_eq!(offers.due(), None);

    let began = Instant::now();
    assert!(offers.asks_audience(1));
    offers.follow(1, LifecycleAudience::Replicas);
    assert_eq!(offers.due(), Some(began));
    assert!(offers.is_due(), "the first branch is offered at once");
    offers.settle(1, began + INTERVAL);
    assert_eq!(offers.due(), None);
    assert!(!offers.is_due());

    // Two branches appear within the interval, at different moments, and share the next offer.
    nervix_primitives::time::advance(Duration::from_millis(200)).await;
    assert!(offers.asks_audience(2));
    offers.follow(2, LifecycleAudience::Replicas);
    assert_eq!(offers.due(), Some(began + INTERVAL));
    nervix_primitives::time::advance(Duration::from_millis(200)).await;
    assert!(
        !offers.asks_audience(3),
        "the unit already owes the offer it looked for"
    );
    assert_eq!(offers.due(), Some(began + INTERVAL));
    offers.settle(3, began + INTERVAL * 2);
    assert!(!offers.asks_audience(3), "every branch is named");
    assert_eq!(offers.due(), None);

    // A branch that appears after a quiet interval is offered at once again.
    nervix_primitives::time::advance(Duration::from_secs(5)).await;
    assert!(offers.asks_audience(4));
    offers.follow(4, LifecycleAudience::Replicas);
    assert_eq!(offers.due(), Some(Instant::now()));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_unit_without_a_replica_offers_once_it_has_its_first() {
    let mut offers = LifecycleOffers::new();
    let (report, reported) = oneshot::channel();
    assert!(offers.asks_audience(1));
    offers.follow(1, LifecycleAudience::NoReplica(reported));
    assert!(offers.awaits_replica());
    assert_eq!(
        offers.due(),
        None,
        "a unit without a replica holds no timer"
    );
    assert!(
        !offers.asks_audience(2),
        "the unit already waits for its first replica"
    );
    offers.follow(2, LifecycleAudience::Replicas);
    assert!(
        offers.awaits_replica(),
        "an audience the unit did not ask for leaves its wait for a replica in place"
    );
    assert_eq!(offers.due(), None);
    // The unit's loop drops its wait whenever other work comes first, and waits again after it.
    assert!(offers.until_replicated().now_or_never().is_none());

    report
        .send(())
        .expect("the unit still waits for the report");
    offers.until_replicated().await;
    assert!(!offers.awaits_replica());
    assert!(offers.asks_audience(2));
    offers.follow(2, LifecycleAudience::Replicas);
    assert_eq!(offers.due(), Some(Instant::now()));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_unit_whose_runtime_stops_reporting_waits_for_no_replica() {
    let mut offers = LifecycleOffers::new();
    let (report, reported) = oneshot::channel();
    assert!(offers.asks_audience(1));
    offers.follow(1, LifecycleAudience::NoReplica(reported));
    drop(report);
    offers.until_replicated().await;
    assert!(!offers.awaits_replica());
    assert!(
        !offers.asks_audience(2),
        "a stopping runtime reports no replica"
    );
    assert_eq!(offers.due(), None);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_unit_whose_branches_publish_no_state_owes_no_offer() {
    let mut offers = LifecycleOffers::new();
    assert!(offers.asks_audience(1));
    offers.follow(1, LifecycleAudience::NoPublishedState);
    assert_eq!(offers.due(), None);
    assert!(!offers.awaits_replica());
    assert!(
        offers.until_replicated().now_or_never().is_none(),
        "a unit that awaits no replica is never woken for one"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_lifecycle_snapshot_and_a_restore_settle_what_the_unit_owes() {
    // The lifecycle a restore resumed names every branch it installed.
    let mut offers = LifecycleOffers::new();
    offers.resumed(3);
    assert!(
        !offers.asks_audience(3),
        "the restored lifecycle names every branch"
    );
    assert_eq!(offers.due(), None);

    // A lifecycle snapshot publishes the lifecycle the unit owes, so it counts as the offer.
    let now = Instant::now();
    assert!(offers.asks_audience(4));
    offers.follow(4, LifecycleAudience::Replicas);
    offers.settle(4, now + INTERVAL);
    assert_eq!(offers.due(), None);
    assert!(offers.asks_audience(5));
    offers.follow(5, LifecycleAudience::Replicas);
    assert_eq!(offers.due(), Some(now + INTERVAL));

    // A snapshot that names no new branch does not delay the next offer.
    let mut quiet = LifecycleOffers::new();
    quiet.settle(0, now + INTERVAL);
    assert!(quiet.asks_audience(1));
    quiet.follow(1, LifecycleAudience::Replicas);
    assert_eq!(quiet.due(), Some(now));
}
