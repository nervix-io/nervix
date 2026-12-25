//! Tests of what relay owners answer to an order to hand on, and of when they hand on under a hold.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::{collections::BTreeSet, time::Duration};

use meticulous::ResultExt as _;
use nervix_models::{RelayName, Unit};
use nervix_primitives::{
    sync::{Arc, watch},
    time::{Instant, sleep},
};

use super::{RelayOwnerHandOn, RelayOwnerHandOnOutcome, RelayOwnerOrder};
use crate::runtime::RelayUnitRef;

/// How long one batch may take in these tests.
const PER_BATCH: Duration = Duration::from_secs(30);

fn owner(relay: &str) -> RelayUnitRef {
    let relay = RelayName::try_from(relay).assured("the tests name their relays validly");
    RelayUnitRef::new(relay, Unit::SINGLE)
}

fn owners<const COUNT: usize>(relays: [&str; COUNT]) -> BTreeSet<RelayUnitRef> {
    relays.into_iter().map(owner).collect()
}

/// The hand-on an owner that got `order` answers through.
fn hand_on(order: &RelayOwnerOrder) -> Arc<RelayOwnerHandOn> {
    match order {
        RelayOwnerOrder::HandOn(hand_on) => hand_on.clone(),
        RelayOwnerOrder::Serve | RelayOwnerOrder::End => {
            panic!("the test gave an order to hand on, not {order:?}")
        }
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn an_order_to_hand_on_ends_once_every_owner_holds_nothing() {
    let (order, mut answers) = RelayOwnerOrder::to_hand_on(owners(["orders", "returns"]));
    let hand_on = hand_on(&order);
    let answering = nervix_primitives::task::spawn(async move {
        hand_on.emptied(&owner("returns"));
        sleep(PER_BATCH / 2).await;
        hand_on.batch_left();
        hand_on.emptied(&owner("orders"));
    });

    assert_eq!(
        answers.until_emptied(PER_BATCH).await,
        RelayOwnerHandOnOutcome::Emptied
    );
    assert!(answering.await.is_ok());
}

#[nervix_primitives::test(start_paused = true)]
async fn each_batch_that_leaves_any_owner_has_the_time_of_one_batch() {
    let (order, mut answers) = RelayOwnerOrder::to_hand_on(owners(["orders", "returns"]));
    let hand_on = hand_on(&order);
    let answering = nervix_primitives::task::spawn(async move {
        // The owner of `returns` is silent for four times what one batch may take, while batches
        // keep leaving the owner of `orders`.
        for _ in 0..5 {
            sleep(PER_BATCH * 4 / 5).await;
            hand_on.batch_left();
        }
        hand_on.emptied(&owner("orders"));
        hand_on.emptied(&owner("returns"));
    });

    let began = Instant::now();
    assert_eq!(
        answers.until_emptied(PER_BATCH).await,
        RelayOwnerHandOnOutcome::Emptied
    );
    assert_eq!(began.elapsed(), PER_BATCH * 4);
    assert!(answering.await.is_ok());
}

#[nervix_primitives::test(start_paused = true)]
async fn each_part_of_a_batch_that_leaves_an_owner_has_the_time_of_one_batch() {
    let (orders, followed) = watch::channel(RelayOwnerOrder::Serve);
    // An owner that serves on tells nobody of the parts that leave it.
    RelayOwnerOrder::part_left(&followed);
    let (order, mut answers) = RelayOwnerOrder::to_hand_on(owners(["orders"]));
    let hand_on = hand_on(&order);
    orders.send_replace(order);
    let answering = nervix_primitives::task::spawn(async move {
        for _ in 0..5 {
            sleep(PER_BATCH * 4 / 5).await;
            RelayOwnerOrder::part_left(&followed);
        }
        hand_on.emptied(&owner("orders"));
    });

    let began = Instant::now();
    assert_eq!(
        answers.until_emptied(PER_BATCH).await,
        RelayOwnerHandOnOutcome::Emptied
    );
    assert_eq!(began.elapsed(), PER_BATCH * 4);
    assert!(answering.await.is_ok());
}

#[nervix_primitives::test(start_paused = true)]
async fn an_order_nothing_leaves_under_names_an_owner_that_may_still_hold_batches() {
    let (order, mut answers) = RelayOwnerOrder::to_hand_on(owners(["orders", "returns"]));
    let hand_on = hand_on(&order);
    hand_on.emptied(&owner("orders"));

    let began = Instant::now();
    assert_eq!(
        answers.until_emptied(PER_BATCH).await,
        RelayOwnerHandOnOutcome::Stalled {
            owner: owner("returns"),
        }
    );
    assert_eq!(began.elapsed(), PER_BATCH);
}

#[nervix_primitives::test]
async fn an_owner_hands_on_under_a_hold_only_while_it_is_told_to() {
    let (orders, followed) = watch::channel(RelayOwnerOrder::Serve);
    assert!(!RelayOwnerOrder::hand_on_under_a_hold(&followed));

    let (order, _answers) = RelayOwnerOrder::to_hand_on(owners(["orders"]));
    orders.send_replace(order);
    RelayOwnerOrder::until_hand_on_under_a_hold(&followed).await;
    assert!(RelayOwnerOrder::hand_on_under_a_hold(&followed));

    orders.send_replace(RelayOwnerOrder::Serve);
    assert!(!RelayOwnerOrder::hand_on_under_a_hold(&followed));

    orders.send_replace(RelayOwnerOrder::End);
    RelayOwnerOrder::until_hand_on_under_a_hold(&followed).await;
    assert!(RelayOwnerOrder::hand_on_under_a_hold(&followed));
}

#[nervix_primitives::test]
async fn an_owner_nobody_can_order_any_more_hands_on_as_one_told_to_end() {
    let (orders, followed) = watch::channel(RelayOwnerOrder::Serve);
    drop(orders);

    RelayOwnerOrder::until_hand_on_under_a_hold(&followed).await;
    assert!(RelayOwnerOrder::hand_on_under_a_hold(&followed));
}
