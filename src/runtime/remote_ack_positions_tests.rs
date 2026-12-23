//! The line in which deliveries take a lane's positions, and how a lane ends.
//!
//! Layer: test harness.
//! - **Owns.** Unit evidence for the order, the reuse and the end of a lane of positions.
//! - **Depends on.** The lane's production owner.
//! - **Must not know.** Correlations, relays, deliveries or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{pin::pin, task::Poll};

use futures_util::poll;

use super::*;

#[nervix_primitives::test]
async fn a_lane_reuses_a_position_that_came_back_before_it_hands_out_a_new_one() {
    let lane = PositionLane::new(4..7);
    assert_eq!(lane.take().await, Some(4));
    assert_eq!(lane.take().await, Some(5));
    assert_eq!(lane.claimed(), 4..6);

    lane.take_back(4);
    assert_eq!(lane.take().await, Some(4));
    assert_eq!(lane.take().await, Some(6));
    assert_eq!(
        lane.standing(),
        LaneStanding {
            claimed: 3,
            returned: 0,
            free: 0,
            sealed: false,
        }
    );
    assert!(lane.contains(6));
    assert!(!lane.contains(7));
}

#[nervix_primitives::test]
async fn deliveries_that_wait_get_the_positions_that_come_back_in_the_order_they_came() {
    let lane = PositionLane::new(0..1);
    assert_eq!(lane.take().await, Some(0));
    let mut first = pin!(lane.take());
    let mut second = pin!(lane.take());
    assert_eq!(poll!(first.as_mut()), Poll::Pending);
    assert_eq!(poll!(second.as_mut()), Poll::Pending);

    lane.take_back(0);
    assert_eq!(
        poll!(second.as_mut()),
        Poll::Pending,
        "the position goes to the delivery that has waited longest"
    );
    assert_eq!(poll!(first.as_mut()), Poll::Ready(Some(0)));
    lane.take_back(0);
    assert_eq!(poll!(second.as_mut()), Poll::Ready(Some(0)));
}

#[nervix_primitives::test]
async fn a_delivery_that_stops_waiting_leaves_its_position_to_the_next_one() {
    let lane = PositionLane::new(0..1);
    assert_eq!(lane.take().await, Some(0));
    let mut leaving = Box::pin(lane.take());
    let mut staying = pin!(lane.take());
    assert_eq!(poll!(leaving.as_mut()), Poll::Pending);
    assert_eq!(poll!(staying.as_mut()), Poll::Pending);

    // The position is on its way to the first of the two when that one goes.
    lane.take_back(0);
    drop(leaving);
    assert_eq!(poll!(staying.as_mut()), Poll::Ready(Some(0)));
}

#[nervix_primitives::test]
async fn a_sealed_lane_ends_every_wait_and_hands_out_nothing() {
    let lane = PositionLane::new(2..4);
    assert_eq!(lane.take().await, Some(2));
    assert_eq!(lane.take().await, Some(3));
    let mut waiting = pin!(lane.take());
    assert_eq!(poll!(waiting.as_mut()), Poll::Pending);

    assert_eq!(lane.seal(), 2..4);
    assert_eq!(poll!(waiting.as_mut()), Poll::Ready(None));
    lane.take_back(2);
    assert_eq!(lane.take().await, None);
    assert!(lane.standing().sealed);
}

#[nervix_primitives::test]
async fn a_lane_whose_positions_are_all_used_up_ends_every_wait() {
    let lane = PositionLane::new(0..2);
    assert_eq!(lane.take().await, Some(0));
    assert_eq!(lane.take().await, Some(1));
    let mut first = pin!(lane.take());
    let mut second = pin!(lane.take());
    assert_eq!(poll!(first.as_mut()), Poll::Pending);
    assert_eq!(poll!(second.as_mut()), Poll::Pending);

    lane.retire();
    lane.take_back(1);
    assert_eq!(
        poll!(first.as_mut()),
        Poll::Ready(Some(1)),
        "the lane goes on with the position that is left"
    );
    lane.retire();
    assert_eq!(poll!(second.as_mut()), Poll::Ready(None));
}
