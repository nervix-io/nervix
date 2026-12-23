//! The line in which deliveries take a lane's positions, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the line keeps while deliveries wait, leave and give positions
//!   back, and while the lane ends beside them.
//! - **Depends on.** The lane's production owner and the server Shuttle runner.
//! - **Must not know.** Correlations, relays, deliveries or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::{sync::Arc, task};

use super::*;

const JOINED: &str = "nothing cancels the delivery";

/// A delivery that takes a position, keeps it for a while and gives it back.
fn delivery(
    lane: &Arc<PositionLane>,
    holders: &Arc<AtomicUsize>,
) -> task::JoinHandle<Option<usize>> {
    let lane = lane.clone();
    let holders = holders.clone();
    task::spawn(async move {
        let taken = lane.take().await?;
        assert_eq!(
            holders.fetch_add(1, Ordering::SeqCst),
            0,
            "one delivery at a time has the lane's only position"
        );
        task::yield_now().await;
        holders.fetch_sub(1, Ordering::SeqCst);
        lane.take_back(taken);
        Some(taken)
    })
}

/// Every position that comes back reaches one of the deliveries that wait, also when it was on its
/// way to one that stopped waiting.
#[test]
fn shuttle_returned_positions_reach_waiting_deliveries_one_each() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let lane = Arc::new(PositionLane::new(0..1));
            let holders = Arc::new(AtomicUsize::new(0));
            let taken = lane.take().await.assured("the lane has one position");
            let staying = delivery(&lane, &holders);
            let leaving = {
                let lane = lane.clone();
                task::spawn(async move {
                    let mut wait = Box::pin(lane.take());
                    if let std::task::Poll::Ready(taken) = futures_util::poll!(wait.as_mut()) {
                        lane.take_back(taken.assured("nothing ends the lane"));
                    }
                })
            };
            let other = delivery(&lane, &holders);
            lane.take_back(taken);

            leaving.await.assured(JOINED);
            assert_eq!(staying.await.assured(JOINED), Some(0));
            assert_eq!(other.await.assured(JOINED), Some(0));
            assert_eq!(
                lane.standing(),
                LaneStanding {
                    claimed: 1,
                    returned: 1,
                    free: 1,
                    sealed: false,
                }
            );
        });
    });
}

/// The end of a lane ends every wait, and whoever took a position before it is among those the end
/// of the lane names.
#[test]
fn shuttle_a_sealed_lane_ends_every_wait() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let lane = Arc::new(PositionLane::new(0..1));
            let holders = Arc::new(AtomicUsize::new(0));
            let deliveries = [delivery(&lane, &holders), delivery(&lane, &holders)];
            task::yield_now().await;
            let handed_out = lane.seal();
            for delivery in deliveries {
                if delivery.await.assured(JOINED).is_some() {
                    assert_eq!(handed_out, 0..1);
                }
            }
            assert_eq!(lane.take().await, None);
            assert!(lane.standing().sealed);
        });
    });
}
