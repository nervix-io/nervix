//! What a claimed key's state counts for in the unit that took the key over, whichever owner
//! history and number the state had where it came from.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a unit goes on from what it saved of a key since it took the key over,
//!   and that the state it takes over is newer than the state the key once left there.
//! - **Depends on.** The counting unit of the claim reset tests and the holder they play.
//! - **Must not know.** How the taken-over copy's revision is decided, or how a replica compares
//!   copies.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::CheckpointRevision;

use super::*;

/// An owner history that began after the claimant's, as that of a partition does which a larger
/// count added, or whose owner restarted since.
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(7);

impl CountingUnit {
    /// The unit after its domain was stopped and started, which goes on from what its node stored.
    async fn started_again(self) -> Self {
        let Self {
            unit,
            generations,
            partition,
            _others,
            input,
            processor,
            resets,
        } = self;
        processor.stop().await;
        let processor = unit.start(&input).await;
        Self {
            unit,
            generations,
            partition,
            _others,
            input,
            processor,
            resets,
        }
    }

    /// The newest revision of the state of `key` that the unit's node stored.
    fn stored_revision_of(&self, key: &BranchKey) -> Option<CheckpointRevision> {
        self.unit
            .state_store()
            .latest_checkpoint_revision(&self.unit.guest_placement(key))
            .expect("the stored revision of the key reads")
    }
}

/// A smaller partition count gives a key to a partition that is older than the one the key leaves.
/// What its guest counts there is newer than the state that came with it, although the state was
/// saved under a later owner. So the unit goes on from its own count once it starts again.
#[test]
fn a_unit_goes_on_from_what_it_saved_since_it_took_a_key_over_from_a_later_history() {
    on_a_node_worker_stack(async {
        let unit = CountingUnit::claimant().await;
        let beta = tenant("beta");
        let mut holder = PlayedHolder::beside(&unit);
        let waiting = unit.claim(&beta).await;
        let released = holder.asked_to_release(&beta).await;
        let kept = unit.released_from(LATER_HISTORY, &unit.generations.holder, None, &beta, 7);
        released.answer(Ok(released_with(vec![kept])));
        unit.until_counted(&beta, 8, &mut [waiting]).await;

        let unit = unit.started_again().await;
        let next = unit.send(&beta).await;

        unit.until_counted(&beta, 9, &mut [next]).await;
        unit.processor.stop().await;
    });
}

/// A unit and its replicas keep the state of a key that left them. The key can end and begin again
/// elsewhere, and come back with a smaller number than that state has. A replica tells the newer of
/// two states by their numbers, so the state that comes back is numbered after the one it left.
#[test]
fn the_state_of_a_key_that_comes_back_is_newer_than_the_state_it_left() {
    on_a_node_worker_stack(async {
        let unit = CountingUnit::claimant().await;
        let beta = tenant("beta");
        let placement = unit.unit.guest_placement(&beta);
        unit.unit.store_state(&placement, 50, &sealed_count(1, 30));
        let mut holder = PlayedHolder::beside(&unit);
        let waiting = unit.claim(&beta).await;
        let released = holder.asked_to_release(&beta).await;
        let kept = unit.released_in(&unit.generations.holder, None, &beta, 7);

        released.answer(Ok(released_with(vec![kept])));

        unit.until_counted(&beta, 8, &mut [waiting]).await;
        let stored = unit.stored_revision_of(&beta);
        assert!(
            stored > Some(CheckpointRevision::new(HISTORY, 50)),
            "a replica that keeps the state the key left takes the one it came back with, found \
             {stored:?}"
        );
        unit.processor.stop().await;
    });
}
