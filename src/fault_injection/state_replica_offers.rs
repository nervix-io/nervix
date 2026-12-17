//! Makes runtime-state replicas skip their first synchronization or decline their owners' offers.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The switches that keep every replica task from synchronizing when it starts and
//!   that make every node answer that it is not ready for the checkpoint offers it receives, and
//!   the announcement that it takes offers again.
//! - **Depends on.** The shared fault-injection state and the primitives boundary's watch.
//! - **Must not know.** What a checkpoint holds, how a replica fetches it, or which owners a
//!   replica declined.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test switches for runtime-state replica synchronization and offers"
    )
)]

use nervix_primitives::sync::atomic::Ordering;

use super::FaultInjection;

impl FaultInjection {
    /// Make every replica task that starts wait for its owner's first offer instead of
    /// synchronizing at once.
    pub fn skip_state_replica_first_synchronization(&self) {
        self.inner
            .state_replicas_skip_first_synchronization
            .store(true, Ordering::Release);
    }

    /// Make every node answer every runtime-state checkpoint offer it receives that it is not
    /// ready for it, until [`Self::accept_state_replica_offers`].
    pub fn decline_state_replica_offers(&self) {
        self.inner.state_replicas_declining.send_replace(true);
    }

    /// Let every node take runtime-state checkpoint offers again: each tells every owner it
    /// declined that it is ready again.
    pub fn accept_state_replica_offers(&self) {
        self.inner.state_replicas_declining.send_replace(false);
    }

    pub(crate) fn state_replicas_skip_first_synchronization(&self) -> bool {
        self.inner
            .state_replicas_skip_first_synchronization
            .load(Ordering::Acquire)
    }

    pub(crate) fn state_replicas_decline_offers(&self) -> bool {
        *self.inner.state_replicas_declining.borrow()
    }

    /// Returns once nodes take runtime-state checkpoint offers again.
    pub(crate) async fn state_replica_offer_declines_ended(&self) {
        let mut declining = self.inner.state_replicas_declining.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if !*declining.borrow_and_update() {
                return;
            }
            if declining.changed().await.is_err() {
                return;
            }
        }
    }
}
