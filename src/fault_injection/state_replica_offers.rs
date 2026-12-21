//! Makes runtime-state replicas skip their first synchronization, decline their owners' offers or
//! refuse to install what they fetch.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The switches that keep every replica task from synchronizing when it starts, that
//!   make every node answer that it is not ready for the checkpoint offers it receives, and that
//!   make it refuse to install a checkpoint, and the announcement that it takes offers again.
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

/// What currently makes every node refuse the runtime-state checkpoints it replicates.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct StateReplicaRefusals {
    /// Every node answers every offer that it is not ready for it.
    pub(super) declining: bool,
    /// Every node refuses to install a checkpoint it fetched, and answers offers as when declining.
    pub(super) installation_failing: bool,
}

impl StateReplicaRefusals {
    /// Whether either switch makes nodes refuse their owners' checkpoints.
    fn any(self) -> bool {
        self.declining || self.installation_failing
    }
}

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
        self.inner
            .state_replica_refusals
            .send_modify(|refusals| refusals.declining = true);
    }

    /// Let every node take runtime-state checkpoint offers again: each tells every owner it
    /// declined that it is ready again.
    pub fn accept_state_replica_offers(&self) {
        self.inner
            .state_replica_refusals
            .send_modify(|refusals| refusals.declining = false);
    }

    pub(crate) fn state_replicas_skip_first_synchronization(&self) -> bool {
        self.inner
            .state_replicas_skip_first_synchronization
            .load(Ordering::Acquire)
    }

    pub(crate) fn state_replicas_decline_offers(&self) -> bool {
        self.inner.state_replica_refusals.borrow().any()
    }

    /// Returns once nodes take runtime-state checkpoint offers again: neither declining nor
    /// refusing to install them.
    pub(crate) async fn state_replica_offer_declines_ended(&self) {
        let mut refusals = self.inner.state_replica_refusals.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if !refusals.borrow_and_update().any() {
                return;
            }
            if refusals.changed().await.is_err() {
                return;
            }
        }
    }
}
