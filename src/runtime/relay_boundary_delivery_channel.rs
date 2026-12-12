//! The channel one relay delivery sends through: the ordered slot every sender shares, the lifetime
//! of the producer it sends for, and the executor it reserves through.
//!
//! Layer: data plane.
//!
//! - **Owns.** Whether a delivery's producer still lives, the reason a delivery it can no longer
//!   make is refused, and the executor the delivery encodes its body and stores its records
//!   through.
//! - **Depends on.** The relay boundary's outbound slots, cancellation tokens and the executor.
//! - **Must not know.** What the delivery carries, its route or the interconnect protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "relay membership and channel installation establish retained branch and \
                  delivery handles"
    )
)]

use super::*;

/// The ordered channel shared by senders, the optional lifetime of this particular sender, and the
/// executor its delivery reserves through: the sending unit's, bound to that unit's quiesce scope.
#[derive(Clone, Copy)]
pub(in crate::runtime) struct RelayDeliveryChannel<'a> {
    pub(in crate::runtime) slot: &'a RelayOutboundSlot,
    producer_lifetime: Option<&'a CancellationToken>,
    executor: &'a Executor,
}

impl<'a> RelayDeliveryChannel<'a> {
    pub(in crate::runtime) fn new(
        slot: &'a RelayOutboundSlot,
        producer_lifetime: Option<&'a CancellationToken>,
        executor: &'a Executor,
    ) -> Self {
        Self {
            slot,
            producer_lifetime,
            executor,
        }
    }

    /// The executor the delivery encodes its body and stores its records through.
    pub(in crate::runtime) fn executor(self) -> &'a Executor {
        self.executor
    }

    pub(in crate::runtime) fn producer_ended(self) -> bool {
        self.producer_lifetime
            .is_some_and(|token| token.is_cancelled())
    }

    pub(in crate::runtime) fn has_producer(self) -> bool {
        self.producer_lifetime.is_some()
    }

    pub(super) fn cancellation_reason(self) -> &'static str {
        if self.producer_ended() {
            "relay producer lifetime ended"
        } else {
            "relay channel was retired"
        }
    }

    pub(in crate::runtime) async fn while_producer_lives<T>(
        self,
        work: impl std::future::Future<Output = T>,
    ) -> Option<T> {
        match self.producer_lifetime {
            Some(lifetime) => lifetime.run_until_cancelled(work).await,
            None => Some(work.await),
        }
    }

    pub(in crate::runtime) async fn cancelled(self) {
        if let Some(lifetime) = self.producer_lifetime {
            nervix_primitives::select! {
                () = lifetime.cancelled() => {},
                () = self.slot.cancellation().cancelled() => {},
            }
        } else {
            self.slot.cancellation().cancelled().await;
        }
    }
}
