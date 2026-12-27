//! What a relay owner does with the batches it holds, as its node orders it.
//!
//! Layer: data plane.
//! - **Owns.** The order a relay owner follows, to serve, to hand on all it holds or to end, and
//!   what the owners told to hand on answer: each batch that left one of them, and which of them
//!   may still hold any.
//! - **Depends on.** The selected watch channel and timer, and the name of a relay unit.
//! - **Must not know.** How a batch reaches the readers of a relay, why an owner leaves its node,
//!   or what whoever gives an order does next.
//!
//! An owner serves its relay until it ends. A swap that takes relays away from this node holds them
//! first, which keeps back new batches and also what their owners would hand on. It then orders
//! those owners to hand on all they hold in spite of that hold, and ends them once nothing is left.
//! Where nothing leaves any more, because a reader takes nothing, the owners go back to serving and
//! the swap ends without them, so no batch is cut off or refused.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use nervix_primitives::{
    sync::{Arc, watch},
    time::timeout,
};

use super::RelayUnitRef;

/// What a relay owner does with the batches it holds.
#[derive(Debug, Clone)]
pub(super) enum RelayOwnerOrder {
    /// It hands on each batch, and waits with it while a hold keeps hand-on back.
    Serve,
    /// It hands on every batch it holds, also while such a hold lasts, answers once nothing is
    /// left, and then serves on.
    HandOn(Arc<RelayOwnerHandOn>),
    /// It hands on every batch it holds, also while such a hold lasts, and ends.
    End,
}

/// One order to hand on, shared by the owners it was given to, which answer through it.
#[derive(Debug)]
pub(super) struct RelayOwnerHandOn {
    /// The owners that may still hold batches, published anew for each batch that leaves one.
    handing_on: watch::Sender<BTreeSet<RelayUnitRef>>,
}

/// The answers to one order to hand on, as whoever gave it follows them.
#[derive(Debug)]
pub(super) struct RelayOwnerHandOnAnswers {
    handing_on: watch::Receiver<BTreeSet<RelayUnitRef>>,
}

/// How an order to hand on ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RelayOwnerHandOnOutcome {
    /// None of the owners holds anything any more.
    Emptied,
    /// Nothing left any owner for as long as one batch may take, and `owner`, the first of them in
    /// name order, may still hold batches.
    Stalled { owner: RelayUnitRef },
}

impl RelayOwnerOrder {
    /// One order to hand on for all of `owners`, and the answers they give to it.
    pub(super) fn to_hand_on(owners: BTreeSet<RelayUnitRef>) -> (Self, RelayOwnerHandOnAnswers) {
        let (handing_on, answers) = watch::channel(owners);
        (
            Self::HandOn(Arc::new(RelayOwnerHandOn { handing_on })),
            RelayOwnerHandOnAnswers {
                handing_on: answers,
            },
        )
    }

    /// Whether an owner that follows `orders` hands on now in spite of a hold that keeps hand-on
    /// back. An owner nobody can order any more is about to end, and hands on as one told to end.
    pub(super) fn hand_on_under_a_hold(orders: &watch::Receiver<Self>) -> bool {
        orders.has_changed().is_err() || orders.borrow().overrides_a_hold()
    }

    /// Resolves once [`Self::hand_on_under_a_hold`] is true for `orders`.
    pub(super) async fn until_hand_on_under_a_hold(orders: &watch::Receiver<Self>) {
        let mut orders = orders.clone();
        match orders.wait_for(Self::overrides_a_hold).await {
            Ok(_) | Err(_) => {}
        }
    }

    /// Shows whoever ordered an owner that follows `orders` to hand on that a part of a batch left
    /// it. The batch leaves with its last part only, and can take longer than one batch may.
    pub(super) fn part_left(orders: &watch::Receiver<Self>) {
        match &*orders.borrow() {
            Self::HandOn(order) => order.batch_left(),
            Self::Serve | Self::End => {}
        }
    }

    fn overrides_a_hold(&self) -> bool {
        match self {
            Self::Serve => false,
            Self::HandOn(_) | Self::End => true,
        }
    }
}

impl RelayOwnerHandOn {
    /// A batch left one of the owners: every reader the relay hands it to has it.
    pub(super) fn batch_left(&self) {
        // The set stays as it is. Publishing it again is what tells the waiter of the batch.
        self.handing_on.send_modify(|_| {});
    }

    /// `owner` holds nothing any more. The hold that came before the order keeps new batches away
    /// from it, so that stays true until the hold ends.
    pub(super) fn emptied(&self, owner: &RelayUnitRef) {
        self.handing_on.send_modify(|handing_on| {
            handing_on.remove(owner);
        });
    }
}

impl RelayOwnerHandOnAnswers {
    /// Waits until none of the owners holds anything any more, for as long as batches keep leaving
    /// them: each may take `per_batch`. A reader that is slow costs time only, and one that takes
    /// nothing at all ends the wait.
    pub(super) async fn until_emptied(&mut self, per_batch: Duration) -> RelayOwnerHandOnOutcome {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.handing_on.borrow_and_update().is_empty() {
                return RelayOwnerHandOnOutcome::Emptied;
            }
            let answered = nervix_primitives::declare_timer!(
                silence,
                "A relay owner told to hand on answers for each batch that leaves it",
                timeout(per_batch, self.handing_on.changed())
            )
            .await;
            match answered {
                Ok(Ok(())) => {}
                // The order is gone with every owner it was given to, each of which hands on all it
                // holds before it ends.
                Ok(Err(_)) => return RelayOwnerHandOnOutcome::Emptied,
                Err(_) => {
                    return match self.handing_on.borrow().first() {
                        Some(owner) => RelayOwnerHandOnOutcome::Stalled {
                            owner: owner.clone(),
                        },
                        // The last owner answered as the time ran out.
                        None => RelayOwnerHandOnOutcome::Emptied,
                    };
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "relay_owner_order_tests.rs"]
mod tests;
