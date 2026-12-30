//! The relay memory a receiver charges for the acknowledgement watches of a batch another node
//! delivers to it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The fixed charge of one acknowledgement watch and of the task that multiplexes a
//!   batch's watches, its division from the one charge the batch's delivery took, and the return of
//!   each watch's share as that watch ends.
//! - **Depends on.** The execution budgets.
//! - **Must not know.** The transport's streams and grants, relays, branches, or the rows a watch
//!   reports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a receiver charges the acknowledgement watches of every relay delivery it grants"
    )
)]

use std::num::NonZeroUsize;

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{AdmissionError, Executor, Reservation};

/// The relay memory one acknowledgement watch holds. A row that waits for its next report keeps the
/// future of that wait and its queue node; a row whose report is under way keeps the report's place
/// in line instead. Its ACK root and its registration fit beside either.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one admitted watch reserves its poll future or its report under way, and its \
                  acknowledgement root"
    )
)]
const WATCH_BYTES: u64 = 1024;

/// The relay memory of the one task that multiplexes a batch's watches, with its scheduler
/// allocation, however many rows the batch carries.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one multiplexing task reserves its scheduler allocation independently of row \
                  count"
    )
)]
const TASK_BYTES: u64 = 4096;

/// The relay memory the acknowledgement watches of one delivered batch hold.
///
/// It covers one share per watch and one for the task that polls them. The receiver takes it with
/// everything else the delivery needs, in one charge, before it asks for the batch: a delivery that
/// asked for it once it held its body would wait for memory behind deliveries that wait for its own.
/// A watch's share returns to the budget as soon as that watch ends, so the charge measures the
/// watches still polled rather than the batch they arrived in; the task's share returns when the
/// charge is dropped.
#[derive(Debug)]
pub struct RemoteAckWatchCharge {
    reservation: Reservation,
    watches: usize,
}

impl RemoteAckWatchCharge {
    /// What `watches` acknowledgement watches of one batch cost the relay budget.
    pub fn bytes(watches: NonZeroUsize) -> u64 {
        let watches: u64 = watches.get().arch_into();
        let watch_bytes = watches.checked_mul(WATCH_BYTES).assured(
            "one relay frame carries no more registrations than its bounded encoded metadata \
             holds, so their watches' charge fits in u64",
        );
        watch_bytes
            .checked_add(TASK_BYTES)
            .assured("a bounded frame's watch charge leaves room for one task's share in u64")
    }

    /// Divide the charge of `watches` acknowledgement watches off `delivery`, the charge a receiver
    /// took for everything their batch needs. The rest of `delivery` comes back beside it.
    ///
    /// # Errors
    ///
    /// Fails when `delivery` holds fewer bytes than the watches cost, and returns all of it to its
    /// class.
    pub fn split_from(
        delivery: Reservation,
        watches: NonZeroUsize,
    ) -> Result<(Self, Reservation), Report<AdmissionError>> {
        let (reservation, rest) = delivery.split(Self::bytes(watches))?;
        let charge = Self {
            reservation,
            watches: watches.get(),
        };
        Ok((charge, rest))
    }

    /// Count the watches for what `executor` counts for from now on: the relay their batch reached.
    pub fn counted_for(self, executor: &Executor) -> Self {
        Self {
            reservation: self.reservation.counted_for(executor),
            watches: self.watches,
        }
    }

    /// Return the share of one watch that ended. The task's share stays until the charge drops.
    pub fn release_watch(self) -> Self {
        let Self {
            reservation,
            watches,
        } = self;
        let watches = watches
            .checked_sub(1)
            .assured("a watcher returns each watch's share once, when that watch ends");
        let (ended, kept) = reservation.split(WATCH_BYTES).assured(
            "the charge holds one share for every watch it still covers, beside the task's",
        );
        drop(ended);
        Self {
            reservation: kept,
            watches,
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_execution::DataKind;

    use super::*;

    /// A delivery's charge gives its watches their part and keeps the rest. Each ended watch then
    /// returns its share, and the task's share returns with the charge.
    #[test]
    fn each_ended_watch_returns_its_share_and_the_task_share_returns_with_the_charge() {
        let executor = Executor::default();
        let reserved = || executor.data_memory().total_bytes;
        let watches = NonZeroUsize::new(3).assured("three is not zero");
        let watch_bytes = RemoteAckWatchCharge::bytes(watches);
        assert_eq!(watch_bytes, 3 * WATCH_BYTES + TASK_BYTES);
        let delivery = executor
            .try_reserve(DataKind::Arriving, watch_bytes + 100)
            .assured("an idle Data limit takes one small delivery");

        let (mut charge, rest) = RemoteAckWatchCharge::split_from(delivery, watches)
            .assured("the delivery's charge covers its watches");
        assert_eq!(rest.bytes(), 100);
        drop(rest);
        for remaining in (0..3).rev() {
            charge = charge.release_watch();
            assert_eq!(reserved(), remaining * WATCH_BYTES + TASK_BYTES);
        }
        drop(charge);
        assert_eq!(reserved(), 0);
    }

    /// A charge taken without its watches never turns into one that covers them.
    #[test]
    fn a_delivery_charged_for_less_than_its_watches_gives_them_nothing() {
        let executor = Executor::default();
        let watches = NonZeroUsize::MIN;
        let delivery = executor
            .try_reserve(DataKind::Arriving, WATCH_BYTES)
            .assured("an idle Data limit takes one small delivery");
        let refusal = RemoteAckWatchCharge::split_from(delivery, watches)
            .expect_err("one watch also needs its task's share");
        assert!(matches!(
            refusal.current_context(),
            AdmissionError::ExceedsBudget { .. }
        ));
        assert_eq!(executor.data_memory().total_bytes, 0);
    }
}
