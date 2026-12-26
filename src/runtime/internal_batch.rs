//! The data-plane owner of work retained for external batches.
//!
//! Layer: data plane.
//! - **Owns.** The ordered carriers and prepared payloads a role holds between attempts, the
//!   physical retry clocks of those carriers, and releasing complete payload membership on give-up.
//! - **Depends on.** The role's carriers and retained payloads, and the physical retry clock.
//! - **Must not know.** Connector implementations, how a role confirms input or routes results,
//!   or how its task starts, stops and reports failures.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{future::Future, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
pub(super) use nervix_connector::EmitterRecordPosition as MemberPosition;
use nervix_connector::physical_time::{PhysicalDeadline, PhysicalDeadlineCapability};

/// The work a role contributes to one internal-batch host.
pub(super) trait BatchRole {
    type Group: Clone + Eq;
    type Carrier: RetryCarrier;
    type Payloads: RetainedBatchPayloads;
}

/// A carrier keeps the first failed attempt's clock until it leaves the host.
pub(super) trait RetryCarrier {
    #[cfg_attr(
        nervix_lint,
        nervix::context(recurring, reason = "reads the carrier-owned clock value")
    )]
    fn give_up_clock(&self) -> GiveUpClock;
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "borrows the carrier-owned clock for the first failed attempt"
        )
    )]
    fn give_up_clock_mut(&mut self) -> &mut GiveUpClock;
}

/// The role's prepared stores. Their contents and terminal results belong to the role.
pub(super) trait RetainedBatchPayloads {
    /// Propagates take decisions to every carrier of a payload that already has a carrier taken.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "propagates decisions through exclusively held payload membership"
        )
    )]
    fn spread_over_members(&self, taken: &mut [bool]) -> bool;

    /// Moves the payloads with the carriers that remain and releases the payloads that left.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "reindexes exclusively owned payloads and yields between them"
        )
    )]
    fn remap_batches(&mut self, positions: &[Option<usize>]) -> impl Future<Output = ()> + Send;
}

/// A carrier's physical retry limit measured from the first failed attempt that held it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GiveUpClock {
    /// No failed attempt has started a limit.
    NotStarted,
    Until(PhysicalDeadline),
    /// The configured limit ends beyond every instant the clock can report.
    Unreachable,
    /// A destination that owns its own retry has already given this work up.
    RanOut,
}

impl GiveUpClock {
    pub(super) fn started(limit: Duration) -> Self {
        match PhysicalDeadlineCapability::operational().after(limit) {
            Ok(deadline) => Self::Until(deadline),
            Err(_) => Self::Unreachable,
        }
    }

    pub(super) fn deadline(self) -> Option<PhysicalDeadline> {
        match self {
            Self::Until(deadline) => Some(deadline),
            Self::NotStarted | Self::Unreachable | Self::RanOut => None,
        }
    }

    fn exclude(&mut self, duration: Duration) {
        let Self::Until(deadline) = *self else {
            return;
        };
        *self = match PhysicalDeadlineCapability::operational().postpone(deadline, duration) {
            Ok(deadline) => Self::Until(deadline),
            Err(_) => Self::Unreachable,
        };
    }

    fn expired_at(self, now: PhysicalDeadline) -> bool {
        match self {
            Self::Until(deadline) => deadline <= now,
            Self::RanOut => true,
            Self::NotStarted | Self::Unreachable => false,
        }
    }

    pub(super) fn has_run_out(self) -> bool {
        match self {
            Self::Until(deadline) => PhysicalDeadlineCapability::operational().is_reached(deadline),
            Self::RanOut => true,
            Self::NotStarted | Self::Unreachable => false,
        }
    }

    pub(super) fn now() -> PhysicalDeadline {
        PhysicalDeadlineCapability::operational()
            .after(Duration::ZERO)
            .assured("the current instant is within the monotonic clock range it was read from")
    }

    /// Lets an attempt's retry wait end at the next give-up deadline.
    pub(super) async fn until_run_out(deadline: Option<PhysicalDeadline>) {
        match deadline {
            Some(deadline) => {
                nervix_primitives::declare_timer!(
                    deadline,
                    "Ends the batch collection period at its recorded deadline",
                    PhysicalDeadlineCapability::operational().wait_until(deadline)
                )
                .await;
            }
            None => std::future::pending::<()>().await,
        }
    }
}

/// The ordered source work and its prepared payloads for a single external operation role.
pub(super) struct InternalBatchHost<Role: BatchRole> {
    pub(super) pending: Vec<Role::Carrier>,
    pub(super) payloads: Role::Payloads,
}

impl<Role: BatchRole> Default for InternalBatchHost<Role>
where
    Role::Payloads: Default,
{
    fn default() -> Self {
        Self::new(Role::Payloads::default())
    }
}

impl<Role: BatchRole> InternalBatchHost<Role> {
    pub(super) fn new(payloads: Role::Payloads) -> Self {
        Self {
            pending: Vec::new(),
            payloads,
        }
    }

    /// Starts a limit for every carrier the attempt held whose first failure is this one.
    pub(super) fn start_give_up_clocks(&mut self, clock: GiveUpClock) {
        for batch in &mut self.pending {
            let batch_clock = batch.give_up_clock_mut();
            if *batch_clock == GiveUpClock::NotStarted {
                *batch_clock = clock;
            }
        }
    }

    /// Buffered work cannot advance while its client waits for a place.
    pub(super) fn exclude_client_wait(&mut self, waited: Duration) {
        for batch in &mut self.pending {
            batch.give_up_clock_mut().exclude(waited);
        }
    }

    pub(super) fn next_give_up(&self) -> Option<PhysicalDeadline> {
        let mut next: Option<PhysicalDeadline> = None;
        for batch in &self.pending {
            let Some(deadline) = batch.give_up_clock().deadline() else {
                continue;
            };
            next = match next {
                Some(earlier) => Some(earlier.min(deadline)),
                None => Some(deadline),
            }
        }
        next
    }

    /// Takes every expired carrier and every carrier one of their prepared payloads also holds.
    /// The rest keep their existing order, and all payloads are remapped before we return.
    ///
    /// Every carrier stays here until the last wait is over, so a task that ends inside this call
    /// still holds and counts them all.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the role accounts for each departing carrier at its own boundary"
        )
    )]
    pub(super) async fn take_given_up(
        &mut self,
        now: PhysicalDeadline,
        mut release: impl FnMut(&mut Role::Carrier),
    ) -> Option<Vec<Role::Carrier>> {
        let mut taken = Vec::with_capacity(self.pending.len());
        for batch in &self.pending {
            taken.push(batch.give_up_clock().expired_at(now));
        }
        if !taken.contains(&true) {
            return None;
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            if !self.payloads.spread_over_members(&mut taken) {
                break;
            }
        }
        let mut positions = Vec::with_capacity(self.pending.len());
        let mut next = 0_usize;
        for taken in &taken {
            if *taken {
                positions.push(None);
            } else {
                positions.push(Some(next));
                next = next
                    .checked_add(1)
                    .assured("kept carriers fit in the buffer already allocated");
            }
        }
        self.payloads.remap_batches(&positions).await;
        let mut kept = Vec::with_capacity(next);
        let mut given_up = Vec::new();
        for (mut batch, taken) in std::mem::take(&mut self.pending).into_iter().zip(taken) {
            if taken {
                release(&mut batch);
                given_up.push(batch);
            } else {
                kept.push(batch);
            }
        }
        self.pending = kept;
        Some(given_up)
    }
}
