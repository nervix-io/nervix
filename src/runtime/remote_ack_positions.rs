//! The free correlation positions of a node and the line in which its deliveries take them.
//!
//! Layer: data plane.
//! - **Owns.** Which positions of a lane a delivery may take, the order in which waiting deliveries
//!   get them, and how a lane ends: at shutdown, or once each position has used up its identities.
//! - **Depends on.** The fair semaphore, the bounded queue and the atomics of the primitive
//!   boundary.
//! - **Must not know.** What a delivery keeps in its position, acknowledgements, admissions, relays
//!   or the interconnect protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one lane of correlation positions",
        bound = "the lane's fixed positions; a wait for one ends with the delivery that waits, \
                 with its admission bound or with the registry",
        reason = "a delivery to another node takes its positions in turn and gives them back"
    )
)]

use std::ops::Range;

#[cfg(test)]
use nervix_primitives::sync::TryAcquireError;
use nervix_primitives::{
    collections::{ConcurrentQueue, PopError, PushError},
    sync::{
        Semaphore, SemaphorePermit,
        atomic::{AtomicUsize, Ordering},
    },
};

use super::*;

// The checked two-sided capacity leaves the top bit free to seal first claims at shutdown.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the top claim bit seals the first claims of a lane at shutdown"
    )
)]
const CLAIMS_CLOSED: usize = 1_usize << (usize::BITS - 1);

/// Positions that one kind of correlation takes.
///
/// A lane hands its positions out for the first time in order, and hands them out again once they
/// came back. A delivery that finds none free waits its turn: a position that comes back goes to
/// the delivery that has waited longest, and is never announced to all of them.
pub(super) struct PositionLane {
    positions: Range<usize>,
    /// One permit for each position a delivery may take now: one that came back, or one that no
    /// delivery has had yet.
    free: Semaphore,
    /// The positions that came back. Each is in here before its permit is back.
    returned: ConcurrentQueue<usize>,
    /// How many positions were handed out for the first time. The top bit seals the count.
    claimed: AtomicUsize,
    /// How many positions have used up their identities. They never come back.
    used_up: AtomicUsize,
}

impl PositionLane {
    /// A lane of `positions`, of which there is at least one.
    pub(super) fn new(positions: Range<usize>) -> Self {
        Self {
            free: Semaphore::new(positions.len()),
            returned: ConcurrentQueue::bounded(positions.len()),
            claimed: AtomicUsize::new(0),
            used_up: AtomicUsize::new(0),
            positions,
        }
    }

    pub(super) fn contains(&self, position: usize) -> bool {
        self.positions.contains(&position)
    }

    /// Takes a position, waiting in turn while none is free. `None` once the lane ended. A caller
    /// that drops the wait leaves the line, and a position already on its way to it goes to the
    /// next one.
    pub(super) async fn take(&self) -> Option<usize> {
        match self.free.acquire().await {
            Ok(permit) => self.position_for(permit),
            // Only the end of the lane closes the semaphore.
            Err(_) => None,
        }
    }

    /// Takes a position that is free now. `None` once the lane ended.
    #[cfg(test)]
    pub(super) fn take_now(&self) -> Option<usize> {
        match self.free.try_acquire() {
            Ok(permit) => self.position_for(permit),
            Err(TryAcquireError::Closed) => None,
            Err(TryAcquireError::NoPermits) => {
                panic!("a fixture takes a position while one is free")
            }
        }
    }

    /// The position `permit` stands for: one that came back, or else the next one that no delivery
    /// has had yet.
    ///
    /// A returned position is queued before its permit is back. So whoever finds the queue empty
    /// holds one of the permits the lane began with, and the lane has a position left for it.
    fn position_for(&self, permit: SemaphorePermit<'_>) -> Option<usize> {
        let position = match self.returned.pop() {
            Ok(position) => position,
            Err(PopError::Empty) => self.claim_first()?,
            Err(PopError::Closed) => return None,
        };
        // The position is out until it comes back with a permit of its own.
        permit.forget();
        Some(position)
    }

    /// Hands out the next position for the first time, or `None` once the lane is sealed.
    fn claim_first(&self) -> Option<usize> {
        // Atomic modification order arbitrates a first claim against the seal; whoever keeps
        // something in the position publishes it there under a guard of its own.
        let mut claimed = self.claimed.load(Ordering::Relaxed);
        loop {
            if claimed & CLAIMS_CLOSED != 0 {
                return None;
            }
            assert!(
                claimed < self.positions.len(),
                "a permit stands for a position that came back or that nobody has had"
            );
            match self.claimed.compare_exchange(
                claimed,
                claimed + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(self.positions.start + claimed),
                Err(observed) => claimed = observed,
            }
        }
    }

    /// Gives `position` back, to the delivery that has waited longest for one.
    pub(super) fn take_back(&self, position: usize) {
        #[cfg_attr(
            nervix_lint,
            nervix::constant(
                fixed,
                reason = "each returned routing position restores exactly one permit"
            )
        )]
        const ONE_POSITION: usize = 1;
        match self.returned.push(position) {
            Ok(()) => self.free.add_permits(ONE_POSITION),
            // The seal closes the queue, and nobody takes a position any more.
            Err(PushError::Closed(_)) => {}
            Err(PushError::Full(_)) => {
                panic!("each delivery returns its sole routing position exactly once")
            }
        }
    }

    /// Withdraws a taken position for good, because it has used up its identities. With the last
    /// one the lane ends, so nobody waits for a position that cannot come.
    pub(super) fn retire(&self) {
        let earlier = self.used_up.fetch_add(1, Ordering::Relaxed);
        if earlier + 1 == self.positions.len() {
            self.free.close();
        }
    }

    /// The positions handed out so far. No delivery has ever had one of the others.
    pub(super) fn claimed(&self) -> Range<usize> {
        self.first(self.claimed.load(Ordering::Relaxed) & !CLAIMS_CLOSED)
    }

    /// Ends the lane: every wait ends without a position, and none is handed out any more. Returns
    /// the positions that deliveries have had. One of them can be out without anything in it yet,
    /// so its guard decides between whoever took it and whoever ends the lane.
    pub(super) fn seal(&self) -> Range<usize> {
        let claimed = self.claimed.fetch_or(CLAIMS_CLOSED, Ordering::AcqRel) & !CLAIMS_CLOSED;
        self.returned.close();
        self.free.close();
        self.first(claimed)
    }

    /// The first `count` positions of the lane.
    fn first(&self, count: usize) -> Range<usize> {
        let end = self
            .positions
            .start
            .checked_add(count)
            .assured("a lane claims no more positions than it was built with");
        self.positions.start..end
    }

    #[cfg(test)]
    pub(super) fn standing(&self) -> LaneStanding {
        let claimed = self.claimed.load(Ordering::Relaxed);
        LaneStanding {
            claimed: claimed & !CLAIMS_CLOSED,
            returned: self.returned.len(),
            free: self.free.available_permits(),
            sealed: claimed & CLAIMS_CLOSED != 0
                && self.returned.is_closed()
                && self.free.is_closed(),
        }
    }
}

/// What a test reads of a lane.
#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(super) struct LaneStanding {
    pub(super) claimed: usize,
    pub(super) returned: usize,
    /// How many deliveries would get a position without waiting.
    pub(super) free: usize,
    pub(super) sealed: bool,
}

#[cfg(test)]
impl LaneStanding {
    /// How many positions deliveries have now.
    pub(super) fn in_use(&self) -> usize {
        self.claimed
            .checked_sub(self.returned)
            .assured("a position comes back only after it was handed out")
    }
}

#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
#[path = "remote_ack_positions_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "remote_ack_positions_shuttle_tests.rs"]
mod shuttle_tests;
