//! The barrier that settles a planned move whose schedule may still be recorded, for tests of that
//! settlement.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The one-shot refusal of the next settlement barrier, the way a leader whose lease
//!   lapsed refuses a write, and the count of settlement barriers proposed.
//! - **Depends on.** The atomics of the execution-primitives boundary.
//! - **Must not know.** What the move moves, consensus or how the settlement waits.

use nervix_primitives::sync::atomic::Ordering;

use super::FaultInjection;

impl FaultInjection {
    /// Makes this process refuse the next barrier that settles a planned move the way a leader
    /// whose lease lapsed refuses a write: before appending it, and without naming a leader.
    pub fn refuse_next_proposal_barrier(&self) {
        self.inner
            .proposal_barrier_refusal_armed
            .store(true, Ordering::SeqCst);
    }

    /// How many barriers that settle a planned move this process proposed, refused ones included.
    pub fn proposal_barriers_proposed(&self) -> usize {
        self.inner.proposal_barriers_proposed.load(Ordering::SeqCst)
    }

    /// Counts a settlement barrier about to be proposed, and answers whether a test armed its
    /// refusal, which this proposal takes.
    pub(crate) fn propose_settlement_barrier(&self) -> bool {
        self.inner
            .proposal_barriers_proposed
            .fetch_add(1, Ordering::SeqCst);
        self.inner
            .proposal_barrier_refusal_armed
            .swap(false, Ordering::SeqCst)
    }
}
