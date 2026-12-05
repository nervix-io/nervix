//! A cluster whose largest membership a scenario lowers, so that a few nodes reach it.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The lowered largest membership.
//! - **Depends on.** The shared test injector.
//! - **Must not know.** How the leader judges a run or how consensus counts the members.

use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

use super::FaultInjection;

/// The largest membership the nodes of a scenario have, or zero while it is the product's own.
#[derive(Debug, Default)]
pub(super) struct LoweredMembership(AtomicUsize);

impl FaultInjection {
    /// Lowers the largest membership of every node that starts from now on to `members`.
    pub fn lower_largest_membership(&self, members: usize) {
        self.inner
            .lowered_membership
            .0
            .store(members, Ordering::Release);
    }

    /// The lowered largest membership, if a scenario lowered it.
    pub(crate) fn lowered_membership(&self) -> Option<usize> {
        match self.inner.lowered_membership.0.load(Ordering::Acquire) {
            0 => None,
            members => Some(members),
        }
    }
}
