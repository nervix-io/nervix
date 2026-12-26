//! Work that can yield: run on the async worker that owns it, in bounded units with a yield
//! between them.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The size of one cooperative unit of byte work and the yield that ends a unit.
//! - **Depends on.** The primitive boundary's task yield.
//! - **Must not know.** What a unit computes, or which owner runs it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the cooperative form of the bounded executor")
)]

use crate::INLINE_JOB_BYTES;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the cooperative unit of the bounded executor for byte work is the inline job \
                  size, so the two bounds cannot drift apart"
    )
)]
/// The most bytes one cooperative unit of byte work, such as hashing or copying a chunk of a
/// payload, takes before it yields: the same bound that lets a small job run inline, so a unit keeps
/// its async worker from other tasks for well under the 0.1 ms between two yields.
pub const COOPERATIVE_UNIT_BYTES: u64 = INLINE_JOB_BYTES;

/// The most items, such as records, rows, keys or entries, one cooperative unit of a loop over them
/// handles before it yields. One item of such a loop checks, moves or inserts one small value, about
/// 0.1 µs or less, so a unit stays well under the 0.1 ms between two yields.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the cooperative unit of the bounded executor for loops over small items: 1,024 \
                  items of about 0.1 µs each stay under the 0.1 ms an async worker may run \
                  between two yields, as recorded in docs/src/execution-primitives.md"
    )
)]
pub const COOPERATIVE_UNIT_ITEMS: usize = 1024;

/// End one bounded unit of cooperative work: every other task ready on this async worker runs
/// before the next unit. A unit is never longer than the bound between yields, so the owner calls
/// this after each one, however many units remain.
pub async fn yield_unit() {
    nervix_primitives::task::yield_now().await;
}

/// Counts the items of a cooperative loop and ends a unit after every [`COOPERATIVE_UNIT_ITEMS`] of
/// them, for a loop whose items are visited one at a time, possibly across nested loops. A loop that
/// goes through the bytes of its items also ends a unit after [`COOPERATIVE_UNIT_BYTES`] of those.
#[derive(Debug, Default)]
pub struct CooperativeUnits {
    items: usize,
    bytes: u64,
}

impl CooperativeUnits {
    pub fn new() -> Self {
        Self::default()
    }

    /// Count one item, and yield once the unit holds [`COOPERATIVE_UNIT_ITEMS`] of them.
    pub async fn item(&mut self) {
        self.item_of_bytes(0).await;
    }

    /// Count one item and the `bytes` of it that the loop went through, and yield once the unit
    /// holds [`COOPERATIVE_UNIT_ITEMS`] items or [`COOPERATIVE_UNIT_BYTES`]. Tells whether the unit
    /// ended with the item, for a loop that looks at something once in every unit, such as the
    /// clock.
    pub async fn item_of_bytes(&mut self, bytes: u64) -> bool {
        self.items = self.items.checked_add(1).unwrap_or(COOPERATIVE_UNIT_ITEMS);
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .unwrap_or(COOPERATIVE_UNIT_BYTES);
        let ended = self.items >= COOPERATIVE_UNIT_ITEMS || self.bytes >= COOPERATIVE_UNIT_BYTES;
        if ended {
            *self = Self::default();
            yield_unit().await;
        }
        ended
    }
}
