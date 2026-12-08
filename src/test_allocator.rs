//! The test build's process allocator: jemalloc behind `alloc_count`'s counter, which also keeps
//! each thread's live bytes and their high-water mark.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** What a test thread holds at once: the bytes it allocated and has not freed, and the
//!   most it held since a measurement began, which [`peak_of`] reports for one step.
//! - **Depends on.** The allocator the product uses and `alloc_count`'s counter around it, whose
//!   totals the allocation-counting tests of every module keep reading.
//! - **Must not know.** Which step a test measures or the charge it compares the peak with.
//!
//! A sum of a step's allocations counts every buffer it frees and allocates again, such as each
//! column's working memory or each buffer a growing vector moves out of, so only the high-water
//! mark checks a charge that names what the step holds at once. A reallocation is counted as
//! holding its old and its new buffer together, as a move does.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    alloc::{GlobalAlloc, Layout},
    cell::Cell,
};

use arch_into::ArchInto as _;
use nervix_recovery::Discarded as _;

nervix_primitives::unmodeled::thread_local! {
    /// The bytes this thread allocated and has not freed, which goes below zero when it frees what
    /// another thread allocated.
    static LIVE: Cell<i128> = const { Cell::new(0) };
    /// The most `LIVE` reached since the current measurement began.
    static PEAK: Cell<i128> = const { Cell::new(0) };
}

/// Moves this thread's live bytes by `change` and raises the high-water mark to them. A thread
/// whose storage is already gone, as it exits, records nothing.
fn record(change: i128) {
    // The storage holds a `Cell` of a `const` initializer with no destructor, so reaching it never
    // allocates and so never enters this allocator again.
    LIVE.try_with(|live| {
        let now = live.get().saturating_add(change);
        live.set(now);
        PEAK.try_with(|peak| {
            if now > peak.get() {
                peak.set(now);
            }
        })
        .discarded("a thread whose storage is gone has no measurement left to raise");
    })
    .discarded("a thread whose storage is gone has no measurement left to move");
}

/// `bytes` as a change of live bytes, which every size fits.
fn size(bytes: usize) -> i128 {
    let bytes: u64 = bytes.arch_into();
    i128::from(bytes)
}

/// An allocator that keeps each thread's live bytes and their high-water mark around `A`.
pub(crate) struct PeakCounter<A>(pub(crate) A);

// SAFETY: every method forwards the same pointer, layout and size to `A`, which upholds the
// `GlobalAlloc` contract, and only adds bookkeeping that never allocates.
unsafe impl<A: GlobalAlloc> GlobalAlloc for PeakCounter<A> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(size(layout.size()));
        // SAFETY: the caller's layout is passed through unchanged.
        unsafe { self.0.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's pointer and layout are passed through unchanged.
        unsafe { self.0.dealloc(ptr, layout) };
        record(size(layout.size()).saturating_neg());
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(size(layout.size()));
        // SAFETY: the caller's layout is passed through unchanged.
        unsafe { self.0.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // The new buffer is held beside the old one until the move ends.
        record(size(new_size));
        // SAFETY: the caller's pointer, layout and size are passed through unchanged.
        let moved = unsafe { self.0.realloc(ptr, layout, new_size) };
        if moved.is_null() {
            // A failed reallocation keeps the old buffer and allocates nothing.
            record(size(new_size).saturating_neg());
        } else {
            record(size(layout.size()).saturating_neg());
        }
        moved
    }
}

/// The most `step` holds at once on this thread beyond what the thread held when it began, and
/// what it returned. A measurement within another one leaves the outer one's high-water mark as
/// high as both reached.
pub(crate) fn peak_of<T>(step: impl FnOnce() -> T) -> (u64, T) {
    let start = LIVE.with(Cell::get);
    let outer = PEAK.with(|peak| peak.replace(start));
    let returned = step();
    let reached = PEAK.with(|peak| {
        let reached = peak.get();
        peak.set(reached.max(outer));
        reached
    });
    // A step that freed more than it allocated held nothing beyond its start.
    let held = reached.saturating_sub(start).max(0);
    let held = u64::try_from(held).unwrap_or(u64::MAX);
    (held, returned)
}
