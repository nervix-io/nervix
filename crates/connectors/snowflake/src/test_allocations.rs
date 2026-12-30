//! Outside the layer order: how many bytes a step of a test asks the allocator for.
//!
//! - **Owns.** The allocator of this crate's test program, which counts for each thread.
//! - **Depends on.** The system's allocator.
//! - **Must not know.** What a step does, or what is charged for it.

use arch_into::ArchInto as _;

#[global_allocator]
static ALLOCATIONS: alloc_count::AllocCounter = alloc_count::AllocCounter(std::alloc::System);

/// The bytes `step` asked for, whatever it gave back meanwhile, beside what it made. It never held
/// more than that at once.
pub(crate) fn allocated<T>(step: impl FnOnce() -> T) -> (u64, T) {
    let before = alloc_count::stats();
    let made = step();
    let during = alloc_count::stats().saturating_sub(before);
    let bytes = during
        .bytes_allocated
        .checked_add(during.bytes_reallocated)
        .expect("a test allocates far fewer bytes");
    (bytes.arch_into(), made)
}
