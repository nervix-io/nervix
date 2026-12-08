//! The claim of a batch's Arrow buffers in the node's held memory.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The Arrow memory pool through which a buffer that batches share counts once in the
//!   node's total, for exactly as long as the buffer is allocated, and the bytes a batch's columns
//!   carry, which a holder's line counts.
//! - **Depends on.** The executor's held memory and Arrow's buffer accounting.
//! - **Must not know.** Who holds a batch, or which line its holder reports to.
//!
//! Arrow keeps one claim per allocation: claiming a buffer again replaces its claim rather than
//! adding a second, and the claim ends when the allocation is freed, on whichever thread drops its
//! last handle. So a batch is claimed where its memory is made, and every batch that shares or
//! slices that memory later counts in the total through the same claim. A slice claims the whole
//! allocation it keeps alive.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arch_into::ArchInto as _;
use arrow_buffer::{MemoryPool, MemoryReservation};
use nervix_execution::{Executor, HeldClaim, HeldMemory};
use nervix_primitives::unmodeled::sync::atomic::{AtomicU64, Ordering};

/// The node's held memory, as the pool Arrow claims buffers in.
#[derive(Debug, Clone)]
pub(crate) struct HeldArrowPool {
    memory: HeldMemory,
}

impl HeldArrowPool {
    /// The pool of `executor`'s node, resolved once by the holder that claims what it makes.
    pub(crate) fn of(executor: &Executor) -> Self {
        Self::new(executor.held_memory().clone())
    }

    /// The pool of the node whose held memory is `memory`.
    pub(crate) fn new(memory: HeldMemory) -> Self {
        Self { memory }
    }
}

impl MemoryPool for HeldArrowPool {
    fn reserve(&self, size: usize) -> Box<dyn MemoryReservation> {
        Box::new(HeldArrowReservation(self.memory.claim(size.arch_into())))
    }

    /// The total has no limit in this pool, which only counts.
    fn available(&self) -> isize {
        isize::MAX
    }

    /// What the node's graphs hold, of which the buffers claimed here are a part.
    fn used(&self) -> usize {
        self.memory.report().total_bytes.arch_into()
    }

    fn capacity(&self) -> usize {
        usize::MAX
    }
}

/// One Arrow allocation's claim, which Arrow drops with the allocation.
#[derive(Debug)]
struct HeldArrowReservation(HeldClaim);

impl MemoryReservation for HeldArrowReservation {
    fn size(&self) -> usize {
        self.0.bytes().arch_into()
    }

    fn resize(&mut self, new_size: usize) {
        self.0.resize(new_size.arch_into());
    }
}

/// What a batch's columns carry, as a holder's line counts it, measured the first time a holder
/// asks and kept for every later holder of the same batch. The columns never change, so the first
/// measurement stands, and two that race store the same value; nothing orders this value against
/// any other, so it makes no claim beyond itself.
///
/// One atomic holds it: [`Self::UNMEASURED`] until the first measurement, the bytes after it. A
/// copy of the batch starts unmeasured. The atomic is a real one in every mode: it is a memo of a
/// value any reader can work out again, not part of any protocol a model checks, so a model gains
/// nothing from a scheduling point at each batch's measure, and a modeled atomic would enlarge every
/// batch in a modeled build.
#[derive(Debug)]
pub(crate) struct HeldMeasure(AtomicU64);

impl HeldMeasure {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "no batch held in memory carries u64::MAX bytes, so that value marks a batch \
                      not measured yet"
        )
    )]
    const UNMEASURED: u64 = u64::MAX;

    /// A batch no holder measured yet.
    pub(crate) fn new() -> Self {
        Self(AtomicU64::new(Self::UNMEASURED))
    }

    /// The bytes a holder measured before, if one did.
    pub(crate) fn measured(&self) -> Option<u64> {
        let packed = self.0.load(Ordering::Relaxed);
        if packed == Self::UNMEASURED {
            return None;
        }
        Some(packed)
    }

    /// Keep `bytes`, what a holder measured the columns to carry, for every later holder.
    pub(crate) fn record(&self, bytes: u64) {
        self.0.store(bytes, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use nervix_models::HeldMemoryHolder;
    use nervix_primitives::sync::StdArc;

    use super::*;

    fn total(executor: &Executor) -> u64 {
        executor.held_memory().report().total_bytes
    }

    #[test]
    fn a_claimed_batch_counts_each_allocation_once_until_the_last_holder_frees_it() {
        let executor = Executor::default();
        let pool = HeldArrowPool::of(&executor);
        let ids: ArrayRef = StdArc::new(StringArray::from(vec!["a".repeat(1000); 4]));
        let amounts: ArrayRef = StdArc::new(Int64Array::from(vec![1_i64, 2, 3, 4]));
        let batch = RecordBatch::try_from_iter([("id", ids), ("amount", amounts)])
            .expect("two columns of four rows form a batch");
        batch.claim(&pool);
        let claimed = total(&executor);
        assert!(
            claimed >= 4 * 1000 + 4 * 8,
            "every allocation the columns use counts: {claimed}"
        );

        // A projection shares the columns, and claiming it too counts nothing twice.
        let projected = batch.project(&[0]).expect("the batch has an id column");
        projected.claim(&pool);
        assert_eq!(total(&executor), claimed);

        // A line counts what its holder holds beside the total, without adding to it.
        let relay = executor
            .held_memory()
            .line(HeldMemoryHolder::Relays)
            .hold_shared(4000);
        assert_eq!(total(&executor), claimed);

        drop(batch);
        let kept = total(&executor);
        assert!(
            (4 * 1000..claimed).contains(&kept),
            "the amounts leave the total while the projection keeps the ids: {kept}"
        );
        drop(projected);
        drop(relay);
        assert_eq!(total(&executor), 0, "freed allocations leave the total");
    }

    /// Arrow resizes a claim when its allocation grows or shrinks in place, and reads the pool's
    /// figures: the claim follows the allocation, and the pool reports the node's total with no
    /// limit of its own.
    #[test]
    fn a_claim_follows_its_allocation_and_the_pool_sets_no_limit() {
        let executor = Executor::default();
        let pool = HeldArrowPool::of(&executor);
        let mut reservation = pool.reserve(1_000);
        assert_eq!(reservation.size(), 1_000);
        assert_eq!(pool.used(), 1_000);
        reservation.resize(4_000);
        assert_eq!(reservation.size(), 4_000);
        assert_eq!(
            total(&executor),
            4_000,
            "a grown allocation counts its new size"
        );
        reservation.resize(500);
        assert_eq!(pool.used(), 500);
        assert_eq!(pool.available(), isize::MAX);
        assert_eq!(pool.capacity(), usize::MAX);
        drop(reservation);
        assert_eq!(total(&executor), 0);
    }

    /// A binary column's builder reports what the column it finishes carries, as Arrow measures
    /// the visible part of a column: its values, one offset for each row and its validity bits.
    #[test]
    fn a_binary_builder_reports_the_bytes_its_finished_column_carries() {
        let mut builder = arrow_array::builder::BinaryBuilder::new();
        builder.append_value(b"first");
        builder.append_null();
        builder.append_value(vec![7_u8; 300]);
        let reported =
            super::super::column_builder_bytes(&mut builder, &arrow_schema::DataType::Binary);
        let column = arrow_array::builder::ArrayBuilder::finish(&mut builder);
        let carried: u64 = column
            .to_data()
            .get_slice_memory_size()
            .expect("a binary column measures its visible part")
            .arch_into();
        assert_eq!(reported, carried);
    }
}
