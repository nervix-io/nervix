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

use std::{
    collections::{BTreeMap, hash_map::Entry},
    marker::PhantomData,
    num::NonZeroUsize,
};

use ahash::HashMap;
use arch_into::ArchInto as _;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{Buffer, MemoryPool, MemoryReservation};
use arrow_data::ArrayData;
use meticulous::OptionExt as _;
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

    /// The held memory the pool claims in.
    pub(crate) fn memory(&self) -> &HeldMemory {
        &self.memory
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

/// Distinct Arrow allocations kept by a set of columns. A buffer view names the base address
/// and capacity of the allocation, including for a slice. Keeping one reference also keeps the
/// identity valid while an observer combines reports from different holders.
#[derive(Debug, Clone, Default)]
pub(crate) struct ArrowBackings(BTreeMap<NonZeroUsize, Buffer>);

impl ArrowBackings {
    /// Include every allocation kept by the batch, including child arrays and validity buffers.
    pub(crate) fn include_batch(&mut self, batch: &RecordBatch) {
        for column in batch.columns() {
            self.include_column(column);
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow exposes the immutable buffers used by a column")
    )]
    pub(crate) fn include_column(&mut self, column: &ArrayRef) {
        self.include_data(&column.to_data());
    }

    fn include_data(&mut self, data: &ArrayData) {
        for buffer in data.buffers() {
            self.include_buffer(buffer);
        }
        if let Some(validity) = data.nulls() {
            self.include_buffer(validity.buffer());
        }
        for child in data.child_data() {
            self.include_data(child);
        }
    }

    fn include_buffer(&mut self, buffer: &Buffer) {
        if buffer.capacity() != 0 {
            self.0
                .entry(buffer.data_ptr().addr())
                .or_insert_with(|| buffer.clone());
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The buffers this holder keeps whose backing is absent from the other set.
    fn outside<'a>(&'a self, other: &'a Self) -> impl Iterator<Item = &'a Buffer> {
        self.0
            .iter()
            .filter_map(move |(address, buffer)| (!other.0.contains_key(address)).then_some(buffer))
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.0.values().fold(0, with_capacity_of)
    }

    pub(crate) fn bytes_outside(&self, other: &Self) -> u64 {
        self.outside(other).fold(0, with_capacity_of)
    }

    /// Count only new buffers. A projection of input already carries the input's claim.
    pub(crate) fn claim_outside(&self, shared: &Self, pool: &HeldArrowPool) {
        for buffer in self.outside(shared) {
            buffer.claim(pool);
        }
    }

    /// Use the existing Arrow allocation claim for buffers made by a state owner or its restore.
    pub(crate) fn claim(&self, pool: &HeldArrowPool) {
        for buffer in self.0.values() {
            buffer.claim(pool);
        }
    }
}

/// `total` with the allocation behind `buffer`.
fn with_capacity_of(total: u64, buffer: &Buffer) -> u64 {
    total
        .checked_add(buffer.capacity().arch_into())
        .assured("live allocations fit the address space")
}

/// The allocations that several holders keep, counted for each holder on its own and for all of them
/// together in one pass over their sets.
///
/// Holders come one after the other. An allocation counts once for each holder, however many of its
/// sets name it, and once for all. It is told apart by its address alone, so every set is borrowed
/// until the counting ends: while a set keeps an allocation, no other can have its address.
#[derive(Debug, Default)]
pub(crate) struct DistinctBackings<'a> {
    /// Each allocation, with the holder it was found at last.
    found: HashMap<NonZeroUsize, u64>,
    /// Each set, with the holder it was added for last.
    added: HashMap<*const ArrowBackings, u64>,
    holder: u64,
    bytes: u64,
    sets: PhantomData<&'a ArrowBackings>,
}

impl<'a> DistinctBackings<'a> {
    /// Goes on to the next holder, for which every allocation is new again.
    pub(crate) fn next_holder(&mut self) {
        self.holder = self
            .holder
            .checked_add(1)
            .assured("fewer than 2^64 holders fit in memory");
    }

    /// Adds `sets` to what the current holder keeps. Returns the bytes of the allocations it was not
    /// found to keep before.
    pub(crate) fn add(&mut self, sets: impl IntoIterator<Item = &'a ArrowBackings>) -> u64 {
        let mut new_to_holder = 0;
        for set in sets {
            // Two of a holder's readings often share one set, which need not be visited twice.
            if self.added.insert(std::ptr::from_ref(set), self.holder) == Some(self.holder) {
                continue;
            }
            for (address, buffer) in &set.0 {
                match self.found.entry(*address) {
                    Entry::Vacant(first) => {
                        first.insert(self.holder);
                        self.bytes = with_capacity_of(self.bytes, buffer);
                    }
                    Entry::Occupied(last) if *last.get() == self.holder => continue,
                    Entry::Occupied(mut last) => {
                        last.insert(self.holder);
                    }
                }
                new_to_holder = with_capacity_of(new_to_holder, buffer);
            }
        }
        new_to_holder
    }

    /// The bytes of every allocation added, each once however many holders keep it.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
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

    /// Holders share allocations as whole columns, as slices of one column and as whole sets.
    #[test]
    fn a_shared_allocation_counts_once_for_each_holder_and_once_for_all() {
        let set = |columns: &[&ArrayRef]| {
            let mut backings = ArrowBackings::default();
            for column in columns {
                backings.include_column(column);
            }
            backings
        };
        let amounts =
            |rows: i64| -> ArrayRef { StdArc::new(Int64Array::from_iter_values(0..rows)) };
        let [large, small] = [1000, 10].map(amounts);
        let slice = large.slice(500, 1);
        let [large_alone, small_alone] = [&large, &small].map(|column| set(&[column]).bytes());
        assert!(small_alone > 0 && large_alone > small_alone);

        let whole = set(&[&large]);
        let sliced = set(&[&slice, &small]);
        let mut distinct = DistinctBackings::default();
        assert_eq!(distinct.bytes(), 0);
        assert_eq!(distinct.add([&whole]), large_alone);
        assert_eq!(distinct.add([&whole, &sliced, &whole]), small_alone);
        assert_eq!(distinct.add([&sliced]), 0, "the first holder has it all");

        distinct.next_holder();
        assert_eq!(distinct.add([&sliced, &whole]), large_alone + small_alone);
        distinct.next_holder();
        assert_eq!(distinct.add([]), 0);
        assert_eq!(distinct.add([&whole]), large_alone);
        assert_eq!(distinct.bytes(), large_alone + small_alone);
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
