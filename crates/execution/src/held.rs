//! The memory a node's graphs hold: one total for the node and one line for each kind of holder.
//!
//! The total counts every byte once. A holder that alone holds what it counts, such as an encoded
//! body or a payload before it is decoded, adds its bytes to its line and to the total. A batch's
//! Arrow buffers, which several holders and batches share, reach the total through
//! [`HeldMemory::claim`], once for each buffer however many holders keep it, and a holder of such
//! a batch adds its bytes only to its line. So a line shows what holders of its kind hold now, a
//! batch that two kinds hold counts in both lines, and the lines need not add up to the total.
//!
//! The total is also what the node's limit on its graphs' memory, Data, limits: a reservation of
//! work in motion takes its bytes in the total through the executor's admission
//! ([`crate::DataKind`]), and bytes a holder or a claim adds join the total without asking, and
//! hold back the requests that may not take it past Data. A fall of the total serves what waits for
//! room. The lines are standalone counters: nothing reads one to decide anything, so no ordering
//! between them is claimed and a reader sees each as it stood at some moment of its read. Every
//! byte a guard adds it takes back when it is dropped, so no exit path leaves a count behind.

use meticulous::OptionExt as _;
use nervix_models::{HeldMemoryHolder, HeldMemoryLine, HeldMemoryReport};
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use crate::{DataLimits, data::NodeTotal};

#[derive(Debug)]
struct HeldCounts {
    /// Every byte the node's graphs hold, each buffer that batches share counted once, and the
    /// limit on it.
    total: NodeTotal,
    /// What holders of each kind hold now, by [`HeldMemoryHolder::index`].
    lines: [AtomicU64; HeldMemoryHolder::ALL.len()],
}

impl HeldCounts {
    fn line(&self, holder: HeldMemoryHolder) -> &AtomicU64 {
        &self.lines[holder.index()]
    }
}

/// Move a line's `counter` from `from` bytes to `to`.
///
/// The counter is the sum of what live guards hold, each of which added what it takes back, so a
/// decrease never passes zero. Bytes a node holds in memory never reach `u64::MAX`.
fn shift(counter: &AtomicU64, from: u64, to: u64) {
    if let Some(added) = to.checked_sub(from) {
        if added != 0 {
            counter.fetch_add(added, Ordering::Relaxed);
        }
    } else if let Some(removed) = from.checked_sub(to) {
        counter.fetch_sub(removed, Ordering::Relaxed);
    }
}

/// One node's total of the memory its graphs hold, and its line for each kind of holder.
///
/// The executor owns one for its node. A holder resolves its [`HeldLine`] when it is bound and
/// reports through it, so a batch path updates a counter it already holds and never looks anything
/// up.
#[derive(Debug, Clone)]
pub struct HeldMemory {
    counts: Arc<HeldCounts>,
}

impl Default for HeldMemory {
    fn default() -> Self {
        Self::new()
    }
}

impl HeldMemory {
    /// A total and lines that hold nothing, with no limit on the total: a held memory to count what
    /// holders hold, apart from any node's executor.
    pub fn new() -> Self {
        Self::with_total(NodeTotal::unlimited())
    }

    /// A node's total and lines, holding nothing yet, with `limits` on the total.
    pub(crate) fn limited(limits: DataLimits) -> Self {
        Self::with_total(NodeTotal::limited(limits))
    }

    fn with_total(total: NodeTotal) -> Self {
        Self {
            counts: Arc::new(HeldCounts {
                total,
                lines: HeldMemoryHolder::ALL.map(|_| AtomicU64::new(0)),
            }),
        }
    }

    /// The node's total and the admission that limits it.
    pub(crate) fn total(&self) -> &NodeTotal {
        &self.counts.total
    }

    /// Whether `self` and `other` count in one total.
    pub(crate) fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.counts, &other.counts)
    }

    /// The handle a holder of `holder`'s kind reports through.
    pub fn line(&self, holder: HeldMemoryHolder) -> HeldLine {
        HeldLine {
            counts: Arc::clone(&self.counts),
            holder,
        }
    }

    /// Count `bytes` of a shared buffer in the total alone, until the claim is dropped. Arrow's
    /// memory accounting keeps one claim per buffer, however many batches and holders share it.
    pub fn claim(&self, bytes: u64) -> HeldClaim {
        self.counts.total.shift(0, bytes);
        HeldClaim {
            counts: Arc::clone(&self.counts),
            bytes,
        }
    }

    /// The total and every line as they stand now.
    pub fn report(&self) -> HeldMemoryReport {
        HeldMemoryReport {
            total_bytes: self.counts.total.bytes(),
            lines: HeldMemoryHolder::ALL
                .into_iter()
                .map(|holder| HeldMemoryLine {
                    holder,
                    bytes: self.counts.line(holder).load(Ordering::Relaxed),
                })
                .collect(),
        }
    }
}

/// How holders of one kind report to their node's held memory.
#[derive(Debug, Clone)]
pub struct HeldLine {
    counts: Arc<HeldCounts>,
    holder: HeldMemoryHolder,
}

impl HeldLine {
    pub fn holder(&self) -> HeldMemoryHolder {
        self.holder
    }

    /// Bytes this holder alone holds, such as an encoded body: they count in the line and in the
    /// total until the guard is dropped.
    pub fn hold(&self, bytes: u64) -> HeldBytes {
        self.held(bytes, true)
    }

    /// Bytes whose memory the total counts through another holder, such as a batch's buffers
    /// through their claim: they count in the line alone until the guard is dropped.
    pub fn hold_shared(&self, bytes: u64) -> HeldBytes {
        self.held(bytes, false)
    }

    /// Bytes a holder that only grows holds alone, such as a memory pool that never gives memory
    /// back, starting from none: any thread that learns how far it grew raises the count, in the
    /// line and in the total, until the guard is dropped.
    pub fn hold_growing(&self) -> HeldGrowth {
        HeldGrowth {
            line: self.clone(),
            bytes: AtomicU64::new(0),
        }
    }

    fn held(&self, bytes: u64, in_total: bool) -> HeldBytes {
        let mut held = HeldBytes {
            line: self.clone(),
            bytes: 0,
            in_total,
        };
        held.resize(bytes);
        held
    }
}

/// Bytes one holder holds, counted until the guard is dropped.
#[derive(Debug)]
pub struct HeldBytes {
    line: HeldLine,
    bytes: u64,
    /// Whether the bytes count in the total too, or reach it through the claim of their buffers.
    in_total: bool,
}

impl HeldBytes {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn holder(&self) -> HeldMemoryHolder {
        self.line.holder
    }

    /// Count `bytes` from now on in place of what the guard counted.
    pub fn resize(&mut self, bytes: u64) {
        let counts = &self.line.counts;
        shift(counts.line(self.line.holder), self.bytes, bytes);
        if self.in_total {
            counts.total.shift(self.bytes, bytes);
        }
        self.bytes = bytes;
    }

    /// Move `bytes` of what this guard counts into a guard of their own, of the same line, so two
    /// owners can give them back apart. Counts nothing twice and drops nothing: the two guards
    /// together count what this one did. Asking for more than the guard counts moves all of it.
    pub fn split_off(&mut self, bytes: u64) -> Self {
        let moved = bytes.min(self.bytes);
        self.bytes = self
            .bytes
            .checked_sub(moved)
            .verified("moved is the smaller of the request and what the guard counts");
        Self {
            line: self.line.clone(),
            bytes: moved,
            in_total: self.in_total,
        }
    }

    /// Take over what `other` counts when both count in the same line and in the total alike, so
    /// one owner gives them back together; otherwise `other` is handed back unchanged.
    pub fn absorb(&mut self, other: Self) -> Result<(), Self> {
        if self.line.holder != other.line.holder
            || self.in_total != other.in_total
            || !Arc::ptr_eq(&self.line.counts, &other.line.counts)
        {
            return Err(other);
        }
        let mut other = other;
        self.bytes = self
            .bytes
            .checked_add(other.bytes)
            .assured("the bytes a node holds in memory never reach u64::MAX");
        // The bytes now belong to this guard; the emptied one has nothing left to give back.
        other.bytes = 0;
        Ok(())
    }
}

impl Drop for HeldBytes {
    fn drop(&mut self) {
        self.resize(0);
    }
}

/// A second holder of the same bytes, as a copy of what holds them is: the bytes count again in
/// the line, and again in the total when they are the holder's own, since copying them copies
/// their memory too. Each copy gives back what it counts when it is dropped.
impl Clone for HeldBytes {
    fn clone(&self) -> Self {
        self.line.held(self.bytes, self.in_total)
    }
}

/// Bytes a holder that only grows holds, counted in its line and in the total until the guard is
/// dropped.
///
/// Several threads may each learn a new size of the holder and raise the count to it, in any
/// order: the count keeps the largest size raised, and each raise adds to the line and the total
/// only what it raised the count by, so the line and the total settle on that largest size however
/// the raises interleave.
#[derive(Debug)]
pub struct HeldGrowth {
    line: HeldLine,
    bytes: AtomicU64,
}

impl HeldGrowth {
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Count `bytes` from now on when the holder holds more than the guard counts, and return how
    /// far that raised the count: nothing when the guard already counts as much.
    pub fn raise_to(&self, bytes: u64) -> u64 {
        let before = self.bytes.fetch_max(bytes, Ordering::Relaxed);
        let Some(raised) = bytes.checked_sub(before) else {
            return 0;
        };
        let counts = &self.line.counts;
        shift(counts.line(self.line.holder), 0, raised);
        counts.total.shift(0, raised);
        raised
    }
}

impl Drop for HeldGrowth {
    fn drop(&mut self) {
        let bytes = self.bytes.load(Ordering::Relaxed);
        let counts = &self.line.counts;
        shift(counts.line(self.line.holder), bytes, 0);
        counts.total.shift(bytes, 0);
    }
}

/// A shared buffer's bytes in the total, counted until the claim is dropped.
#[derive(Debug)]
pub struct HeldClaim {
    counts: Arc<HeldCounts>,
    bytes: u64,
}

impl HeldClaim {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Count `bytes` from now on, as a buffer that grew or shrank in place counts.
    pub fn resize(&mut self, bytes: u64) {
        self.counts.total.shift(self.bytes, bytes);
        self.bytes = bytes;
    }
}

impl Drop for HeldClaim {
    fn drop(&mut self) {
        self.resize(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line_bytes(memory: &HeldMemory, holder: HeldMemoryHolder) -> u64 {
        memory
            .report()
            .bytes_of(holder)
            .expect("a report lists every kind of holder")
    }

    #[test]
    fn a_holder_of_its_own_bytes_counts_them_in_its_line_and_the_total_until_dropped() {
        let memory = HeldMemory::new();
        let deliveries = memory.line(HeldMemoryHolder::Deliveries);
        let mut body = deliveries.hold(100);
        assert_eq!(memory.report().total_bytes, 100);
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Deliveries), 100);
        body.resize(40);
        assert_eq!(memory.report().total_bytes, 40);
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Deliveries), 40);
        drop(body);
        assert_eq!(memory.report().total_bytes, 0);
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Deliveries), 0);
    }

    #[test]
    fn a_shared_batch_counts_in_every_line_that_holds_it_and_once_in_the_total() {
        let memory = HeldMemory::new();
        let buffer = memory.claim(64);
        let relay = memory.line(HeldMemoryHolder::Relays).hold_shared(50);
        let emitter = memory.line(HeldMemoryHolder::Emitters).hold_shared(50);
        let report = memory.report();
        assert_eq!(report.total_bytes, 64);
        assert_eq!(report.bytes_of(HeldMemoryHolder::Relays), Some(50));
        assert_eq!(report.bytes_of(HeldMemoryHolder::Emitters), Some(50));
        drop(emitter);
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Emitters), 0);
        assert_eq!(memory.report().total_bytes, 64);
        drop(relay);
        drop(buffer);
        let report = memory.report();
        assert_eq!(report.total_bytes, 0);
        assert!(report.lines.iter().all(|line| line.bytes == 0));
    }

    #[test]
    fn a_split_and_its_absorption_keep_every_count() {
        let memory = HeldMemory::new();
        let line = memory.line(HeldMemoryHolder::Deliveries);
        let mut whole = line.hold(90);
        let part = whole.split_off(30);
        assert_eq!((whole.bytes(), part.bytes()), (60, 30));
        assert_eq!(memory.report().total_bytes, 90);
        whole
            .absorb(part)
            .expect("the same line takes back its part");
        assert_eq!(whole.bytes(), 90);
        assert_eq!(memory.report().total_bytes, 90);
        let shared = memory.line(HeldMemoryHolder::Deliveries).hold_shared(5);
        let refused = whole
            .absorb(shared)
            .expect_err("bytes the total does not count stay apart");
        drop(refused);
        drop(whole);
        assert_eq!(memory.report().total_bytes, 0);
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Deliveries), 0);
    }

    #[test]
    fn a_copy_of_a_guard_counts_again_and_each_gives_back_its_own() {
        let memory = HeldMemory::default();
        let line = memory.line(HeldMemoryHolder::Emitters);
        assert_eq!(line.holder(), HeldMemoryHolder::Emitters);
        let own = line.hold(30);
        assert_eq!(own.holder(), HeldMemoryHolder::Emitters);
        let copy = own.clone();
        assert_eq!(
            memory.report().total_bytes,
            60,
            "a copy of a holder's own bytes copies their memory too"
        );
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Emitters), 60);
        drop(own);
        assert_eq!(memory.report().total_bytes, 30);
        drop(copy);
        let claim = memory.claim(25);
        assert_eq!(claim.bytes(), 25);
        assert_eq!(memory.report().total_bytes, 25);
        drop(claim);
        assert_eq!(memory.report().total_bytes, 0);
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Emitters), 0);
    }

    #[test]
    fn a_growing_holder_counts_the_largest_size_raised_until_dropped() {
        let memory = HeldMemory::new();
        let growth = memory.line(HeldMemoryHolder::Deliveries).hold_growing();
        assert_eq!(growth.bytes(), 0);
        assert_eq!(growth.raise_to(70), 70);
        assert_eq!(growth.raise_to(40), 0, "a smaller size raises nothing");
        assert_eq!(growth.raise_to(70), 0);
        assert_eq!(growth.raise_to(100), 30);
        assert_eq!(growth.bytes(), 100);
        assert_eq!(memory.report().total_bytes, 100);
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Deliveries), 100);
        drop(growth);
        assert_eq!(memory.report().total_bytes, 0);
        assert_eq!(line_bytes(&memory, HeldMemoryHolder::Deliveries), 0);
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_checks {
    use meticulous::ResultExt as _;
    use nervix_model_harness::shuttle::check_random_and_pct;
    use nervix_primitives::sync::Arc;

    use super::*;

    /// Raises of one growing holder from several tasks, in any interleaving, leave its line and the
    /// total at the largest size raised, which the raises' returns add up to, and its drop takes
    /// all of it back.
    #[test]
    fn shuttle_raises_racing_from_several_tasks_count_the_largest_size_once() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let memory = HeldMemory::new();
                let growth = Arc::new(memory.line(HeldMemoryHolder::Sessions).hold_growing());
                let raisers: Vec<_> = [30_u64, 90, 60]
                    .into_iter()
                    .map(|bytes| {
                        let growth = Arc::clone(&growth);
                        nervix_primitives::task::spawn(async move { growth.raise_to(bytes) })
                    })
                    .collect();
                let mut raised = 0_u64;
                for raiser in raisers {
                    raised += raiser.await.assured("a raise never panics");
                }
                let report = memory.report();
                assert_eq!(raised, 90, "the raises add up to the largest size");
                assert_eq!(report.total_bytes, 90);
                assert_eq!(report.bytes_of(HeldMemoryHolder::Sessions), Some(90));
                drop(growth);
                let report = memory.report();
                assert_eq!(report.total_bytes, 0);
                assert_eq!(report.bytes_of(HeldMemoryHolder::Sessions), Some(0));
            });
        });
    }
}
