//! The memory a node's graphs hold: one total for the node, one line for each kind of holder, and an
//! account for each part of the node that is asked about on its own.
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
//! room.
//!
//! An account ([`HeldMemory::open_account`]) says what one part of the node holds, such as one unit
//! of a graph node. Whatever is counted through a handle of the account counts for that part beside
//! its line and the total: bytes a holder alone holds, a reservation's included, as the part's own;
//! bytes it keeps by reference as shared; and bytes of buffers it brought into the total as
//! claimed. Everything that joins the total through an account is its own or claimed by it, so the
//! accounts of a node add up to the part of the total that was counted through them, with each
//! shared buffer once.
//!
//! The lines and accounts are standalone counters: nothing reads one to decide anything, so no
//! ordering between them is claimed and a reader sees each as it stood at some moment of its read.
//! Every byte a guard adds it takes back when it is dropped, so no exit path leaves a count behind.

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

/// What one part of a node holds now.
#[derive(Debug)]
struct AccountCounts {
    /// Bytes its holders alone hold.
    own: AtomicU64,
    /// Bytes its holders keep whose memory the total counts through the claims of their buffers.
    shared: AtomicU64,
    /// Bytes of shared buffers that joined the total through the account.
    claimed: AtomicU64,
}

/// What a handle counts in: its node and, for a handle of an account, the account.
///
/// Every line, guard, claim and reservation of an account keeps this one handle, so counting for an
/// account takes no second reference count and no look-up.
#[derive(Debug)]
struct HeldScope {
    node: Arc<HeldCounts>,
    /// Absent for the node's own handle, which counts for no part of it.
    account: Option<AccountCounts>,
}

impl HeldScope {
    /// Move bytes a holder alone holds, in the total and as the account's own.
    fn shift_own(&self, from: u64, to: u64) {
        self.shift_reserved(from, to);
        self.node.total.shift(from, to);
    }

    /// Move bytes of a reservation, which its admission counts in the total, as the account's own.
    fn shift_reserved(&self, from: u64, to: u64) {
        if let Some(account) = &self.account {
            shift(&account.own, from, to);
        }
    }

    /// Move bytes a holder keeps by reference.
    fn shift_shared(&self, from: u64, to: u64) {
        if let Some(account) = &self.account {
            shift(&account.shared, from, to);
        }
    }

    /// Move bytes of a shared buffer, in the total and as claimed by the account.
    fn shift_claimed(&self, from: u64, to: u64) {
        if let Some(account) = &self.account {
            shift(&account.claimed, from, to);
        }
        self.node.total.shift(from, to);
    }
}

/// Move a line's or an account's `counter` from `from` bytes to `to`.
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
/// up. A handle from [`Self::open_account`] counts in the same node and also in its account.
#[derive(Debug, Clone)]
pub struct HeldMemory {
    scope: Arc<HeldScope>,
}

/// What an account counts at the moment it is read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeldAccount {
    /// Bytes its holders alone hold, what running work reserved included.
    pub own_bytes: u64,
    /// Bytes its holders keep by reference. Another account that keeps the same buffer counts them
    /// too, and a buffer the account keeps twice counts twice.
    pub shared_bytes: u64,
    /// Bytes of shared buffers that joined the node's total through the account, each buffer once,
    /// for as long as anything on the node keeps it.
    pub claimed_bytes: u64,
}

impl HeldAccount {
    /// What the account adds to the total of its node: what its holders alone hold, and each shared
    /// buffer that joined the total through it.
    pub fn total_bytes(self) -> u64 {
        self.own_bytes
            .checked_add(self.claimed_bytes)
            .assured("an account counts bytes in memory, of which a node has fewer than 2^64")
    }

    /// The figures of two accounts of one node together.
    pub fn plus(self, other: Self) -> Self {
        let fit = "the accounts of a node count fewer than 2^64 bytes in all";
        Self {
            own_bytes: self.own_bytes.checked_add(other.own_bytes).assured(fit),
            shared_bytes: self
                .shared_bytes
                .checked_add(other.shared_bytes)
                .assured(fit),
            claimed_bytes: self
                .claimed_bytes
                .checked_add(other.claimed_bytes)
                .assured(fit),
        }
    }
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
            scope: Arc::new(HeldScope {
                node: Arc::new(HeldCounts {
                    total,
                    lines: HeldMemoryHolder::ALL.map(|_| AtomicU64::new(0)),
                }),
                account: None,
            }),
        }
    }

    /// The node's total and the admission that limits it.
    pub(crate) fn total(&self) -> &NodeTotal {
        &self.scope.node.total
    }

    /// Whether `self` and `other` count in one total.
    pub(crate) fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.scope.node, &other.scope.node)
    }

    /// A handle that counts for one part of the node, holding nothing yet. It counts in this
    /// handle's total and lines, and in an account of its own that every line, claim and
    /// reservation taken through it, or through its clones, keeps.
    pub fn open_account(&self) -> Self {
        Self {
            scope: Arc::new(HeldScope {
                node: Arc::clone(&self.scope.node),
                account: Some(AccountCounts {
                    own: AtomicU64::new(0),
                    shared: AtomicU64::new(0),
                    claimed: AtomicU64::new(0),
                }),
            }),
        }
    }

    /// What the account of this handle counts now, or `None` for the node's own handle.
    pub fn account(&self) -> Option<HeldAccount> {
        let account = self.scope.account.as_ref()?;
        Some(HeldAccount {
            own_bytes: account.own.load(Ordering::Relaxed),
            shared_bytes: account.shared.load(Ordering::Relaxed),
            claimed_bytes: account.claimed.load(Ordering::Relaxed),
        })
    }

    /// Whether this is all that is left of its account: no other handle, line, guard, claim or
    /// reservation counts in it, so it counts nothing. Only a handle can make another, so once an
    /// owner that lends none out sees this, it stays so.
    pub fn is_sole_handle(&self) -> bool {
        Arc::is_unique(&self.scope)
    }

    /// The handle a holder of `holder`'s kind reports through.
    pub fn line(&self, holder: HeldMemoryHolder) -> HeldLine {
        HeldLine {
            scope: Arc::clone(&self.scope),
            holder,
        }
    }

    /// Count `bytes` of a shared buffer in the total, and in the account as claimed, until the
    /// claim is dropped. Arrow's memory accounting keeps one claim per buffer, however many batches
    /// and holders share it.
    pub fn claim(&self, bytes: u64) -> HeldClaim {
        self.scope.shift_claimed(0, bytes);
        HeldClaim {
            scope: Arc::clone(&self.scope),
            bytes,
        }
    }

    /// Count a reservation, whose admission moved the total, from `from` bytes to `to`.
    pub(crate) fn count_reserved(&self, from: u64, to: u64) {
        self.scope.shift_reserved(from, to);
    }

    /// The node's total and every line of it as they stand now.
    pub fn report(&self) -> HeldMemoryReport {
        let counts = &self.scope.node;
        HeldMemoryReport {
            total_bytes: counts.total.bytes(),
            lines: HeldMemoryHolder::ALL
                .into_iter()
                .map(|holder| HeldMemoryLine {
                    holder,
                    bytes: counts.line(holder).load(Ordering::Relaxed),
                })
                .collect(),
        }
    }
}

/// How holders of one kind report to their node's held memory, for the account the line was taken
/// from.
#[derive(Debug, Clone)]
pub struct HeldLine {
    scope: Arc<HeldScope>,
    holder: HeldMemoryHolder,
}

/// Where the bytes of a guard count beside its line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Counted {
    /// In the total, and in the account as its own.
    Own,
    /// In the account as shared. They reach the total through the claim of their buffers.
    Shared,
    /// Nowhere else. The reservation the guard shows counts them in the total and in its account.
    Reserved,
}

impl HeldLine {
    pub fn holder(&self) -> HeldMemoryHolder {
        self.holder
    }

    /// Bytes this holder alone holds, such as an encoded body: they count in the line and in the
    /// total, and as the account's own, until the guard is dropped.
    pub fn hold(&self, bytes: u64) -> HeldBytes {
        self.held(bytes, Counted::Own)
    }

    /// Bytes whose memory the total counts through another holder, such as a batch's buffers
    /// through their claim: they count in the line, and as shared in the account, until the guard
    /// is dropped.
    pub fn hold_shared(&self, bytes: u64) -> HeldBytes {
        self.held(bytes, Counted::Shared)
    }

    /// Bytes of a reservation against the total, shown in the line alone until the guard is
    /// dropped.
    pub(crate) fn hold_reserved(&self, bytes: u64) -> HeldBytes {
        self.held(bytes, Counted::Reserved)
    }

    /// Bytes a holder that only grows holds alone, such as a memory pool that never gives memory
    /// back, starting from none: any thread that learns how far it grew raises the count, in the
    /// line, in the total and as the account's own, until the guard is dropped.
    pub fn hold_growing(&self) -> HeldGrowth {
        HeldGrowth {
            line: self.clone(),
            bytes: AtomicU64::new(0),
        }
    }

    fn held(&self, bytes: u64, counted: Counted) -> HeldBytes {
        let mut held = HeldBytes {
            line: self.clone(),
            bytes: 0,
            counted,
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
    counted: Counted,
}

impl HeldBytes {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Where this guard counts, for what its holder holds beside it.
    pub fn line(&self) -> &HeldLine {
        &self.line
    }

    pub fn holder(&self) -> HeldMemoryHolder {
        self.line.holder
    }

    /// Count `bytes` from now on in place of what the guard counted.
    pub fn resize(&mut self, bytes: u64) {
        let HeldLine { scope, holder } = &self.line;
        shift(scope.node.line(*holder), self.bytes, bytes);
        match self.counted {
            Counted::Own => scope.shift_own(self.bytes, bytes),
            Counted::Shared => scope.shift_shared(self.bytes, bytes),
            Counted::Reserved => {}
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
            counted: self.counted,
        }
    }

    /// Take over what `other` counts when both count in the same line and alike beside it, so one
    /// owner gives them back together; otherwise `other` is handed back unchanged. Bytes of another
    /// account move into this guard's.
    pub fn absorb(&mut self, other: Self) -> Result<(), Self> {
        let into = &self.line.scope;
        let from = &other.line.scope;
        if self.line.holder != other.line.holder
            || self.counted != other.counted
            || !Arc::ptr_eq(&into.node, &from.node)
        {
            return Err(other);
        }
        if !Arc::ptr_eq(into, from) {
            // The line and the total count the bytes already. Only the account they count for
            // changes.
            match self.counted {
                Counted::Own => {
                    into.shift_reserved(0, other.bytes);
                    from.shift_reserved(other.bytes, 0);
                }
                Counted::Shared => {
                    into.shift_shared(0, other.bytes);
                    from.shift_shared(other.bytes, 0);
                }
                Counted::Reserved => {}
            }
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
        self.line.held(self.bytes, self.counted)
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
        let HeldLine { scope, holder } = &self.line;
        shift(scope.node.line(*holder), 0, raised);
        scope.shift_own(0, raised);
        raised
    }
}

impl Drop for HeldGrowth {
    fn drop(&mut self) {
        let bytes = self.bytes.load(Ordering::Relaxed);
        let HeldLine { scope, holder } = &self.line;
        shift(scope.node.line(*holder), bytes, 0);
        scope.shift_own(bytes, 0);
    }
}

/// A shared buffer's bytes in the total, and claimed by the account that brought them in, counted
/// until the claim is dropped.
#[derive(Debug)]
pub struct HeldClaim {
    scope: Arc<HeldScope>,
    bytes: u64,
}

impl HeldClaim {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Count `bytes` from now on, as a buffer that grew or shrank in place counts.
    pub fn resize(&mut self, bytes: u64) {
        self.scope.shift_claimed(self.bytes, bytes);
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

    fn account(memory: &HeldMemory) -> HeldAccount {
        memory.account().expect("the test handle has an account")
    }

    #[test]
    fn a_buffer_two_parts_keep_counts_for_each_of_them_and_once_for_the_node() {
        const EIGHT_MIB: u64 = 8 << 20;
        let memory = HeldMemory::new();
        assert_eq!(
            memory.account(),
            None,
            "the node's own handle has no account"
        );
        let (first, second) = (memory.open_account(), memory.open_account());
        let buffer = first.claim(EIGHT_MIB);
        let kept_first = first.line(HeldMemoryHolder::Relays).hold_shared(EIGHT_MIB);
        let kept_second = second
            .line(HeldMemoryHolder::Buffers)
            .hold_shared(EIGHT_MIB);
        assert_eq!(account(&first).shared_bytes, EIGHT_MIB);
        assert_eq!(account(&second).shared_bytes, EIGHT_MIB);
        assert_eq!(memory.report().total_bytes, EIGHT_MIB);
        // The part that brought the buffer in lets go of it. The buffer stays, and the last part
        // that keeps it still keeps it by reference.
        drop(kept_first);
        assert_eq!(
            account(&first),
            HeldAccount {
                own_bytes: 0,
                shared_bytes: 0,
                claimed_bytes: EIGHT_MIB,
            }
        );
        assert_eq!(
            account(&second),
            HeldAccount {
                own_bytes: 0,
                shared_bytes: EIGHT_MIB,
                claimed_bytes: 0,
            }
        );
        assert_eq!(memory.report().total_bytes, EIGHT_MIB);
        drop(kept_second);
        drop(buffer);
        assert_eq!(account(&first), HeldAccount::default());
        assert_eq!(account(&second), HeldAccount::default());
        assert_eq!(memory.report().total_bytes, 0);
    }

    #[test]
    fn what_a_part_alone_holds_is_its_own_however_it_is_held() {
        let memory = HeldMemory::new();
        let part = memory.open_account();
        let other = memory.open_account();
        let mut body = part.line(HeldMemoryHolder::Ingest).hold(100);
        let pool = part.line(HeldMemoryHolder::Sessions).hold_growing();
        assert_eq!(pool.raise_to(40), 40);
        let mut claim = part.claim(7);
        claim.resize(9);
        assert_eq!(
            account(&part),
            HeldAccount {
                own_bytes: 140,
                shared_bytes: 0,
                claimed_bytes: 9,
            }
        );
        assert_eq!(memory.report().total_bytes, 149);
        body.resize(60);
        let half = body.split_off(20);
        let copy = half.clone();
        assert_eq!(account(&part).own_bytes, 120);
        assert_eq!(account(&other), HeldAccount::default());
        drop((body, half, copy, pool, claim));
        assert_eq!(account(&part), HeldAccount::default());
        assert_eq!(memory.report().total_bytes, 0);
    }

    #[test]
    fn a_guard_that_joins_another_parts_guard_moves_its_bytes_there() {
        let memory = HeldMemory::new();
        let (from, into) = (memory.open_account(), memory.open_account());
        for hold in [HeldLine::hold, HeldLine::hold_shared] {
            let mut kept = hold(&into.line(HeldMemoryHolder::Deliveries), 10);
            let moved = hold(&from.line(HeldMemoryHolder::Deliveries), 32);
            let total = memory.report().total_bytes;
            kept.absorb(moved).expect("one line and one node");
            let (moved_from, moved_into) = (account(&from), account(&into));
            assert_eq!(moved_from, HeldAccount::default());
            assert_eq!(moved_into.own_bytes + moved_into.shared_bytes, 42);
            assert_eq!(line_bytes(&memory, HeldMemoryHolder::Deliveries), 42);
            assert_eq!(memory.report().total_bytes, total);
            drop(kept);
            assert_eq!(account(&into), HeldAccount::default());
        }
        let elsewhere = HeldMemory::new().open_account();
        let mut kept = into.line(HeldMemoryHolder::Deliveries).hold(10);
        let foreign = elsewhere.line(HeldMemoryHolder::Deliveries).hold(1);
        drop(
            kept.absorb(foreign)
                .expect_err("bytes of another node stay there"),
        );
        assert_eq!(account(&into).own_bytes, 10);
    }

    #[test]
    fn an_account_is_over_once_nothing_counts_in_it() {
        let memory = HeldMemory::new();
        let part = memory.open_account();
        assert!(part.is_sole_handle());
        let line = part.line(HeldMemoryHolder::State);
        assert!(!part.is_sole_handle(), "a line can still count in it");
        let held = line.hold(1);
        drop(line);
        assert!(!part.is_sole_handle(), "a guard still counts in it");
        drop(held);
        let claim = part.claim(1);
        assert!(!part.is_sole_handle(), "a claim still counts in it");
        drop(claim);
        assert!(part.is_sole_handle());
        assert_eq!(account(&part), HeldAccount::default());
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
