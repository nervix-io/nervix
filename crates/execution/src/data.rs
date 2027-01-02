//! The node's total of the memory its graphs hold, and its limit on that total: Data, the four
//! extras beyond it, and the order in which waiting work gets the memory that frees up.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The node's total, the requests that reserve in it, what each extra has taken beyond
//!   Data, the requests that wait for room, and the order they are served in.
//! - **Depends on.** The primitive boundary's atomics, lock, notification and clock, and the
//!   capacity waits an owner watches.
//! - **Must not know.** What a request's bytes hold, which work makes them, or which unit a
//!   quiesce holds.
//!
//! Data is a limit on the total. A request names its size and its [`DataKind`] and is granted
//! whole, or waits holding nothing; a request larger than everything its kind may ever use is
//! refused at once. Work this node has accepted may take the total past Data within the unused part
//! of its own extra. A batch arriving from another node, and what a source brings in, may take it
//! only up to Data.
//!
//! When memory frees up it goes to accepted work first, then to batches arriving from other nodes,
//! then to sources, and each kind's requests are served in the order they asked. A request of one
//! accepted kind whose extra has no room does not hold back another accepted kind: the extras do
//! not compete. While accepted work waits, nothing without an extra is served.
//!
//! There are no pools: one total, and extras that let some kinds of request past Data. A grant
//! that takes the total past Data records what lies above Data as taken from its kind's extra, and,
//! for work a quiesce holds, from the Quiesce Extra once its own extra is full. The reservation keeps
//! that record and gives exactly those bytes back to the same extras when it ends. Whenever space
//! frees and the extras' use adds up to more than the total holds above Data, such as when a batch
//! at rest is let go, the use leaks back into Data, the extra taken first first. Bytes that join the total
//! without a grant, such as a batch kept after the work that made it ended, count against Data and
//! against no extra: they hold back sources and arriving batches, and leave every extra's room to
//! the work that drains them.
//!
//! A request that fits within Data while nothing waits takes its bytes with one compare-and-swap on
//! the total. Everything else goes through one owner that keeps the extras' use and the waiting
//! requests under a lock. A release takes that lock only while something waits, or to give back
//! room it took above Data.
//!
//! A waiting request counts itself, and then reads the total by read-modify-write, before it checks
//! for room the last time; a release takes its bytes off the total by read-modify-write, and then
//! reads the count. So either the release sees the waiter and serves it, or the waiter's check sees
//! the release.

use std::{collections::VecDeque, pin::pin, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{
        Arc, Notify,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        blocking::Mutex,
    },
    time::Instant,
};
use ubyte::ByteUnit;

use crate::{AdmissionError, CapacityWaits, HeldMemory};

/// What a reservation against the node's total is for. The kind decides how far the reservation may
/// take the total, and when it is served while memory is short.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DataKind {
    /// Finishing work the node has accepted: decoding what it took in, routing, running programs,
    /// models and guests, and building the batches that move on. May use the Data Completion
    /// Extra.
    Completion,
    /// The bytes of a transfer between nodes and its bookkeeping, on either node: encoding a batch
    /// to send, the interconnect's relay frames and the acknowledgements that free a sender's
    /// memory. May use the Transfer Extra.
    Transfer,
    /// Sending to an external system. May use the Emitting Extra.
    Emitting,
    /// Work a quiesce does itself, such as keeping the input a paused ingestor holds. May use the
    /// Quiesce Extra.
    Quiesce,
    /// A batch arriving from another node. Within Data, served after accepted work.
    Arriving,
    /// New work: what a source brings in, such as an ingestor's read, an endpoint's request, a
    /// generator's output or a lookup's file. Within Data, served last.
    Source,
}

/// How many kinds of request there are.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "counts the variants of DataKind, one per kind of request"
    )
)]
const KINDS: usize = DataKind::ALL.len();

impl DataKind {
    /// Every kind, in the order a report lists them.
    pub const ALL: [Self; 6] = [
        Self::Completion,
        Self::Transfer,
        Self::Emitting,
        Self::Quiesce,
        Self::Arriving,
        Self::Source,
    ];

    /// The name a text rendering and a metric label give the kind.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completion => "completion",
            Self::Transfer => "transfer",
            Self::Emitting => "emitting",
            Self::Quiesce => "quiesce",
            Self::Arriving => "arriving",
            Self::Source => "source",
        }
    }

    /// The name of the limit a refusal of this kind names.
    pub(crate) const fn budget_name(self) -> &'static str {
        match self {
            Self::Completion => "data (completion)",
            Self::Transfer => "data (transfer)",
            Self::Emitting => "data (emitting)",
            Self::Quiesce => "data (quiesce)",
            Self::Arriving => "data (arriving)",
            Self::Source => "data (source)",
        }
    }

    /// The extra this kind may take the total past Data with, if any.
    pub const fn extra(self) -> Option<DataExtra> {
        match self {
            Self::Completion => Some(DataExtra::Completion),
            Self::Transfer => Some(DataExtra::Transfer),
            Self::Emitting => Some(DataExtra::Emitting),
            Self::Quiesce => Some(DataExtra::Quiesce),
            Self::Arriving | Self::Source => None,
        }
    }

    /// Whether this is work the node has accepted that a quiesce in progress may let into the
    /// Quiesce Extra once its own extra is full.
    const fn may_quiesce(self) -> bool {
        matches!(self, Self::Completion | Self::Transfer | Self::Emitting)
    }

    /// When the kind is served while memory is short.
    const fn order(self) -> ServiceOrder {
        match self {
            Self::Completion | Self::Transfer | Self::Emitting | Self::Quiesce => {
                ServiceOrder::Accepted
            }
            Self::Arriving => ServiceOrder::Arriving,
            Self::Source => ServiceOrder::Source,
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Completion => 0,
            Self::Transfer => 1,
            Self::Emitting => 2,
            Self::Quiesce => 3,
            Self::Arriving => 4,
            Self::Source => 5,
        }
    }
}

/// The three places in the order of service: a request is served only once no request of an
/// earlier place waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ServiceOrder {
    /// Work this node has accepted: each of its kinds is served in its own order, and the kinds do
    /// not hold each other back.
    Accepted,
    /// A batch arriving from another node.
    Arriving,
    /// What a source brings in.
    Source,
}

/// Room beyond Data for one kind of accepted work. Using one extra leaves the others' room whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataExtra {
    /// Lets accepted work finish.
    Completion,
    /// Covers transfer bytes on both nodes.
    Transfer,
    /// Supports sends to external systems.
    Emitting,
    /// Lets a quiesce drain behind its gates and keep what it holds.
    Quiesce,
}

/// How many extras there are.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "counts the variants of DataExtra, one per extra beyond Data"
    )
)]
const EXTRAS: usize = DataExtra::ALL.len();

impl DataExtra {
    /// Every extra, in the order a report lists them.
    pub const ALL: [Self; 4] = [
        Self::Completion,
        Self::Transfer,
        Self::Emitting,
        Self::Quiesce,
    ];

    /// The name a text rendering and a metric label give the extra.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completion => "completion",
            Self::Transfer => "transfer",
            Self::Emitting => "emitting",
            Self::Quiesce => "quiesce",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Completion => 0,
            Self::Transfer => 1,
            Self::Emitting => 2,
            Self::Quiesce => 3,
        }
    }
}

/// How much of the node's total its graphs may hold: Data, and the room each extra gives its kind
/// of accepted work beyond it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataLimits {
    pub data: ByteUnit,
    pub completion_extra: ByteUnit,
    pub transfer_extra: ByteUnit,
    pub emitting_extra: ByteUnit,
    pub quiesce_extra: ByteUnit,
}

impl DataLimits {
    /// The room `extra` gives beyond Data.
    pub fn extra(&self, extra: DataExtra) -> ByteUnit {
        match extra {
            DataExtra::Completion => self.completion_extra,
            DataExtra::Transfer => self.transfer_extra,
            DataExtra::Emitting => self.emitting_extra,
            DataExtra::Quiesce => self.quiesce_extra,
        }
    }

    /// Data and every extra together, the most the node's graphs can hold, or `None` when they do
    /// not add up to a byte count.
    pub fn total(&self) -> Option<ByteUnit> {
        let mut total = self.data.as_u64();
        for extra in DataExtra::ALL {
            total = total.checked_add(self.extra(extra).as_u64())?;
        }
        Some(ByteUnit::Byte(total))
    }

    /// The largest request of `kind` that could ever be granted, or `None` when the limits do not
    /// add up to a byte count: Data, and its own extra when it has one. The Quiesce Extra lets
    /// work a quiesce holds past its full extra; it never lets a larger request in.
    pub fn ceiling(&self, kind: DataKind) -> Option<u64> {
        let data = self.data.as_u64();
        match kind.extra() {
            Some(extra) => data.checked_add(self.extra(extra).as_u64()),
            None => Some(data),
        }
    }
}

/// What the node's total holds against its limit now, and what waits for room in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataSnapshot {
    pub limits: DataLimits,
    /// What the node's graphs hold now: the total of [`crate::HeldMemory`].
    pub total_bytes: u64,
    /// The part of the total above Data each extra stands for now, by [`DataExtra::ALL`].
    pub extras_used: [u64; EXTRAS],
    /// How many grants each extra let past Data since the node started, by [`DataExtra::ALL`].
    pub extra_grants: [u64; EXTRAS],
    /// How many requests of each kind wait for room now, by [`DataKind::ALL`].
    pub waiting: [u64; KINDS],
    /// How many requests of each kind were granted after waiting for room since the node started,
    /// by [`DataKind::ALL`].
    pub waits: [u64; KINDS],
    /// How long those requests waited in all, by [`DataKind::ALL`].
    pub waited: [Duration; KINDS],
    /// Requests granted since the node started, at once or after a wait.
    pub granted: u64,
    /// Requests refused since the node started because they could never fit.
    pub refused: u64,
}

impl DataSnapshot {
    /// Room of one kind when the snapshot was taken, after requests already in line.
    pub fn available_bytes(&self, kind: DataKind) -> u64 {
        if DataKind::ALL.into_iter().any(|ahead| {
            self.waiting_of(ahead) != 0 && (ahead == kind || ahead.order() < kind.order())
        }) {
            return 0;
        }
        let limit = self.limits.data.as_u64();
        let data_held = self.total_bytes.min(limit);
        let data = limit
            .checked_sub(data_held)
            .verified("the normal budget holds at most its limit");
        let extra = if let Some(extra) = kind.extra() {
            self.limits
                .extra(extra)
                .as_u64()
                .checked_sub(self.extra_used(extra))
                .verified("a Data extra is granted only within its configured size")
        } else {
            0
        };
        data.checked_add(extra)
            .verified("the executor validated Data and its extras")
    }

    /// The part of the total above Data that `extra` stands for now.
    pub fn extra_used(&self, extra: DataExtra) -> u64 {
        self.extras_used[extra.index()]
    }

    /// How many grants `extra` let past Data since the node started.
    pub fn extra_grants_of(&self, extra: DataExtra) -> u64 {
        self.extra_grants[extra.index()]
    }

    /// How many requests of `kind` wait for room now.
    pub fn waiting_of(&self, kind: DataKind) -> u64 {
        self.waiting[kind.index()]
    }

    /// How many requests of `kind` were granted after waiting for room since the node started.
    pub fn waits_of(&self, kind: DataKind) -> u64 {
        self.waits[kind.index()]
    }

    /// How long the requests of `kind` granted after a wait waited in all.
    pub fn waited_of(&self, kind: DataKind) -> Duration {
        self.waited[kind.index()]
    }
}

/// The work one quiesce may hold on this node, such as one unit of a graph node, and whether a
/// quiesce holds it now.
///
/// While a scope is engaged, the accepted work of the units it stands for may take the total past
/// Data and its own full extra into the Quiesce Extra, so a pause completes on a node whose Data is
/// stalled. The first engagement serves the waiting requests it lets through. A scope that belongs
/// to no executor, such as a test's, lets nothing through. Cloning shares one scope.
#[derive(Debug, Clone)]
pub struct QuiesceScope {
    inner: Arc<ScopeState>,
}

#[derive(Debug)]
struct ScopeState {
    /// How many quiesces hold the scope now.
    engaged: AtomicUsize,
    /// Wakes waiters whenever [`Self::engaged`] crosses between zero and non-zero.
    changed: Notify,
    /// The node's held memory, whose waiting requests an engagement serves.
    memory: Option<HeldMemory>,
}

impl QuiesceScope {
    /// A scope of no executor: engaging it lets nothing through.
    pub fn detached() -> Self {
        Self::with(None)
    }

    pub(crate) fn of(memory: HeldMemory) -> Self {
        Self::with(Some(memory))
    }

    fn with(memory: Option<HeldMemory>) -> Self {
        Self {
            inner: Arc::new(ScopeState {
                engaged: AtomicUsize::new(0),
                changed: Notify::new(),
                memory,
            }),
        }
    }

    /// Whether a quiesce holds the scope now.
    pub fn is_engaged(&self) -> bool {
        self.inner.engaged.load(Ordering::Acquire) > 0
    }

    /// Whether `self` and `other` are one scope.
    pub fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// The node's held memory the scope belongs to, or `None` for a scope of no executor.
    pub(crate) fn memory(&self) -> Option<&HeldMemory> {
        self.inner.memory.as_ref()
    }

    /// Whether the scope belongs to the node whose held memory is `memory`.
    pub(crate) fn belongs_to(&self, memory: &HeldMemory) -> bool {
        let Some(own) = self.memory() else {
            return false;
        };
        own.is(memory)
    }

    /// Hold the scope for one quiesce until the returned engagement is dropped. The first
    /// engagement serves the waiting requests the scope now lets through.
    pub fn engage(&self) -> QuiesceEngagement {
        if self.inner.mark_engaged() {
            if let Some(memory) = &self.inner.memory {
                memory.total().scope_engaged();
            }
            self.inner.changed.notify_waiters();
        }
        QuiesceEngagement {
            scope: self.clone(),
        }
    }

    /// Resolves once [`Self::is_engaged`] differs from `was_engaged`, or immediately when it
    /// already does. Registers before reading so no transition is missed.
    pub async fn wait_engaged_change(&self, was_engaged: bool) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = self.inner.changed.notified();
            if self.is_engaged() != was_engaged {
                return;
            }
            changed.await;
        }
    }
}

impl ScopeState {
    /// Count one more quiesce holding the scope; whether it is the first.
    fn mark_engaged(&self) -> bool {
        self.engaged.fetch_add(1, Ordering::AcqRel) == 0
    }
}

/// One quiesce's hold of a [`QuiesceScope`], until it is dropped.
#[derive(Debug)]
pub struct QuiesceEngagement {
    scope: QuiesceScope,
}

impl Drop for QuiesceEngagement {
    fn drop(&mut self) {
        // Each engagement added one to the count when it was handed out and takes back only that
        // one, so the count never passes zero.
        if self.scope.inner.engaged.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.scope.inner.changed.notify_waiters();
        }
    }
}

/// The part of a grant above Data, by the extra it was counted against: the request's own, and the
/// Quiesce Extra for work a quiesce held once its own extra was full. A reservation keeps it, and
/// gives it back to the same extras.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DataAbove {
    own: u64,
    quiesce: u64,
}

impl DataAbove {
    /// Whether none of the grant lies above Data.
    pub(crate) fn is_within_data(self) -> bool {
        self.own == 0 && self.quiesce == 0
    }

    /// Move up to `bytes` of this part above Data into a part of its own, the own extra's first,
    /// leaving the rest here.
    pub(crate) fn split_off(&mut self, bytes: u64) -> Self {
        let own = bytes.min(self.own);
        let quiesce = bytes
            .checked_sub(own)
            .verified("own is at most the bytes asked for")
            .min(self.quiesce);
        self.own = self
            .own
            .checked_sub(own)
            .verified("the moved part is at most what this part held");
        self.quiesce = self
            .quiesce
            .checked_sub(quiesce)
            .verified("the moved part is at most what this part held");
        Self { own, quiesce }
    }

    /// Take over `other`'s part above Data, of a request of the same kind.
    pub(crate) fn absorb(&mut self, other: Self) {
        self.own = self
            .own
            .checked_add(other.own)
            .assured("both parts lie within the node's total, which fits u64");
        self.quiesce = self
            .quiesce
            .checked_add(other.quiesce)
            .assured("both parts lie within the node's total, which fits u64");
    }

    /// The part to give back with `released` bytes of a reservation that narrows: the part above
    /// Data goes first, the Quiesce Extra's before the own extra's.
    pub(crate) fn released_by(&mut self, released: u64) -> Self {
        let quiesce = released.min(self.quiesce);
        let own = released
            .checked_sub(quiesce)
            .verified("the quiesce part is at most what is released")
            .min(self.own);
        self.quiesce = self
            .quiesce
            .checked_sub(quiesce)
            .verified("the released part is at most what this part held");
        self.own = self
            .own
            .checked_sub(own)
            .verified("the released part is at most what this part held");
        Self { own, quiesce }
    }
}

/// What a request asks for: its kind and the quiesce scope of the executor it came through.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DataRequest<'a> {
    pub(crate) kind: DataKind,
    pub(crate) quiesce: Option<&'a QuiesceScope>,
    /// A receive window may remain open until another node sends. It leaves this many
    /// bytes of its extra available for a response this node may need to send first.
    pub(crate) receive_headroom: Option<u64>,
}

impl DataRequest<'_> {
    /// Whether a quiesce holds the request's work now, so it may go on into the Quiesce Extra once
    /// its own extra is full.
    fn quiesced(&self) -> bool {
        self.kind.may_quiesce() && self.quiesce.is_some_and(QuiesceScope::is_engaged)
    }
}

/// The node's total of the memory its graphs hold, and the admission that limits it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a reservation the lock-free compare-and-swap cannot grant, a release that finds \
                  requests waiting and an engagement that lets them through decide under the \
                  node's admission lock",
        key = "one node's total",
        bound = "one synchronous decision over the waiting lines, with at most one waiter's lock \
                 inside it for each grant it hands, and no guard held across an await"
    )
)]
#[derive(Debug)]
pub(crate) struct NodeTotal {
    fence: Fence,
    /// Present on a node's executor. A held memory a test builds only to count what its holders
    /// hold has none, and grants whatever is asked of it.
    admission: Option<Admission>,
}

/// Where a release and a request that waits for room meet: the total, and how many requests wait.
///
/// A release takes its bytes off the total by read-modify-write and then reads the count; a
/// request counts itself by read-modify-write and then reads the total by read-modify-write. The
/// read-modify-writes of each location are totally ordered, so either the release reads the count
/// with the request in it and serves it, or the request reads the total without the released
/// bytes. A quiesce engagement reads the count the same way after it marks its scope engaged.
#[derive(Debug, Default)]
struct Fence {
    total: AtomicU64,
    /// How many requests wait now.
    waiting: AtomicUsize,
}

impl Fence {
    /// Take `bytes` off the total; whether a request waits, which the caller then serves.
    fn release(&self, bytes: u64) -> bool {
        self.total.fetch_sub(bytes, Ordering::AcqRel);
        self.waiting.load(Ordering::Acquire) > 0
    }

    /// Count one more waiting request, and read the total after the count: every release ordered
    /// before the count is in what it reads, and every release ordered after sees the count.
    fn count_waiting(&self) -> u64 {
        self.waiting.fetch_add(1, Ordering::AcqRel);
        self.total.fetch_add(0, Ordering::AcqRel)
    }

    /// A request stopped waiting: it was granted, or it gave up its place.
    fn waiting_ended(&self) {
        self.waiting.fetch_sub(1, Ordering::AcqRel);
    }

    /// Whether a request waits, read by read-modify-write after a quiesce engaged its scope: a
    /// request counted after this read reads the engagement in its own check.
    fn waiting_after_engagement(&self) -> bool {
        self.waiting.fetch_add(0, Ordering::AcqRel) > 0
    }

    /// Whether a request waits now, for a request that may not overtake it.
    fn anything_waits(&self) -> bool {
        self.waiting.load(Ordering::Acquire) > 0
    }
}

/// The limit on one node's total, the extras' use and the requests that wait.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "serving the waiting lines hands each grant to its request under that request's \
                  own lock, inside the admission lock",
        key = "one node's total",
        bound = "one waiter's lock for each grant handed, taken inside the admission lock and \
                 released before the next"
    )
)]
#[derive(Debug)]
struct Admission {
    limits: DataLimits,
    state: Mutex<AdmissionState>,
    granted: AtomicU64,
    refused: AtomicU64,
}

/// What the admission keeps under its lock.
#[derive(Debug, Default)]
struct AdmissionState {
    /// The part of the total above Data each extra stands for, by [`DataExtra::index`].
    used: [u64; EXTRAS],
    /// What each extra gave up to a fall of the total while reservations that took it still live:
    /// those reservations give it back from here first. An extra's use and what it gave up together
    /// are what its live reservations took above Data.
    shrunk: [u64; EXTRAS],
    /// The extras whose use is above zero, in the order their use began; the first shrinks first.
    /// It holds each extra at most once, so a scan of it is bounded by the four extras.
    taken: VecDeque<DataExtra>,
    /// How many grants each extra let past Data, by [`DataExtra::index`].
    extra_grants: [u64; EXTRAS],
    /// The requests that wait, one line for each kind, by [`DataKind::index`], each in the order
    /// they asked.
    lines: [VecDeque<Arc<Waiter>>; KINDS],
    /// Windows wait behind already admitted transfer work that can free them.
    receive_windows: VecDeque<Arc<Waiter>>,
    next_ticket: u64,
    waits: [u64; KINDS],
    waited: [Duration; KINDS],
}

/// One request that waits for room.
#[derive(Debug)]
struct Waiter {
    ticket: u64,
    bytes: u64,
    kind: DataKind,
    quiesce: Option<QuiesceScope>,
    receive_headroom: Option<u64>,
    /// Where the request stands. The admission moves it from waiting to granted under its own lock,
    /// and takes this one inside it.
    state: Mutex<WaiterState>,
    granted: Notify,
    since: Instant,
}

/// Where one waiting request stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterState {
    /// In its line.
    Waiting,
    /// Granted, with its part above Data, and not yet taken by its request.
    Granted(DataAbove),
    /// Taken by its request, or given back once the request was dropped.
    Done,
}

impl NodeTotal {
    /// A total with no limit, which grants whatever is asked of it.
    pub(crate) fn unlimited() -> Self {
        Self {
            fence: Fence::default(),
            admission: None,
        }
    }

    /// A total limited by `limits`.
    pub(crate) fn limited(limits: DataLimits) -> Self {
        Self {
            fence: Fence::default(),
            admission: Some(Admission {
                limits,
                state: Mutex::new(AdmissionState::default()),
                granted: AtomicU64::new(0),
                refused: AtomicU64::new(0),
            }),
        }
    }

    /// What the node's graphs hold now.
    pub(crate) fn bytes(&self) -> u64 {
        self.fence.total.load(Ordering::Acquire)
    }

    /// Move the total from counting `from` bytes of one holder to `to`: a holder's bytes, or a
    /// shared buffer's, which join the total without a grant. A fall serves what waits.
    ///
    /// The total is the sum of what live guards and reservations hold, each of which added what it
    /// takes back, so a fall never passes zero. Bytes a node holds in memory never reach
    /// `u64::MAX`.
    pub(crate) fn shift(&self, from: u64, to: u64) {
        if let Some(added) = to.checked_sub(from) {
            if added != 0 {
                self.fence.total.fetch_add(added, Ordering::AcqRel);
            }
        } else if let Some(removed) = from.checked_sub(to) {
            self.remove(removed);
        }
    }

    /// Take `bytes` off the total and serve what waits for them.
    fn remove(&self, bytes: u64) {
        let waiting = self.fence.release(bytes);
        if waiting && let Some(admission) = &self.admission {
            let mut state = admission.state.lock();
            admission.serve(&mut state, &self.fence);
        }
    }

    /// The limits of the total, or `None` on a total with no limit.
    pub(crate) fn limits(&self) -> Option<DataLimits> {
        let admission = self.admission.as_ref()?;
        Some(admission.limits)
    }

    /// What the total holds against its limit now, or `None` on a total with no limit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "reports what the node's total holds against Data, for metrics and DESCRIBE"
        )
    )]
    pub(crate) fn snapshot(&self) -> Option<DataSnapshot> {
        let admission = self.admission.as_ref()?;
        Some(admission.snapshot(&self.fence))
    }

    /// Grant `bytes` for `request` now, or refuse: as larger than its kind may ever hold, or as
    /// without room now. A request refused for room takes no place in line.
    pub(crate) fn try_take(
        &self,
        bytes: u64,
        request: DataRequest<'_>,
    ) -> Result<DataAbove, Report<AdmissionError>> {
        let Some(admission) = &self.admission else {
            self.fence.total.fetch_add(bytes, Ordering::AcqRel);
            return Ok(DataAbove::default());
        };
        admission.check_size(bytes, request.kind)?;
        if bytes == 0 {
            return Ok(DataAbove::default());
        }
        if admission.take_within_data(&self.fence, bytes) {
            admission.granted.fetch_add(1, Ordering::AcqRel);
            return Ok(DataAbove::default());
        }
        let mut state = admission.state.lock();
        match admission.grant_now(&mut state, &self.fence, bytes, request) {
            Some(above) => {
                admission.granted.fetch_add(1, Ordering::AcqRel);
                Ok(above)
            }
            None => Err(Report::new(AdmissionError::BudgetExhausted {
                class: request.kind.budget_name(),
                requested: bytes,
            })),
        }
    }

    /// Grant `bytes` for `request`, waiting for room in its turn while it holds nothing. Dropping
    /// the future gives up its place in line, and any grant it had not taken yet. A wait tells
    /// `waits`, when the caller has one, for as long as it lasts.
    pub(crate) async fn take(
        &self,
        bytes: u64,
        request: DataRequest<'_>,
        waits: Option<&CapacityWaits>,
    ) -> Result<DataAbove, Report<AdmissionError>> {
        let Some(admission) = &self.admission else {
            self.fence.total.fetch_add(bytes, Ordering::AcqRel);
            return Ok(DataAbove::default());
        };
        admission.check_size(bytes, request.kind)?;
        if bytes == 0 {
            return Ok(DataAbove::default());
        }
        if admission.take_within_data(&self.fence, bytes) {
            admission.granted.fetch_add(1, Ordering::AcqRel);
            return Ok(DataAbove::default());
        }
        let waiter = {
            let mut state = admission.state.lock();
            if let Some(above) = admission.grant_now(&mut state, &self.fence, bytes, request) {
                admission.granted.fetch_add(1, Ordering::AcqRel);
                return Ok(above);
            }
            admission.enqueue(&mut state, &self.fence, bytes, request)
        };
        let place = Place {
            total: self,
            admission,
            waiter,
        };
        // Only a request that waits builds its wait, and on the heap: every reservation of the
        // node's total is a future of this function, so a wait kept inline would grow each of them,
        // and every future that awaits one, by its size.
        Ok(Box::pin(place.waited(waits)).await)
    }

    /// Give back a reservation of `bytes` of `kind`, whose part above Data is `above`, and serve
    /// what waits for the room.
    pub(crate) fn give_back(&self, bytes: u64, kind: DataKind, above: DataAbove) {
        if bytes == 0 {
            return;
        }
        let Some(admission) = &self.admission else {
            self.fence.release(bytes);
            return;
        };
        if above.is_within_data() {
            self.remove(bytes);
            return;
        }
        let mut state = admission.state.lock();
        state.give_back(kind, above);
        self.fence.release(bytes);
        admission.serve(&mut state, &self.fence);
    }

    /// A quiesce scope became engaged: serve the waiting requests it now lets through.
    fn scope_engaged(&self) {
        let Some(admission) = &self.admission else {
            return;
        };
        if !self.fence.waiting_after_engagement() {
            return;
        }
        let mut state = admission.state.lock();
        admission.serve(&mut state, &self.fence);
    }
}

/// A waiting request's place in line. It gives back its place, or its grant if the admission made
/// one its request did not take, when the request is dropped.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a waiting request takes its own grant, or gives back its place or its grant \
                  when it is dropped",
        key = "one waiting request",
        bound = "one transition of its waiter's state, taken alone or inside the admission lock, \
                 and never held across an await"
    )
)]
struct Place<'a> {
    total: &'a NodeTotal,
    admission: &'a Admission,
    waiter: Arc<Waiter>,
}

impl Place<'_> {
    /// Wait for the grant, telling `waits`, when the request has one, for as long as it lasts.
    async fn waited(self, waits: Option<&CapacityWaits>) -> DataAbove {
        let granted = self.granted();
        match waits {
            Some(waits) => waits.report(granted).await,
            None => granted.await,
        }
    }

    /// Wait until the admission grants the request, and take the grant.
    async fn granted(self) -> DataAbove {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Register for the grant's notification before reading where the request stands, so a
            // grant made in between still wakes it.
            let mut notified = pin!(self.waiter.granted.notified());
            notified.as_mut().enable();
            if let Some(above) = self.take_grant() {
                return above;
            }
            notified.await;
        }
    }

    /// Take the grant, if the admission made it.
    fn take_grant(&self) -> Option<DataAbove> {
        let mut state = self.waiter.state.lock();
        let WaiterState::Granted(above) = *state else {
            return None;
        };
        *state = WaiterState::Done;
        Some(above)
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        if *self.waiter.state.lock() == WaiterState::Done {
            return;
        }
        let mut state = self.admission.state.lock();
        let mut waiter = self.waiter.state.lock();
        match *waiter {
            WaiterState::Waiting => {
                *waiter = WaiterState::Done;
                drop(waiter);
                state.withdraw(&self.waiter);
                self.total.fence.waiting_ended();
                // A head that gave up its place may have held back the requests behind it.
                self.admission.serve(&mut state, &self.total.fence);
            }
            WaiterState::Granted(above) => {
                // Granted but never taken: the grant goes back, and what waits may use it.
                *waiter = WaiterState::Done;
                drop(waiter);
                state.give_back(self.waiter.kind, above);
                self.total.fence.release(self.waiter.bytes);
                self.admission.serve(&mut state, &self.total.fence);
            }
            WaiterState::Done => {}
        }
    }
}

/// The part of `total` above `data`, none when it is within.
fn above_data(total: u64, data: u64) -> u64 {
    let Some(above) = total.checked_sub(data) else {
        return 0;
    };
    above
}

impl Admission {
    fn data(&self) -> u64 {
        self.limits.data.as_u64()
    }

    fn extra(&self, extra: DataExtra) -> u64 {
        self.limits.extra(extra).as_u64()
    }

    /// Refuse a request no wait could grant: one larger than everything its kind may ever hold.
    fn check_size(&self, bytes: u64, kind: DataKind) -> Result<(), Report<AdmissionError>> {
        let capacity = self
            .limits
            .ceiling(kind)
            .assured("an executor's limits were validated to add up to a byte count");
        if bytes > capacity {
            self.refused.fetch_add(1, Ordering::AcqRel);
            return Err(Report::new(AdmissionError::ExceedsBudget {
                class: kind.budget_name(),
                requested: bytes,
                capacity,
            }));
        }
        Ok(())
    }

    /// Take `bytes` within Data without the lock, when nothing waits and they fit.
    fn take_within_data(&self, fence: &Fence, bytes: u64) -> bool {
        if fence.anything_waits() {
            return false;
        }
        let total = &fence.total;
        let data = self.data();
        let mut current = total.load(Ordering::Acquire);
        loop {
            let Some(after) = current.checked_add(bytes) else {
                return false;
            };
            if after > data {
                return false;
            }
            match total.compare_exchange_weak(current, after, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return true,
                Err(now) => current = now,
            }
        }
    }

    /// Grant `bytes` for `request` now, under the lock, if nothing that comes first waits and its
    /// limit has room: no request of its own kind, and none of an earlier place in the order.
    fn grant_now(
        &self,
        state: &mut AdmissionState,
        fence: &Fence,
        bytes: u64,
        request: DataRequest<'_>,
    ) -> Option<DataAbove> {
        let waits_ahead = match request.receive_headroom {
            Some(_) => {
                !state.lines[DataKind::Transfer.index()].is_empty()
                    || !state.receive_windows.is_empty()
            }
            None => state.waits_ahead_of(request.kind),
        };
        if waits_ahead {
            return None;
        }
        self.admit(state, fence, bytes, request)
    }

    /// Put `request` in its line, and serve again now that it is counted: a release that took its
    /// bytes off the total before the request counted itself saw nothing waiting and served
    /// nothing.
    fn enqueue(
        &self,
        state: &mut AdmissionState,
        fence: &Fence,
        bytes: u64,
        request: DataRequest<'_>,
    ) -> Arc<Waiter> {
        let ticket = state.next_ticket;
        state.next_ticket = ticket
            .checked_add(1)
            .assured("a node does not ask for room 2^64 times");
        let waiter = Arc::new(Waiter {
            ticket,
            bytes,
            kind: request.kind,
            quiesce: request.quiesce.cloned(),
            receive_headroom: request.receive_headroom,
            state: Mutex::new(WaiterState::Waiting),
            granted: Notify::new(),
            since: Instant::now(),
        });
        state.line_mut(&waiter).push_back(Arc::clone(&waiter));
        // Every release ordered before the count is in the total the serving below reads, and
        // every release ordered after it sees this request waiting and serves it.
        fence.count_waiting();
        self.serve(state, fence);
        waiter
    }

    /// Take `bytes` for `request` if its limit has room for them now, and count the part above
    /// Data against its extras. The caller holds the lock.
    fn admit(
        &self,
        state: &mut AdmissionState,
        fence: &Fence,
        bytes: u64,
        request: DataRequest<'_>,
    ) -> Option<DataAbove> {
        let total = &fence.total;
        let data = self.data();
        let mut current = total.load(Ordering::Acquire);
        loop {
            state.reconcile(above_data(current, data));
            let after = current.checked_add(bytes)?;
            let above = above_data(after, data)
                .checked_sub(above_data(current, data))
                .assured("the total after the grant is at least the total before it");
            let grant = match above {
                0 => DataAbove::default(),
                above => self.room(state, request, above)?,
            };
            match total.compare_exchange(current, after, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    state.take(request.kind, grant);
                    return Some(grant);
                }
                Err(now) => current = now,
            }
        }
    }

    /// How `above` bytes past Data would be counted for `request`, if its extras have room for
    /// them: its own extra first, then the Quiesce Extra while a quiesce holds its work.
    fn room(
        &self,
        state: &AdmissionState,
        request: DataRequest<'_>,
        above: u64,
    ) -> Option<DataAbove> {
        let own = request.kind.extra()?;
        let own_room = self.room_of(state, own);
        let own_room = match request.receive_headroom {
            Some(headroom) => own_room.checked_sub(headroom)?,
            None => own_room,
        };
        if above <= own_room {
            return Some(DataAbove {
                own: above,
                quiesce: 0,
            });
        }
        if !request.quiesced() {
            return None;
        }
        let quiesce = above
            .checked_sub(own_room)
            .verified("the part beyond the own extra's room is positive here");
        if quiesce > self.room_of(state, DataExtra::Quiesce) {
            return None;
        }
        Some(DataAbove {
            own: own_room,
            quiesce,
        })
    }

    /// What `extra` has left beyond its use.
    fn room_of(&self, state: &AdmissionState, extra: DataExtra) -> u64 {
        self.extra(extra)
            .checked_sub(state.used[extra.index()])
            .assured("an extra's use grows only by grants within its room")
    }

    /// Grant every waiting request the total has room for, in the order of service.
    fn serve(&self, state: &mut AdmissionState, fence: &Fence) {
        loop {
            if self.serve_accepted(state, fence) {
                continue;
            }
            // Opening a receive leaves room for outgoing chunks. Other accepted kinds waiting
            // on their own extras can still be waiting after a receive opens.
            if state.lines[DataKind::Transfer.index()].is_empty()
                && let Some(window) = state.receive_windows.front().cloned()
                && self.serve_waiter(state, fence, window)
            {
                continue;
            }
            if state.accepted_waiting() {
                // Accepted work still waits, so nothing without an extra is served.
                return;
            }
            if self.serve_head(state, fence, DataKind::Arriving) {
                continue;
            }
            if !state.lines[DataKind::Arriving.index()].is_empty() {
                return;
            }
            if self.serve_head(state, fence, DataKind::Source) {
                continue;
            }
            return;
        }
    }

    /// Grant the earliest head of the accepted kinds' lines that has room: a head whose extra has
    /// no room does not hold back another kind's. Whether one was granted.
    fn serve_accepted(&self, state: &mut AdmissionState, fence: &Fence) -> bool {
        let mut heads = Vec::with_capacity(EXTRAS);
        for kind in DataKind::ALL {
            if kind.order() != ServiceOrder::Accepted {
                continue;
            }
            if let Some(head) = state.lines[kind.index()].front() {
                heads.push(Head {
                    ticket: head.ticket,
                    kind,
                });
            }
        }
        heads.sort_unstable_by_key(|head| head.ticket);
        for head in heads {
            if self.serve_head(state, fence, head.kind) {
                return true;
            }
        }
        false
    }

    /// Grant the head of `kind`'s line if the total has room for it. Whether it was granted.
    fn serve_head(&self, state: &mut AdmissionState, fence: &Fence, kind: DataKind) -> bool {
        let Some(head) = state.lines[kind.index()].front().cloned() else {
            return false;
        };
        self.serve_waiter(state, fence, head)
    }

    fn serve_waiter(&self, state: &mut AdmissionState, fence: &Fence, head: Arc<Waiter>) -> bool {
        let request = DataRequest {
            kind: head.kind,
            quiesce: head.quiesce.as_ref(),
            receive_headroom: head.receive_headroom,
        };
        let Some(above) = self.admit(state, fence, head.bytes, request) else {
            return false;
        };
        state.line_mut(&head).pop_front();
        fence.waiting_ended();
        self.granted.fetch_add(1, Ordering::AcqRel);
        state.record_wait(head.kind, head.since.elapsed());
        *head.state.lock() = WaiterState::Granted(above);
        head.granted.notify_one();
        true
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "reports what the node's total holds against Data, for metrics and DESCRIBE"
        )
    )]
    fn snapshot(&self, fence: &Fence) -> DataSnapshot {
        let mut state = self.state.lock();
        let total_bytes = fence.total.load(Ordering::Acquire);
        state.reconcile(above_data(total_bytes, self.data()));
        let mut waiting = [0_u64; KINDS];
        for kind in DataKind::ALL {
            let count = if kind == DataKind::Transfer {
                state.lines[kind.index()]
                    .len()
                    .checked_add(state.receive_windows.len())
                    .assured("all waiting transfers fit in memory")
            } else {
                state.lines[kind.index()].len()
            };
            waiting[kind.index()] =
                u64::try_from(count).assured("a line holds fewer than u64::MAX requests");
        }
        DataSnapshot {
            limits: self.limits,
            total_bytes,
            extras_used: state.used,
            extra_grants: state.extra_grants,
            waiting,
            waits: state.waits,
            waited: state.waited,
            granted: self.granted.load(Ordering::Acquire),
            refused: self.refused.load(Ordering::Acquire),
        }
    }
}

/// The head of one accepted kind's line, by when it asked.
struct Head {
    ticket: u64,
    kind: DataKind,
}

impl AdmissionState {
    /// Whether a request of `kind` must wait behind requests already in line: one of its own kind,
    /// since each kind is served in order, or any of an earlier place in the order of service.
    fn waits_ahead_of(&self, kind: DataKind) -> bool {
        if !self.lines[kind.index()].is_empty() {
            return true;
        }
        for other in DataKind::ALL {
            if other.order() < kind.order() && !self.lines[other.index()].is_empty() {
                return true;
            }
        }
        false
    }

    /// Whether any accepted work waits.
    fn accepted_waiting(&self) -> bool {
        for kind in DataKind::ALL {
            if kind.order() == ServiceOrder::Accepted && !self.lines[kind.index()].is_empty() {
                return true;
            }
        }
        false
    }

    /// Shrink the extras' use to at most `above`, the part of the total above Data now, the use
    /// of the extra taken first first.
    fn reconcile(&mut self, above: u64) {
        let mut used = 0_u64;
        for extra in DataExtra::ALL {
            used = used
                .checked_add(self.used[extra.index()])
                .assured("the extras' use lies within the node's total, which fits u64");
        }
        while used > above {
            let Some(first) = self.taken.front().copied() else {
                break;
            };
            let excess = used
                .checked_sub(above)
                .verified("the loop runs only while the use exceeds the part above Data");
            let index = first.index();
            let shrink = excess.min(self.used[index]);
            self.used[index] = self.used[index]
                .checked_sub(shrink)
                .verified("an extra shrinks by at most its own use");
            self.shrunk[index] = self.shrunk[index]
                .checked_add(shrink)
                .assured("what an extra gave up lies within the node's total, which fits u64");
            used = used
                .checked_sub(shrink)
                .verified("the use shrinks by what one extra gave up");
            if self.used[index] == 0 {
                self.taken.pop_front();
            }
        }
    }

    /// Count a grant of `kind` whose part above Data is `above` against its extras.
    fn take(&mut self, kind: DataKind, above: DataAbove) {
        if above.own > 0
            && let Some(own) = kind.extra()
        {
            self.add(own, above.own);
        }
        if above.quiesce > 0 {
            self.add(DataExtra::Quiesce, above.quiesce);
        }
    }

    fn add(&mut self, extra: DataExtra, bytes: u64) {
        let index = extra.index();
        self.extra_grants[index] = self.extra_grants[index]
            .checked_add(1)
            .assured("a node does not grant 2^64 requests");
        if self.used[index] == 0 {
            self.taken.push_back(extra);
        }
        self.used[index] = self.used[index]
            .checked_add(bytes)
            .assured("an extra's use lies within the node's total, which fits u64");
    }

    /// Give back the part above Data a reservation of `kind` took, to the extras it took it from.
    fn give_back(&mut self, kind: DataKind, above: DataAbove) {
        if above.own > 0
            && let Some(own) = kind.extra()
        {
            self.give_back_to(own, above.own);
        }
        if above.quiesce > 0 {
            self.give_back_to(DataExtra::Quiesce, above.quiesce);
        }
    }

    /// Give `bytes` back to `extra`: first from what it gave up to a fall of the total while the
    /// reservation lived, then from its use.
    fn give_back_to(&mut self, extra: DataExtra, bytes: u64) {
        let index = extra.index();
        let from_shrunk = bytes.min(self.shrunk[index]);
        self.shrunk[index] = self.shrunk[index]
            .checked_sub(from_shrunk)
            .verified("the part from what the extra gave up is at most what it gave up");
        let from_use = bytes
            .checked_sub(from_shrunk)
            .verified("the part from what the extra gave up is at most the bytes given back");
        if from_use == 0 {
            return;
        }
        self.used[index] = self.used[index].checked_sub(from_use).assured(
            "an extra's use and what it gave up together are what its live reservations took \
             above Data, and this reservation took these bytes",
        );
        if self.used[index] == 0 {
            self.taken.retain(|taken| *taken != extra);
        }
    }

    /// Take `waiter` out of its line, if it is still there.
    fn withdraw(&mut self, waiter: &Waiter) {
        let line = self.line_mut(waiter);
        // A line is in the order its requests asked, so tickets rise along it.
        if let Ok(position) = line.binary_search_by_key(&waiter.ticket, |queued| queued.ticket) {
            line.remove(position);
        }
    }

    fn line_mut(&mut self, waiter: &Waiter) -> &mut VecDeque<Arc<Waiter>> {
        if waiter.receive_headroom.is_some() {
            &mut self.receive_windows
        } else {
            &mut self.lines[waiter.kind.index()]
        }
    }

    fn record_wait(&mut self, kind: DataKind, waited: Duration) {
        let index = kind.index();
        self.waits[index] = self.waits[index]
            .checked_add(1)
            .assured("a node does not grant 2^64 requests");
        self.waited[index] = self.waited[index]
            .checked_add(waited)
            .assured("the time requests waited fits a Duration");
    }
}

// The owner tests build executors outside any model, so a Loom build, which runs only its models,
// and a Shuttle build, whose checks live with the executor's other checks, leave them out.
#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
#[path = "data_tests.rs"]
mod tests;

/// The waiting protocol's interleavings, explored by Shuttle over the executor that admits every
/// reservation: a request that waits for room is served by any release, hold's end or engagement
/// that makes room for it, whenever that happens relative to its wait, and a request given up
/// while it is being served gives back everything it was granted.
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_checks {
    use std::{future::Future, num::NonZeroUsize, task::Poll};

    use meticulous::ResultExt as _;
    use nervix_model_harness::shuttle::check_random_and_pct;
    use nervix_models::HeldMemoryHolder;
    use ubyte::ByteUnit;

    use crate::{
        CpuPermitCounts, DataExtra, DataKind, DataLimits, ExecutionConfig, Executor, MemoryBudgets,
        OperationLimits,
    };

    const DATA: u64 = 64 * 1024;
    const EXTRA: u64 = 8 * 1024;

    fn executor() -> Executor {
        let extra = ByteUnit::Byte(EXTRA);
        Executor::new(ExecutionConfig {
            permits: CpuPermitCounts {
                data_path: NonZeroUsize::MIN,
                password: NonZeroUsize::MIN,
                control: NonZeroUsize::MIN,
            },
            connector_blocking_permits: Some(NonZeroUsize::MIN),
            budgets: MemoryBudgets::default(),
            data: DataLimits {
                data: ByteUnit::Byte(DATA),
                completion_extra: extra,
                transfer_extra: extra,
                emitting_extra: extra,
                quiesce_extra: extra,
            },
            limits: OperationLimits {
                relay_encoded_bytes: ByteUnit::Kibibyte(1),
                relay_decoded_bytes: ByteUnit::Kibibyte(1),
                relay_scratch_bytes: ByteUnit::Kibibyte(1),
                ..OperationLimits::default()
            },
        })
        .assured("Data holds a pair of the small relay operations")
    }

    /// Every request was served or gave up its place, and every grant was given back.
    fn assert_settled(executor: &Executor) {
        let snapshot = executor.data_memory();
        assert_eq!(snapshot.total_bytes, 0, "every grant was given back");
        for kind in DataKind::ALL {
            assert_eq!(
                snapshot.waiting_of(kind),
                0,
                "a {kind:?} request was left waiting"
            );
        }
        for extra in DataExtra::ALL {
            assert_eq!(
                snapshot.extra_used(extra),
                0,
                "the {extra:?} extra kept a use"
            );
        }
    }

    fn a_release_serves_the_request_waiting_for_it() {
        shuttle::future::block_on(async {
            let executor = executor();
            let reserved = executor
                .try_reserve(DataKind::Source, DATA)
                .assured("an empty node has room for Data");
            let release = nervix_primitives::task::spawn(async move { drop(reserved) });
            let granted = executor
                .reserve(DataKind::Source, 100)
                .await
                .assured("a read within Data is never refused");
            release.await.assured("ending a reservation never panics");
            drop(granted);

            // Bytes that joined the total without a grant free room the same way when they go.
            let held = executor
                .held_memory()
                .line(HeldMemoryHolder::Buffers)
                .hold(DATA);
            let release = nervix_primitives::task::spawn(async move { drop(held) });
            let granted = executor
                .reserve(DataKind::Arriving, 100)
                .await
                .assured("an arriving batch within Data is never refused");
            release.await.assured("ending a hold never panics");
            drop(granted);
            assert_settled(&executor);
        });
    }

    #[test]
    fn shuttle_a_release_racing_a_waiting_request_always_serves_it() {
        check_random_and_pct(a_release_serves_the_request_waiting_for_it);
    }

    fn a_withdrawn_request_gives_back_its_grant() {
        shuttle::future::block_on(async {
            let executor = executor();
            let reserved = executor
                .try_reserve(DataKind::Source, DATA)
                .assured("an empty node has room for Data");
            let mut waiting = Box::pin(executor.reserve(DataKind::Source, 100));
            let pending = std::future::poll_fn(|context| {
                Poll::Ready(waiting.as_mut().poll(context).is_pending())
            })
            .await;
            assert!(pending, "a read past Data waits for room");
            let release = nervix_primitives::task::spawn(async move { drop(reserved) });
            nervix_primitives::task::consume_budget().await;
            // The release may have served the request already, or not yet.
            drop(waiting);
            release.await.assured("ending a reservation never panics");
            assert_settled(&executor);
        });
    }

    #[test]
    fn shuttle_a_withdrawn_request_racing_its_grant_gives_back_everything() {
        check_random_and_pct(a_withdrawn_request_gives_back_its_grant);
    }

    #[test]
    fn shuttle_cancelling_a_waiting_receive_races_the_previous_stream_ending() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let executor = executor();
                let data = executor
                    .reserve(DataKind::Source, DATA)
                    .await
                    .assured("the node can hold Data full");
                let window_bytes = EXTRA / 2;
                let headroom = EXTRA / 4;
                let active = executor
                    .reserve_transfer_receive(window_bytes, headroom)
                    .await
                    .assured("the first stream can open");
                let mut opening =
                    Box::pin(executor.reserve_transfer_receive(window_bytes, headroom));
                let pending = std::future::poll_fn(|context| {
                    Poll::Ready(opening.as_mut().poll(context).is_pending())
                })
                .await;
                assert!(pending, "the second window waits for the first to end");
                let stream_end = nervix_primitives::task::spawn(async move { drop(active) });
                nervix_primitives::task::consume_budget().await;
                drop(opening);
                stream_end.await.assured("the first stream ends");
                drop(data);
                assert_settled(&executor);
            });
        });
    }

    fn an_engagement_serves_the_work_it_holds() {
        shuttle::future::block_on(async {
            let executor = executor();
            let scope = executor.quiesce_scope();
            let scoped = executor.within_quiesce_scope(&scope);
            let data = executor
                .try_reserve(DataKind::Source, DATA)
                .assured("an empty node has room for Data");
            let full = executor
                .try_reserve(DataKind::Completion, EXTRA)
                .assured("an empty extra has room for itself");
            let (finished, finishing) = nervix_primitives::sync::oneshot::channel();
            let engaging = scope.clone();
            let engagement = nervix_primitives::task::spawn(async move {
                let engagement = engaging.engage();
                finishing
                    .await
                    .assured("the check ends the quiesce once its work was served");
                drop(engagement);
            });
            let granted = scoped
                .reserve(DataKind::Completion, 100)
                .await
                .assured("work a quiesce holds is served from the Quiesce Extra");
            finished
                .send(())
                .assured("the quiesce waits for the check to end it");
            engagement.await.assured("an engagement never panics");
            drop(granted);
            drop(full);
            drop(data);
            assert_settled(&executor);
        });
    }

    #[test]
    fn shuttle_an_engagement_racing_a_waiting_request_serves_the_work_it_holds() {
        check_random_and_pct(an_engagement_serves_the_work_it_holds);
    }
}

/// The memory-ordering claims of the admission, explored by Loom over its production fence and
/// scope: where a release, or a quiesce engagement, and a request that starts to wait meet.
///
/// In each model the main thread is the request that counts itself as waiting and then checks for
/// room, and a second thread releases bytes or engages a scope, so the only synchronization between
/// them is the fence's own. `just test-loom` runs them, and `just test-loom-qualification` shows that
/// reading the other side's location with a plain load makes each model fail.
#[cfg(all(test, feature = "loom"))]
mod loom_models {
    use meticulous::ResultExt as _;
    use nervix_model_harness::{
        InvariantId,
        loom::{explore, spawn},
    };
    use nervix_primitives::sync::{Arc, atomic::Ordering};

    use super::{Fence, QuiesceScope};

    const RELEASE_MEETS_WAITER: InvariantId =
        InvariantId::new("execution.data.release-meets-waiter");
    const ENGAGEMENT_MEETS_WAITER: InvariantId =
        InvariantId::new("execution.data.engagement-meets-waiter");

    /// What the total holds before the release, all of it the releasing reservation's.
    const HELD: u64 = 100;

    #[test]
    fn loom_a_release_sees_a_waiting_request_or_the_request_sees_the_release() {
        explore(RELEASE_MEETS_WAITER, || {
            let fence = Arc::new(Fence::default());
            fence.total.fetch_add(HELD, Ordering::Relaxed);
            let releasing = Arc::clone(&fence);
            let release = spawn(move || releasing.release(HELD));

            let total_seen = fence.count_waiting();
            let served = release
                .join()
                .assured("the releasing side only releases its bytes");
            assert!(
                served || total_seen == 0,
                "the release and the waiting request missed each other"
            );
        });
    }

    #[test]
    fn loom_an_engagement_sees_a_waiting_request_or_the_request_sees_the_engagement() {
        explore(ENGAGEMENT_MEETS_WAITER, || {
            let fence = Arc::new(Fence::default());
            let scope = QuiesceScope::detached();
            let engaging_fence = Arc::clone(&fence);
            let engaging = scope.clone();
            let engagement = spawn(move || {
                let first = engaging.inner.mark_engaged();
                first && engaging_fence.waiting_after_engagement()
            });

            fence.count_waiting();
            let engaged = scope.is_engaged();
            let served = engagement
                .join()
                .assured("the engaging side only marks its scope and reads the count");
            assert!(
                served || engaged,
                "the engagement and the waiting request missed each other"
            );
        });
    }
}
