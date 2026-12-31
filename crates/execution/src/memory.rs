//! The byte budgets an operation is charged against before it allocates.

use std::{io, ops::Deref};

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::sync::{
    Arc, OwnedSemaphorePermit, Semaphore, StdArc, TryAcquireError,
    atomic::{AtomicBool, AtomicU64, Ordering},
    oneshot,
};
use thiserror::Error;

use crate::{
    CapacityWaits, DataKind, Executor, HeldBytes, HeldLine, HeldMemory, MemoryClass, QuiesceScope,
    data::{DataAbove, DataRequest},
    executor::SemaphoreRef,
};

/// The smallest charge an incremental writer takes. Charging every byte would put a semaphore
/// acquisition in the middle of a serializer's inner loop; charging at least this much keeps the
/// overhead bounded while a small output still wastes little.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an accounting granule, which Node Settings keeps fixed: charging a growing \
                  buffer at least 4 KiB at a time bounds a writer to one budget acquisition per 4 \
                  KiB of output, while a small output is over-charged by less than 4 KiB"
    )
)]
const MINIMUM_GROWTH: u64 = 4 * 1024;

/// Why an operation was not charged. An operation that is refused here has allocated nothing.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum AdmissionError {
    #[error(
        "an operation of {requested} bytes exceeds the whole {class} memory budget of {capacity} \
         bytes"
    )]
    ExceedsBudget {
        class: &'static str,
        requested: u64,
        capacity: u64,
    },
    #[error("the {class} memory budget has no room for another {requested} bytes")]
    BudgetExhausted { class: &'static str, requested: u64 },
    #[error("the {class} memory budget was closed")]
    BudgetClosed { class: &'static str },
    #[error("cannot merge a {first} reservation with a {second} reservation")]
    DifferentBudget {
        first: &'static str,
        second: &'static str,
    },
}

/// What a charge is counted against: one of the memory classes, or the node's total for one kind
/// of work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Charge {
    Class(MemoryClass),
    Data(DataKind),
}

impl Charge {
    /// The name of the budget a refusal of this charge names.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Class(class) => class.as_str(),
            Self::Data(kind) => kind.budget_name(),
        }
    }

    /// The kind of work a charge against the node's total reserved for, or `None` for a charge of
    /// a memory class.
    pub fn data_kind(self) -> Option<DataKind> {
        match self {
            Self::Class(_) => None,
            Self::Data(kind) => Some(kind),
        }
    }
}

impl From<MemoryClass> for Charge {
    fn from(class: MemoryClass) -> Self {
        Self::Class(class)
    }
}

impl From<DataKind> for Charge {
    fn from(kind: DataKind) -> Self {
        Self::Data(kind)
    }
}

/// The whole charge an operation needed when its budget had no room to grow its reservation to it.
///
/// A growth refusal attaches it to its [`AdmissionError::BudgetExhausted`], where it stays beneath
/// every context the failure gains on its way out, so the owner that meets the failure can give
/// back what the operation held and wait for exactly this charge before running it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shortfall {
    pub charge: Charge,
    pub needed: u64,
}

impl Shortfall {
    /// The charge a growth refusal beneath `report` needed, when one is beneath it.
    pub fn of<C>(report: &Report<C>) -> Option<u64> {
        Self::beneath(report).map(|shortfall| shortfall.needed)
    }

    /// The shortfall beneath `report`, with the budget it fell short in, when one is beneath it.
    pub fn beneath<C>(report: &Report<C>) -> Option<Self> {
        for frame in report.frames() {
            if let Some(shortfall) = frame.downcast_ref::<Self>() {
                return Some(*shortfall);
            }
        }
        None
    }
}

/// One class's ceiling, expressed as one permit per byte so that a reservation and its release are
/// the same operation the pool already performs for its workers.
///
/// An allowance is a budget too: a share of a class one operation waited for, whose own permits
/// every charge of that class the operation takes is drawn from.
#[derive(Debug)]
pub(crate) struct MemoryBudget {
    class: MemoryClass,
    capacity: u32,
    permits: SemaphoreRef,
    granted: AtomicU64,
    refused: AtomicU64,
    /// Present on an allowance: the share of the class it holds, for as long as anything drawn
    /// from it lives.
    allowance: Option<StdArc<AllowanceHold>>,
}

/// The share an allowance holds, the most that was drawn from it at once, and the
/// largest share its operation was found to need, which its owner runs it again within.
#[derive(Debug)]
pub(crate) struct AllowanceHold {
    share: Reservation,
    peak: AtomicU64,
    wanted: AtomicU64,
}

impl AllowanceHold {
    fn new(share: Reservation) -> Self {
        Self {
            share,
            peak: AtomicU64::new(0),
            wanted: AtomicU64::new(0),
        }
    }

    fn class_capacity(&self) -> u32 {
        u32::try_from(self.share.ceiling()).verified("a class ceiling fits u32")
    }

    /// Record that `drawn` bytes are drawn now.
    fn drawn(&self, drawn: u64) {
        self.peak.fetch_max(drawn, Ordering::AcqRel);
    }

    /// The share an operation needs to take `more` bytes beyond the `drawn` it holds now, counting
    /// the most it held at once.
    fn needed(&self, drawn: u64, more: u64) -> u64 {
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a need beyond u64 bytes is asked for as the largest share, which no budget grants",
            drawn.saturating_add(more)
        )
        .max(self.peak.load(Ordering::Acquire))
    }

    /// Record that a charge the operation needed found the share too small, so its owner runs the
    /// operation again within a share of `needed` bytes however the operation reported the failure.
    fn wanted(&self, needed: u64) {
        self.wanted.fetch_max(needed, Ordering::AcqRel);
    }

    /// The largest share a charge the operation needed found missing, if any did.
    pub(crate) fn shortfall(&self) -> Option<u64> {
        match self.wanted.load(Ordering::Acquire) {
            0 => None,
            needed => Some(needed),
        }
    }
}

/// The charges an operation draws from one reservation it already holds.
#[derive(Debug)]
pub(crate) enum Allowance {
    Class(MemoryBudget),
    Data(StdArc<DataAllowance>),
}

impl Allowance {
    pub(crate) fn new(share: Reservation) -> Self {
        match &share.backing {
            Backing::Class(charge) => {
                Self::Class(MemoryBudget::allowance(charge.class, charge.bytes, share))
            }
            Backing::Data(_) | Backing::DataShare(_) => Self::Data(StdArc::new(DataAllowance {
                hold: AllowanceHold::new(share),
                used: AtomicU64::new(0),
            })),
        }
    }
}

/// A fixed part of the node's total granted to one operation. Draws from it never
/// enter the node's wait queue while the operation holds the share.
#[derive(Debug)]
pub(crate) struct DataAllowance {
    hold: AllowanceHold,
    used: AtomicU64,
}

impl DataAllowance {
    pub(crate) fn kind(&self) -> DataKind {
        self.hold
            .share
            .charge()
            .data_kind()
            .verified("the share is against Data")
    }

    pub(crate) fn capacity_bytes(&self) -> u64 {
        self.hold.share.bytes()
    }

    pub(crate) fn shortfall(&self) -> Option<u64> {
        self.hold.shortfall()
    }

    pub(crate) fn reserve(
        self: &StdArc<Self>,
        bytes: u64,
        required: bool,
    ) -> Result<Reservation, Report<AdmissionError>> {
        self.draw(bytes, required)?;
        Ok(self.reservation(bytes))
    }

    pub(crate) fn nothing(self: &StdArc<Self>) -> Reservation {
        self.reservation(0)
    }

    fn reservation(self: &StdArc<Self>, bytes: u64) -> Reservation {
        Reservation::backed_by(Backing::DataShare(DataShareCharge {
            allowance: StdArc::clone(self),
            bytes,
        }))
    }

    fn draw(&self, bytes: u64, required: bool) -> Result<(), Report<AdmissionError>> {
        if bytes == 0 {
            return Ok(());
        }
        let charge = self.hold.share.charge();
        let capacity = self.hold.share.ceiling();
        if bytes > capacity {
            return Err(Report::new(AdmissionError::ExceedsBudget {
                class: charge.as_str(),
                requested: bytes,
                capacity,
            }));
        }
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            let Some(total) = used
                .checked_add(bytes)
                .filter(|total| *total <= self.capacity_bytes())
            else {
                let needed = self.hold.needed(used, bytes);
                if required {
                    self.hold.wanted(needed);
                }
                return Err(Report::new(AdmissionError::BudgetExhausted {
                    class: charge.as_str(),
                    requested: bytes,
                })
                .attach(Shortfall { charge, needed }));
            };
            match self
                .used
                .compare_exchange_weak(used, total, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    self.hold.drawn(total);
                    return Ok(());
                }
                Err(actual) => used = actual,
            }
        }
    }

    fn give_back(&self, bytes: u64) {
        if bytes != 0 {
            self.used.fetch_sub(bytes, Ordering::AcqRel);
        }
    }
}

/// What one class of the budget currently holds, and how much it has admitted and refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBudgetSnapshot {
    pub capacity_bytes: u64,
    pub reserved_bytes: u64,
    /// Charges this class has granted since the node started.
    pub granted: u64,
    /// Charges refused because the request was larger than the whole class, or because the class
    /// was closed. A request that waits for room is not refused and is not counted here.
    pub refused: u64,
}

impl MemoryBudgetSnapshot {
    /// The bytes of the class that were free when the snapshot was taken.
    pub fn available_bytes(&self) -> u64 {
        self.capacity_bytes
            .checked_sub(self.reserved_bytes)
            .assured("a budget's snapshot reserves its capacity less the room it found free")
    }
}

impl MemoryBudget {
    pub(crate) fn new(class: MemoryClass, capacity: u32) -> Self {
        Self {
            class,
            capacity,
            permits: StdArc::new(Semaphore::new(capacity.arch_into())),
            granted: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            allowance: None,
        }
    }

    /// A per-operation buffer limit. It neither draws a share of the class nor waits.
    pub(crate) fn bounded_scratch(class: MemoryClass, capacity: u32) -> Self {
        let budget = Self::new(class, capacity);
        let allowance = StdArc::new(AllowanceHold::new(budget.nothing()));
        Self {
            allowance: Some(allowance),
            ..budget
        }
    }

    /// A budget over the share an operation waited for.
    fn allowance(class: MemoryClass, capacity: u32, share: Reservation) -> Self {
        Self {
            class,
            capacity,
            permits: StdArc::new(Semaphore::new(capacity.arch_into())),
            granted: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            allowance: Some(StdArc::new(AllowanceHold::new(share))),
        }
    }

    pub(crate) fn class(&self) -> MemoryClass {
        self.class
    }

    /// What is drawn from this budget now.
    fn drawn(&self) -> u64 {
        let available: u64 = self.permits.available_permits().arch_into();
        u64::from(self.capacity)
            .checked_sub(available)
            .verified("a budget never holds more permits than the capacity it was built with")
    }

    /// The refusal of `bytes` this budget has no room for now. An allowance's refusal carries
    /// the [`Shortfall`] its operation needs, so the operation's owner can give back everything
    /// and wait for a share that holds all of it; a charge the operation `required`, unlike an
    /// optional one, is also recorded on the allowance.
    fn exhausted(&self, bytes: u64, required: bool) -> Report<AdmissionError> {
        let refusal = Report::new(AdmissionError::BudgetExhausted {
            class: self.class.as_str(),
            requested: bytes,
        });
        match &self.allowance {
            Some(hold) => {
                let needed = hold.needed(self.drawn(), bytes);
                if required {
                    hold.wanted(needed);
                }
                refusal.attach(Shortfall {
                    charge: Charge::Class(self.class),
                    needed,
                })
            }
            None => refusal,
        }
    }

    /// The allowance this budget is, when it is one.
    pub(crate) fn allowance_hold(&self) -> Option<&StdArc<AllowanceHold>> {
        self.allowance.as_ref()
    }

    pub(crate) fn capacity_bytes(&self) -> u64 {
        u64::from(self.capacity)
    }

    pub(crate) fn snapshot(&self) -> MemoryBudgetSnapshot {
        let capacity_bytes = self.capacity.into();
        let available: u64 = self.permits.available_permits().try_into().verified(
            "the budget never holds more permits than the u32 capacity it was built with",
        );
        MemoryBudgetSnapshot {
            capacity_bytes,
            reserved_bytes: capacity_bytes
                .checked_sub(available)
                .verified("permits are only returned by the reservations this budget issued"),
            granted: self.granted.load(Ordering::Acquire),
            refused: self.refused.load(Ordering::Acquire),
        }
    }

    pub(crate) fn try_reserve(&self, bytes: u64) -> Result<Reservation, Report<AdmissionError>> {
        let requested = self.checked_request(bytes)?;
        if requested == 0 {
            return Ok(self.nothing());
        }
        match StdArc::clone(&self.permits).try_acquire_many_owned(requested) {
            Ok(permit) => Ok(self.reservation(requested, Some(permit))),
            // An optional charge that finds no room now refuses nothing the node owes: its owner
            // proceeds without it, so it is not counted as a refusal.
            Err(TryAcquireError::NoPermits) => Err(self.exhausted(bytes, false)),
            Err(TryAcquireError::Closed) => Err(self.refusal(AdmissionError::BudgetClosed {
                class: self.class.as_str(),
            })),
        }
    }

    /// Charge `bytes`, waiting only when the class cannot satisfy the request outright.
    ///
    /// The immediate attempt comes first because the frequent case is a small frame against a
    /// class with room, and an `await` there costs a scheduler round trip per frame rather than
    /// the permits themselves. Taking room that is already free lets a request overtake one
    /// queued for more than the class currently has; within a class every request is bounded by
    /// the same operation limit, so what is overtaken is a request the class could not have
    /// admitted anyway.
    ///
    /// A charge that has to wait tells `waits`, when the caller has one, for as long as it waits.
    pub(crate) async fn reserve(
        &self,
        bytes: u64,
        waits: Option<&CapacityWaits>,
    ) -> Result<Reservation, Report<AdmissionError>> {
        let requested = self.checked_request(bytes)?;
        if requested == 0 {
            return Ok(self.nothing());
        }
        match StdArc::clone(&self.permits).try_acquire_many_owned(requested) {
            Ok(permit) => return Ok(self.reservation(requested, Some(permit))),
            Err(TryAcquireError::Closed) => {
                return Err(self.refusal(AdmissionError::BudgetClosed {
                    class: self.class.as_str(),
                }));
            }
            // Within an allowance nothing waits: everything else drawn from it belongs to the same
            // operation, which would wait behind itself. Its owner waits for a larger share instead.
            Err(TryAcquireError::NoPermits) if self.allowance.is_some() => {
                return Err(self.exhausted(bytes, true));
            }
            Err(TryAcquireError::NoPermits) => {}
        }
        let room = StdArc::clone(&self.permits).acquire_many_owned(requested);
        let acquired = match waits {
            Some(waits) => waits.report(room).await,
            None => room.await,
        };
        let permit = acquired.map_err(|_| {
            self.refusal(AdmissionError::BudgetClosed {
                class: self.class.as_str(),
            })
        })?;
        Ok(self.reservation(requested, Some(permit)))
    }

    /// A reservation of no bytes, granted at once whatever the class holds: it takes none of the
    /// class's permits.
    pub(crate) fn nothing(&self) -> Reservation {
        self.reservation(0, None)
    }

    /// Refuse an operation the class could never hold, rather than letting it wait for capacity
    /// that will never exist. Within an allowance, a charge beyond the share but within the class
    /// is a shortfall its operation's owner ends with a larger share.
    fn checked_request(&self, bytes: u64) -> Result<u32, Report<AdmissionError>> {
        let ceiling = match &self.allowance {
            Some(hold) => hold.class_capacity(),
            None => self.capacity,
        };
        let exceeds = || {
            self.refusal(AdmissionError::ExceedsBudget {
                class: self.class.as_str(),
                requested: bytes,
                capacity: ceiling.into(),
            })
        };
        let requested = u32::try_from(bytes).map_err(|_| exceeds())?;
        if requested > ceiling {
            return Err(exceeds());
        }
        if requested > self.capacity {
            return Err(self.exhausted(bytes, true));
        }
        Ok(requested)
    }

    /// Count one quota failure and carry its cause, so a node exposes how often a class turned
    /// work away rather than only how full it is at the moment it is scraped.
    fn refusal(&self, error: AdmissionError) -> Report<AdmissionError> {
        self.refused.fetch_add(1, Ordering::AcqRel);
        Report::new(error)
    }

    fn reservation(&self, bytes: u32, permit: Option<OwnedSemaphorePermit>) -> Reservation {
        self.granted.fetch_add(1, Ordering::AcqRel);
        if let Some(hold) = &self.allowance {
            hold.drawn(self.drawn());
        }
        Reservation::backed_by(Backing::Class(ClassCharge {
            class: self.class,
            capacity: self.capacity,
            bytes,
            permits: StdArc::clone(&self.permits),
            permit,
            allowance: self.allowance.clone(),
        }))
    }
}

/// Transient memory an operation has been charged for. Dropping it returns the bytes, so the
/// charge lasts exactly as long as the allocation it stands for.
///
/// A charge is counted against one of the memory classes, or against the node's total for one kind
/// of work ([`DataKind`]). A charge drawn from an allowance returns its bytes to the allowance, and
/// keeps the allowance's share held for as long as it lives.
#[derive(Debug)]
pub struct Reservation {
    backing: Backing,
    /// Present while the charge belongs to a growing job's inline attempt: growth beyond it is a
    /// shortfall, so the job runs again behind its semaphore rather than on the async worker.
    growth_ceiling: Option<StdArc<GrowthCeiling>>,
    /// The line of the node's held memory that counts this charge's bytes too, when the charge
    /// stands for bytes a graph holds. It follows the charge through every split, merge, growth
    /// and narrowing, so the line and the charge never measure the same bytes twice. Boxed, since
    /// few charges show in a line and every charge carries the field.
    held: Option<Box<HeldBytes>>,
}

/// What a charge is counted against.
#[derive(Debug)]
enum Backing {
    /// A memory class, by its permits.
    Class(ClassCharge),
    /// The node's total.
    Data(DataCharge),
    /// Part of a reservation already held against the node's total.
    DataShare(DataShareCharge),
}

/// A charge of a memory class.
#[derive(Debug)]
struct ClassCharge {
    class: MemoryClass,
    capacity: u32,
    bytes: u32,
    permits: SemaphoreRef,
    /// The permits of the class these bytes took. A charge of no bytes takes none.
    permit: Option<OwnedSemaphorePermit>,
    allowance: Option<StdArc<AllowanceHold>>,
}

/// A charge against the node's total. Dropping it gives its bytes back to the total, and the part
/// above Data it took to the extras it took it from.
///
/// It keeps a single handle, the quiesce scope of the executor it was taken through, which leads to
/// the held memory the executor counts in too, and derives the largest charge of its kind from the
/// total's limits, so it takes no more room than a class charge and a reservation is no larger for
/// it. While that held memory is an account, the charge's bytes count as the account's own.
#[derive(Debug)]
struct DataCharge {
    kind: DataKind,
    bytes: u64,
    above: DataAbove,
    /// The quiesce scope the charge was taken within, which its growth asks within: its unit's,
    /// or the node's own, which no quiesce engages. Either belongs to the node's held memory.
    scope: QuiesceScope,
}

#[derive(Debug)]
struct DataShareCharge {
    allowance: StdArc<DataAllowance>,
    bytes: u64,
}

impl DataShareCharge {
    fn split_off(&mut self, bytes: u64) -> Result<Self, Report<AdmissionError>> {
        self.bytes = self.bytes.checked_sub(bytes).ok_or_else(|| {
            Report::new(AdmissionError::ExceedsBudget {
                class: self.allowance.kind().budget_name(),
                requested: bytes,
                capacity: self.bytes,
            })
        })?;
        Ok(Self {
            allowance: StdArc::clone(&self.allowance),
            bytes,
        })
    }

    fn merge(&mut self, mut other: Self) -> Result<u64, Report<AdmissionError>> {
        if !StdArc::ptr_eq(&self.allowance, &other.allowance) {
            return Err(Report::new(AdmissionError::DifferentBudget {
                first: self.allowance.kind().budget_name(),
                second: other.allowance.kind().budget_name(),
            }));
        }
        self.bytes = self
            .bytes
            .checked_add(other.bytes)
            .verified("both charges fit their shared allowance");
        other.bytes = 0;
        Ok(self.bytes)
    }

    fn grow(&mut self, target: u64, required: bool) -> Result<(), Report<AdmissionError>> {
        let additional = target
            .checked_sub(self.bytes)
            .verified("the target grows the charge");
        self.allowance.draw(additional, required)?;
        self.bytes = target;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> bool {
        match self.bytes.checked_sub(bytes) {
            Some(released) if released != 0 => {
                self.allowance.give_back(released);
                self.bytes = bytes;
                true
            }
            _ => false,
        }
    }
}

impl Drop for DataShareCharge {
    fn drop(&mut self) {
        self.allowance.give_back(self.bytes);
    }
}

/// The most a charge may grow to while the inline attempt it belongs to runs.
///
/// A growing job whose first charge is small enough to run inline may find it needs far more than
/// that while it runs; growing in place would keep the async worker for as long as the large job
/// takes. While the attempt runs, growth beyond the ceiling is refused as a [`Shortfall`] of the
/// whole target, so the job gives everything back and its next attempt, larger than an inline job,
/// runs behind its semaphore. Once the attempt has returned, the ceiling no longer applies to any
/// charge the job handed back.
#[derive(Debug)]
pub(crate) struct GrowthCeiling {
    bytes: u64,
    active: AtomicBool,
}

impl GrowthCeiling {
    pub(crate) fn new(bytes: u64) -> StdArc<Self> {
        StdArc::new(Self {
            bytes,
            active: AtomicBool::new(true),
        })
    }

    /// End the inline attempt: the ceiling no longer bounds any charge it was set on.
    pub(crate) fn end(&self) {
        self.active.store(false, Ordering::Release);
    }

    fn bounds(&self, target: u64) -> bool {
        self.active.load(Ordering::Acquire) && target > self.bytes
    }
}

impl Reservation {
    /// A charge against the node's total, which the total granted with `above` past Data.
    pub(crate) fn data(kind: DataKind, bytes: u64, above: DataAbove, scope: QuiesceScope) -> Self {
        let charge = DataCharge {
            kind,
            bytes,
            above,
            scope,
        };
        charge.memory().count_reserved(0, bytes);
        Self::backed_by(Backing::Data(charge))
    }

    fn backed_by(backing: Backing) -> Self {
        Self {
            backing,
            growth_ceiling: None,
            held: None,
        }
    }

    /// Bound this charge's growth by `ceiling` while the inline attempt it belongs to runs.
    pub(crate) fn bound_growth(&mut self, ceiling: &StdArc<GrowthCeiling>) {
        self.growth_ceiling = Some(StdArc::clone(ceiling));
    }

    /// What the charge is counted against.
    pub fn charge(&self) -> Charge {
        match &self.backing {
            Backing::Class(class) => Charge::Class(class.class),
            Backing::Data(data) => Charge::Data(data.kind),
            Backing::DataShare(data) => Charge::Data(data.allowance.kind()),
        }
    }

    pub fn bytes(&self) -> u64 {
        match &self.backing {
            Backing::Class(class) => class.bytes.into(),
            Backing::Data(data) => data.bytes,
            Backing::DataShare(data) => data.bytes,
        }
    }

    /// The most this charge can ever grow to: its class's capacity, even when it was drawn from an
    /// allowance of that class, or the largest charge of its kind the node's total can grant.
    pub(crate) fn ceiling(&self) -> u64 {
        match &self.backing {
            Backing::Class(class) => class.ceiling().into(),
            Backing::Data(data) => data.ceiling(),
            Backing::DataShare(data) => data.allowance.hold.share.ceiling(),
        }
    }

    /// Divide one already admitted allocation plan without returning either part to the budget.
    ///
    /// This is used when an owner must admit a compound operation atomically, then hand the
    /// encoded allocation and its decode/scratch overlap to different lifetimes. The two returned
    /// reservations always add up to the original charge.
    pub fn split(mut self, first_bytes: u64) -> Result<(Self, Self), Report<AdmissionError>> {
        let first = self.split_off(first_bytes)?;
        Ok((first, self))
    }

    /// Divide `bytes` off this charge, which keeps the rest. A charge that holds fewer bytes
    /// keeps them all and fails.
    pub fn split_off(&mut self, bytes: u64) -> Result<Self, Report<AdmissionError>> {
        let first = match &mut self.backing {
            Backing::Class(class) => Backing::Class(class.split_off(bytes)?),
            Backing::Data(data) => Backing::Data(data.split_off(bytes)?),
            Backing::DataShare(data) => Backing::DataShare(data.split_off(bytes)?),
        };
        let held = self
            .held
            .as_mut()
            .map(|held| Box::new(held.split_off(bytes)));
        Ok(Self {
            backing: first,
            growth_ceiling: self.growth_ceiling.clone(),
            held,
        })
    }

    /// Rejoin two charges counted against the same budget: one memory class, or the node's total
    /// for one kind of work.
    ///
    /// Relay admission uses this after receiving its encoded body: the body allocation then owns
    /// the decoded/scratch overlap reserved by its grant, so dropping the last body handle releases
    /// the whole operation atomically.
    pub fn merge(mut self, other: Self) -> Result<Self, Report<AdmissionError>> {
        self.join(other)?;
        Ok(self)
    }

    /// Add `other`, a charge from the same memory class or total kind, to this one. A charge that
    /// cannot join returns to its budget, and this one stays as it was.
    fn join(&mut self, other: Self) -> Result<(), Report<AdmissionError>> {
        let first = self.charge();
        let second = other.charge();
        let Self {
            backing: other_backing,
            growth_ceiling: _,
            held: mut other_held,
        } = other;
        let bytes = match (&mut self.backing, other_backing) {
            (Backing::Class(this), Backing::Class(other)) => this.merge(other)?,
            (Backing::Data(this), Backing::Data(other)) => this.merge(other)?,
            (Backing::DataShare(this), Backing::DataShare(other)) => this.merge(other)?,
            _ => {
                return Err(Report::new(AdmissionError::DifferentBudget {
                    first: first.as_str(),
                    second: second.as_str(),
                }));
            }
        };
        // What the other charge's line counted is now this charge's to give back; bytes the other
        // charge did not show in a line join this charge's line, as part of what it stands for.
        match (&mut self.held, other_held.take()) {
            (Some(held), Some(other_held)) => {
                // A part another line counted leaves that line as it joins this one.
                if let Err(apart) = held.absorb(*other_held) {
                    drop(apart);
                }
                held.resize(bytes);
            }
            (Some(held), None) => held.resize(bytes),
            (None, Some(mut other_held)) => {
                other_held.resize(bytes);
                self.held = Some(other_held);
            }
            (None, None) => {}
        }
        Ok(())
    }

    /// Show this charge's bytes in `line` of the node's held memory, beside the budget that bounds
    /// them, for as long as the charge lives and at whatever size it grows or narrows to. A charge
    /// that already shows in a line moves to `line`.
    ///
    /// For a charge that stands for bytes a graph holds, such as a delivery's encoded body and the
    /// room to decode it. A charge of a memory class counts its bytes in the node's total too, and
    /// for the line's account, so the total sees the bytes the class bounds without a second
    /// measurement that could disagree with it; a charge against the node's total is already in it,
    /// and counts for the account it was taken for, so it shows in the line alone.
    pub fn held_as(mut self, line: &HeldLine) -> Self {
        self.hold_as(line);
        self
    }

    fn hold_as(&mut self, line: &HeldLine) {
        let bytes = self.bytes();
        let held = match &self.backing {
            Backing::Class(_) => line.hold(bytes),
            Backing::Data(_) | Backing::DataShare(_) => line.hold_reserved(bytes),
        };
        self.held = Some(Box::new(held));
    }

    /// Count this charge against the node's total for what `executor` counts for from now on,
    /// instead of what it was taken for: a delivery that its transport took room for belongs to the
    /// graph node it reaches. The budget it is counted against stays as it is. A charge of a memory
    /// class, and one drawn from an allowance, count for no account by themselves and stay as they
    /// are.
    pub fn counted_for(mut self, executor: &Executor) -> Self {
        self.count_for(executor);
        self
    }

    fn count_for(&mut self, executor: &Executor) {
        if let Backing::Data(charge) = &mut self.backing {
            charge.move_to(executor.charge_scope());
        }
    }

    /// Charge the budget for everything up to `bytes`, so an incremental writer knows it may grow
    /// to that size before it does. Growth that the budget cannot back now fails here, with the
    /// writer still holding only what it had, and the [`Shortfall`] it needed attached: the
    /// writer's owner gives back what it holds and waits for that charge, rather than waiting
    /// while holding part of the budget.
    pub fn grow_to(&mut self, bytes: u64) -> Result<(), Report<AdmissionError>> {
        self.grow(bytes, true)
    }

    /// Grow this charge to cover `bytes` when its budget has room for the growth now, as an
    /// optional extra its operation goes without otherwise. Unlike [`Self::grow_to`], a growth an
    /// allowance's share has no room for is not recorded on the allowance, so the operation's own
    /// answer without the extra stands and it does not run again within a larger share.
    pub fn try_grow_to(&mut self, bytes: u64) -> Result<(), Report<AdmissionError>> {
        self.grow(bytes, false)
    }

    /// Grow this charge to `bytes`. A growth the operation `required` that its allowance has no
    /// room for is recorded on the allowance, so its owner runs it again within a larger share.
    fn grow(&mut self, bytes: u64, required: bool) -> Result<(), Report<AdmissionError>> {
        let current = self.bytes();
        if bytes <= current {
            return Ok(());
        }
        // A charge drawn from an allowance can grow past the share by a larger share, but none can
        // grow past its class, and none past what its kind may ever hold of the node's total.
        let ceiling = self.ceiling();
        if bytes > ceiling {
            return Err(Report::new(AdmissionError::ExceedsBudget {
                class: self.charge().as_str(),
                requested: bytes,
                capacity: ceiling,
            }));
        }
        if let Some(growth) = &self.growth_ceiling
            && growth.bounds(bytes)
        {
            return Err(Report::new(AdmissionError::BudgetExhausted {
                class: self.charge().as_str(),
                requested: bytes
                    .checked_sub(current)
                    .verified("a target at or below the charge returned above"),
            })
            .attach(Shortfall {
                charge: self.charge(),
                needed: bytes,
            }));
        }
        match &mut self.backing {
            Backing::Class(class) => class.grow(bytes, required)?,
            Backing::Data(data) => data.grow(bytes)?,
            Backing::DataShare(data) => data.grow(bytes, required)?,
        }
        if let Some(held) = &mut self.held {
            held.resize(bytes);
        }
        Ok(())
    }

    /// Give back everything above `bytes`.
    ///
    /// A writer charges ahead of itself so it can grow without asking per byte, and most writers
    /// stop well short of what they asked for. Returning the difference is what keeps the charge a
    /// measure of the allocation rather than of the room the writer reserved to work in: a
    /// five-byte heartbeat that started with a four-kibibyte reservation must not hold four
    /// kibibytes of its budget for as long as it is queued.
    ///
    /// Deliberately not public. Narrowing a charge is only correct alongside narrowing the
    /// allocation it stands for: `BudgetedBuffer::into_parts` narrows a writer's charge to what it
    /// wrote, and `ChargedBytes::keep_charge_for` narrows a body's charge to the body and the data
    /// decoded from it. Exposing this on its own would offer callers a way to make the budget stop
    /// measuring the memory it bounds.
    pub(crate) fn shrink_to(&mut self, bytes: u64) {
        let narrowed = match &mut self.backing {
            Backing::Class(class) => class.shrink_to(bytes),
            Backing::Data(data) => data.shrink_to(bytes),
            Backing::DataShare(data) => data.shrink_to(bytes),
        };
        if narrowed && let Some(held) = &mut self.held {
            held.resize(bytes);
        }
    }
}

impl ClassCharge {
    /// The most this charge can ever grow to: its class's capacity, even when it was drawn from an
    /// allowance of that class, or from one within another.
    fn ceiling(&self) -> u32 {
        match &self.allowance {
            Some(hold) => hold.class_capacity(),
            None => self.capacity,
        }
    }

    /// What is drawn from the budget this charge came from now.
    fn drawn(&self) -> u64 {
        let available: u64 = self.permits.available_permits().arch_into();
        u64::from(self.capacity)
            .checked_sub(available)
            .verified("a budget never holds more permits than the capacity it was built with")
    }

    fn split_off(&mut self, bytes: u64) -> Result<Self, Report<AdmissionError>> {
        let exceeds = || {
            Report::new(AdmissionError::ExceedsBudget {
                class: self.class.as_str(),
                requested: bytes,
                capacity: self.bytes.into(),
            })
        };
        let part = u32::try_from(bytes).map_err(|_| exceeds())?;
        let rest = self.bytes.checked_sub(part).ok_or_else(exceeds)?;
        let permit = self.permit.as_mut().map(|permit| {
            permit
                .split(part.arch_into())
                .verified("the requested part was checked against the reservation")
        });
        self.bytes = rest;
        Ok(Self {
            class: self.class,
            capacity: self.capacity,
            bytes: part,
            permits: StdArc::clone(&self.permits),
            permit,
            allowance: self.allowance.clone(),
        })
    }

    /// Take over `other`'s permits, of the same class and budget, and return the bytes the two
    /// charges hold together.
    fn merge(&mut self, mut other: Self) -> Result<u64, Report<AdmissionError>> {
        if self.class != other.class || !StdArc::ptr_eq(&self.permits, &other.permits) {
            return Err(Report::new(AdmissionError::DifferentBudget {
                first: self.class.as_str(),
                second: other.class.as_str(),
            }));
        }
        let requested = u64::from(self.bytes)
            .checked_add(u64::from(other.bytes))
            .assured("adding two u32 reservation sizes fits in u64");
        let bytes = self.bytes.checked_add(other.bytes).ok_or_else(|| {
            Report::new(AdmissionError::ExceedsBudget {
                class: self.class.as_str(),
                requested,
                capacity: self.capacity.into(),
            })
        })?;
        if let Some(permit) = other.permit.take() {
            self.take(permit);
        }
        self.bytes = bytes;
        Ok(requested)
    }

    /// Hold `permit` beside the permits this charge holds already.
    fn take(&mut self, permit: OwnedSemaphorePermit) {
        match &mut self.permit {
            Some(held) => held.merge(permit),
            None => self.permit = Some(permit),
        }
    }

    /// Grow to `bytes`, which the caller checked is above the charge and within its ceiling.
    fn grow(&mut self, bytes: u64, required: bool) -> Result<(), Report<AdmissionError>> {
        let target = u32::try_from(bytes)
            .verified("the caller checked the target against the class's u32 ceiling");
        let additional = target
            .checked_sub(self.bytes)
            .verified("the caller checked the target is above the charge");
        match StdArc::clone(&self.permits).try_acquire_many_owned(additional) {
            Ok(extra) => {
                self.take(extra);
                self.bytes = target;
                if let Some(hold) = &self.allowance {
                    hold.drawn(self.drawn());
                }
                Ok(())
            }
            Err(TryAcquireError::NoPermits) => {
                // Drawn from an allowance, the operation needs a share holding everything it
                // draws; on its own, the charge needs room for its whole target.
                let needed = match &self.allowance {
                    Some(hold) => {
                        let needed = hold.needed(self.drawn(), additional.into());
                        if required {
                            hold.wanted(needed);
                        }
                        needed
                    }
                    None => target.into(),
                };
                Err(Report::new(AdmissionError::BudgetExhausted {
                    class: self.class.as_str(),
                    requested: additional.into(),
                })
                .attach(Shortfall {
                    charge: Charge::Class(self.class),
                    needed,
                }))
            }
            Err(TryAcquireError::Closed) => Err(Report::new(AdmissionError::BudgetClosed {
                class: self.class.as_str(),
            })),
        }
    }

    /// Give back everything above `bytes`; whether the charge narrowed.
    fn shrink_to(&mut self, bytes: u64) -> bool {
        let Ok(target) = u32::try_from(bytes) else {
            return false;
        };
        let Some(excess) = self.bytes.checked_sub(target) else {
            return false;
        };
        if excess == 0 {
            return false;
        }
        // Dropping the split permits returns them to the class.
        if let Some(permit) = &mut self.permit
            && permit.split(excess.arch_into()).is_some()
        {
            self.bytes = target;
            return true;
        }
        false
    }
}

impl DataCharge {
    /// The held memory the charge counts in, of the node whose total admitted it.
    fn memory(&self) -> &HeldMemory {
        self.scope
            .memory()
            .assured("a charge keeps a scope of the node whose executor granted it")
    }

    /// The largest charge of its kind the node's total can ever grant.
    fn ceiling(&self) -> u64 {
        let limits = self
            .memory()
            .total()
            .limits()
            .assured("a charge was granted by an executor, whose total is always limited");
        limits
            .ceiling(self.kind)
            .assured("an executor's limits were validated to add up to a byte count")
    }

    fn split_off(&mut self, bytes: u64) -> Result<Self, Report<AdmissionError>> {
        let Some(rest) = self.bytes.checked_sub(bytes) else {
            return Err(Report::new(AdmissionError::ExceedsBudget {
                class: self.kind.budget_name(),
                requested: bytes,
                capacity: self.bytes,
            }));
        };
        let part = Self {
            kind: self.kind,
            bytes,
            above: self.above.split_off(bytes),
            scope: self.scope.clone(),
        };
        self.bytes = rest;
        Ok(part)
    }

    /// Keep `scope`, of the same node, from now on. The bytes count for the account it leads to.
    fn move_to(&mut self, scope: &QuiesceScope) {
        let before = std::mem::replace(&mut self.scope, scope.clone());
        self.memory().count_reserved(0, self.bytes);
        before
            .memory()
            .assured("a charge keeps a scope of the node whose executor granted it")
            .count_reserved(self.bytes, 0);
    }

    /// Take over `other`'s bytes and part above Data, of the same kind and total, and return the
    /// bytes the two charges hold together, which count for this charge's account.
    fn merge(&mut self, mut other: Self) -> Result<u64, Report<AdmissionError>> {
        if self.kind != other.kind || !self.memory().is(other.memory()) {
            return Err(Report::new(AdmissionError::DifferentBudget {
                first: self.kind.budget_name(),
                second: other.kind.budget_name(),
            }));
        }
        self.memory().count_reserved(0, other.bytes);
        other.memory().count_reserved(other.bytes, 0);
        self.bytes = self
            .bytes
            .checked_add(other.bytes)
            .assured("both charges lie within the node's total, which fits u64");
        self.above.absorb(other.above);
        // The bytes now belong to this charge; the emptied one has nothing left to give back.
        other.bytes = 0;
        other.above = DataAbove::default();
        Ok(self.bytes)
    }

    /// Grow to `bytes`, which the caller checked is above the charge and within its ceiling, if the
    /// total has room for the growth now. A growth takes its turn behind waiting requests like any
    /// request does, rather than overtaking them.
    fn grow(&mut self, bytes: u64) -> Result<(), Report<AdmissionError>> {
        let additional = bytes
            .checked_sub(self.bytes)
            .verified("the caller checked the target is above the charge");
        let request = DataRequest {
            kind: self.kind,
            quiesce: Some(&self.scope),
            receive_headroom: None,
        };
        match self.memory().total().try_take(additional, request) {
            Ok(above) => {
                self.memory().count_reserved(self.bytes, bytes);
                self.above.absorb(above);
                self.bytes = bytes;
                Ok(())
            }
            Err(refusal) => {
                if !matches!(
                    refusal.current_context(),
                    AdmissionError::BudgetExhausted { .. }
                ) {
                    return Err(refusal);
                }
                Err(refusal.attach(Shortfall {
                    charge: Charge::Data(self.kind),
                    needed: bytes,
                }))
            }
        }
    }

    /// Give back everything above `bytes`; whether the charge narrowed.
    fn shrink_to(&mut self, bytes: u64) -> bool {
        let Some(excess) = self.bytes.checked_sub(bytes) else {
            return false;
        };
        if excess == 0 {
            return false;
        }
        let released = self.above.released_by(excess);
        self.memory().count_reserved(self.bytes, bytes);
        self.memory().total().give_back(excess, self.kind, released);
        self.bytes = bytes;
        true
    }
}

impl Drop for DataCharge {
    fn drop(&mut self) {
        let memory = self.memory();
        memory.count_reserved(self.bytes, 0);
        memory.total().give_back(self.bytes, self.kind, self.above);
    }
}

/// A charge for an operation that learns its size as it goes.
///
/// It counts what the operation holds apart from what its reservation holds. An operation that ran
/// short gives everything back and runs again under the larger charge it needed: counting its own
/// bytes from nothing again keeps that charge from being added to, rather than covering, what it
/// asks for the second time, and the charge never shrinks below what it started with, so the
/// operation keeps the room it waited for until it ends.
#[derive(Debug)]
pub struct GrowingCharge {
    reservation: Reservation,
    /// What the operation holds now.
    required: u64,
    /// The most the operation has held at once.
    peak: u64,
    /// What the charge was granted at the start, which it keeps until the operation ends.
    floor: u64,
}

impl GrowingCharge {
    /// Count an operation from nothing under `reservation`, which may already hold more.
    pub fn new(reservation: Reservation) -> Self {
        let floor = reservation.bytes();
        Self {
            reservation,
            required: 0,
            peak: 0,
            floor,
        }
    }

    /// What the operation holds now.
    pub fn required(&self) -> u64 {
        self.required
    }

    /// Count `bytes` more and grow the charge to cover what the operation holds. A class without
    /// room for it now fails with the [`Shortfall`] the operation needs, the most it has held at
    /// once included, and counts nothing.
    pub fn grow_by(&mut self, bytes: u64) -> Result<(), Report<AdmissionError>> {
        let Some(required) = self.required.checked_add(bytes) else {
            return Err(Report::new(AdmissionError::ExceedsBudget {
                class: self.reservation.charge().as_str(),
                requested: u64::MAX,
                capacity: self.reservation.ceiling(),
            }));
        };
        if let Err(refusal) = self.reservation.grow_to(required) {
            // Only a class without room now can grant the charge later; a charge larger than the
            // whole class, or one a closed class refuses, is the operation's answer as it is.
            if !matches!(
                refusal.current_context(),
                AdmissionError::BudgetExhausted { .. }
            ) {
                return Err(refusal);
            }
            return Err(refusal.attach(Shortfall {
                charge: self.reservation.charge(),
                needed: required.max(self.peak),
            }));
        }
        self.required = required;
        self.peak = self.peak.max(required);
        Ok(())
    }

    /// The operation freed `bytes` it held. The charge gives back what it holds beyond what the
    /// operation still holds, but never less than it was granted at the start. A release of more
    /// than the operation holds leaves it holding nothing.
    pub fn release(&mut self, bytes: u64) {
        self.required = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a release of more than the operation holds leaves it holding nothing",
            self.required.saturating_sub(bytes)
        );
        self.reservation.shrink_to(self.required.max(self.floor));
    }

    /// The charge, narrowed to what the operation holds.
    pub fn into_reservation(mut self) -> Reservation {
        self.reservation.shrink_to(self.required);
        self.reservation
    }
}

/// An incremental writer produced more than the operation it belongs to is allowed to.
#[derive(Debug, Clone, Copy, Error, PartialEq, Eq)]
#[error("the output grew to {required} bytes, past the {limit} byte limit for this operation")]
pub struct BufferLimitExceeded {
    pub limit: u64,
    pub required: u64,
}

/// Why a budgeted buffer did not take more bytes.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BufferGrowthError {
    /// The bytes would take the buffer past the limit of the operation it belongs to.
    #[error(transparent)]
    LimitExceeded(BufferLimitExceeded),
    /// The buffer's length would not fit an address.
    #[error("budgeted buffer length exceeds an addressable size")]
    Unaddressable,
    /// The buffer's class did not back the growth. The class's [`AdmissionError`] is the cause
    /// beneath this context.
    #[error("the budgeted buffer's memory class did not back its growth")]
    NotCharged,
}

/// Why one charge for more bytes failed, kept as the cause each caller's outcome is built from.
enum GrowthRefusal {
    Limit(BufferLimitExceeded),
    Unaddressable,
    Admission(Report<AdmissionError>),
}

impl GrowthRefusal {
    /// The refusal as the I/O error a writer through [`io::Write`] reports.
    fn into_io_error(self) -> io::Error {
        match self {
            Self::Limit(limit) => io::Error::other(limit),
            Self::Unaddressable => {
                io::Error::other("budgeted buffer length exceeds an addressable size")
            }
            Self::Admission(refusal) => io::Error::other(refusal),
        }
    }

    /// The refusal as a typed report, with the class's own refusal beneath when it made one.
    fn into_report(self) -> Report<BufferGrowthError> {
        match self {
            Self::Limit(limit) => Report::new(BufferGrowthError::LimitExceeded(limit)),
            Self::Unaddressable => Report::new(BufferGrowthError::Unaddressable),
            Self::Admission(refusal) => refusal.change_context(BufferGrowthError::NotCharged),
        }
    }
}

/// A byte buffer that never grows past what its class has been charged for. Serializers that write
/// incrementally build into it, so an output larger than its budget fails at the boundary instead
/// of after the allocation has already happened.
///
/// A synchronous writer cannot wait for room. When its class has none for the growth it needs, the
/// buffer refuses the write and records the charge it needed as its [`Self::shortfall`], so the
/// job's owner can give back everything the job held, wait for that charge, and run the job again
/// under it (see [`crate::Executor::run_growing`]). A write past the operation's limit is kept the
/// same way, as [`Self::limit_exceeded`], because no charge makes that one succeed.
#[derive(Debug)]
pub struct BudgetedBuffer {
    reservation: Reservation,
    limit: u64,
    bytes: Vec<u8>,
    shortfall: Option<u64>,
    limit_exceeded: Option<BufferLimitExceeded>,
}

impl BudgetedBuffer {
    /// Start a buffer that may grow up to `reservation`, and further only while the class can back
    /// it.
    pub fn new(reservation: Reservation) -> Self {
        let limit = reservation.ceiling();
        Self::with_limit(reservation, limit)
    }

    /// Start a buffer that additionally refuses to grow past `limit`, so an operation with its own
    /// declared maximum fails at that maximum rather than at whatever its class happens to have
    /// free.
    pub fn with_limit(reservation: Reservation, limit: u64) -> Self {
        let capacity: usize = reservation.bytes().arch_into();
        Self {
            reservation,
            limit,
            bytes: Vec::with_capacity(capacity),
            shortfall: None,
            limit_exceeded: None,
        }
    }

    /// The charge this buffer needed and its class had no room for, once a write was refused for
    /// that reason. A writer that meets it gives back what it holds rather than waiting, because a
    /// wait while holding part of the class can stall behind the very bytes it holds.
    pub fn shortfall(&self) -> Option<u64> {
        self.shortfall
    }

    /// How a write went past the limit of the operation this buffer belongs to, once one did. A
    /// serializer may report a refused write with an error of its own that carries no cause, so
    /// the owner of the job reads the typed one here.
    pub fn limit_exceeded(&self) -> Option<BufferLimitExceeded> {
        self.limit_exceeded
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// The written portion of this charged buffer.
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    /// Return the buffer to empty so a sequential exchange can reuse its admitted allocation.
    pub fn clear(&mut self) {
        self.bytes.clear();
        self.shortfall = None;
        self.limit_exceeded = None;
    }

    /// Bytes the operation's own limit still allows, independently of current admission.
    pub fn remaining_at_limit(&self) -> u64 {
        self.limit
            .checked_sub(self.bytes.len().arch_into())
            .verified("the buffer always stays inside its own limit")
    }

    /// The written bytes and the charge that backs them, narrowed to each other.
    ///
    /// A writer reserves room to grow into and usually stops short of it. Both halves of that room
    /// are given back here: the vector drops to what it holds and the charge follows it. Releasing
    /// one without the other would break the property the budget exists for — a class that has
    /// released its charge but not its allocation stops measuring the memory it is bounding.
    pub fn into_parts(mut self) -> (Vec<u8>, Reservation) {
        self.bytes.shrink_to_fit();
        self.reservation.shrink_to(self.bytes.len().arch_into());
        (self.bytes, self.reservation)
    }

    /// The written bytes and the whole charge the writer held, the room it did not use included,
    /// for an owner that writes into the same room again and must find all of it there: a relay
    /// delivery asked for in parts writes each part into the room its whole batch took, and a part
    /// can hold more bytes than the part before it. The vector still drops to what it holds, so
    /// the charge only ever covers more than the allocation, never less.
    pub fn into_parts_keeping_charge(mut self) -> (Vec<u8>, Reservation) {
        self.bytes.shrink_to_fit();
        (self.bytes, self.reservation)
    }

    /// Charge and append `len` zeroed bytes, returning the new region for a reader to fill. A
    /// reader that cannot be charged for the bytes it is about to receive never allocates room for
    /// them.
    pub fn extend_zeroed(&mut self, len: usize) -> io::Result<&mut [u8]> {
        self.charge(len)?;
        let start = self.bytes.len();
        self.bytes.resize(
            start
                .checked_add(len)
                .ok_or_else(|| io::Error::other("frame length exceeds an addressable size"))?,
            0,
        );
        Ok(&mut self.bytes[start..])
    }

    /// Append `bytes`, charging the growth they need to room the buffer's class has free.
    ///
    /// Writing through [`io::Write`] reports a refusal as an I/O error. This reports it typed, so
    /// a reader can tell a class without free room, an [`AdmissionError`] beneath
    /// [`BufferGrowthError::NotCharged`], from a buffer at its operation's limit.
    pub fn try_extend_from_slice(&mut self, bytes: &[u8]) -> Result<(), Report<BufferGrowthError>> {
        self.try_charge(bytes.len())
            .map_err(GrowthRefusal::into_report)?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    /// Append `bytes` one cooperative unit at a time, yielding after each, so copying a large value
    /// never keeps the async worker from its other tasks. A unit that is refused, as
    /// [`Self::try_extend_from_slice`] refuses one, ends the append after the units before it.
    pub async fn extend_in_units(&mut self, bytes: &[u8]) -> Result<(), Report<BufferGrowthError>> {
        let unit: usize = crate::COOPERATIVE_UNIT_BYTES.arch_into();
        for chunk in bytes.chunks(unit) {
            self.try_extend_from_slice(chunk)?;
            crate::yield_unit().await;
        }
        Ok(())
    }

    fn charge(&mut self, additional: usize) -> io::Result<()> {
        self.try_charge(additional)
            .map_err(GrowthRefusal::into_io_error)
    }

    fn try_charge(&mut self, additional: usize) -> Result<(), GrowthRefusal> {
        let written: u64 = self.bytes.len().arch_into();
        let additional: u64 = additional.arch_into();
        let target = written
            .checked_add(additional)
            .ok_or(GrowthRefusal::Unaddressable)?;
        if target > self.limit {
            let exceeded = BufferLimitExceeded {
                limit: self.limit,
                required: target,
            };
            self.limit_exceeded = Some(exceeded);
            return Err(GrowthRefusal::Limit(exceeded));
        }
        if target <= self.reservation.bytes() {
            return Ok(());
        }
        // Grow geometrically, so a serializer that writes a megabyte in small pieces takes the
        // budget a logarithmic number of times rather than once per piece, and a frame that writes
        // a hundred bytes does not hold a granule it will never use. Doubling can overshoot the
        // limit or the whole class, which is where the charge stops; only the bytes the write
        // itself needs can exceed the class.
        let doubled = self
            .reservation
            .bytes()
            .checked_mul(2)
            .unwrap_or(self.limit);
        let rounded = target
            .checked_next_multiple_of(MINIMUM_GROWTH)
            .unwrap_or(target);
        let class_capacity = self.reservation.ceiling();
        let charged = rounded
            .max(doubled)
            .min(self.limit)
            .min(class_capacity)
            .max(target);
        if let Err(refusal) = self.reservation.grow_to(charged) {
            if let AdmissionError::BudgetExhausted { .. } = refusal.current_context() {
                self.shortfall = Some(charged);
            }
            return Err(GrowthRefusal::Admission(refusal));
        }
        let reserve: usize = self.reservation.bytes().arch_into();
        if self.bytes.capacity() < reserve {
            let extra = reserve.checked_sub(self.bytes.len()).verified(
                "the charge just grew to at least the target, which covers the written bytes",
            );
            self.bytes.reserve_exact(extra);
        }
        Ok(())
    }
}

impl io::Write for BudgetedBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.charge(buf.len())?;
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// One immutable allocation and the charge that backs it, shared by every holder.
///
/// Work that produces bytes many destinations send — an encoded body, a hashed archive chunk —
/// produces them once and hands out this handle. The class is charged for the allocation once, and
/// the charge is returned when the last holder drops it, to the class or, for bytes made by
/// [`Self::from_owned_returning`], to their owner. A destination that additionally owes bytes while
/// its own delivery is outstanding reserves those separately.
#[derive(Clone, Debug)]
pub struct ChargedBytes {
    allocation: Arc<ChargedAllocation>,
    start: usize,
    end: usize,
}

#[derive(Debug)]
struct ChargedAllocation {
    bytes: Vec<u8>,
    // Held for exactly as long as `bytes` is. Its value is read only to give back room charged
    // beyond the bytes.
    reservation: Reservation,
    /// Present on bytes whose charge goes back to their owner as the allocation drops, rather than
    /// to the class.
    owner: Option<oneshot::Sender<Reservation>>,
}

impl ChargedAllocation {
    /// The allocation's whole charge, leaving it a charge of no bytes, which holds no permits.
    fn take_charge(&mut self) -> Reservation {
        let bytes = self.reservation.bytes();
        self.reservation
            .split_off(bytes)
            .assured("a charge divides off every byte it holds")
    }
}

impl Drop for ChargedAllocation {
    fn drop(&mut self) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        let charge = self.take_charge();
        // An owner that stopped waiting for its charge leaves it to the class.
        if let Err(charge) = owner.send(charge) {
            drop(charge);
        }
    }
}

/// The charge of bytes made by [`ChargedBytes::from_owned_returning`], which comes back to this
/// owner, rather than to its class, once nothing holds the bytes any more.
///
/// An owner that writes into the same room again, such as a relay delivery writing its next
/// question, or the next part of a batch its receiver asked for in parts, waits here for the room
/// while a transport still holds bytes it sent from it. No other work can take the room meanwhile,
/// so the owner never waits behind work that waits for memory of the class. Dropping this leaves the
/// charge to its class once the bytes are gone.
#[derive(Debug)]
pub struct ChargeReturn {
    charge: oneshot::Receiver<Reservation>,
}

impl ChargeReturn {
    /// The charge, once every handle of the bytes is dropped: at once when none is left. The owner
    /// drops its own handles first, since one it keeps holds the charge for as long as it lives.
    pub async fn returned(mut self) -> Reservation {
        self.wait_for_return().await
    }

    /// Wait for the charge once, retaining its receiver if the wait is cancelled.
    pub async fn wait_for_return(&mut self) -> Reservation {
        (&mut self.charge).await.assured(
            "an allocation with an owner sends its charge to the owner as it drops, nothing else \
             drops the sender, and such an allocation is never taken apart",
        )
    }
}

impl ChargedBytes {
    /// Take an allocation the caller already holds under a charge for its size, without copying
    /// it. Used where bytes arrive from somewhere that produced them whole.
    pub fn from_owned(bytes: Vec<u8>, reservation: Reservation) -> Self {
        let end = bytes.len();
        Self {
            allocation: Arc::new(ChargedAllocation {
                bytes,
                reservation,
                owner: None,
            }),
            start: 0,
            end,
        }
    }

    /// Take an allocation the caller holds under a charge, as [`Self::from_owned`] does, with the
    /// charge coming back to the caller through the returned [`ChargeReturn`] once the last handle
    /// of the bytes is dropped, rather than to its budget. The charge may cover more than the
    /// bytes: all of it comes back.
    pub fn from_owned_returning(bytes: Vec<u8>, reservation: Reservation) -> (Self, ChargeReturn) {
        let (owner, charge) = oneshot::channel();
        let end = bytes.len();
        let handle = Self {
            allocation: Arc::new(ChargedAllocation {
                bytes,
                reservation,
                owner: Some(owner),
            }),
            start: 0,
            end,
        };
        (handle, ChargeReturn { charge })
    }

    /// Return to its class the charge this allocation holds beyond its own bytes and `additional`
    /// bytes more, when this handle is the allocation's only one.
    ///
    /// Bytes that arrived under a charge for an operation larger than themselves, such as a relay
    /// body whose grant also reserved room to decode it, give the room back this way once the
    /// operation knows how much of it the data kept beside the bytes takes. An allocation another
    /// handle still shares keeps its whole charge, since that handle may still need the room.
    pub fn keep_charge_for(&mut self, additional: u64) {
        let Some(allocation) = Arc::get_mut(&mut self.allocation) else {
            return;
        };
        let own: u64 = allocation.bytes.len().arch_into();
        // Room beyond what any charge can count is beyond this charge too.
        let Some(kept) = own.checked_add(additional) else {
            return;
        };
        allocation.reservation.shrink_to(kept);
    }

    /// Lend `bytes` of the charge this allocation holds beyond its own bytes to work on them, when
    /// this handle is the allocation's only one.
    ///
    /// Bytes that arrived under a charge for an operation larger than themselves pay for that
    /// operation this way, as a relay body pays for its decoding out of its grant's charge. The
    /// operation then never asks the class for room while it holds some of the class already.
    /// [`Self::take_back`] adds the lent part to this charge again.
    ///
    /// # Errors
    ///
    /// Lends nothing and fails when the charge holds fewer bytes beyond its own. An allocation
    /// another handle still shares lends nothing either, since that handle may still need the room.
    pub fn lend(&mut self, bytes: u64) -> Result<Reservation, Report<AdmissionError>> {
        let charge = self.allocation.reservation.charge();
        let exceeds = |room| {
            Report::new(AdmissionError::ExceedsBudget {
                class: charge.as_str(),
                requested: bytes,
                capacity: room,
            })
        };
        let Some(allocation) = Arc::get_mut(&mut self.allocation) else {
            return Err(exceeds(0));
        };
        let own: u64 = allocation.bytes.len().arch_into();
        // A charge that covers only part of its bytes has no room beyond them.
        let Some(room) = allocation.reservation.bytes().checked_sub(own) else {
            return Err(exceeds(0));
        };
        if bytes > room {
            return Err(exceeds(room));
        }
        allocation.reservation.split_off(bytes)
    }

    /// Add `lent`, a part of this allocation's charge that [`Self::lend`] gave out, to the charge
    /// again, when this handle is the allocation's only one.
    ///
    /// # Errors
    ///
    /// Fails when another handle shares the allocation by now, or when `lent` belongs to another
    /// budget. `lent` then returns to its budget.
    pub fn take_back(&mut self, lent: Reservation) -> Result<(), Report<AdmissionError>> {
        let charge = self.allocation.reservation.charge();
        let Some(allocation) = Arc::get_mut(&mut self.allocation) else {
            return Err(Report::new(AdmissionError::ExceedsBudget {
                class: charge.as_str(),
                requested: lent.bytes(),
                capacity: 0,
            }));
        };
        allocation.reservation.join(lent)
    }

    /// Show this allocation's charge in `line` of the node's held memory for as long as the
    /// allocation lives, when this handle is its only one; a shared allocation keeps showing
    /// wherever its first holder put it. See [`Reservation::held_as`].
    pub fn held_as(mut self, line: &HeldLine) -> Self {
        if let Some(allocation) = Arc::get_mut(&mut self.allocation) {
            allocation.reservation.hold_as(line);
        }
        self
    }

    /// Count this allocation's charge for what `executor` counts for from now on, when this handle
    /// is its only one; a shared allocation goes on counting where its first holder took it. See
    /// [`Reservation::counted_for`].
    pub fn counted_for(mut self, executor: &Executor) -> Self {
        if let Some(allocation) = Arc::get_mut(&mut self.allocation) {
            allocation.reservation.count_for(executor);
        }
        self
    }

    /// Freeze what an incremental writer produced. The writer's unused room, and the charge that
    /// stood for it, are both released as the buffer is taken apart, so a queued frame holds its
    /// own size and nothing more.
    pub fn from_buffer(buffer: BudgetedBuffer) -> Self {
        let (bytes, reservation) = buffer.into_parts();
        Self::from_owned(bytes, reservation)
    }

    /// A window onto the same allocation, so a framed body is carried out of the frame it arrived
    /// in without copying it into a second one.
    pub fn slice(&self, start: usize, end: usize) -> Option<Self> {
        if start > end {
            return None;
        }
        let absolute_start = self.start.checked_add(start)?;
        let absolute_end = self.start.checked_add(end)?;
        if absolute_end > self.end {
            return None;
        }
        Some(Self {
            allocation: Arc::clone(&self.allocation),
            start: absolute_start,
            end: absolute_end,
        })
    }

    /// The allocation and the charge that backs it, when this handle is the allocation's only one
    /// and spans all of it, so its holder can rebuild the bytes under the same charge; the handle
    /// itself, unchanged, while another handle shares the allocation, this one covers only part of
    /// it, or the charge goes back to an owner ([`Self::from_owned_returning`]).
    pub fn try_into_parts(self) -> Result<(Vec<u8>, Reservation), Self> {
        let Self {
            allocation,
            start,
            end,
        } = self;
        // The charge of bytes with an owner goes back only to that owner.
        if start != 0 || end != allocation.bytes.len() || allocation.owner.is_some() {
            return Err(Self {
                allocation,
                start,
                end,
            });
        }
        match Arc::try_unwrap(allocation) {
            Ok(mut allocation) => {
                let bytes = std::mem::take(&mut allocation.bytes);
                Ok((bytes, allocation.take_charge()))
            }
            Err(allocation) => Err(Self {
                allocation,
                start,
                end,
            }),
        }
    }

    /// Whether two handles name the same allocation, which is how a fanout proves it encoded its
    /// body once and shared it rather than encoding it per destination.
    pub fn shares_allocation_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.allocation, &other.allocation)
    }

    pub fn len(&self) -> usize {
        self.end
            .checked_sub(self.start)
            .verified("every window is constructed with its start at or before its end")
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Deref for ChargedBytes {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.allocation.bytes[self.start..self.end]
    }
}

impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

/// Two handles are equal when they carry the same bytes: the charge behind them is bookkeeping,
/// not part of the value.
impl PartialEq for ChargedBytes {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl Eq for ChargedBytes {}

#[cfg(test)]
mod layout_tests {
    use super::{Backing, ClassCharge};

    /// A charge against the node's total takes no more room than a class charge, so a reservation,
    /// and everything that keeps one, is no larger for being able to count against the total.
    #[test]
    fn a_data_charge_fits_in_the_room_of_a_class_charge() {
        assert_eq!(
            std::mem::size_of::<Backing>(),
            std::mem::size_of::<ClassCharge>()
        );
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "charge_return_checks.rs"]
mod charge_return_checks;
