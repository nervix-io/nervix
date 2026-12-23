//! What one branch still has in motion on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** The count of a branch's messages in motion on one node, when the last one the branch
//!   had accepted was finished, and the fence that keeps a draining branch from starting anything
//!   new.
//! - **Depends on.** The branch's key and lifetime, the domain's clock, and a leaf lock.
//! - **Must not know.** Records, relays, tasks, acknowledgement trees, the interconnect, or how a
//!   partition decides a branch's lifetime.
//!
//! A branch is drained when nothing of it is in motion on any node. Whatever moves a branch's
//! messages carries a [`BranchHold`] with them, and the branch counts the holds of this node. A
//! message that changes hands takes its hold along, or the next holder takes its own before the
//! previous one lets go, so a message in motion is counted at every moment. The partition's owner
//! reads the count of each node and alone decides that the branch is drained.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "counts what a branch's messages keep in motion")
)]

use meticulous::OptionExt as _;
use nervix_branches::NodeWork;
use nervix_models::Timestamp;
use nervix_primitives::sync::{Arc, Notify, blocking};

use super::{BranchKey, DomainClockLifecycle};

const HOLDS_FIT_IN_MEMORY: &str =
    "every counted hold is an in-memory object, so their count fits in usize";

/// Where what a branch has in motion came from.
///
/// The order says which of two holds of one branch covers both: the accepted one. It keeps the
/// branch's `TTL` from counting, and what the branch made by itself does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum WorkOrigin {
    /// The branch made it without input: its generator's output, or what a guest emitted at a
    /// timeout of its own. It is delivered before the branch is removed and keeps no branch alive.
    Generated,
    /// The branch accepted it, or made it of what it accepted.
    Accepted,
}

/// What the partition decided about a branch, as this node last heard it.
#[derive(Debug, Clone)]
pub(crate) enum BranchStanding {
    /// The branch takes input and makes output.
    Living,
    /// The branch takes nothing new and makes nothing new. It finishes what it has in motion, and
    /// then the partition removes it. This wakes whoever looks for finished branches here.
    Draining(Arc<Notify>),
    /// The partition removed the branch.
    Removed,
}

/// Names one installed view of a partition on this node, by the generation it was installed as.
///
/// A key can move to another partition, and a partition's view can be installed again, while the
/// branch and what it has in motion stay. The view that took the branch over last decides about it,
/// so a late decision of an earlier one changes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DecidingView(pub(crate) u64);

/// One branch's count of what it has in motion on this node. Clones are handles on the one count.
///
/// The branch owns it: the node's view of the partition's table holds it in the branch's entry, and
/// every task that moves the branch's messages keeps the handle it resolved when it was bound.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "every holder of the branch's messages on this node changes the branch's one \
                  count",
        key = "one branch incarnation on this node",
        bound = "a constant number of field updates and at most one clock reading; the guard \
                 never crosses an await and no other lock is taken under it"
    )
)]
#[derive(Clone)]
pub(crate) struct BranchWork(Arc<CountedBranch>);

struct CountedBranch {
    key: BranchKey,
    incarnation: u64,
    /// The clock of the branch's domain, by which its `TTL` counts.
    clock: DomainClockLifecycle,
    count: blocking::Mutex<WorkCount>,
    /// Wakes whoever waits for the partition's next decision about the branch.
    decided: Notify,
}

#[derive(Debug)]
struct WorkCount {
    accepted: usize,
    generated: usize,
    taken: u64,
    /// When the last accepted message was finished here.
    finished_at: Option<Timestamp>,
    /// Whether the domain's clock could not say when that was. The first reading that it answers
    /// counts as that moment then, and until then the message counts as unfinished.
    finish_undated: bool,
    /// Whether the draining branch was finished, here or on another node that said so, and nobody
    /// has looked at it since.
    finished: bool,
    standing: BranchStanding,
    /// The view whose decisions `standing` follows.
    decided_by: DecidingView,
}

/// Keeps the messages it travels with counted in their branch, until its last clone is dropped.
#[derive(Debug, Clone)]
pub(crate) struct BranchHold(Arc<HeldWork>);

#[derive(Debug)]
struct HeldWork {
    branch: BranchWork,
    origin: WorkOrigin,
}

impl std::fmt::Debug for BranchWork {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BranchWork")
            .field("key", &self.0.key)
            .field("incarnation", &self.0.incarnation)
            .field("count", &*self.0.count.lock())
            .finish()
    }
}

impl WorkCount {
    fn is_idle(&self) -> bool {
        self.accepted == 0 && self.generated == 0
    }

    fn of(&mut self, origin: WorkOrigin) -> &mut usize {
        match origin {
            WorkOrigin::Accepted => &mut self.accepted,
            WorkOrigin::Generated => &mut self.generated,
        }
    }

    fn take(&mut self, origin: WorkOrigin) {
        let held = self.of(origin);
        *held = held.checked_add(1).assured(HOLDS_FIT_IN_MEMORY);
        self.taken = self
            .taken
            .checked_add(1)
            .assured("a branch takes fewer than 2^64 holds in its lifetime");
    }

    /// Mark the branch as finished, if it drains. Returns whom to wake for it then.
    fn mark_finished(&mut self) -> Option<Arc<Notify>> {
        let BranchStanding::Draining(looking) = &self.standing else {
            return None;
        };
        let looking = looking.clone();
        self.finished = true;
        Some(looking)
    }
}

impl BranchWork {
    /// The count of a branch this node has just learned of from `view`. It lives, and has nothing
    /// in motion here.
    pub(crate) fn new(
        key: BranchKey,
        incarnation: u64,
        view: DecidingView,
        clock: DomainClockLifecycle,
    ) -> Self {
        Self(Arc::new(CountedBranch {
            key,
            incarnation,
            clock,
            count: blocking::Mutex::new(WorkCount {
                accepted: 0,
                generated: 0,
                taken: 0,
                finished_at: None,
                finish_undated: false,
                finished: false,
                standing: BranchStanding::Living,
                decided_by: view,
            }),
            decided: Notify::new(),
        }))
    }

    /// The count of a branch the partition's table does not hold any more, for a part that outlived
    /// it here and starts nothing before it ends.
    pub(crate) fn removed(
        key: BranchKey,
        incarnation: u64,
        view: DecidingView,
        clock: DomainClockLifecycle,
    ) -> Self {
        let work = Self::new(key, incarnation, view, clock);
        work.decide(view, BranchStanding::Removed);
        work
    }

    pub(crate) fn incarnation(&self) -> u64 {
        self.0.incarnation
    }

    /// Whether both handles name the same count.
    pub(crate) fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Count something new: input an entry point accepted for the branch, or output the branch
    /// makes by itself. `None` once the branch is draining or removed, when it starts nothing.
    pub(crate) fn start(&self, origin: WorkOrigin) -> Option<BranchHold> {
        {
            let mut count = self.0.count.lock();
            if !matches!(count.standing, BranchStanding::Living) {
                return None;
            }
            count.take(origin);
        }
        Some(self.hold(origin))
    }

    /// Count something the branch already had in motion: a batch another node still holds until
    /// this one took it, a row a previous owner of the part handed over, or what the branch makes
    /// of a message it counts. A draining branch finishes these too.
    pub(crate) fn carry_on(&self, origin: WorkOrigin) -> BranchHold {
        self.0.count.lock().take(origin);
        self.hold(origin)
    }

    fn hold(&self, origin: WorkOrigin) -> BranchHold {
        BranchHold(Arc::new(HeldWork {
            branch: self.clone(),
            origin,
        }))
    }

    /// What the branch has in motion on this node now.
    pub(crate) fn read(&self) -> NodeWork {
        let mut count = self.0.count.lock();
        if count.finish_undated {
            self.date_finish(&mut count);
        }
        let draining = !matches!(count.standing, BranchStanding::Living);
        NodeWork {
            draining,
            // The owner compares the time of the finish with the branch's `TTL`, so a finish without
            // a time must not read as an older one. A draining branch's `TTL` has passed already.
            accepted: count.accepted > 0 || (count.finish_undated && !draining),
            generated: count.generated > 0,
            taken: count.taken,
            finished_at: count.finished_at,
        }
    }

    /// Whether [`Self::start`] would count something new now.
    pub(crate) fn is_living(&self) -> bool {
        matches!(self.0.count.lock().standing, BranchStanding::Living)
    }

    /// Whether the partition removed the branch, so that its parts take nothing of it any more.
    pub(crate) fn is_removed(&self) -> bool {
        matches!(self.0.count.lock().standing, BranchStanding::Removed)
    }

    /// Completes once the branch lives. A draining branch lives again when its partition gets
    /// another owner, which starts from a record of the branch that does not say it was draining.
    pub(crate) async fn lives(&self) {
        loop {
            let decided = self.0.decided.notified();
            if self.is_living() {
                return;
            }
            decided.await;
        }
    }

    /// Completes once the branch takes nothing new any more: it is draining, or removed already.
    pub(crate) async fn drains(&self) {
        loop {
            let decided = self.0.decided.notified();
            if !self.is_living() {
                return;
            }
            decided.await;
        }
    }

    /// Completes once the partition has removed the branch.
    pub(crate) async fn ends(&self) {
        loop {
            let decided = self.0.decided.notified();
            if self.is_removed() {
                return;
            }
            decided.await;
        }
    }

    /// The partition behind `view` took the branch in, so `view` decides about it from now on. The
    /// branch lives until it does.
    pub(crate) fn take_over(&self, view: DecidingView) {
        self.0.count.lock().decided_by = view;
        self.decide(view, BranchStanding::Living);
    }

    /// `next` was installed in place of `view`. It decides about the branch if `view` did, and
    /// until it does the last decision stands.
    pub(crate) fn succeed(&self, view: DecidingView, next: DecidingView) {
        let mut count = self.0.count.lock();
        if count.decided_by == view {
            count.decided_by = next;
        }
    }

    /// Record what the partition behind `view` decided about the branch, unless another view has
    /// taken the branch over since.
    ///
    /// The partition's owner reads every node's count after each of them recorded that the branch
    /// is draining, so nothing the branch would have started by itself can escape that reading.
    pub(crate) fn decide(&self, view: DecidingView, standing: BranchStanding) {
        {
            let mut count = self.0.count.lock();
            if count.decided_by != view {
                return;
            }
            count.standing = standing;
            count.finished = false;
        }
        self.0.decided.notify_waiters();
    }

    /// Have the partition look at the branch again, if it drains: another node finished the last it
    /// had of it, or something passed between two nodes while they were asked. The caller wakes
    /// whoever looks.
    pub(crate) fn note_finished(&self) {
        self.0.count.lock().mark_finished();
    }

    /// Mark the branch as finished once more, if it drains and has nothing in motion here. Whoever
    /// was to hear of it before can have been replaced since. The caller wakes whoever looks.
    pub(crate) fn repeat_finish(&self) {
        let mut count = self.0.count.lock();
        if count.is_idle() {
            count.mark_finished();
        }
    }

    /// Whether the draining branch was finished since the last call.
    pub(crate) fn take_finished(&self) -> bool {
        std::mem::take(&mut self.0.count.lock().finished)
    }

    fn date_finish(&self, count: &mut WorkCount) {
        match self.0.clock.execution_snapshot() {
            Ok(snapshot) => {
                count.finished_at = Some(snapshot.now());
                count.finish_undated = false;
            }
            Err(_) => count.finish_undated = true,
        }
    }

    fn finish(&self, origin: WorkOrigin) {
        let looking = {
            let mut count = self.0.count.lock();
            let held = count.of(origin);
            *held = held
                .checked_sub(1)
                .assured("each hold is counted when it is taken and leaves the count once");
            if origin == WorkOrigin::Accepted && count.accepted == 0 {
                self.date_finish(&mut count);
            }
            if count.is_idle() {
                count.mark_finished()
            } else {
                None
            }
        };
        if let Some(looking) = looking {
            looking.notify_one();
        }
    }
}

impl Drop for HeldWork {
    fn drop(&mut self) {
        self.branch.finish(self.origin);
    }
}

impl BranchHold {
    pub(crate) fn origin(&self) -> WorkOrigin {
        self.0.origin
    }

    pub(crate) fn branch(&self) -> &BranchWork {
        &self.0.branch
    }

    fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Whether both holds count in one branch.
    pub(crate) fn counts_in_the_branch_of(&self, other: &Self) -> bool {
        self.0.branch.is(&other.0.branch)
    }

    /// Has this hold stand for the messages of `other` too, when both count in one branch. The
    /// branch stays counted for as long as either would have kept it, by the accepted hold if there
    /// is one. The hold of another branch comes back.
    pub(crate) fn cover(&mut self, other: Self) -> Result<(), Self> {
        if !self.counts_in_the_branch_of(&other) {
            return Err(other);
        }
        if other.0.origin > self.0.origin {
            *self = other;
        }
        Ok(())
    }
}

/// The holds of messages that travel together outside a batch.
///
/// A message has the hold of its own branch. A set that stands for messages of several branches,
/// such as an emitter's one request for what several branches sent, keeps the hold of each.
#[derive(Debug, Clone, Default)]
pub(crate) enum BranchHolds {
    #[default]
    None,
    One(BranchHold),
    /// On the heap, because the acknowledgement set of every row has room for this type.
    Several(Box<HoldsOfBranches>),
}

/// The holds of messages of several branches.
#[derive(Debug, Clone)]
pub(crate) struct HoldsOfBranches {
    earlier: Vec<BranchHold>,
    /// The latest one. Messages of one batch follow one another, so their one hold is met again
    /// here.
    last: BranchHold,
}

impl BranchHolds {
    /// Whether one of the messages came of what its branch accepted. `None` when no branch counts
    /// them.
    pub(crate) fn origin(&self) -> Option<WorkOrigin> {
        self.iter().map(BranchHold::origin).max()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &BranchHold> {
        let (earlier, last): (&[BranchHold], _) = match self {
            Self::None => (&[], None),
            Self::One(hold) => (&[], Some(hold)),
            Self::Several(holds) => (&holds.earlier, Some(&holds.last)),
        };
        earlier.iter().chain(last)
    }

    pub(crate) fn add(&mut self, hold: BranchHold) {
        *self = match std::mem::take(self) {
            Self::None => Self::One(hold),
            Self::One(mut first) => match first.cover(hold) {
                Ok(()) => Self::One(first),
                Err(hold) => Self::Several(Box::new(HoldsOfBranches {
                    earlier: vec![first],
                    last: hold,
                })),
            },
            Self::Several(mut holds) => {
                if let Err(hold) = holds.last.cover(hold) {
                    let earlier = std::mem::replace(&mut holds.last, hold);
                    holds.earlier.push(earlier);
                }
                Self::Several(holds)
            }
        };
    }

    pub(crate) fn extend(&mut self, holds: Self) {
        match holds {
            Self::None => {}
            Self::One(hold) => self.add(hold),
            Self::Several(holds) => {
                let HoldsOfBranches { earlier, last } = *holds;
                for hold in earlier {
                    self.add(hold);
                }
                self.add(last);
            }
        }
    }
}

/// The branches that wait for the answer to one message, the one that passed it on last first.
///
/// A message that an attached reingestor passes on leaves its branch and enters another one, and
/// its branch waits until the answer has come back. The acknowledgement share that brings the
/// answer keeps these holds.
#[derive(Debug, Clone)]
pub(crate) struct AwaitingBranches(Arc<AwaitingBranch>);

#[derive(Debug)]
struct AwaitingBranch {
    hold: BranchHold,
    before: Option<AwaitingBranches>,
}

impl AwaitingBranches {
    pub(crate) fn new(hold: BranchHold, before: Option<AwaitingBranches>) -> Self {
        Self(Arc::new(AwaitingBranch { hold, before }))
    }

    /// Whether these are the branches [`Self::new`] would name for `hold` and `before`, so that the
    /// messages of one batch share them.
    pub(crate) fn names(&self, hold: &BranchHold, before: Option<&AwaitingBranches>) -> bool {
        self.0.hold.is(hold)
            && match (&self.0.before, before) {
                (None, None) => true,
                (Some(own), Some(other)) => Arc::ptr_eq(&own.0, &other.0),
                (None, Some(_)) | (Some(_), None) => false,
            }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "explores the count's interleavings")
)]
mod shuttle_tests;
