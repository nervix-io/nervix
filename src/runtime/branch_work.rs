//! What one branch still has in motion on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** The count of a branch's messages in motion on one node, when the last one the branch
//!   had accepted was finished, what the tables on this node say about the branch, and the fence
//!   that keeps a draining branch from starting anything new.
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

/// What a partition's table says about a branch it holds.
#[derive(Debug, Clone)]
pub(crate) enum BranchStanding {
    /// The branch takes input and makes output.
    Living,
    /// The branch takes nothing new and makes nothing new. It finishes what it has in motion, and
    /// then the partition removes it. This wakes whoever looks for finished branches here.
    Draining(Arc<Notify>),
    /// The partition gave the branch to another one, whose table says what becomes of it. It holds
    /// the branch only until that one has taken it.
    Released,
}

/// Names one installed view of a partition on this node, by the generation it was installed as.
///
/// The tables of several views can name one branch: that of the partition its key leaves and that
/// of the one that takes the key over, and that of a partition's earlier epoch, which goes on until
/// the cluster has activated the next one. The branch keeps what each of them says apart, so a late
/// decision of one takes nothing back that another one says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ViewGeneration(pub(crate) u64);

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
    naming: Naming,
}

/// Which tables on this node name a branch, and what they say about it.
#[derive(Debug)]
enum Naming {
    /// No table has named the branch here yet: its rows, or a part of it, came first. It takes
    /// input and makes output like a living one, but only the partition's owner knows whether it
    /// still exists.
    Unnamed,
    /// At least one table holds the branch.
    Named(Vec<TableWord>),
    /// The branch is over: no table that decides about it holds it any more.
    Over(BranchEnd),
}

/// How a branch that is over came to its end, as far as the tables on this node tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BranchEnd {
    /// The partition decided it: the branch's `TTL` passed, the partition made room for another
    /// one, or another partition has the branch.
    Decided,
    /// Nobody decided it. The partition's owner was lost, and the next one went on from a copy of
    /// the registry that was made before the branch began.
    Lost,
    /// The table that let the branch go had never named it here, so it does not tell.
    Unknown,
}

/// What the table of one view says about a branch.
#[derive(Debug)]
struct TableWord {
    view: ViewGeneration,
    standing: BranchStanding,
    /// Whether whoever said so would tell this node otherwise. The word of a table that is gone
    /// stands only while no other one decides about the branch: the view was installed anew and has
    /// yet to get its table, or it gave back one that nobody kept up to date.
    is_current: bool,
    /// Whether the draining branch was finished, here or on another node that said so, and nobody
    /// behind this view has looked at it since.
    finished: bool,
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
    fn mark_finished(&mut self) -> Vec<Arc<Notify>> {
        let mut looking = Vec::new();
        if self.naming.is_living() {
            return looking;
        }
        let Naming::Named(words) = &mut self.naming else {
            return looking;
        };
        for word in words {
            if let BranchStanding::Draining(partition) = &word.standing {
                looking.push(partition.clone());
                word.finished = true;
            }
        }
        looking
    }
}

impl Naming {
    /// Whether the branch takes input and makes output. It does while one table says that it
    /// lives. One that only the partition its key has left still names goes on too, until the
    /// partition that takes the key over names it.
    ///
    /// A table that is gone is not asked once another one decides. The partition a key has left
    /// can have said last that the branch lives, on a node that hears of it no more.
    fn is_living(&self) -> bool {
        let words = match self {
            Self::Unnamed => return true,
            Self::Over(_) => return false,
            Self::Named(words) => words,
        };
        let is_decided = words.iter().any(|word| word.is_current && word.decides());
        let mut drains = false;
        for word in words {
            if is_decided && !word.is_current {
                continue;
            }
            match word.standing {
                BranchStanding::Living => return true,
                BranchStanding::Draining(_) => drains = true,
                BranchStanding::Released => {}
            }
        }
        !drains
    }

    /// What the table of `view` says, if it names the branch.
    ///
    /// Few tables name one branch: those of the partition its key leaves and of the one that takes
    /// the key over, each in the epochs that the cluster has not retired yet.
    fn word_of(&mut self, view: ViewGeneration) -> Option<&mut TableWord> {
        let Self::Named(words) = self else {
            return None;
        };
        words.iter_mut().find(|word| word.view == view)
    }

    /// The table of `view` holds the branch, as `standing`.
    fn hear(&mut self, view: ViewGeneration, standing: BranchStanding) {
        self.put(TableWord {
            view,
            standing,
            is_current: true,
            finished: false,
        });
    }

    /// Keep `said` as the one word of its view.
    fn put(&mut self, said: TableWord) {
        if let Some(word) = self.word_of(said.view) {
            *word = said;
        } else if let Self::Named(words) = self {
            words.push(said);
        } else {
            *self = Self::Named(vec![said]);
        }
    }

    /// The partition behind `view` says that the branch takes nothing new any more, to a node that
    /// has no table of it. `partition` is whom to wake when the branch is finished here. What was
    /// finished since the partition began to drain the branch is still to be looked at.
    fn close(&mut self, view: ViewGeneration, partition: &Arc<Notify>) {
        if matches!(self, Self::Over(_)) {
            return;
        }
        let finished = self.word_of(view).is_some_and(|word| word.finished);
        self.put(TableWord {
            view,
            standing: BranchStanding::Draining(partition.clone()),
            is_current: true,
            finished,
        });
    }

    /// The table of `view` does not hold the branch, and `end` is how the branch ended by what that
    /// table tells. It ends the branch unless another table decides about it, which one that only
    /// gave the branch away does not.
    ///
    /// A branch that the table before drained or had given away was leaving the partition by the
    /// partition's own decision, whatever became of its owner afterwards.
    fn lose(&mut self, view: ViewGeneration, end: BranchEnd) {
        let end = match self.word_of(view).map(|word| &word.standing) {
            Some(BranchStanding::Draining(_) | BranchStanding::Released) => BranchEnd::Decided,
            Some(BranchStanding::Living) | None => end,
        };
        match self {
            // The table that ended the branch told how, and a later one knows no better.
            Self::Over(_) => return,
            Self::Named(words) => {
                words.retain(|word| word.view != view);
                if words.iter().any(TableWord::decides) {
                    return;
                }
            }
            Self::Unnamed => {}
        }
        *self = Self::Over(end);
    }

    /// Nobody goes by the table of `view` any more. That ends the branch only if no other table
    /// holds it, because the partition a branch is given to can be about to name it.
    fn withdraw(&mut self, view: ViewGeneration) {
        let Self::Named(words) = self else {
            return;
        };
        words.retain(|word| word.view != view);
        if words.is_empty() {
            *self = Self::Over(BranchEnd::Unknown);
        }
    }

    /// How the branch ended, or nothing while a table holds it. Of one that no table has named here
    /// nobody can tell.
    fn end(&self) -> Option<BranchEnd> {
        match self {
            Self::Unnamed => Some(BranchEnd::Unknown),
            Self::Named(_) => None,
            Self::Over(end) => Some(*end),
        }
    }
}

impl TableWord {
    /// Whether the partition behind the view decides what becomes of the branch.
    fn decides(&self) -> bool {
        !matches!(self.standing, BranchStanding::Released)
    }

    /// Has whoever is behind the view look at the branch, if their table drains it.
    fn mark_finished(&mut self) {
        self.finished = matches!(self.standing, BranchStanding::Draining(_));
    }
}

impl BranchWork {
    /// The count of a branch this node has just learned of from the table of `view`. It lives, and
    /// has nothing in motion here.
    pub(crate) fn new(
        key: BranchKey,
        incarnation: u64,
        view: ViewGeneration,
        clock: DomainClockLifecycle,
    ) -> Self {
        let named = Naming::Named(vec![TableWord {
            view,
            standing: BranchStanding::Living,
            is_current: true,
            finished: false,
        }]);
        Self::with(key, incarnation, clock, named)
    }

    /// The count of a branch whose rows, or a part of it, came to this node before a table that
    /// names it.
    pub(crate) fn unnamed(key: BranchKey, incarnation: u64, clock: DomainClockLifecycle) -> Self {
        Self::with(key, incarnation, clock, Naming::Unnamed)
    }

    /// The count of a branch that is over, for what outlived it here. Nothing starts in it, unless
    /// a table names the branch after all.
    pub(crate) fn removed(key: BranchKey, incarnation: u64, clock: DomainClockLifecycle) -> Self {
        Self::with(key, incarnation, clock, Naming::Over(BranchEnd::Unknown))
    }

    fn with(key: BranchKey, incarnation: u64, clock: DomainClockLifecycle, naming: Naming) -> Self {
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
                naming,
            }),
            decided: Notify::new(),
        }))
    }

    pub(crate) fn incarnation(&self) -> u64 {
        self.0.incarnation
    }

    /// Whether both handles name the same count.
    pub(crate) fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Whether nobody would miss the count: this is its only handle, and nothing was ever counted
    /// here. The caller sees to it that nobody gets another handle meanwhile.
    ///
    /// A count that took something is missed even when it is idle again, because the partition's
    /// owner compares how much a node took between two questions.
    pub(crate) fn is_unused(&self) -> bool {
        Arc::strong_count(&self.0) == 1 && self.0.count.lock().taken == 0
    }

    /// Count something new: input an entry point accepted for the branch, or output the branch
    /// makes by itself. `None` once the branch is draining or removed, when it starts nothing.
    pub(crate) fn start(&self, origin: WorkOrigin) -> Option<BranchHold> {
        {
            let mut count = self.0.count.lock();
            if !count.naming.is_living() {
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
        let draining = !count.naming.is_living();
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
        self.0.count.lock().naming.is_living()
    }

    /// Whether a table on this node has said what became of the branch. Until then nobody here
    /// knows whether it still exists.
    fn is_named(&self) -> bool {
        !matches!(self.0.count.lock().naming, Naming::Unnamed)
    }

    /// Whether a table on this node holds the branch, draining or not.
    pub(crate) fn is_held(&self) -> bool {
        matches!(self.0.count.lock().naming, Naming::Named(_))
    }

    /// Whether the branch is over, so that its parts take nothing of it any more.
    pub(crate) fn is_removed(&self) -> bool {
        matches!(self.0.count.lock().naming, Naming::Over(_))
    }

    /// How the branch ended, for a unit that ends its part of it because the partition's table does
    /// not name it. Nothing while a table on this node holds the branch.
    pub(crate) fn end(&self) -> Option<BranchEnd> {
        self.0.count.lock().naming.end()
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

    /// Completes once a table on this node has said what became of the branch.
    pub(crate) async fn named(&self) {
        loop {
            let decided = self.0.decided.notified();
            if self.is_named() {
                return;
            }
            decided.await;
        }
    }

    /// Completes once the branch is over.
    pub(crate) async fn ends(&self) {
        loop {
            let decided = self.0.decided.notified();
            if self.is_removed() {
                return;
            }
            decided.await;
        }
    }

    /// Record that the table of `view` holds the branch, and as what.
    ///
    /// The partition's owner reads every node's count after each of them recorded that the branch
    /// is draining, so nothing the branch would have started by itself can escape that reading.
    pub(crate) fn decide(&self, view: ViewGeneration, standing: BranchStanding) {
        self.0.count.lock().naming.hear(view, standing);
        self.0.decided.notify_waiters();
    }

    /// Record that the partition behind `view`, whose table this node does not have, says that the
    /// branch takes nothing new any more, and return what it has in motion here then. Whoever
    /// looks for finished branches is woken through `partition`.
    ///
    /// Nothing starts in the branch after the reading, as after [`Self::decide`].
    pub(crate) fn close(&self, view: ViewGeneration, partition: &Arc<Notify>) -> NodeWork {
        self.0.count.lock().naming.close(view, partition);
        self.0.decided.notify_waiters();
        self.read()
    }

    /// Record that the table of `view` is gone, which nobody kept up to date. What it said stands
    /// until another table decides about the branch.
    pub(crate) fn outdate(&self, view: ViewGeneration) {
        if let Some(word) = self.0.count.lock().naming.word_of(view) {
            word.is_current = false;
        }
        self.0.decided.notify_waiters();
    }

    /// Record that the table of `view` does not hold the branch, which ended by `end` as far as
    /// that table tells.
    pub(crate) fn let_go(&self, view: ViewGeneration, end: BranchEnd) {
        self.0.count.lock().naming.lose(view, end);
        self.0.decided.notify_waiters();
    }

    /// Record that nobody goes by the table of `view` any more. A branch that waits for a table to
    /// name it goes on waiting.
    pub(crate) fn withdraw(&self, view: ViewGeneration) {
        self.0.count.lock().naming.withdraw(view);
        self.0.decided.notify_waiters();
    }

    /// Whether the table of `view` holds the branch, or is yet to come in place of one that did.
    pub(crate) fn follows(&self, view: ViewGeneration) -> bool {
        self.0.count.lock().naming.word_of(view).is_some()
    }

    /// `next` was installed in place of `view`, which nobody follows any more. What the table of
    /// `view` said stands until that of `next` arrives, or another table decides about the branch.
    pub(crate) fn succeed(&self, view: ViewGeneration, next: ViewGeneration) {
        if let Some(word) = self.0.count.lock().naming.word_of(view) {
            word.view = next;
            word.is_current = false;
        }
        self.0.decided.notify_waiters();
    }

    /// `other` goes on beside `view` or in its place, and its own table has not arrived. Until it
    /// does, or another table decides about the branch, what the table of `view` says now is the
    /// word of `other` too, if that has none.
    pub(crate) fn share(&self, view: ViewGeneration, other: ViewGeneration) {
        let mut count = self.0.count.lock();
        if count.naming.word_of(other).is_some() {
            return;
        }
        let Some(word) = count.naming.word_of(view) else {
            return;
        };
        let standing = word.standing.clone();
        count.naming.put(TableWord {
            view: other,
            standing,
            is_current: false,
            finished: false,
        });
    }

    /// Have the partition behind `view` look at the branch again, if it drains it: another node
    /// finished the last it had of it, or something passed between two nodes while they were asked.
    /// The caller wakes whoever looks.
    pub(crate) fn note_finished(&self, view: ViewGeneration) {
        if let Some(word) = self.0.count.lock().naming.word_of(view) {
            word.mark_finished();
        }
    }

    /// Mark the branch as finished once more for the partition behind `view`, if it drains and has
    /// nothing in motion here. Whoever was to hear of it before can have been replaced since. The
    /// caller wakes whoever looks.
    pub(crate) fn repeat_finish(&self, view: ViewGeneration) {
        let mut count = self.0.count.lock();
        if !count.is_idle() || count.naming.is_living() {
            return;
        }
        if let Some(word) = count.naming.word_of(view) {
            word.mark_finished();
        }
    }

    /// Whether the branch, which the partition behind `view` drains, was finished since the last
    /// call.
    pub(crate) fn take_finished(&self, view: ViewGeneration) -> bool {
        match self.0.count.lock().naming.word_of(view) {
            Some(word) => std::mem::take(&mut word.finished),
            None => false,
        }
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
                Vec::new()
            }
        };
        for partition in looking {
            partition.notify_one();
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
