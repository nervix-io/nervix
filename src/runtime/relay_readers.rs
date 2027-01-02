//! What the readers of a relay have not taken yet.
//!
//! Layer: data plane.
//!
//! - **Owns.** A batch that a branch's part of a relay stored once for all of its readers, each
//!   reader's unread share of it, the counts of unread batches a drain reads, the handle a runtime
//!   reader takes its batches through, and how long a reader's registration lives.
//! - **Depends on.** The relay channel's places and inboxes, relay batches with their
//!   acknowledgement shares, a node's quiesce counters, and where the branches of a reader keep the
//!   batches that each of them reads for itself.
//! - **Must not know.** How a batch got into the relay, which node owns the relay, or what a reader
//!   does with a batch.
//!
//! A reader holds the place of a batch until it takes the batch. The place is free again once every
//! reader took it, so the slowest reader of a branch is what holds that branch's senders back. A
//! reader that is gone holds nobody back: its registration ends with the last end of it that
//! anybody holds, and refuses what it leaves unread.
//!
//! A batch that its reader never takes is answered while it still counts as unread. So a stop that
//! finds it gone from the relay finds the answer on its way.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch a relay hands over passes through its readers' retained inboxes"
    )
)]

use nervix_primitives::{
    sync::blocking::OnceLock,
    task::{TaskTracker, TaskTrackerToken},
};
use nervix_relay_channel::{Inbox, Next, Place, Ticket};

use super::{
    relay_branch_readers::{ReaderBranches, WaitingBatch},
    *,
};
use crate::runtime_drain_count::DrainCount;

/// A batch a branch's part of a relay stored once. It holds one share of every acknowledgement for
/// each attached reader, and that reader answers the share.
#[derive(Debug)]
pub(super) struct StoredBatch {
    batch: RelayRecordBatch,
    /// Keeps the part that stored the batch in its branch until the last reader let go of it. A
    /// node that only serves sessions has no part of the branch.
    part: Option<PartUse>,
}

impl StoredBatch {
    pub(super) fn new(batch: RelayRecordBatch, part: Option<PartUse>) -> Arc<Self> {
        Arc::new(Self { batch, part })
    }

    /// The rows after the first `taken` as a stored batch of their own, or nothing when no row is
    /// left. They keep their shares, their positions in the relay and the part that stored them.
    pub(super) fn rest_after(&self, taken: usize) -> Option<Arc<Self>> {
        let left = self
            .batch
            .acks
            .len()
            .checked_sub(taken)
            .verified("a reader takes no more rows than the batch has");
        if left == 0 {
            return None;
        }
        let mut rest = self
            .batch
            .slice(taken, left)
            .verified("the rows after those a reader took lie within the batch");
        if let Some(hold) = &self.batch.relay_hold {
            rest.relay_hold =
                hold.rest_after(taken.arch_into(), rest.message_count(), rest.held_bytes());
        }
        Some(Self::new(rest, self.part.clone()))
    }

    pub(super) fn batch(&self) -> &RelayRecordBatch {
        &self.batch
    }

    /// Brings the shares this batch holds from the `had` it was stored with for some of its readers
    /// to the `needs` those readers have now, before any of them is answered.
    pub(super) fn match_shares(&self, had: usize, needs: usize) {
        if let Some(missing) = needs.checked_sub(had).filter(|missing| *missing > 0) {
            // The shares count from here on. Each reader answers one through its own clone, and
            // dropping this one answers none.
            drop(self.batch.attached_for_receivers(missing));
        } else if let Some(left_over) = had.checked_sub(needs).filter(|left_over| *left_over > 0) {
            self.batch.release_shares_as_done(left_over);
        }
    }

    /// Answers one of the shares this batch holds as not processed, for `refusal`.
    pub(super) fn refuse_share(&self, refusal: &RelayRefusal) {
        let reason = refusal.to_string();
        for acks in &self.batch.acks {
            acks.no_ack(reason.clone());
        }
    }

    /// Records that a drop destroys a reader before it took this batch. Says whether the drop
    /// destroys the relay too, which then reports what it held itself.
    fn record_departure(&self) -> bool {
        match &self.batch.relay_hold {
            Some(hold) => hold.record_departure(),
            None => false,
        }
    }

    /// The batch as one reader of `mode` takes it, still counted among what the relay holds.
    fn for_reader(stored: Arc<Self>, mode: AckMode) -> RelayRecordBatch {
        match mode {
            AckMode::Attached => match Arc::try_unwrap(stored) {
                Ok(stored) => stored.batch,
                Err(stored) => stored.batch.clone(),
            },
            AckMode::Detached => {
                let mut batch = stored.batch.detached();
                batch.relay_hold = stored.batch.relay_hold.clone();
                batch
            }
        }
    }
}

/// How many batches one runtime reader of a relay has not taken. A drain reads it for the graph
/// node that reads, and the relay's own count of unread batches moves with it.
///
/// The handle stays the same while a swap replaces the reader, so a count read before the swap
/// goes on to cover what the replacement has yet to take.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ReaderBacklog {
    counts: Arc<BacklogCounts>,
    /// A branch reader's unit can leave this queue for its replacement. This reference belongs
    /// only to the view the unit observes. The registration's own counter holds no reference back.
    waiting_with_unit: Option<Arc<ReaderRegistration>>,
}

#[derive(Debug)]
struct BacklogCounts {
    reader: DrainCount,
    /// Every runtime reader of the relay on this node counts here too. Drains observe this one.
    relay: Arc<DrainCount>,
}

impl ReaderBacklog {
    fn new(relay: Arc<DrainCount>) -> Self {
        Self {
            counts: Arc::new(BacklogCounts {
                reader: DrainCount::default(),
                relay,
            }),
            waiting_with_unit: None,
        }
    }

    pub(super) fn for_branches(registration: &Arc<ReaderRegistration>) -> Self {
        Self {
            counts: registration.backlog.counts.clone(),
            waiting_with_unit: Some(registration.clone()),
        }
    }

    /// The batches handed to this reader that it has not taken.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.counts.reader.load(Ordering::Acquire)
    }

    /// The unread batches after setting aside the ones still waiting to reach a branch task. The
    /// caller has fenced deliveries and the unit no longer starts reading from the waiting queue.
    /// Read the total first, so a batch that returns from a branch to the unit stays accounted for
    /// until it is safe to leave it there.
    pub(super) fn len_for_branch_tasks(&self) -> usize {
        let total = self.len();
        let Some(registration) = &self.waiting_with_unit else {
            return total;
        };
        let waiting = registration.unread.len();
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "the two counts are read separately and there cannot be negative unread branch work",
            total.saturating_sub(waiting)
        )
    }

    fn enter(&self) -> BacklogEntry {
        self.counts.relay.add(1);
        self.counts.reader.add(1);
        BacklogEntry(self.counts.clone())
    }
}

/// One unread batch in its reader's count and in its relay's.
#[derive(Debug)]
struct BacklogEntry(Arc<BacklogCounts>);

impl Drop for BacklogEntry {
    fn drop(&mut self) {
        self.0.reader.subtract(1);
        self.0.relay.subtract(1);
    }
}

/// One reader's share of a stored batch, until that reader takes the batch.
///
/// Whoever holds it decides what becomes of the share. One that is dropped undecided, as when a
/// node ends with batches nobody will read, answers the acknowledgements as not processed.
#[derive(Debug)]
#[must_use = "an unread batch that is dropped answers its records as not processed"]
pub(super) struct UnreadBatch(Option<UnreadShare>);

#[derive(Debug)]
struct UnreadShare {
    stored: Arc<StoredBatch>,
    mode: AckMode,
    /// The place the batch occupies until every reader let go of it. A batch that had left its
    /// place before it came to this reader, from one that ran on another node, occupies none.
    place: Option<Place>,
    /// Where the batch counts as unread. A session subscription holds up no drain, so its share
    /// counts nowhere.
    counted: Option<BacklogEntry>,
    /// The waits that last until the reader took the batch or gave it up. They hear of it last, so
    /// whoever waited finds the batch counted where it went.
    held_up: Vec<TaskTrackerToken>,
    /// Which branch takes the batch, for a reader whose branches each read for themselves.
    branch: Option<BranchKeyFingerprint>,
}

/// What a reader's share of a batch tells its records' sources when the reader never takes the
/// batch.
#[derive(Debug, Clone, Copy)]
enum ShareAnswer<'a> {
    Done,
    NotProcessed(&'a RelayRefusal),
}

impl UnreadShare {
    /// Takes the batch out of the relay's place and counts, in that order: whoever reads the counts
    /// finds the batch there for as long as it holds its place.
    fn release(self) -> RelayRecordBatch {
        let batch = StoredBatch::for_reader(self.stored, self.mode);
        drop(self.place);
        drop(self.counted);
        drop(self.held_up);
        batch
    }

    /// Gives the share up without a reader. The records hear `answer` first, and then the batch
    /// leaves its place and the counts as [`Self::release`] takes it out of them. The records wait
    /// for no detached reader, so its share answers nothing.
    fn settle(self, answer: ShareAnswer<'_>) {
        let Self {
            stored,
            mode,
            place,
            counted,
            held_up,
            branch: _,
        } = self;
        match (mode, answer) {
            (AckMode::Attached, ShareAnswer::Done) => stored.batch.ack_success(),
            (AckMode::Attached, ShareAnswer::NotProcessed(refusal)) => stored.refuse_share(refusal),
            (AckMode::Detached, _) => {}
        }
        drop(stored);
        drop(place);
        drop(counted);
        drop(held_up);
    }
}

impl UnreadBatch {
    fn share(self) -> UnreadShare {
        let mut unread = self;
        unread
            .0
            .take()
            .assured("only the method that consumes an unread batch takes its share")
    }

    /// The batch, which leaves the relay as the reader takes it.
    pub(super) fn take(self) -> RelayRecordBatch {
        self.share().release().leave_relay()
    }

    /// The batch as the drop that destroys its reader gives it up, for the reader to report and to
    /// answer as done. A relay that the same drop destroys reports what it held itself, so its
    /// batch is answered here and nothing is left to report.
    pub(super) fn depart(self) -> Option<RelayRecordBatch> {
        let share = self.share();
        if share.stored.record_departure() {
            share.settle(ShareAnswer::Done);
            return None;
        }
        Some(share.release().leave_relay())
    }

    /// Answers the reader's share as done, because a drop destroyed the reader and nobody reports
    /// the batch for it.
    pub(super) fn release_as_done(self) {
        let share = self.share();
        share.stored.record_departure();
        share.settle(ShareAnswer::Done);
    }

    /// Answers the reader's share as not processed, because `refusal` keeps the reader from ever
    /// taking the batch.
    pub(super) fn refuse(self, refusal: &RelayRefusal) {
        self.share().settle(ShareAnswer::NotProcessed(refusal));
    }

    /// Keeps `wait` from ending until the reader took this batch or gave it up.
    fn hold_up(&mut self, wait: &TaskTracker) {
        if let Some(share) = &mut self.0 {
            share.held_up.push(wait.token());
        }
    }

    /// Whether `branch` takes the batch, or the one execution of a reader that is not parametrized.
    fn is_of(&self, branch: Option<BranchKeyFingerprint>) -> bool {
        match &self.0 {
            Some(share) => share.branch == branch,
            None => false,
        }
    }

    fn key(&self) -> Option<BranchKey> {
        self.0.as_ref()?.stored.batch.key.clone()
    }

    fn work(&self) -> Option<BranchWork> {
        self.0.as_ref()?.stored.batch.acks.branch().cloned()
    }
}

impl Drop for UnreadBatch {
    fn drop(&mut self) {
        if let Some(share) = self.0.take() {
            share.settle(ShareAnswer::NotProcessed(&RelayRefusal::ReaderEnded));
        }
    }
}

/// The batches one task of a runtime reader has yet to take, in the order they were handed to it.
#[derive(Debug, Default)]
pub(super) struct UnreadBatches(Inbox<UnreadBatch>);

impl UnreadBatches {
    /// Starts with `items` already unread, in order, without locking the new inbox.
    pub(super) fn with_items(items: Vec<UnreadBatch>) -> Self {
        Self(Inbox::with_items(items))
    }

    /// Starts ended with nothing unread, without locking the new inbox.
    pub(super) fn ended() -> Self {
        Self(Inbox::ended())
    }

    /// Hands the reader `unread`, or gives it back once the hand-over has ended.
    pub(super) fn push(&self, unread: UnreadBatch) -> Result<(), UnreadBatch> {
        match self.0.push(unread) {
            Ok(_) => Ok(()),
            Err(unread) => Err(unread),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Finds the oldest unread batch that came after the one `seen` names, or the oldest of all, and
    /// leaves it unread. There is none any more once the hand-over ended and nothing is left after
    /// `seen`.
    pub(super) fn poll_look(
        &self,
        seen: Option<Ticket>,
        cx: &std::task::Context<'_>,
    ) -> std::task::Poll<Option<WaitingBatch>> {
        self.0
            .poll_look(seen, cx, |unread| (unread.key(), unread.work()))
            .map(|found| found.map(|(ticket, (key, work))| WaitingBatch { ticket, key, work }))
    }

    /// The batch that came last among those unread.
    pub(super) fn newest(&self) -> Option<Ticket> {
        self.0.newest()
    }

    /// The oldest unread batch that came after the one `seen` names, or the oldest of all.
    pub(super) fn next_after(&self, seen: Option<Ticket>) -> Option<Ticket> {
        self.0.next_after(seen)
    }

    /// Whether a batch of `branch` is unread.
    fn has_of(&self, branch: Option<BranchKeyFingerprint>) -> bool {
        self.0.contains(|unread| unread.is_of(branch))
    }

    /// Takes every unread batch of `branch`, in order, still unread and in its place.
    fn take_of(&self, branch: Option<BranchKeyFingerprint>) -> Vec<UnreadBatch> {
        self.0.take_matching(|unread| unread.is_of(branch))
    }

    /// Takes every unread batch whose branch key `matches` selects, keeping quiesce accounting
    /// continuous across each take without holding the inbox lock while `matches` runs.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller's predicate only checks whether a waiting batch's key should be \
                      refused"
        )
    )]
    pub(super) fn take_matching_with_quiesce(
        &self,
        matches: impl Fn(&Option<BranchKey>) -> bool,
        counters: &Arc<NodeQuiesceCounters>,
    ) -> Vec<(RelayRecordBatch, NodeQuiesceWorkGuard)> {
        let mut result = Vec::new();
        let mut seen = None;
        while let Some((ticket, key)) = self.0.peek_after(seen, UnreadBatch::key) {
            seen = Some(ticket);
            if matches(&key)
                && let Some(taken) = self.take_with_quiesce(ticket, counters)
            {
                result.push(taken);
            }
        }
        result
    }

    /// Takes the batch `ticket` names while keeping quiesce accounting continuous across the take,
    /// unless the batch is not unread here any more.
    pub(super) fn take_with_quiesce(
        &self,
        ticket: Ticket,
        counters: &Arc<NodeQuiesceCounters>,
    ) -> Option<(RelayRecordBatch, NodeQuiesceWorkGuard)> {
        let unread = self.0.withdraw(ticket)?;
        let work = NodeQuiesceWorkGuard::begin(counters.clone()).for_taken_in_batch();
        Some((unread.take(), work))
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) fn poll_take(
        &self,
        cx: &std::task::Context<'_>,
    ) -> std::task::Poll<Option<RelayRecordBatch>> {
        self.0
            .poll_next(cx)
            .map(|unread| unread.map(UnreadBatch::take))
    }

    #[cfg(test)]
    pub(super) fn try_take(&self) -> RelayTryRecv<RelayRecordBatch> {
        match self.0.try_next() {
            Next::Item(unread) => RelayTryRecv::Batch(unread.take()),
            Next::Empty => RelayTryRecv::Empty,
            Next::Ended => RelayTryRecv::Closed,
        }
    }

    /// Polls one batch while keeping quiesce accounting continuous across the take: the node counts
    /// the batch as its work before the relay stops counting it as unread, without pulsing admitted
    /// work when no batch is ready.
    pub(super) fn poll_take_with_quiesce(
        &self,
        cx: &std::task::Context<'_>,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> std::task::Poll<Option<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)>> {
        match self.0.poll_next(cx) {
            std::task::Poll::Ready(Some(unread)) => {
                let work = counters.map(|counters| {
                    NodeQuiesceWorkGuard::begin(counters.clone()).for_taken_in_batch()
                });
                std::task::Poll::Ready(Some((unread.take(), work)))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    /// Tries one batch while keeping quiesce accounting continuous across the take, without pulsing
    /// admitted work when the queue is empty.
    pub(super) fn try_take_with_quiesce(
        &self,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> RelayTryRecv<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)> {
        match self.0.try_next() {
            Next::Item(unread) => {
                let work = counters.map(|counters| {
                    NodeQuiesceWorkGuard::begin(counters.clone()).for_taken_in_batch()
                });
                RelayTryRecv::Batch((unread.take(), work))
            }
            Next::Empty => RelayTryRecv::Empty,
            Next::Ended => RelayTryRecv::Closed,
        }
    }

    /// Keeps `wait` from ending until what is unread now was taken or given up, however much comes
    /// after it.
    pub(super) fn hold_up(&self, wait: &TaskTracker) {
        self.0.visit_unread(|unread| unread.hold_up(wait));
    }

    /// Ends the hand-over. The reader still takes what is unread, and sees the end after it.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) fn end(&self) {
        self.0.end();
    }

    /// Ends the hand-over, and gives back what the reader has not taken.
    pub(super) fn end_and_give_back(&self) -> Vec<UnreadBatch> {
        self.0.end_and_take_unread()
    }
}

/// How a runtime reader's registration ended, which decides what becomes of a batch it did not take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReaderEnd {
    /// Nobody reads any more and nobody comes to. The batch is refused, so its source sends it
    /// again.
    Gone,
    /// A drop destroyed the reader, and its share of every batch counts as done.
    Dropped,
}

impl ReaderEnd {
    /// Answers the share of a batch that the reader never takes, because its registration ended so.
    pub(super) fn answer(self, unread: UnreadBatch) {
        match self {
            Self::Gone => unread.refuse(&RelayRefusal::ReaderEnded),
            Self::Dropped => unread.release_as_done(),
        }
    }
}

/// The registration of one runtime reader of a relay on this node.
///
/// The registration belongs to the graph node that reads rather than to one of its tasks. It lives
/// for as long as somebody holds an end of it: a task that reads, the plan about to start one, or a
/// swap that replaces the one by the other. A task that ends within a swap therefore leaves what it
/// did not take, and the task that replaces it finds it, in order. Once nobody holds an end any
/// more, nobody would ever read, so the registration ends and holds back no sender.
///
/// The batches wait here for a reader with one task for all branches. When each branch of a reader
/// reads for itself, a task takes its branch's batches from the branch's own part of the relay, and
/// they count here with the others. Only the batches of a branch without such a task wait here then.
#[derive(Debug)]
pub(super) struct ReaderRegistration {
    unread: UnreadBatches,
    backlog: ReaderBacklog,
    /// How many hold an end of the registration. It never rises again from none.
    holders: AtomicUsize,
    /// How the registration ended, recorded before anybody answers for what it leaves. The first
    /// end stands.
    end: OnceLock<ReaderEnd>,
}

impl ReaderRegistration {
    /// The reader's share of `stored`, which occupies `place` until the reader took it. It counts as
    /// unread from here on. `branch` says which branch takes it, when each reads for itself.
    pub(super) fn share(
        &self,
        stored: Arc<StoredBatch>,
        mode: AckMode,
        place: Option<Place>,
        branch: Option<BranchKeyFingerprint>,
    ) -> UnreadBatch {
        UnreadBatch(Some(UnreadShare {
            stored,
            mode,
            place,
            counted: Some(self.backlog.enter()),
            held_up: Vec::new(),
            branch,
        }))
    }

    /// Hands the reader its share `unread` here. The share of a reader whose registration ended is
    /// answered as that end says.
    pub(super) fn keep(&self, unread: UnreadBatch) {
        if let Err(unread) = self.unread.push(unread) {
            self.give_up(unread);
        }
    }

    /// The batches that wait here.
    pub(super) fn unread(&self) -> &UnreadBatches {
        &self.unread
    }

    /// Whether a batch of `branch` waits here for a task of the branch.
    pub(super) fn has_of(&self, branch: Option<BranchKeyFingerprint>) -> bool {
        self.unread.has_of(branch)
    }

    /// Takes every batch of `branch` that waits here, in order, for a task of the branch.
    pub(super) fn take_of(&self, branch: Option<BranchKeyFingerprint>) -> Vec<UnreadBatch> {
        self.unread.take_of(branch)
    }

    /// Lets `unread`, which a task of `branch` leaves, wait here for the branch's next task, ahead of
    /// what waits here for the branch already. Gives back what a registration that ended does not
    /// take.
    pub(super) fn take_back(
        &self,
        unread: Vec<UnreadBatch>,
        branch: Option<BranchKeyFingerprint>,
    ) -> Vec<UnreadBatch> {
        if unread.is_empty() {
            return unread;
        }
        match self
            .unread
            .0
            .push_ahead(unread, |later| later.is_of(branch))
        {
            Ok(()) => {
                // The total backlog stays put, but a swap keeping the unit's waiting queue can
                // now leave these batches behind. Pair with its register-before-read observation.
                let relay = &self.backlog.counts.relay;
                relay.synchronize();
                if relay.is_observed() {
                    relay.announce();
                }
                Vec::new()
            }
            Err(unread) => unread,
        }
    }

    /// Answers a share that the reader never takes, as the end of its registration says.
    pub(super) fn give_up(&self, unread: UnreadBatch) {
        let end = match self.end.get() {
            Some(end) => *end,
            // Whoever let go of the registration last is about to record that nobody reads.
            None => ReaderEnd::Gone,
        };
        end.answer(unread);
    }

    /// Records that the registration ends as `end` says, and tells whether it had not ended before.
    /// Whoever ends it answers for everything the reader has not taken, so nobody else has anything
    /// left to answer.
    pub(super) fn record_end(&self, end: ReaderEnd) -> bool {
        self.end.set(end).is_ok()
    }

    pub(super) fn has_ended(&self) -> bool {
        self.end.get().is_some()
    }

    /// Gives back what waits here, for whoever ended the registration to answer.
    pub(super) fn give_back(&self) -> Vec<UnreadBatch> {
        self.unread.end_and_give_back()
    }

    /// Whether nobody reads any more, although no drop destroyed the reader. A sender that just
    /// misses the end finds it when it hands its batch over.
    pub(super) fn is_gone(&self) -> bool {
        self.end.get() == Some(&ReaderEnd::Gone)
    }

    pub(super) fn backlog(&self) -> &ReaderBacklog {
        &self.backlog
    }

    /// Keeps `wait` from ending until what waits here now was taken or given up.
    pub(super) fn hold_up(&self, wait: &TaskTracker) {
        self.unread.hold_up(wait);
    }
}

/// One end of a reader's registration. The registration ends with the last of them, and what the
/// reader has not taken is refused then.
///
/// Whoever lets go of one holds no lock of a relay part or a partition and borrows nothing of a
/// domain's execution: a refusal runs the code of whoever waits for the acknowledgement, the last
/// share of a batch ends a use of its part, and the last end goes over the reader's branches.
#[derive(Debug)]
pub(super) struct ReaderHold {
    registration: Arc<ReaderRegistration>,
    /// Where the reader's branches keep their batches, when each of them reads for itself.
    branches: Option<Arc<ReaderBranches>>,
}

impl ReaderHold {
    /// Holds a new registration, whose batches also count in `relay`, the unread batches of the
    /// whole relay.
    pub(super) fn first(relay: Arc<DrainCount>, branches: Option<Arc<ReaderBranches>>) -> Self {
        Self {
            registration: Arc::new(ReaderRegistration {
                unread: UnreadBatches::default(),
                backlog: ReaderBacklog::new(relay),
                holders: AtomicUsize::new(1),
                end: OnceLock::new(),
            }),
            branches,
        }
    }

    /// Holds a registration somebody else holds too, or nothing once nobody does.
    pub(super) fn join(
        registration: &Arc<ReaderRegistration>,
        branches: Option<Arc<ReaderBranches>>,
    ) -> Option<Self> {
        let joined =
            registration
                .holders
                .try_update(
                    Ordering::AcqRel,
                    Ordering::Acquire,
                    |holders| match holders {
                        0 => None,
                        held => Some(
                            held.checked_add(1)
                                .assured("each holder is a value in memory"),
                        ),
                    },
                );
        match joined {
            Ok(_) => Some(Self {
                registration: registration.clone(),
                branches,
            }),
            Err(_) => None,
        }
    }

    /// The registration, for the list a relay's senders find their readers in.
    pub(super) fn registration(&self) -> &Arc<ReaderRegistration> {
        &self.registration
    }

    /// Ends the registration as the drop that destroys the reader does, and gives back the batches
    /// the reader has not taken, for the caller to report and to release as done. Those of a relay
    /// the same drop destroys are not among them: that relay reports what it held.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a drop destroys a reader once")
    )]
    pub(super) fn depart_releasing(&self) -> Vec<RelayRecordBatch> {
        let mut departed = Vec::new();
        self.end(ReaderEnd::Dropped, |unread| {
            departed.extend(unread.depart());
        });
        departed
    }

    /// Ends the registration as `end` says, unless it ended before, and hands every batch the reader
    /// has not taken to `answer`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a registration ends once, with the last task that read through it or with \
                      the drop that destroys the reader"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "whoever ends a registration answers for each batch it leaves")
    )]
    fn end(&self, end: ReaderEnd, mut answer: impl FnMut(UnreadBatch)) {
        if !self.registration.record_end(end) {
            return;
        }
        for unread in self.registration.give_back() {
            answer(unread);
        }
        if let Some(branches) = &self.branches {
            branches.give_back(&self.registration, answer);
        }
    }
}

impl Clone for ReaderHold {
    fn clone(&self) -> Self {
        Self::join(&self.registration, self.branches.clone())
            .assured("this end keeps the registration held")
    }
}

impl Drop for ReaderHold {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an end of a registration goes with the task, the plan or the change that \
                      held it"
        )
    )]
    fn drop(&mut self) {
        if self.registration.holders.fetch_sub(1, Ordering::AcqRel) > 1 {
            return;
        }
        self.end(ReaderEnd::Gone, |unread| ReaderEnd::Gone.answer(unread));
    }
}

/// The registrations a change of the graph holds while it replaces the tasks that read through
/// them. A task that ends meanwhile leaves its batches to the one that comes after it.
#[derive(Debug, Default)]
#[must_use = "a reader whose task ends before its successor starts refuses what it has not taken"]
pub(super) struct KeptReaders(Vec<ReaderHold>);

impl KeptReaders {
    /// Holds `registration` too, whose branches read from `branches` when each reads for itself,
    /// unless nobody held it any more: such a reader refused its batches, and whoever reads next
    /// starts with none.
    pub(super) fn keep(
        &mut self,
        registration: &Arc<ReaderRegistration>,
        branches: Option<Arc<ReaderBranches>>,
    ) {
        if let Some(hold) = ReaderHold::join(registration, branches) {
            self.0.push(hold);
        }
    }
}

/// One session subscription's batches.
#[derive(Debug)]
pub(super) struct SessionInbox {
    /// What the session has yet to take, each batch in its place.
    unread: Inbox<UnreadBatch>,
    /// Batches whose branch ended before the session took them. They hold no place, so nothing
    /// waits for them: the session gets the rows it has room for at once, and learns how many it
    /// did not get. They number no more than the places the ended branches had.
    offered: Inbox<RelayRecordBatch>,
}

/// Names one batch in a session's inbox, so that the end of its branch can take it back.
#[derive(Debug, Clone)]
pub(super) struct SessionShare {
    inbox: Arc<SessionInbox>,
    ticket: nervix_relay_channel::Ticket,
}

impl SessionShare {
    /// Offers the batch to the session instead of waiting for it, unless the session took it, and
    /// gives back the share that held the batch's place. Dropping that share may end the last use
    /// of a branch's part, so the caller lets go of its locks first.
    #[must_use = "the batch keeps its place until the share is dropped"]
    pub(super) fn offer(&self) -> Option<UnreadBatch> {
        let unread = self.inbox.unread.withdraw(self.ticket)?;
        if let Some(share) = &unread.0 {
            self.inbox.offer(share.stored.batch.detached());
        }
        Some(unread)
    }
}

impl SessionInbox {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            unread: Inbox::new(),
            offered: Inbox::new(),
        })
    }

    /// Hands the session its share of `stored`, or nothing once the subscription ended.
    pub(super) fn hand_over(
        inbox: &Arc<Self>,
        stored: Arc<StoredBatch>,
        place: Option<Place>,
    ) -> Option<SessionShare> {
        let unread = UnreadBatch(Some(UnreadShare {
            stored,
            mode: AckMode::Detached,
            place,
            counted: None,
            held_up: Vec::new(),
            branch: None,
        }));
        match inbox.unread.push(unread) {
            Ok(ticket) => Some(SessionShare {
                inbox: inbox.clone(),
                ticket,
            }),
            Err(unread) => {
                drop(unread);
                None
            }
        }
    }

    /// Offers the session a batch of a branch that ended.
    pub(super) fn offer(&self, batch: RelayRecordBatch) {
        if let Err(batch) = self.offered.push(batch) {
            // The subscription ended, so there is nobody left to tell about these rows.
            drop(batch);
        }
    }

    /// Ends the subscription's intake. Its session still reads what it was handed before, and then
    /// sees the end.
    pub(super) fn end(&self) {
        self.unread.end();
        self.offered.end();
    }

    /// Gives up everything the session has not read, because nobody reads the subscription any more.
    pub(super) fn abandon(&self) {
        drop(self.unread.end_and_take_unread());
        drop(self.offered.end_and_take_unread());
    }

    pub(super) fn poll_unread(
        &self,
        cx: &std::task::Context<'_>,
    ) -> std::task::Poll<Option<RelayRecordBatch>> {
        self.unread
            .poll_next(cx)
            .map(|unread| unread.map(UnreadBatch::take))
    }

    pub(super) fn poll_offered(
        &self,
        cx: &std::task::Context<'_>,
    ) -> std::task::Poll<Option<RelayRecordBatch>> {
        self.offered.poll_next(cx)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.unread.len()
    }

    /// The offered batches the session has not looked at.
    #[cfg(test)]
    pub(super) fn offered_len(&self) -> usize {
        self.offered.len()
    }
}

/// What a runtime reader that does not wait found.
#[derive(Debug)]
pub(super) enum RelayTryRecv<T> {
    Batch(T),
    Empty,
    /// The reader's registration ended and every batch handed to it was taken.
    Closed,
}

/// The end of a relay through which one task reads for all branches of its graph node. One task reads
/// it at a time.
#[derive(Debug)]
#[must_use = "a reader's registration ends once nobody holds an end of it"]
pub(super) struct RelayRuntimeFanIn {
    hold: ReaderHold,
}

impl RelayRuntimeFanIn {
    pub(super) fn over(hold: ReaderHold) -> Self {
        Self { hold }
    }

    /// The one end of a registration that no list names, whose batches also count in `relay`, the
    /// unread batches of the whole relay.
    pub(super) fn unlisted(relay: Arc<DrainCount>) -> Self {
        Self::over(ReaderHold::first(relay, None))
    }

    fn registration(&self) -> &Arc<ReaderRegistration> {
        self.hold.registration()
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) async fn recv(&mut self) -> Option<RelayRecordBatch> {
        nervix_primitives::task::consume_budget().await;
        std::future::poll_fn(|cx| self.poll_recv(cx)).await
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) fn poll_recv(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<RelayRecordBatch>> {
        self.registration().unread.poll_take(cx)
    }

    #[cfg(test)]
    pub(super) fn try_recv(&mut self) -> RelayTryRecv<RelayRecordBatch> {
        self.registration().unread.try_take()
    }

    /// Ends this reader's registration as the drop that destroys the reader does, and gives back
    /// the batches it has not taken, for the caller to report and to release as done. Those of a
    /// relay the same drop destroys are not among them: that relay reports what it held.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a reader leaves its relay once when a drop destroys it"
        )
    )]
    pub(super) fn depart_releasing(&mut self) -> Vec<RelayRecordBatch> {
        self.hold.depart_releasing()
    }

    pub(super) fn pending_len(&self) -> usize {
        self.registration().unread.len()
    }

    /// This reader's backlog, for the drain of the graph node that reads it.
    pub(super) fn backlog(&self) -> ReaderBacklog {
        self.registration().backlog.clone()
    }

    /// Polls one relay batch while keeping quiesce accounting continuous across the take.
    pub(super) fn poll_recv_with_quiesce(
        &mut self,
        cx: &mut std::task::Context<'_>,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> std::task::Poll<Option<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)>> {
        self.registration()
            .unread
            .poll_take_with_quiesce(cx, counters)
    }

    /// Tries one relay batch while keeping quiesce accounting continuous across the take.
    pub(super) fn try_recv_with_quiesce(
        &mut self,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> RelayTryRecv<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)> {
        self.registration().unread.try_take_with_quiesce(counters)
    }
}

/// A relay that has runtime readers and nothing else, for a test or a benchmark that drives a
/// reader without a graph. Its senders wait for a place as those of a branch's part do.
#[cfg(any(test, feature = "benchmarks"))]
#[derive(Debug)]
pub(super) struct ReadersOnlyRelay {
    places: nervix_relay_channel::Places,
    unread: Arc<DrainCount>,
    readers: nervix_primitives::sync::blocking::Mutex<Vec<Arc<ReaderRegistration>>>,
}

#[cfg(any(test, feature = "benchmarks"))]
impl ReadersOnlyRelay {
    pub(super) fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self {
            places: nervix_relay_channel::Places::new(capacity),
            unread: Arc::new(DrainCount::default()),
            readers: nervix_primitives::sync::blocking::Mutex::new(Vec::new()),
        }
    }

    /// A reader that takes every batch published from now on.
    pub(super) fn new_reader(&self) -> RelayRuntimeFanIn {
        let reader = RelayRuntimeFanIn::unlisted(self.unread.clone());
        self.readers.lock().push(reader.registration().clone());
        reader
    }

    /// Hands `batch` to every reader, once it has a place. Each reader answers the shares `batch`
    /// came with.
    pub(super) async fn publish(&self, batch: RelayRecordBatch) {
        let place = self
            .places
            .take()
            .await
            .assured("nothing closes the places of a relay its owner still holds")
            .occupy();
        let stored = StoredBatch::new(batch, None);
        for reader in self.readers.lock().iter() {
            let place = Some(place.clone());
            reader.keep(reader.share(stored.clone(), AckMode::Attached, place, None));
        }
    }

    /// Ends the relay for its readers: each takes what it was handed and then sees the end. A reader
    /// that registers afterwards starts afresh, as one does that a node starts again.
    pub(super) fn end_readers(&self) {
        let ended = std::mem::take(&mut *self.readers.lock());
        for reader in ended {
            reader
                .end
                .set(ReaderEnd::Gone)
                .discarded("a reader that let go of its end before ended its registration itself");
            reader.unread.end();
        }
    }
}

#[cfg(any(test, feature = "benchmarks"))]
impl Drop for ReadersOnlyRelay {
    fn drop(&mut self) {
        self.end_readers();
    }
}
