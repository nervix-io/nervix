//! What the readers of a relay have not taken yet.
//!
//! Layer: data plane.
//!
//! - **Owns.** A batch that a branch's part of a relay stored once for all of its readers, each
//!   reader's unread share of it, the counts of unread batches a drain reads, the handle a runtime
//!   reader takes its batches through, and how long a reader's registration lives.
//! - **Depends on.** The relay channel's places and inboxes, relay batches with their
//!   acknowledgement shares, and a node's quiesce counters.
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

use nervix_primitives::sync::blocking::OnceLock;
use nervix_relay_channel::{HandedOver, Inbox, Next, Place};

use super::*;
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
pub(in crate::runtime) struct ReaderBacklog(Arc<BacklogCounts>);

#[derive(Debug)]
struct BacklogCounts {
    reader: DrainCount,
    /// Every runtime reader of the relay on this node counts here too. Drains observe this one.
    relay: Arc<DrainCount>,
}

impl ReaderBacklog {
    fn new(relay: Arc<DrainCount>) -> Self {
        Self(Arc::new(BacklogCounts {
            reader: DrainCount::default(),
            relay,
        }))
    }

    /// The batches handed to this reader that it has not taken.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.0.reader.load(Ordering::Acquire)
    }

    fn enter(&self) -> BacklogEntry {
        self.0.relay.add(1);
        self.0.reader.add(1);
        BacklogEntry(self.clone())
    }
}

/// One unread batch in its reader's count and in its relay's.
#[derive(Debug)]
struct BacklogEntry(ReaderBacklog);

impl Drop for BacklogEntry {
    fn drop(&mut self) {
        self.0.0.reader.subtract(1);
        self.0.0.relay.subtract(1);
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
        } = self;
        match (mode, answer) {
            (AckMode::Attached, ShareAnswer::Done) => stored.batch.ack_success(),
            (AckMode::Attached, ShareAnswer::NotProcessed(refusal)) => stored.refuse_share(refusal),
            (AckMode::Detached, _) => {}
        }
        drop(stored);
        drop(place);
        drop(counted);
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
}

impl Drop for UnreadBatch {
    fn drop(&mut self) {
        if let Some(share) = self.0.take() {
            share.settle(ShareAnswer::NotProcessed(&RelayRefusal::ReaderEnded));
        }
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

/// The registration of one runtime reader of a relay on this node, with the batches it has yet to
/// take.
///
/// The registration belongs to the graph node that reads rather than to one of its tasks. It lives
/// for as long as somebody holds an end of it: the task that reads, the plan about to start one, or
/// a swap that replaces the one by the other. A task that ends within a swap therefore leaves what
/// it did not take, and the task that replaces it finds it here, in order. Once nobody holds an end
/// any more, nobody would ever read, so the registration ends and holds back no sender.
#[derive(Debug)]
pub(super) struct ReaderInbox {
    unread: Inbox<UnreadBatch>,
    backlog: ReaderBacklog,
    /// How many hold an end of the registration. It never rises again from none.
    holders: AtomicUsize,
    /// How the registration ended, recorded before the inbox ends. The first end stands.
    end: OnceLock<ReaderEnd>,
}

impl ReaderInbox {
    /// Hands the reader its share of `stored`, which occupies `place` until the reader took it. The
    /// share of a reader whose registration ended is answered here, as that end says.
    pub(super) fn hand_over(&self, stored: Arc<StoredBatch>, mode: AckMode, place: Option<Place>) {
        let unread = UnreadBatch(Some(UnreadShare {
            stored,
            mode,
            place,
            counted: Some(self.backlog.enter()),
        }));
        let Err(unread) = self.unread.push(unread) else {
            return;
        };
        let end = self
            .end
            .get()
            .verified("a registration records how it ended before its inbox ends");
        match end {
            ReaderEnd::Gone => unread.refuse(&RelayRefusal::ReaderEnded),
            ReaderEnd::Dropped => unread.release_as_done(),
        }
    }

    /// Ends the registration as `end` says, unless it ended before, and gives back what the reader
    /// has not taken.
    pub(super) fn end(&self, end: ReaderEnd) -> Vec<UnreadBatch> {
        self.end.set(end).discarded(
            "the registration ended before, and what ended it first decided its batches",
        );
        self.unread.end_and_take_unread()
    }

    /// Whether nobody reads here any more, although no drop destroyed the reader. A sender that
    /// just misses the end finds it when it hands its batch over.
    pub(super) fn is_gone(&self) -> bool {
        self.end.get() == Some(&ReaderEnd::Gone)
    }

    pub(super) fn backlog(&self) -> &ReaderBacklog {
        &self.backlog
    }
}

/// What one runtime reader had not taken at one moment. The reader stays free to take it, and its
/// registration to end.
#[derive(Debug)]
pub(super) struct UnreadThen {
    reader: Arc<ReaderInbox>,
    end: HandedOver,
}

impl UnreadThen {
    pub(super) fn of(reader: &Arc<ReaderInbox>) -> Self {
        Self {
            reader: reader.clone(),
            end: reader.unread.handed_over(),
        }
    }

    /// Whether none of it waits for the reader any more: the reader took it, or the end of its
    /// registration gave it up.
    pub(super) fn is_over(&self) -> bool {
        self.reader.unread.is_read_through(self.end)
    }
}

/// One end of a reader's registration. The registration ends with the last of them, and what the
/// reader has not taken is refused then.
///
/// Whoever lets go of one holds no lock of a relay part or a partition and borrows nothing of a
/// domain's execution: a refusal runs the code of whoever waits for the acknowledgement, and the
/// last share of a batch ends a use of its part.
#[derive(Debug)]
struct ReaderHold(Arc<ReaderInbox>);

impl ReaderHold {
    /// Holds a new registration, whose batches also count in `relay`, the unread batches of the
    /// whole relay.
    fn first(relay: Arc<DrainCount>) -> Self {
        Self(Arc::new(ReaderInbox {
            unread: Inbox::new(),
            backlog: ReaderBacklog::new(relay),
            holders: AtomicUsize::new(1),
            end: OnceLock::new(),
        }))
    }

    /// Holds a registration somebody else holds too, or nothing once nobody does.
    fn join(registration: &Arc<ReaderInbox>) -> Option<Self> {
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
            Ok(_) => Some(Self(registration.clone())),
            Err(_) => None,
        }
    }
}

impl Drop for ReaderHold {
    fn drop(&mut self) {
        if self.0.holders.fetch_sub(1, Ordering::AcqRel) > 1 {
            return;
        }
        for unread in self.0.end(ReaderEnd::Gone) {
            unread.refuse(&RelayRefusal::ReaderEnded);
        }
    }
}

/// The registrations a change of the graph holds while it replaces the tasks that read through
/// them. A task that ends meanwhile leaves its batches to the one that comes after it.
#[derive(Debug, Default)]
#[must_use = "a reader whose task ends before its successor starts refuses what it has not taken"]
pub(super) struct KeptReaders(Vec<ReaderHold>);

impl KeptReaders {
    /// Holds `registration` too, unless nobody held it any more: such a reader refused its batches,
    /// and whoever reads next starts with none.
    pub(super) fn keep(&mut self, registration: &Arc<ReaderInbox>) {
        if let Some(hold) = ReaderHold::join(registration) {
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

/// One runtime reader's end of a relay. One task reads it at a time.
#[derive(Debug)]
#[must_use = "a reader's registration ends once nobody holds an end of it"]
pub(super) struct RelayRuntimeFanIn {
    registration: ReaderHold,
}

impl RelayRuntimeFanIn {
    /// The one end of a new registration, whose batches also count in `relay`, the unread batches
    /// of the whole relay.
    pub(super) fn new(relay: Arc<DrainCount>) -> Self {
        Self {
            registration: ReaderHold::first(relay),
        }
    }

    /// Another end of `registration`, or nothing once nobody holds one.
    pub(super) fn attach(registration: &Arc<ReaderInbox>) -> Option<Self> {
        let registration = ReaderHold::join(registration)?;
        Some(Self { registration })
    }

    /// The registration, for the list a relay's senders find their readers in.
    pub(super) fn registration(&self) -> &Arc<ReaderInbox> {
        &self.registration.0
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) async fn recv(&mut self) -> Option<RelayRecordBatch> {
        nervix_primitives::task::consume_budget().await;
        std::future::poll_fn(|cx| self.poll_recv(cx)).await
    }

    pub(super) fn try_recv(&mut self) -> RelayTryRecv<RelayRecordBatch> {
        match self.registration().unread.try_next() {
            Next::Item(unread) => RelayTryRecv::Batch(unread.take()),
            Next::Empty => RelayTryRecv::Empty,
            Next::Ended => RelayTryRecv::Closed,
        }
    }

    /// Ends this reader's registration as the drop that destroys the reader does, and gives back
    /// the batches it has not taken, for the caller to report and to release as done. Those of a
    /// relay the same drop destroys are not among them: that relay reports what it held.
    pub(super) fn depart_releasing(&mut self) -> Vec<RelayRecordBatch> {
        let mut departed = Vec::new();
        for unread in self.registration().end(ReaderEnd::Dropped) {
            departed.extend(unread.depart());
        }
        departed
    }

    pub(super) fn poll_recv(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<RelayRecordBatch>> {
        self.registration()
            .unread
            .poll_next(cx)
            .map(|unread| unread.map(UnreadBatch::take))
    }

    pub(super) fn pending_len(&self) -> usize {
        self.registration().unread.len()
    }

    /// This reader's backlog, for the drain of the graph node that reads it.
    pub(super) fn backlog(&self) -> ReaderBacklog {
        self.registration().backlog.clone()
    }

    /// Polls one relay batch while keeping quiesce accounting continuous across the take: the node
    /// counts the batch as its work before the relay stops counting it as unread.
    pub(super) fn poll_recv_with_quiesce(
        &mut self,
        cx: &mut std::task::Context<'_>,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> std::task::Poll<Option<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)>> {
        let work = counters.map(|counters| NodeQuiesceWorkGuard::begin(counters.clone()));
        match self.poll_recv(cx) {
            std::task::Poll::Ready(Some(batch)) => {
                let work = work.map(NodeQuiesceWorkGuard::for_taken_in_batch);
                std::task::Poll::Ready(Some((batch, work)))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    /// Tries one relay batch while keeping quiesce accounting continuous across the take.
    pub(super) fn try_recv_with_quiesce(
        &mut self,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> RelayTryRecv<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)> {
        let work = counters.map(|counters| NodeQuiesceWorkGuard::begin(counters.clone()));
        match self.try_recv() {
            RelayTryRecv::Batch(batch) => {
                let work = work.map(NodeQuiesceWorkGuard::for_taken_in_batch);
                RelayTryRecv::Batch((batch, work))
            }
            RelayTryRecv::Empty => RelayTryRecv::Empty,
            RelayTryRecv::Closed => RelayTryRecv::Closed,
        }
    }
}

/// A relay that has runtime readers and nothing else, for a test or a benchmark that drives a
/// reader without a graph. Its senders wait for a place as those of a branch's part do.
#[cfg(any(test, feature = "benchmarks"))]
#[derive(Debug)]
pub(super) struct ReadersOnlyRelay {
    places: nervix_relay_channel::Places,
    unread: Arc<DrainCount>,
    readers: nervix_primitives::sync::blocking::Mutex<Vec<Arc<ReaderInbox>>>,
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
        let reader = RelayRuntimeFanIn::new(self.unread.clone());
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
            reader.hand_over(stored.clone(), AckMode::Attached, Some(place.clone()));
        }
    }

    /// The batches some reader has not taken, counted once for each such reader.
    pub(super) fn unread(&self) -> usize {
        self.unread.read()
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
