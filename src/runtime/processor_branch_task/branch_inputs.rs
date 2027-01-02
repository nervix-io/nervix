//! What a processor unit reads, and how each of its branches reads for itself.
//!
//! Layer: data plane.
//!
//! - **Owns.** A unit's ends of the relays its processor reads, with the look through the batches
//!   that wait there because no task of their branch reads them. A branch's own ends of those
//!   relays, the offer through which its unit lets it read, the order in which it takes from them,
//!   and what it asks about a batch before it takes the batch.
//! - **Depends on.** The relays' ends for readers whose branches read for themselves, the question to
//!   the parametrizer partition's owner, the branch's record of its latest input and the domain's
//!   clock.
//! - **Must not know.** Whether a branch may read yet, how its task runs, or what a processor does
//!   with a batch.
//!
//! A branch's task takes its batches from the branch's own part of each relay, and nobody hands them
//! to it. So a branch that stands still, or that waits for its partition's owner, holds back its own
//! senders and no other branch. A batch stays in its place until the branch takes it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch of a processor is taken by its branch's own task here"
    )
)]

use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::{Context, Poll, ready},
};

use nervix_primitives::sync::blocking;
use nervix_relay_channel::Ticket;

use super::{
    branch_question::{BranchQuestion, OwnLifetime},
    *,
};
#[cfg(any(test, feature = "benchmarks"))]
use crate::runtime::processor_branch_activity::LifecycleRevision;
use crate::runtime::{
    entity_gate::NodeQuiesceInputs,
    processor_branch_activity::BranchActivity,
    relay_branch_readers::{RelayBranchFanIn, RelayBranchReaders, WaitingBatch},
    relay_part::PartUse,
    relay_readers::RelayTryRecv,
};

/// What happened when a unit tried to hand a waiting batch on to its branch's reading task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HandOn {
    /// The branch's reading task took the waiting batches over.
    HandedOn,
    /// The relay still has a part for that branch lifetime, but no reader is attached yet or it
    /// just stopped.
    NotReading,
    /// The relay no longer has a part for that branch lifetime (for example, the partition moved on
    /// to a renewed incarnation).
    MissingPart,
}

/// The relays one processor unit reads. A unit that only holds keys its parametrizer's previous
/// partition count placed there reads none.
pub(in crate::runtime) struct UnitRelays {
    /// Shows the drain of the graph node what the unit and its branches have not taken. It keeps
    /// their queues, so it is declared, and dropped, before they are.
    queued: NodeQuiesceInputs,
    relays: Vec<UnitRelay>,
    counters: Arc<NodeQuiesceCounters>,
    /// What a branch asks before it takes a batch. The one branch of an unparametrized processor has
    /// nobody to ask.
    question: Option<Arc<BranchQuestion>>,
}

struct UnitRelay {
    relay: RelayName,
    readers: RelayBranchReaders,
}

/// One relay of the unit with a branch's part of it.
struct BoundRelay<'a> {
    relay: &'a UnitRelay,
    part: PartUse,
}

/// How far a unit has looked through the batches that wait with it.
pub(super) struct WaitingLook {
    /// The last batch the look has passed, for each of the unit's relays.
    seen: Vec<Option<Ticket>>,
    /// The relay the look goes on with, so that a busy one does not hide the others.
    next: usize,
    /// Whether the look waits at the batch it found, because the unit finds or claims as many keys as
    /// it may.
    stands: bool,
    /// How often the look started over.
    round: u64,
}

/// The batches that waited with a unit at one moment: the last one of each of its relays.
pub(super) struct WaitingCut(Vec<Option<Ticket>>);

/// A batch that waits with the unit. It stays where it is until somebody takes it.
#[derive(Debug, Clone)]
pub(super) struct FoundInput {
    relay: usize,
    ticket: Ticket,
    /// The round of the look that found it.
    round: u64,
    pub(super) key: Option<BranchKey>,
    pub(super) work: Option<BranchWork>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a processor unit binds its relays once, as it starts"
    )
)]
impl UnitRelays {
    pub(super) fn new(
        inputs: Vec<(RelayName, RelayBranchReaders)>,
        counters: Arc<NodeQuiesceCounters>,
        question: Option<Arc<BranchQuestion>>,
    ) -> Self {
        let mut queues = Vec::with_capacity(inputs.len());
        let mut relays = Vec::with_capacity(inputs.len());
        for (relay, readers) in inputs {
            queues.push((relay.clone(), readers.backlog()));
            relays.push(UnitRelay { relay, readers });
        }
        Self {
            queued: NodeQuiesceInputs::register(counters.clone(), queues),
            relays,
            counters,
            question,
        }
    }

    /// The relays of a unit whose branches run what waits for them without asking anybody whether
    /// they live on.
    #[cfg(test)]
    pub(in crate::runtime) fn asking_nobody(
        inputs: Vec<(RelayName, RelayBranchReaders)>,
        counters: Arc<NodeQuiesceCounters>,
    ) -> Self {
        Self::new(inputs, counters, None)
    }
}

#[cfg(any(test, feature = "benchmarks"))]
#[cfg_attr(
    nervix_lint,
    nervix::context(lifecycle, reason = "a fixture's one branch begins to read once")
)]
impl UnitRelays {
    /// The relays of an unparametrized unit whose one branch, run by `task` in its first lifetime,
    /// reads them. The branch reads for as long as the unit keeps them.
    pub(in crate::runtime) fn read_by_one_branch(
        inputs: Vec<(RelayName, RelayBranchReaders)>,
        counters: Arc<NodeQuiesceCounters>,
        task: &ProcessorBranchTask,
    ) -> Self {
        let relays = Self::new(inputs, counters, None);
        let activity = BranchActivity::begin(
            None,
            Timestamp::from_unix_nanos(1),
            &LifecycleRevision::begin(),
        );
        let reads = relays.begin_reading(&None, 1, activity, task);
        assert!(
            reads,
            "an unparametrized relay has the part its one branch reads"
        );
        relays
    }
}

impl UnitRelays {
    /// A look that has passed nothing yet.
    pub(super) fn look(&self) -> WaitingLook {
        WaitingLook {
            seen: vec![None; self.relays.len()],
            next: 0,
            stands: false,
            round: 0,
        }
    }

    /// Counts what the unit does as work in motion, until the guard is dropped.
    pub(super) fn begin_work(&self) -> NodeQuiesceWorkGuard {
        NodeQuiesceWorkGuard::begin(self.counters.clone())
    }

    /// Leaves new branch input in the relays until this unit's local replacement can read it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a swap's tenure change sets or takes back queued input retention"
        )
    )]
    pub(super) fn retain_waiting_input(&self, retain: bool) {
        self.queued.retain_waiting_input(retain);
    }

    /// Finds the next batch that `look` has not passed. There is none any more once every relay
    /// ended and the look passed what it left. A unit without relays goes on until it is stopped.
    pub(super) fn poll_waiting(
        &self,
        look: &WaitingLook,
        cx: &Context<'_>,
    ) -> Poll<Option<FoundInput>> {
        let count = self.relays.len();
        let mut open = count == 0;
        for offset in 0..count {
            let relay = (look.next + offset) % count;
            match self.relays[relay]
                .readers
                .poll_waiting(look.seen[relay], cx)
            {
                Poll::Ready(Some(WaitingBatch { ticket, key, work })) => {
                    return Poll::Ready(Some(FoundInput {
                        relay,
                        ticket,
                        round: look.round,
                        key,
                        work,
                    }));
                }
                Poll::Ready(None) => {}
                Poll::Pending => open = true,
            }
        }
        if open {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }

    /// The batches that wait with the unit now.
    pub(super) fn cut(&self) -> WaitingCut {
        WaitingCut(
            self.relays
                .iter()
                .map(|relay| relay.readers.newest_waiting())
                .collect(),
        )
    }

    /// Whether `look` has passed every batch of `cut` that still waits.
    pub(super) fn has_passed(&self, look: &WaitingLook, cut: &WaitingCut) -> bool {
        for (index, relay) in self.relays.iter().enumerate() {
            let Some(last) = cut.0[index] else {
                continue;
            };
            if let Some(next) = relay.readers.next_waiting(look.seen[index])
                && next <= last
            {
                return false;
            }
        }
        true
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit decides about a batch only while no task reads the batch's branch, which \
                  ends as the branch begins to read"
    )
)]
impl UnitRelays {
    /// What the unit asks about a batch's branch, unless its work is unparametrized.
    pub(super) fn question(&self) -> Option<&Arc<BranchQuestion>> {
        self.question.as_ref()
    }

    /// Takes `found` out of its relay for the unit to answer, unless it no longer waits here.
    pub(super) fn take(&self, found: &FoundInput) -> Option<ProcessorBranchInput> {
        let UnitRelay { relay, readers } = &self.relays[found.relay];
        let (batch, work) = readers.take_waiting(found.ticket, &self.counters)?;
        Some(ProcessorBranchInput {
            relay: relay.clone(),
            batch,
            work,
        })
    }

    /// Lets the branch `key` read for itself in its lifetime `incarnation`, through `task`, which
    /// takes over what waits here for the branch. A task that reads already goes on as it does.
    ///
    /// Answers whether the task has its inputs. It has none while this node has no part of the
    /// branch in one of the relays, and what comes for the branch then waits with the unit.
    pub(in crate::runtime) fn begin_reading(
        &self,
        key: &Option<BranchKey>,
        incarnation: u64,
        activity: Arc<BranchActivity>,
        task: &ProcessorBranchTask,
    ) -> bool {
        self.begin_reading_asking(self.question.clone(), key, incarnation, activity, task)
    }

    /// The same for a task that asks `question` about each batch before it takes it, or nobody.
    fn begin_reading_asking(
        &self,
        question: Option<Arc<BranchQuestion>>,
        key: &Option<BranchKey>,
        incarnation: u64,
        activity: Arc<BranchActivity>,
        task: &ProcessorBranchTask,
    ) -> bool {
        if self.queued.retains_waiting_input() {
            return false;
        }
        // Whoever takes the offer attaches the task, so it is attached once.
        let Some(offer) = task.reading.take() else {
            return true;
        };
        // Every part is bound before the task is attached to the first of them, so that what waits
        // for a branch without a part in one of the relays stays where it is.
        let mut bound = Vec::with_capacity(self.relays.len());
        for relay in &self.relays {
            match relay.readers.part_of(key, incarnation) {
                Ok(part) => bound.push(BoundRelay { relay, part }),
                Err(refusal) => {
                    debug!(
                        relay = relay.relay.as_str(),
                        scope = %BranchScope::from(key),
                        error = %format_args!("{refusal:#}"),
                        "a processor branch has no part of a relay it reads yet"
                    );
                    task.reading.put_back(offer);
                    return false;
                }
            }
        }
        let mut inputs = Vec::with_capacity(bound.len());
        for BoundRelay { relay, part } in bound {
            inputs.push(BranchInput {
                relay: relay.relay.clone(),
                reader: relay.readers.attach(part),
                left: None,
            });
        }
        // A task that ended takes nothing, and what it would have read goes back to the unit.
        offer
            .begin
            .send(BranchReading {
                inputs: BranchInputs { inputs, next: 0 },
                activity,
                question,
            })
            .means_peer_left("processor branch task");
        true
    }

    /// Lets the branch `key`, whose part the unit holds, read for itself, unless an earlier lifetime
    /// of the key still holds this unit's part: its batches run first.
    pub(in crate::runtime) fn let_read(&self, parts: &ProcessorParts, key: &Option<BranchKey>) {
        self.let_read_asking(self.question.clone(), parts, key);
    }

    /// The same for a unit that ends and has found the branch in this node's own table. The branch
    /// asks its partition's owner nothing about what waits for it: a domain's teardown takes the
    /// execution, which names the owner, out of the node before the units end, so a branch that
    /// waited for the answer would never end, and neither would its unit.
    pub(in crate::runtime) fn let_read_at_unit_end(
        &self,
        parts: &ProcessorParts,
        key: &Option<BranchKey>,
    ) {
        self.let_read_asking(None, parts, key);
    }

    fn let_read_asking(
        &self,
        question: Option<Arc<BranchQuestion>>,
        parts: &ProcessorParts,
        key: &Option<BranchKey>,
    ) {
        let Some(part) = parts.part(key) else {
            return;
        };
        if part.follows_earlier {
            return;
        }
        if let Some(task) = part.slot.live() {
            self.begin_reading_asking(question, key, part.incarnation, part.activity.clone(), task);
        }
    }

    /// Hands the task that reads `found`'s branch in the lifetime `incarnation` every batch of the
    /// branch that waits with the unit beside `found`, and says whether the branch's relay part
    /// exists and has a live reader.
    pub(super) fn hand_on(&self, found: &FoundInput, incarnation: u64) -> HandOn {
        let readers = &self.relays[found.relay].readers;
        match readers.part_of(&found.key, incarnation) {
            Ok(part) if readers.hand_on(&part) => HandOn::HandedOn,
            Ok(_) => HandOn::NotReading,
            Err(_) => HandOn::MissingPart,
        }
    }

    /// Takes every batch waiting with the unit whose branch key `matches` selects and refuses it
    /// with `reason`, so its source sends it again.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller's predicate only checks whether a waiting batch's key should be \
                      refused"
        )
    )]
    pub(in crate::runtime) fn refuse_waiting_for(
        &self,
        matches: impl Fn(&Option<BranchKey>) -> bool,
        reason: &str,
    ) {
        for relay in &self.relays {
            for (batch, work) in relay
                .readers
                .take_waiting_matching(&matches, &self.counters)
            {
                for ack in batch.acks.iter() {
                    ack.no_ack(reason);
                }
                drop(work);
            }
        }
    }

    /// Ends the unit's reading as the drop that destroys the processor does: what neither the unit
    /// nor a branch took is released as done, and counted in `released`.
    pub(super) fn depart_releasing(&self, released: &mut entity_drop::DiscardedWorkCounts) {
        for relay in &self.relays {
            for batch in relay.readers.depart_releasing() {
                released.release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
            }
        }
    }
}

impl WaitingLook {
    /// Goes on behind `found`. A look that started over since it found the batch comes to it again,
    /// after the batches before it.
    pub(super) fn pass(&mut self, found: &FoundInput) {
        if found.round != self.round {
            return;
        }
        self.seen[found.relay] = Some(found.ticket);
        self.next = (found.relay + 1) % self.seen.len();
        self.stands = false;
    }

    /// Waits at the batch it found until something that decides about it changed.
    pub(super) fn stand_still(&mut self) {
        self.stands = true;
    }

    pub(super) fn stands(&self) -> bool {
        self.stands
    }

    /// Looks through everything that waits once more, because what decides about it changed.
    pub(super) fn start_over(&mut self) {
        self.seen.fill(None);
        self.stands = false;
        self.round = self
            .round
            .checked_add(1)
            .assured("a unit looks through what waits with it fewer than 2^64 times");
    }
}

/// Where the unit lets one branch read. The branch's task leaves an offer here, and the unit takes
/// it as it lets the branch read. A branch that lets go of its inputs leaves another one.
#[derive(Clone)]
pub(in crate::runtime) struct ReadingOffer(Arc<blocking::Mutex<Option<OfferedReading>>>);

struct OfferedReading {
    begin: oneshot::Sender<BranchReading>,
    /// Whether the branch read before, until its partition's owner no longer named its lifetime.
    let_go: bool,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one branch of one processor unit",
        bound = "taking or leaving one offer; no guard crosses an await",
        reason = "a branch's task leaves the offer through which its unit lets the branch read"
    )
)]
impl ReadingOffer {
    fn leave(&self, let_go: bool) -> oneshot::Receiver<BranchReading> {
        let (begin, reading) = oneshot::channel();
        self.put_back(OfferedReading { begin, let_go });
        reading
    }

    fn take(&self) -> Option<OfferedReading> {
        self.0.lock().take()
    }

    fn put_back(&self, offer: OfferedReading) {
        *self.0.lock() = Some(offer);
    }

    /// Whether the unit let the branch read.
    pub(super) fn is_taken(&self) -> bool {
        self.0.lock().is_none()
    }

    /// Whether the branch read before and waits to be let read again.
    pub(super) fn follows_a_reading(&self) -> bool {
        match self.0.lock().as_ref() {
            Some(offer) => offer.let_go,
            None => false,
        }
    }
}

#[cfg(test)]
impl ReadingOffer {
    /// The offer of a task that never reads. It counts as taken, so what comes for its branch waits
    /// with the unit.
    pub(in crate::runtime) fn of_no_reader() -> Self {
        Self(Arc::new(blocking::Mutex::new(None)))
    }
}

/// What a branch's task reads, once its unit lets it.
pub(super) struct BranchReading {
    inputs: BranchInputs,
    /// Where the branch records the input it takes, for its unit's lifecycle.
    activity: Arc<BranchActivity>,
    question: Option<Arc<BranchQuestion>>,
}

/// One branch's own end of each relay its processor reads.
struct BranchInputs {
    inputs: Vec<BranchInput>,
    /// The input the next look begins with, so that a busy relay does not hide the others.
    next: usize,
}

struct BranchInput {
    relay: RelayName,
    reader: RelayBranchFanIn,
    /// How many batches the branch still takes here, once the end of its reading is set.
    left: Option<usize>,
}

/// The input whose batch the branch takes next, and the key that batch came with. The key names the
/// branch, and its origin outside the branch may differ from batch to batch.
struct NextInput {
    input: usize,
    key: Option<BranchKey>,
    work: Option<BranchWork>,
}

impl BranchInputs {
    /// Waits for an input with a batch the branch may take, and leaves the batch there. There is
    /// none any more once every relay ended, or once the branch took what it still takes.
    fn poll_unread(&self, cx: &Context<'_>) -> Poll<Option<NextInput>> {
        let count = self.inputs.len();
        let mut open = false;
        for offset in 0..count {
            let index = (self.next + offset) % count;
            let input = &self.inputs[index];
            if input.left == Some(0) {
                continue;
            }
            match input.reader.poll_unread(cx) {
                Poll::Ready(Some(WaitingBatch { key, work, .. })) => {
                    return Poll::Ready(Some(NextInput {
                        input: index,
                        key,
                        work,
                    }));
                }
                Poll::Ready(None) => {}
                Poll::Pending => open = true,
            }
        }
        if open {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }

    /// Takes the next batch of the input `index`, unless the relay ended meanwhile and gave it up.
    fn take(
        &mut self,
        index: usize,
        counters: &Arc<NodeQuiesceCounters>,
    ) -> Option<ProcessorBranchInput> {
        self.next = (index + 1) % self.inputs.len();
        let input = &mut self.inputs[index];
        let (batch, work) = match input.reader.try_recv_with_quiesce(Some(counters)) {
            RelayTryRecv::Batch(taken) => taken,
            RelayTryRecv::Empty | RelayTryRecv::Closed => return None,
        };
        if let Some(left) = &mut input.left {
            *left = left
                .checked_sub(1)
                .verified("poll_unread passes an input that has nothing left to take");
        }
        Some(ProcessorBranchInput {
            relay: input.relay.clone(),
            batch,
            work: work.verified("the take above was given the counters to count the batch in"),
        })
    }

    /// Whether no batch lies unread in any input.
    fn is_empty(&self) -> bool {
        self.inputs
            .iter()
            .all(|input| input.reader.pending_len() == 0)
    }

    fn end_after_what_waits(&mut self) {
        for input in &mut self.inputs {
            input.left = Some(input.reader.pending_len());
        }
    }
}

/// How one branch's task takes its batches: one at a time, each only once its partition's owner
/// recorded that the branch is active with it.
///
/// A batch stays in its place while its question is asked, so nothing is lost when the task ends
/// meanwhile. The owner ends a branch without asking its tasks. A branch that learns that its
/// lifetime ended lets go of its inputs, and what waits there goes to the unit, which finds the
/// lifetime it belongs to or refuses it. That can be the same lifetime again, because a key whose
/// partition changed back keeps its lifetime, so the branch leaves an offer to read once more.
pub(in crate::runtime) struct BranchIntake {
    incarnation: u64,
    clock: DomainClock,
    counters: Arc<NodeQuiesceCounters>,
    offer: ReadingOffer,
    source: IntakeSource,
    asked: Asked,
    /// Whether the branch only takes what waited for it as it was told to stop.
    ending: bool,
}

enum IntakeSource {
    /// The unit has not let the branch read yet.
    Awaited(oneshot::Receiver<BranchReading>),
    Reading(BranchReading),
    /// The branch takes nothing any more, and holds no end of a relay.
    Ended,
}

/// What the branch knows about the next batch it takes.
enum Asked {
    Nothing,
    /// The partition's owner is asked whether the branch lives on with the next batch of `input`,
    /// accepted at `accepted_at`.
    Waiting {
        input: usize,
        accepted_at: Timestamp,
        answer: Pin<Box<dyn Future<Output = OwnLifetime> + Send>>,
    },
    /// The branch takes the next batch of `input`.
    Answered {
        input: usize,
        accepted_at: Timestamp,
    },
}

impl BranchIntake {
    pub(in crate::runtime) fn new(
        clock: DomainClock,
        incarnation: u64,
        counters: Arc<NodeQuiesceCounters>,
    ) -> Self {
        let offer = ReadingOffer(Arc::new(blocking::Mutex::new(None)));
        let source = IntakeSource::Awaited(offer.leave(false));
        Self {
            incarnation,
            clock,
            counters,
            offer,
            source,
            asked: Asked::Nothing,
            ending: false,
        }
    }

    /// Where the branch's unit lets it read.
    pub(super) fn offer(&self) -> ReadingOffer {
        self.offer.clone()
    }

    /// Asks about the branch's next batch while the branch still runs an event, so that the answer
    /// is there when the event ends.
    pub(in crate::runtime) fn look_ahead(&mut self, cx: &mut Context<'_>) {
        match self.poll_asked(cx) {
            Poll::Ready(_) | Poll::Pending => {}
        }
    }

    /// The next batch for the branch to run. A branch that takes nothing any more waits for its stop
    /// here. Dropping the wait loses nothing: the batch stays where it is, and so does its question.
    pub(in crate::runtime) async fn next(&mut self) -> ProcessorBranchInput {
        match self.next_left().await {
            Some(input) => input,
            None => std::future::pending().await,
        }
    }

    /// The next batch for the branch to run, or nothing once it takes none any more.
    pub(super) async fn next_left(&mut self) -> Option<ProcessorBranchInput> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if !poll_fn(|cx| self.poll_asked(cx)).await {
                return None;
            }
            if let Some(input) = self.take() {
                return Some(input);
            }
        }
    }

    /// Whether no batch waits for the branch now, neither unread nor with its question.
    pub(super) fn finds_nothing_waiting(&mut self) -> bool {
        self.take_up_reading();
        match (&self.asked, &self.source) {
            (Asked::Waiting { .. } | Asked::Answered { .. }, _) => false,
            (Asked::Nothing, IntakeSource::Reading(reading)) => reading.inputs.is_empty(),
            (Asked::Nothing, IntakeSource::Awaited(_) | IntakeSource::Ended) => true,
        }
    }

    /// Takes up the reading the unit let the branch begin, if the branch has yet to look for it.
    fn take_up_reading(&mut self) {
        if let IntakeSource::Awaited(reading) = &mut self.source
            && let Ok(reading) = reading.try_recv()
        {
            self.source = IntakeSource::Reading(reading);
        }
    }

    /// Ends the intake behind the batches that wait for the branch now.
    pub(super) fn end_after_what_waits(&mut self) {
        self.ending = true;
        self.take_up_reading();
        if let IntakeSource::Awaited(_) = &self.source {
            self.source = IntakeSource::Ended;
        }
        if let IntakeSource::Reading(reading) = &mut self.source {
            reading.inputs.end_after_what_waits();
        }
    }

    /// Waits until the branch may take its next batch. `false` says that it takes none any more.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "polls the branch's one question to its partition's owner, \
                                   which `Self::poll_question` builds")
    )]
    fn poll_asked(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        loop {
            match &mut self.asked {
                Asked::Answered { .. } => return Poll::Ready(true),
                Asked::Waiting {
                    input,
                    accepted_at,
                    answer,
                } => {
                    let lifetime = ready!(answer.as_mut().poll(cx));
                    match lifetime {
                        OwnLifetime::GoesOn => {
                            self.asked = Asked::Answered {
                                input: *input,
                                accepted_at: *accepted_at,
                            };
                        }
                        OwnLifetime::Ended => self.let_go(),
                    }
                }
                Asked::Nothing => {
                    let Some(asked) = ready!(self.poll_question(cx)) else {
                        self.end();
                        return Poll::Ready(false);
                    };
                    self.asked = asked;
                }
            }
        }
    }

    /// Waits for the next batch and begins the question about it, or answers nothing once the branch
    /// takes none any more.
    fn poll_question(&mut self, cx: &mut Context<'_>) -> Poll<Option<Asked>> {
        if let IntakeSource::Awaited(reading) = &mut self.source {
            match ready!(Pin::new(reading).poll(cx)) {
                Ok(reading) => self.source = IntakeSource::Reading(reading),
                // The unit let go of the task before it let the branch read.
                Err(_) => return Poll::Ready(None),
            }
        }
        let IntakeSource::Reading(reading) = &self.source else {
            return Poll::Ready(None);
        };
        let Some(NextInput { input, key, work }) = ready!(reading.inputs.poll_unread(cx)) else {
            return Poll::Ready(None);
        };
        // The branch became active with this batch now. Without the domain's clock it takes nothing,
        // and its loop ends on the same loss.
        let Ok(now) = self.clock.snapshot() else {
            return Poll::Ready(None);
        };
        let accepted_at = now.now();
        let (Some(question), Some(key)) = (reading.question.clone(), key) else {
            return Poll::Ready(Some(Asked::Answered { input, accepted_at }));
        };
        let incarnation = self.incarnation;
        Poll::Ready(Some(Asked::Waiting {
            input,
            accepted_at,
            answer: Box::pin(async move {
                question
                    .lives_on_with(&key, incarnation, work.as_ref())
                    .await
            }),
        }))
    }

    /// Takes the batch whose question was answered, unless its relay ended meanwhile.
    fn take(&mut self) -> Option<ProcessorBranchInput> {
        let asked = std::mem::replace(&mut self.asked, Asked::Nothing);
        let (Asked::Answered { input, accepted_at }, IntakeSource::Reading(reading)) =
            (asked, &mut self.source)
        else {
            return None;
        };
        let taken = reading.inputs.take(input, &self.counters)?;
        reading.activity.record(&taken.batch.key, accepted_at);
        Some(taken)
    }

    /// Lets go of every relay, because the partition's owner no longer names the branch's lifetime.
    /// What the branch has not taken waits with the unit, which learns the lifetime it belongs to.
    fn let_go(&mut self) {
        self.asked = Asked::Nothing;
        let source = if self.ending {
            IntakeSource::Ended
        } else {
            // The offer is there before the inputs go, so a unit that finds what the branch left also
            // finds that the branch let go of it.
            IntakeSource::Awaited(self.offer.leave(true))
        };
        drop(std::mem::replace(&mut self.source, source));
    }

    /// Lets go of every relay for good. The branch waits for its stop.
    fn end(&mut self) {
        self.asked = Asked::Nothing;
        self.source = IntakeSource::Ended;
    }
}
