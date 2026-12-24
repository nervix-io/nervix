//! What a processor unit reads, and how each of its branches reads for itself.
//!
//! Layer: data plane.
//!
//! - **Owns.** A unit's ends of the relays its processor reads, with the look through the batches
//!   that wait there because no task of their branch reads them. A branch's own ends of those
//!   relays, the order in which it takes from them, and what it asks about a batch before it takes
//!   the batch.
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

use nervix_relay_channel::Ticket;

use super::{branch_question::BranchQuestion, *};
use crate::runtime::{
    entity_gate::NodeQuiesceInputs,
    processor_branch_activity::BranchActivity,
    relay_branch_readers::{RelayBranchFanIn, RelayBranchReaders, WaitingBatch},
    relay_readers::RelayTryRecv,
};

/// The relays one processor unit reads. A unit that only holds keys its parametrizer's previous
/// partition count placed there reads none.
pub(super) struct UnitRelays {
    /// Shows the drain of the graph node what the unit and its branches have not taken. It keeps
    /// their queues, so it is declared, and dropped, before they are.
    _queued: NodeQuiesceInputs,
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

/// How far a unit has looked through the batches that wait with it.
pub(super) struct WaitingLook {
    /// The last batch the look has passed, for each of the unit's relays.
    seen: Vec<Option<Ticket>>,
    /// The relay the look goes on with, so that a busy one does not hide the others.
    next: usize,
}

/// The batches that waited with a unit at one moment: the last one of each of its relays.
pub(super) struct WaitingCut(Vec<Option<Ticket>>);

/// A batch that waits with the unit. It stays where it is until somebody takes it.
#[derive(Debug, Clone)]
pub(super) struct FoundInput {
    relay: usize,
    ticket: Ticket,
    pub(super) key: Option<BranchKey>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a processor unit binds its relays as it starts, and looks only through batches \
                  whose branch has no task that reads them"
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
            _queued: NodeQuiesceInputs::register(counters.clone(), queues),
            relays,
            counters,
            question,
        }
    }

    /// A look that has passed nothing yet.
    pub(super) fn look(&self) -> WaitingLook {
        WaitingLook {
            seen: vec![None; self.relays.len()],
            next: 0,
        }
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
            match self.relays[relay].readers.poll_waiting(look.seen[relay], cx) {
                Poll::Ready(Some(WaitingBatch { ticket, key })) => {
                    return Poll::Ready(Some(FoundInput { relay, ticket, key }));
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
    pub(super) fn begin_reading(
        &self,
        key: &Option<BranchKey>,
        incarnation: u64,
        activity: Arc<BranchActivity>,
        task: &ProcessorBranchTask,
    ) -> bool {
        // Whoever takes the sender attaches the task, so it is attached once.
        let Some(begin) = task.reading.lock().take() else {
            return true;
        };
        let mut inputs = Vec::with_capacity(self.relays.len());
        for UnitRelay { relay, readers } in &self.relays {
            match readers.part_of(key, incarnation) {
                Ok(part) => inputs.push(BranchInput {
                    relay: relay.clone(),
                    reader: readers.attach(part),
                    left: None,
                }),
                Err(refusal) => {
                    debug!(
                        relay = relay.as_str(),
                        scope = %BranchScope::from(key),
                        error = %refusal,
                        "a processor branch has no part of a relay it reads yet"
                    );
                    // What the branch would have read goes back to the unit.
                    drop(inputs);
                    *task.reading.lock() = Some(begin);
                    return false;
                }
            }
        }
        // A task that ended takes nothing, and what it would have read goes back to the unit.
        begin
            .send(BranchReading {
                inputs: BranchInputs { inputs, next: 0 },
                activity,
                question: self.question.clone(),
            })
            .means_peer_left("processor branch task");
        true
    }

    /// Hands the task that reads `found`'s branch in the lifetime `incarnation` every batch of the
    /// branch that waits with the unit beside `found`, and says whether there is such a task.
    pub(super) fn hand_on(&self, found: &FoundInput, incarnation: u64) -> bool {
        let readers = &self.relays[found.relay].readers;
        match readers.part_of(&found.key, incarnation) {
            Ok(part) => readers.hand_on(&part),
            Err(_) => false,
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
    /// Goes on behind `found`.
    pub(super) fn pass(&mut self, found: &FoundInput) {
        self.seen[found.relay] = Some(found.ticket);
        self.next = (found.relay + 1) % self.seen.len();
    }

    /// Looks through everything that waits once more, because what decides about it changed.
    pub(super) fn start_over(&mut self) {
        self.seen.fill(None);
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

impl BranchInputs {
    /// Waits for an input with a batch the branch may take, and leaves the batch there. There is
    /// none any more once every relay ended, or once the branch took what it still takes.
    fn poll_unread(&self, cx: &Context<'_>) -> Poll<Option<usize>> {
        let count = self.inputs.len();
        let mut open = count == 0;
        for offset in 0..count {
            let index = (self.next + offset) % count;
            let input = &self.inputs[index];
            if input.left == Some(0) {
                continue;
            }
            match input.reader.poll_unread(cx) {
                Poll::Ready(true) => return Poll::Ready(Some(index)),
                Poll::Ready(false) => {}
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
/// key's next lifetime or refuses it.
pub(super) struct BranchIntake {
    key: Option<BranchKey>,
    incarnation: u64,
    clock: DomainClock,
    counters: Arc<NodeQuiesceCounters>,
    source: IntakeSource,
    asked: Asked,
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
        answer: Pin<Box<dyn Future<Output = bool> + Send>>,
    },
    /// The branch takes the next batch of `input`.
    Answered { input: usize, accepted_at: Timestamp },
}

impl BranchIntake {
    pub(super) fn new(
        reading: oneshot::Receiver<BranchReading>,
        branch: &BranchRuntime,
        incarnation: u64,
        counters: Arc<NodeQuiesceCounters>,
    ) -> Self {
        Self {
            key: branch.key.clone(),
            incarnation,
            clock: branch.domain_clock.clone(),
            counters,
            source: IntakeSource::Awaited(reading),
            asked: Asked::Nothing,
        }
    }

    /// Asks about the branch's next batch while the branch still runs an event, so that the answer
    /// is there when the event ends.
    pub(super) fn look_ahead(&mut self, cx: &mut Context<'_>) {
        match self.poll_asked(cx) {
            Poll::Ready(_) | Poll::Pending => {}
        }
    }

    /// The next batch for the branch to run. A branch that takes nothing any more waits for its stop
    /// here. Dropping the wait loses nothing: the batch stays where it is, and so does its question.
    pub(super) async fn next(&mut self) -> ProcessorBranchInput {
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

    /// Ends the intake behind the batches that wait for the branch now.
    pub(super) fn end_after_what_waits(&mut self) {
        if let IntakeSource::Awaited(reading) = &mut self.source {
            self.source = match reading.try_recv() {
                Ok(reading) => IntakeSource::Reading(reading),
                Err(_) => IntakeSource::Ended,
            };
        }
        if let IntakeSource::Reading(reading) = &mut self.source {
            reading.inputs.end_after_what_waits();
        }
    }

    /// Waits until the branch may take its next batch. `false` says that it takes none any more.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "polls the branch's one question to its partition's owner, which \
                      `Self::poll_question` builds"
        )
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
                    let lives_on = ready!(answer.as_mut().poll(cx));
                    if !lives_on {
                        self.let_go();
                        return Poll::Ready(false);
                    }
                    self.asked = Asked::Answered {
                        input: *input,
                        accepted_at: *accepted_at,
                    };
                }
                Asked::Nothing => {
                    let Some(asked) = ready!(self.poll_question(cx)) else {
                        self.let_go();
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
        let Some(input) = ready!(reading.inputs.poll_unread(cx)) else {
            return Poll::Ready(None);
        };
        // The branch became active with this batch now. Without the domain's clock it takes nothing:
        // its loop ends on the same loss, and the unit refuses what waits.
        let Ok(now) = self.clock.snapshot() else {
            return Poll::Ready(None);
        };
        let accepted_at = now.now();
        let (Some(question), Some(key)) = (&reading.question, &self.key) else {
            return Poll::Ready(Some(Asked::Answered { input, accepted_at }));
        };
        let question = question.clone();
        let key = key.clone();
        let incarnation = self.incarnation;
        Poll::Ready(Some(Asked::Waiting {
            input,
            accepted_at,
            answer: Box::pin(async move {
                question
                    .lives_on_with(&key, incarnation, accepted_at)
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

    /// Lets go of every relay, so that what the branch has not taken waits with the unit.
    fn let_go(&mut self) {
        self.asked = Asked::Nothing;
        self.source = IntakeSource::Ended;
    }
}
