//! The batches each branch of a reader has yet to take of a relay.
//!
//! Layer: data plane.
//!
//! - **Owns.** The batches one branch has yet to take for a reader whose branches each read for
//!   themselves, and the two ends of a relay read that way: the one a branch's task takes its own
//!   batches through, and the one its unit finds every other batch through.
//! - **Depends on.** A reader's registration with its unread batches, and the branches' parts of the
//!   relay.
//! - **Must not know.** How a batch got into the relay, who decides that a branch exists, or what a
//!   branch does with a batch.
//!
//! A processor runs one task for each branch, and that task takes the branch's batches from the
//! branch's own part of the relay. So a branch whose task stands still holds back its own senders
//! and nobody else. The one registration of the processor's unit stands for all of its branches: what
//! they have not taken counts there, and its end ends them all.
//!
//! A batch may come before its branch has a task, and a task may end with batches left. Such a batch
//! waits with the unit, still in its place, and the unit finds there which branch needs a task. The
//! task takes over what waits for its branch as it attaches.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch of a processor's branch passes through that branch's inbox"
    )
)]

use nervix_primitives::task::TaskTracker;
use nervix_relay_channel::Ticket;

use super::{
    relay_part::{PartUse, RelayEnd},
    relay_readers::{ReaderHold, ReaderRegistration, RelayTryRecv, UnreadBatch, UnreadBatches},
    relay_unit::RelayUnit,
    *,
};

/// Where the branches of one reader keep their batches: in the parts that one unit of a relay has
/// on this node.
#[derive(Debug)]
pub(super) struct ReaderBranches {
    reader: NodeRef,
    relay: RelayBoundaryFanout,
    unit: Arc<RelayUnit>,
}

impl ReaderBranches {
    pub(super) fn new(reader: NodeRef, relay: RelayBoundaryFanout, unit: Arc<RelayUnit>) -> Self {
        Self {
            reader,
            relay,
            unit,
        }
    }

    /// Hands every batch that the branches of `registration` have not taken to `answer`.
    ///
    /// The end of the registration is recorded before. A part that enters its branch meanwhile may
    /// be missed here, and nothing waits in it: a task that attaches there finds the registration
    /// ended.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the end of a reader's registration goes over its branches once"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "whoever ends a registration answers for each batch it leaves")
    )]
    pub(super) fn give_back(
        &self,
        registration: &Arc<ReaderRegistration>,
        mut answer: impl FnMut(UnreadBatch),
    ) {
        self.relay.visit_parts(&self.unit, |part| {
            for unread in part.end_branch_reader(&self.reader, registration) {
                answer(unread);
            }
        });
    }
}

/// The batches one branch has yet to take for one reader, while a task of the branch reads them.
#[derive(Debug)]
pub(super) struct BranchInbox {
    reader: NodeRef,
    /// The registration the batches count in. A reader that registers anew has other inboxes.
    registration: Arc<ReaderRegistration>,
    unread: UnreadBatches,
}

impl BranchInbox {
    fn with_items(
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
        items: Vec<UnreadBatch>,
    ) -> Arc<Self> {
        Arc::new(Self {
            reader: reader.clone(),
            registration: registration.clone(),
            unread: UnreadBatches::with_items(items),
        })
    }

    fn ended(reader: &NodeRef, registration: &Arc<ReaderRegistration>) -> Arc<Self> {
        Arc::new(Self {
            reader: reader.clone(),
            registration: registration.clone(),
            unread: UnreadBatches::ended(),
        })
    }

    fn is_of(&self, registration: &Arc<ReaderRegistration>) -> bool {
        Arc::ptr_eq(&self.registration, registration)
    }

    /// Hands the branch `unread` while the inbox is in the branch's part, whose lock the caller
    /// holds.
    fn hand_over(&self, unread: UnreadBatch) {
        self.unread
            .push(unread)
            .verified("an inbox takes batches until it has left its branch's part");
    }

    /// Gives back what the branch has not taken, and takes nothing more.
    pub(super) fn give_back(&self) -> Vec<UnreadBatch> {
        self.unread.end_and_give_back()
    }

    /// Answers `unread`, batches the branch never takes, as the end of its reader's registration
    /// says.
    pub(super) fn give_up(&self, unread: Vec<UnreadBatch>) {
        for unread in unread {
            self.registration.give_up(unread);
        }
    }
}

/// The inboxes the tasks of one branch read, one for each graph node whose branches read for
/// themselves. A graph node without a task for this branch has none here.
///
/// Whoever ends a registration goes over the parts and takes its inboxes out of them. So an inbox
/// that is still here is found by whoever ended its registration, with everything handed to it.
#[derive(Debug, Default)]
pub(super) struct BranchReaders(BTreeMap<NodeRef, Arc<BranchInbox>>);

/// What a task finds as it attaches to its branch.
#[derive(Debug)]
pub(super) struct AttachedReader {
    pub(super) inbox: Arc<BranchInbox>,
    /// The inbox of an earlier registration of the same reader. Whoever ended that one has not come
    /// by this part yet and finds the inbox here no more.
    pub(super) former: Option<Arc<BranchInbox>>,
}

impl BranchReaders {
    /// Hands `reader`'s branch its share of a batch, `unread`, which `registration` counts. The
    /// share waits with the unit while no task reads the branch, and when it `goes_behind` a batch
    /// of the branch that waits there.
    pub(super) fn hand_over(
        &self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
        unread: UnreadBatch,
        goes_behind: bool,
    ) {
        match self.0.get(reader) {
            Some(inbox) if inbox.is_of(registration) && !goes_behind => inbox.hand_over(unread),
            Some(_) | None => registration.keep(unread),
        }
    }

    /// Attaches a task that reads `branch` for `reader`, whose `registration` the caller holds. The
    /// task finds what an earlier task of the branch still had, and then what waits with the unit. A
    /// registration that a change ended has nothing left to read, so its task finds the end.
    pub(super) fn attach(
        &mut self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
        branch: Option<BranchKeyFingerprint>,
    ) -> AttachedReader {
        // Whoever ends a registration records it before it goes over the parts. So either the end
        // is read here, or that one finds the inbox.
        if registration.has_ended() {
            return AttachedReader {
                inbox: BranchInbox::ended(reader, registration),
                former: None,
            };
        }
        let mut former = self.0.remove(reader);
        let mut initial = Vec::new();
        if let Some(before) = former.take_if(|before| before.is_of(registration)) {
            initial.extend(before.give_back());
        }
        initial.extend(registration.take_of(branch));
        // Build the inbox with what already waited before publishing it, so attaching never nests a
        // lock on the new inbox under the relay part's lock.
        let inbox = BranchInbox::with_items(reader, registration, initial);
        self.0.insert(reader.clone(), inbox.clone());
        AttachedReader { inbox, former }
    }

    /// Hands the task that reads `branch` for `reader` what waits for the branch with the unit, and
    /// says whether there is such a task.
    pub(super) fn hand_on(
        &self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
        branch: Option<BranchKeyFingerprint>,
    ) -> bool {
        match self.0.get(reader) {
            Some(inbox) if inbox.is_of(registration) => {
                for unread in registration.take_of(branch) {
                    inbox.hand_over(unread);
                }
                true
            }
            Some(_) | None => false,
        }
    }

    /// Detaches the task that read `branch` through `inbox`. What it leaves waits with the unit from
    /// here on, ahead of every later batch of the branch. A registration that ended takes nothing,
    /// so what comes back is for the caller to give up once it let go of the part.
    #[must_use = "a batch the unit does not take is still to be answered"]
    pub(super) fn detach(
        &mut self,
        inbox: &Arc<BranchInbox>,
        branch: Option<BranchKeyFingerprint>,
    ) -> Vec<UnreadBatch> {
        match self.0.get(&inbox.reader) {
            Some(current) if Arc::ptr_eq(current, inbox) => {}
            Some(_) | None => return Vec::new(),
        }
        self.0.remove(&inbox.reader);
        // Once removed under the part's lock, no sender can push to `inbox`, and the branch's sole
        // reader is dropping it here, so an empty inbox has nothing to return to the registration.
        if inbox.unread.is_empty() {
            return Vec::new();
        }
        inbox.registration.take_back(inbox.give_back(), branch)
    }

    /// Takes out the inbox of `reader`'s ended `registration`.
    pub(super) fn remove(
        &mut self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
    ) -> Option<Arc<BranchInbox>> {
        if !self.0.get(reader)?.is_of(registration) {
            return None;
        }
        self.0.remove(reader)
    }

    /// Keeps `wait` from ending until every batch that is unread here now was taken or given up.
    pub(super) fn hold_up(&self, wait: &TaskTracker) {
        for inbox in self.0.values() {
            // Senders hold the part's lock to push into `inbox`, so an inbox that is empty here
            // stays empty for the rest of this step and needs no lock of its own.
            if !inbox.unread.is_empty() {
                inbox.unread.hold_up(wait);
            }
        }
    }

    /// Answers what the branch has not taken, because the relay ended here as `end` says. The task
    /// that still reads the branch finds the end.
    pub(super) fn end(self, end: RelayEnd) {
        for inbox in self.0.into_values() {
            for unread in inbox.give_back() {
                match end {
                    RelayEnd::Stopped => unread.refuse(&RelayRefusal::ServiceLifetimeEnded),
                    RelayEnd::Dropped => unread.release_as_done(),
                }
            }
        }
    }
}

/// A batch that waits with a unit, because no task of its branch reads it.
#[derive(Debug, Clone)]
pub(super) struct WaitingBatch {
    pub(super) ticket: Ticket,
    pub(super) key: Option<BranchKey>,
    pub(super) work: Option<BranchWork>,
}

/// A unit's end of a relay that each of the unit's branches reads for itself.
#[derive(Debug)]
#[must_use = "a reader's registration ends once nobody holds an end of it"]
pub(super) struct RelayBranchReaders {
    hold: ReaderHold,
    branches: Arc<ReaderBranches>,
}

impl RelayBranchReaders {
    pub(super) fn over(hold: ReaderHold, branches: Arc<ReaderBranches>) -> Self {
        Self { hold, branches }
    }

    /// The part of the branch `key` in its lifetime `incarnation`, or the one part of a relay that is
    /// not parametrized.
    pub(super) fn part_of(
        &self,
        key: &Option<BranchKey>,
        incarnation: u64,
    ) -> error_stack::Result<PartUse, RelayRefusal> {
        let branches = &self.branches;
        branches
            .relay
            .bind_part(&branches.unit, key, Some(incarnation))
    }

    /// The end through which one task reads the branch that `part` belongs to. The task takes over
    /// what waits here for the branch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a branch's task attaches to its part of each relay it reads once"
        )
    )]
    pub(super) fn attach(&self, part: PartUse) -> RelayBranchFanIn {
        let inbox = part
            .part()
            .attach_branch_reader(&self.branches.reader, self.hold.registration());
        RelayBranchFanIn {
            inbox,
            part,
            _registration: self.hold.clone(),
        }
    }

    /// Hands the task that reads the branch of `part` what waits here for that branch's key, and
    /// says whether a task reads the branch. A batch waits here beside such a task when it came
    /// through an earlier lifetime of the key, or before this node knew the key.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a batch that came through an earlier lifetime of a branch is handed on once"
        )
    )]
    pub(super) fn hand_on(&self, part: &PartUse) -> bool {
        part.part()
            .hand_on_to_branch_reader(&self.branches.reader, self.hold.registration())
    }

    /// The batch that came last among those waiting here.
    pub(super) fn newest_waiting(&self) -> Option<Ticket> {
        self.hold.registration().unread().newest()
    }

    /// The oldest batch waiting here that came after the one `seen` names, or the oldest of all.
    pub(super) fn next_waiting(&self, seen: Option<Ticket>) -> Option<Ticket> {
        self.hold.registration().unread().next_after(seen)
    }

    /// Finds the oldest batch waiting here that came after the one `seen` names, or the oldest of
    /// all. The batch stays where it is. There is none any more once the reader's registration ended
    /// and nothing is left after `seen`.
    pub(super) fn poll_waiting(
        &self,
        seen: Option<Ticket>,
        cx: &std::task::Context<'_>,
    ) -> std::task::Poll<Option<WaitingBatch>> {
        self.hold.registration().unread().poll_look(seen, cx)
    }

    /// Takes the batch `ticket` names out of the relay for the unit to answer, unless it no longer
    /// waits here. The node counts it as its work before the relay stops counting it as unread.
    pub(super) fn take_waiting(
        &self,
        ticket: Ticket,
        counters: &Arc<NodeQuiesceCounters>,
    ) -> Option<(RelayRecordBatch, NodeQuiesceWorkGuard)> {
        self.hold
            .registration()
            .unread()
            .take_with_quiesce(ticket, counters)
    }

    /// Takes every waiting batch whose branch key `matches` selects while keeping quiesce
    /// accounting continuous across each take.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller's predicate only checks whether a waiting batch's key should be \
                      refused"
        )
    )]
    pub(super) fn take_waiting_matching(
        &self,
        matches: impl Fn(&Option<BranchKey>) -> bool,
        counters: &Arc<NodeQuiesceCounters>,
    ) -> Vec<(RelayRecordBatch, NodeQuiesceWorkGuard)> {
        self.hold
            .registration()
            .unread()
            .take_matching_with_quiesce(matches, counters)
    }

    /// Ends the reader as the drop that destroys it does, and gives back what none of its branches
    /// took, for the caller to report and to release as done.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a reader leaves its relay once when a drop destroys it"
        )
    )]
    pub(super) fn depart_releasing(&self) -> Vec<RelayRecordBatch> {
        self.hold.depart_releasing()
    }

    /// The backlog of all branches, for the drain of the graph node that reads them.
    pub(super) fn backlog(&self) -> ReaderBacklog {
        ReaderBacklog::for_branches(self.hold.registration())
    }
}

/// The end of a relay through which one task reads one branch. What the task has not taken when it
/// lets go of its end waits with the unit for the branch's next task.
#[derive(Debug)]
#[must_use = "a branch whose task let go of its end needs another task"]
pub(super) struct RelayBranchFanIn {
    inbox: Arc<BranchInbox>,
    /// Keeps the branch's part, which keeps the inbox.
    part: PartUse,
    /// The registration lives while a branch reads through it, whatever became of the unit.
    _registration: ReaderHold,
}

impl RelayBranchFanIn {
    /// The batches this branch has yet to take.
    pub(super) fn pending_len(&self) -> usize {
        self.inbox.unread.len()
    }

    /// Waits until the branch has a batch to take, and finds it where it is. There is none any more
    /// once the relay ended here and the branch took what it left.
    pub(super) fn poll_unread(
        &self,
        cx: &std::task::Context<'_>,
    ) -> std::task::Poll<Option<WaitingBatch>> {
        self.inbox.unread.poll_look(None, cx)
    }

    /// Tries one batch while keeping quiesce accounting continuous across the take.
    pub(super) fn try_recv_with_quiesce(
        &mut self,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> RelayTryRecv<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)> {
        self.inbox.unread.try_take_with_quiesce(counters)
    }
}

impl Drop for RelayBranchFanIn {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a branch's task lets go of its end of each relay it read once"
        )
    )]
    fn drop(&mut self) {
        self.part.part().detach_branch_reader(&self.inbox);
    }
}
