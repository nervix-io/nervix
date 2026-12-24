//! What each branch of a reader has yet to take of a relay.
//!
//! Layer: data plane.
//!
//! - **Owns.** The batches one branch has yet to take for a reader whose branches each read for
//!   themselves, the end of a relay a branch's task reads through, and which branches have batches
//!   and no task.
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
//! A batch may come before its branch has a task, and a task may end with batches left. They wait
//! in the branch's part, and the unit hears that some branch needs a task.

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

use nervix_primitives::{sync::Notify, task::TaskTracker};

use super::{
    relay_part::{RelayEnd, RelayPart},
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
    /// be missed here, and nothing waits in it: whoever stores a batch there finds the registration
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

/// The batches one branch has yet to take for one reader.
#[derive(Debug)]
pub(super) struct BranchInbox {
    reader: NodeRef,
    /// The registration the batches count in. A reader that registers anew has other inboxes.
    registration: Arc<ReaderRegistration>,
    unread: UnreadBatches,
}

impl BranchInbox {
    fn new(reader: &NodeRef, registration: &Arc<ReaderRegistration>) -> Arc<Self> {
        Arc::new(Self {
            reader: reader.clone(),
            registration: registration.clone(),
            unread: UnreadBatches::default(),
        })
    }

    fn is_of(&self, registration: &Arc<ReaderRegistration>) -> bool {
        Arc::ptr_eq(&self.registration, registration)
    }

    /// Gives back what the branch has not taken, for whoever ended its reader's registration.
    pub(super) fn give_back(&self) -> Vec<UnreadBatch> {
        self.unread.end_and_give_back()
    }

    /// Answers what the branch has not taken as the end of its reader's registration says.
    pub(super) fn give_up(&self) {
        for unread in self.give_back() {
            self.registration.give_up(unread);
        }
    }
}

/// How many branches of one reader have batches and no task that takes them, and word of each that
/// comes to be one. It names none of them: whoever gives the branches their tasks goes over the
/// partition's branches, and only while there is one to find.
#[derive(Debug)]
pub(super) struct UnattendedBranches {
    count: AtomicUsize,
    appeared: Notify,
}

impl UnattendedBranches {
    pub(super) fn new() -> Self {
        Self {
            count: AtomicUsize::new(0),
            appeared: Notify::new(),
        }
    }

    /// Resolves once a branch came to be unattended since the last time this resolved. It says so
    /// once, however many did.
    async fn appeared(&self) {
        self.appeared.notified().await;
    }

    fn exist(&self) -> bool {
        self.count.load(Ordering::Acquire) > 0
    }
}

/// Counts one branch as unattended, from the batch that finds no task until a task comes or nothing
/// waits for one any more.
#[derive(Debug)]
struct UnattendedBranch(Arc<ReaderRegistration>);

impl UnattendedBranch {
    fn of(registration: &Arc<ReaderRegistration>) -> Self {
        let unattended = registration.unattended();
        unattended.count.fetch_add(1, Ordering::AcqRel);
        // Told after the branch counts, so whoever hears it finds the branch.
        unattended.appeared.notify_one();
        Self(registration.clone())
    }
}

impl Drop for UnattendedBranch {
    fn drop(&mut self) {
        self.0.unattended().count.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The inboxes one branch's part of a relay keeps, one for each graph node whose branches read for
/// themselves.
#[derive(Debug, Default)]
pub(super) struct BranchReaders(BTreeMap<NodeRef, BranchReader>);

#[derive(Debug)]
struct BranchReader {
    inbox: Arc<BranchInbox>,
    /// How many tasks read the inbox. The task that takes over may come before the one it replaces
    /// is gone.
    tasks: usize,
    /// There while the inbox has batches and no task takes them.
    unattended: Option<UnattendedBranch>,
}

/// A task's way into the inbox of its branch.
#[derive(Debug)]
#[must_use = "the inbox an ended registration left behind is still to be given up"]
pub(super) struct AttachedReader {
    pub(super) inbox: Arc<BranchInbox>,
    /// The inbox of an earlier registration of the same reader, which nobody reads any more.
    pub(super) former: Option<Arc<BranchInbox>>,
}

impl BranchReaders {
    /// Hands `reader`'s branch its share of a batch, `unread`, which `registration` counts. A share
    /// nobody comes to take is answered at once.
    ///
    /// What comes back is the inbox of an earlier registration of the reader, which the caller gives
    /// up once it let go of the part.
    #[must_use = "the inbox an ended registration left behind is still to be given up"]
    pub(super) fn hand_over(
        &mut self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
        unread: UnreadBatch,
    ) -> Option<Arc<BranchInbox>> {
        // Whoever ends a registration records it before it goes over the parts. So either that one
        // finds the batch here, or the end is read here.
        if registration.has_ended() {
            registration.give_up(unread);
            return None;
        }
        if let Some(branch) = self.0.get_mut(reader)
            && branch.inbox.is_of(registration)
        {
            branch.hand_over(unread);
            return None;
        }
        let mut branch = BranchReader {
            inbox: BranchInbox::new(reader, registration),
            tasks: 0,
            unattended: None,
        };
        branch.hand_over(unread);
        let former = self.0.insert(reader.clone(), branch)?;
        Some(former.inbox)
    }

    /// Attaches a task that reads the branch for `reader`, whose `registration` the caller holds. A
    /// registration that a change ended has nothing left to read, so its task finds the end.
    pub(super) fn attach(
        &mut self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
    ) -> AttachedReader {
        if let Some(branch) = self.0.get_mut(reader)
            && branch.inbox.is_of(registration)
        {
            branch.tasks = branch
                .tasks
                .checked_add(1)
                .assured("each task that reads a branch is a value in memory");
            branch.unattended = None;
            return AttachedReader {
                inbox: branch.inbox.clone(),
                former: None,
            };
        }
        let inbox = BranchInbox::new(reader, registration);
        if registration.has_ended() {
            inbox.unread.end();
            return AttachedReader {
                inbox,
                former: None,
            };
        }
        let branch = BranchReader {
            inbox: inbox.clone(),
            tasks: 1,
            unattended: None,
        };
        let former = self.0.insert(reader.clone(), branch);
        AttachedReader {
            inbox,
            former: former.map(|former| former.inbox),
        }
    }

    /// Detaches one task from `inbox`. What it leaves unread waits for the branch's next task.
    pub(super) fn detach(&mut self, inbox: &Arc<BranchInbox>) {
        let Some(branch) = self.0.get_mut(&inbox.reader) else {
            return;
        };
        if !Arc::ptr_eq(&branch.inbox, inbox) {
            return;
        }
        branch.tasks = branch
            .tasks
            .checked_sub(1)
            .assured("each task that reads a branch leaves it once");
        branch.mark_unattended();
    }

    /// Takes out the inbox of `reader`'s ended `registration`.
    pub(super) fn remove(
        &mut self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
    ) -> Option<Arc<BranchInbox>> {
        if !self.0.get(reader)?.inbox.is_of(registration) {
            return None;
        }
        let branch = self.0.remove(reader)?;
        Some(branch.inbox)
    }

    /// Whether `reader`'s branch has batches here and no task that takes them.
    pub(super) fn is_unattended(&self, reader: &NodeRef) -> bool {
        match self.0.get(reader) {
            Some(branch) => branch.unattended.is_some(),
            None => false,
        }
    }

    /// Keeps `wait` from ending until every batch that is unread here now was taken or given up.
    pub(super) fn hold_up(&self, wait: &TaskTracker) {
        for branch in self.0.values() {
            branch.inbox.unread.hold_up(wait);
        }
    }

    /// Answers what the branch has not taken, because the relay ended here as `end` says. The task
    /// that still reads the branch finds the end.
    pub(super) fn end(self, end: RelayEnd) {
        for branch in self.0.into_values() {
            for unread in branch.inbox.give_back() {
                match end {
                    RelayEnd::Stopped => unread.refuse(&RelayRefusal::ServiceLifetimeEnded),
                    RelayEnd::Dropped => unread.release_as_done(),
                }
            }
        }
    }
}

impl BranchReader {
    fn hand_over(&mut self, unread: UnreadBatch) {
        if let Err(unread) = self.inbox.unread.push(unread) {
            self.inbox.registration.give_up(unread);
            return;
        }
        self.mark_unattended();
    }

    /// Counts the branch as unattended if it has batches and no task, unless it counts already.
    fn mark_unattended(&mut self) {
        if self.tasks == 0 && self.unattended.is_none() && !self.inbox.unread.is_empty() {
            self.unattended = Some(UnattendedBranch::of(&self.inbox.registration));
        }
    }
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

    /// The end through which one task reads the branch `key` in its lifetime `incarnation`, or the
    /// one branch of a relay that is not parametrized.
    pub(super) fn bind(
        &self,
        key: &Option<BranchKey>,
        incarnation: Option<u64>,
    ) -> Result<RelayBranchFanIn, RelayRefusal> {
        let branches = &self.branches;
        let part = branches.relay.bind_part(&branches.unit, key, incarnation)?;
        let inbox = part
            .part()
            .attach_branch_reader(&branches.reader, self.hold.registration());
        Ok(RelayBranchFanIn {
            inbox,
            part,
            _registration: self.hold.clone(),
        })
    }

    /// Resolves once a branch got batches that no task takes, since the last time this resolved. It
    /// says so once, however many branches there are.
    pub(super) async fn unattended_appeared(&self) {
        self.hold.registration().unattended().appeared().await;
    }

    /// Whether a branch has batches now that no task takes.
    pub(super) fn has_unattended(&self) -> bool {
        self.hold.registration().unattended().exist()
    }

    /// Ends the reader as the drop that destroys it does, and gives back what none of its branches
    /// took, for the caller to report and to release as done.
    pub(super) fn depart_releasing(&self) -> Vec<RelayRecordBatch> {
        self.hold.depart_releasing()
    }

    /// The backlog of all branches, for the drain of the graph node that reads them.
    pub(super) fn backlog(&self) -> ReaderBacklog {
        self.hold.registration().backlog().clone()
    }
}

/// The end of a relay through which one task reads one branch.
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

    /// Polls one batch while keeping quiesce accounting continuous across the take.
    pub(super) fn poll_recv_with_quiesce(
        &mut self,
        cx: &mut std::task::Context<'_>,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> std::task::Poll<Option<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)>> {
        self.inbox.unread.poll_take_with_quiesce(cx, counters)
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
    fn drop(&mut self) {
        self.part.part().detach_branch_reader(&self.inbox);
    }
}
