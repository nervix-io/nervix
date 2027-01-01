//! One branch's part of a relay on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** The places a branch has in a relay with the line of senders that wait for one, the
//!   order in which every reader sees the branch's batches, the inboxes of the readers whose
//!   branches each read for themselves, the batches on their way to other nodes, the branch's
//!   channel to an owner elsewhere, and how long the part stays in its branch.
//! - **Depends on.** The relay unit's readers and routes, readers' inboxes, the relay channel's
//!   places, and the branch's container of parts.
//! - **Must not know.** How a batch is encoded and sent, which gates a sender passed, who decides
//!   that a branch exists, or placement policy.
//!
//! A batch is stored once. Each reader holds a share of its place until it took the batch, and the
//! freed place goes to the sender that has waited longest. Everything here is synchronous except the
//! wait in that line, so a sender may hold the gates' permits while it stores a batch.
//!
//! The part belongs to one lifetime of its branch. It is in use while a sender or a task that reads
//! the branch is bound to it, a delivery is being handled for it or one of its batches has a reader
//! left. When the partition removed the branch, the part leaves the branch's container with its last
//! use, so a delivery that arrives late still meets the batches that went before it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one branch's part of one relay on this node",
        bound = "one synchronous step over the part's own readers and queues; no guard crosses an \
                 await",
        reason = "every reader of a branch sees its batches in one order, so storing a batch and \
                  ending the part each decide over all of them at once"
    )
)]

use std::collections::VecDeque;

use nervix_interconnect::{RoutedReader, RoutedSessions, SessionHandOver};
use nervix_primitives::{
    sync::blocking,
    task::{TaskTracker, TaskTrackerToken},
};
use nervix_relay_channel::{Place, Places, PlacesClosed, PlacesUsage, Reserved, TryTake};

use super::{
    parametrizer_partition::BranchStanding,
    relay_boundary::RELAY_BUFFER_DIRECTION_CONCRETE,
    relay_branch_readers::{BranchInbox, BranchReaders},
    relay_held_messages::RelayMessageHold,
    relay_readers::{ReaderRegistration, SessionInbox, SessionShare, StoredBatch, UnreadBatch},
    relay_sending::{NotEntered, Sender},
    relay_transit::RelayTransitStay,
    relay_unit::{
        LocalReader, OwnedUnitMetrics, OwnerRoute, ReaderIntake, ReaderList, RelayUnit,
        RemoteReaders, RemoteRoute,
    },
    *,
};

/// One branch's part of a relay on this node, or the one part of an unparametrized relay.
///
/// The inner [`PartInner`] is erased behind `dyn Any + Send + Sync` to break the recursive
/// `Send`/`Sync` auto-trait cycle between `RelayPart`, `PartUse`, `RelayUnit`, and
/// `ParametrizerPartitionService`, avoiding exponential trait-solver work in `rustc`.
#[derive(Clone)]
pub(in crate::runtime) struct RelayPart(StdArc<dyn std::any::Any + Send + Sync>);

impl std::fmt::Debug for RelayPart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RelayPart").field(self.inner()).finish()
    }
}

#[derive(Debug)]
struct PartInner {
    unit: Arc<RelayUnit>,
    /// The branch the part belongs to; an unparametrized relay's part belongs to none.
    branch: Option<PartBranch>,
    places: Places,
    contents: blocking::Mutex<PartContents>,
}

/// One lifetime of a branch.
#[derive(Debug, Clone)]
pub(super) struct PartBranch {
    pub(super) key: BranchKey,
    pub(super) fingerprint: BranchKeyFingerprint,
    #[cfg(test)]
    pub(super) incarnation: u64,
}

#[derive(Debug)]
struct PartContents {
    /// The bound senders, the deliveries being handled and the stored batches that keep the part.
    uses: usize,
    lifetime: PartLifetime,
    /// Monotonic decision sequence from the partition service that last set `lifetime`, so
    /// decisions delivered after releasing the partition's lock never roll back a newer one.
    standing_sequence: u64,
    ending: PartEnding,
    /// The part of the branch's lifetime before this one, whose last batches go first.
    earlier: Option<RelayPart>,
    /// What the branch has yet to take for each reader whose branches read for themselves, while a
    /// task of the branch reads it.
    branch_readers: BranchReaders,
    /// The sessions' shares of the batches that may still hold a place, oldest first.
    sessions: VecDeque<Vec<SessionShare>>,
    /// What each other node that reads this branch or subscribes to the relay has yet to take.
    forwarding: BTreeMap<ForwardTarget, Forwarding>,
    /// Batches parked here while an active consumer has no assigned cluster node, replayed in FIFO
    /// order once the consumer is placed or settled on stop/drop.
    held_unplaced: VecDeque<HeldUnplacedBatch>,
    /// The branch's channel to the owner of the relay's unit elsewhere.
    ingress: Option<IngressChannel>,
    metrics: Option<PartMetrics>,
}

/// A batch parked in this part while one or more of its consumers has no assigned cluster node.
#[derive(Debug)]
struct HeldUnplacedBatch {
    stored: Arc<StoredBatch>,
    /// `None` means the whole batch was parked during domain stop before fan-out; `Some(readers)`
    /// names specific unplaced readers reassigned from a withdrawn route.
    readers: Option<BTreeMap<NodeRef, AckMode>>,
    place: Option<Place>,
}

impl HeldUnplacedBatch {
    fn is_attached(&self) -> bool {
        match &self.readers {
            None => true,
            Some(readers) => readers.values().any(|mode| *mode == AckMode::Attached),
        }
    }
}

/// How long a part stays in its branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartLifetime {
    /// The part is in its branch, which stands with the partition as this says. Once the branch
    /// ended the part goes with its last use. A relay that is not parametrized keeps its one part
    /// for as long as it runs.
    Kept(BranchStanding),
    /// The part has left its branch. Whoever looks for one makes another.
    Retired,
}

impl PartLifetime {
    /// How a session gets the branch's batches now. One that has no room holds the place of a
    /// batch only while the branch goes on.
    fn session_hand_over(self) -> SessionHandOver {
        match self {
            Self::Kept(standing) if standing.goes_on() => SessionHandOver::Awaited,
            Self::Kept(_) | Self::Retired => SessionHandOver::Offered,
        }
    }
}

/// How far the end of the relay on this node has come in one of its parts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartEnding {
    /// The relay goes on.
    Running,
    /// The domain's execution stops here. The part takes nothing more, and what it holds still
    /// goes to its readers.
    Stopping,
    /// The relay ended as this says. Whatever comes back to the part is answered at once.
    Ended(RelayEnd),
}

/// How a relay that ends on this node answers for the batches its parts still hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayEnd {
    /// The domain's execution stopped before the readers took them.
    Stopped,
    /// A drop destroyed the relay and its readers, so every share counts as done.
    Dropped,
}

impl PartEnding {
    /// How the relay ends for a sender that comes too late, or nothing while the part takes
    /// batches.
    fn for_senders(self) -> Option<RelayEnd> {
        match self {
            Self::Running => None,
            Self::Stopping => Some(RelayEnd::Stopped),
            Self::Ended(end) => Some(end),
        }
    }
}

/// The branch's channel to one owner, which ends with the route it was made for.
#[derive(Debug)]
struct IngressChannel {
    route: StdArc<OwnerRoute>,
    slot: StdArc<RelayOutboundSlot>,
}

/// The branch's metric series, for as long as this node owns the relay's unit.
#[derive(Debug)]
struct PartMetrics {
    owned: StdArc<OwnedUnitMetrics>,
    handle: RelayMetricsHandle,
}

/// The batches one other node has yet to take, delivered one after another.
#[derive(Debug, Default)]
struct Forwarding {
    items: VecDeque<ForwardedBatch>,
    /// Whether a run delivers this queue. A run ends when the queue is empty or its route was
    /// withdrawn, and whoever puts in the next batch starts another.
    running: bool,
    /// The branch whose batch a run delivers now. The batch is out of the queue by then, and may
    /// still come back to its head.
    under_way: Option<BranchKey>,
    /// Ended when batches next leave the queue, for a later lifetime of a branch that waits for one
    /// of them.
    next_left: Option<CancellationToken>,
    to_readers: Option<ReadersChannel>,
    to_sessions: Option<StdArc<RelayOutboundSlot>>,
}

#[derive(Debug)]
struct ReadersChannel {
    route: Arc<RemoteRoute>,
    slot: StdArc<RelayOutboundSlot>,
}

/// A stored batch that waits for its delivery to another node, or is being delivered.
#[derive(Debug)]
pub(super) struct ForwardedBatch {
    pub(super) stored: Arc<StoredBatch>,
    pub(super) recipients: Recipients,
    /// The place in this node's part, until the run takes the batch.
    place: Option<Place>,
}

/// Whom a delivery to another node is for.
#[derive(Debug)]
pub(super) enum Recipients {
    /// The graph nodes there that read the branch.
    Readers {
        route: Arc<RemoteRoute>,
        readers: Arc<BTreeMap<NodeRef, AckMode>>,
        /// Whether the sessions there read the batch along with them.
        sessions: RoutedSessions,
        /// Counts the batch in the relay's transit until every other node took it.
        transit: Arc<RelayTransitStay>,
    },
    /// Only the sessions there. Such a delivery holds up no drain.
    Sessions(SessionHandOver),
}

impl Recipients {
    /// The mode the delivery is acknowledged in: attached when one of its readers is.
    pub(super) fn mode(&self) -> AckMode {
        match self {
            Self::Readers { readers, .. } => {
                for mode in readers.values() {
                    if *mode == AckMode::Attached {
                        return AckMode::Attached;
                    }
                }
                AckMode::Detached
            }
            Self::Sessions(_) => AckMode::Detached,
        }
    }
}

impl ForwardedBatch {
    fn is_withdrawn(&self) -> bool {
        match &self.recipients {
            Recipients::Readers { route, .. } => route.withdrawn().is_cancelled(),
            Recipients::Sessions(_) => false,
        }
    }

    /// What is left to deliver once the other node took the first `taken` rows. They have left this
    /// node, so the rest is stored and counted as a batch of its own, which holds no place.
    pub(super) fn rest_after(self, taken: usize) -> Option<Self> {
        if taken == 0 {
            return Some(self);
        }
        let stored = self.stored.rest_after(taken)?;
        Some(Self {
            stored,
            recipients: self.recipients,
            place: None,
        })
    }

    /// Answers the batch's share for its delivery, because the relay ended as `end` says before the
    /// other node took it.
    pub(super) fn settle(self, end: RelayEnd) {
        if self.recipients.mode() == AckMode::Detached {
            return;
        }
        match end {
            RelayEnd::Dropped => self.stored.batch().ack_success(),
            RelayEnd::Stopped => {
                self.stored
                    .refuse_share(&RelayRefusal::ServiceLifetimeEnded);
            }
        }
    }
}

/// A batch a run is about to deliver, with the channel it goes on.
#[derive(Debug)]
pub(super) struct Forward {
    pub(super) batch: ForwardedBatch,
    pub(super) slot: StdArc<RelayOutboundSlot>,
    /// Whoever withdraws the batch's route waits until this is dropped. By then the other node took
    /// the batch, or it is back in the part.
    pub(super) under_way: Option<TaskTrackerToken>,
}

/// What a run does next for its node.
#[derive(Debug)]
pub(super) enum NextForward {
    /// It delivers this batch.
    Deliver(Forward),
    /// It waits until this ends and looks again: a batch that an earlier lifetime of the same branch
    /// has for the node goes first.
    After(CancellationToken),
    /// It ends. Its queue is empty, or the route of the batch at its head was withdrawn, and whoever
    /// withdrew it moves the batch on. The next batch starts another run.
    Nothing,
}

/// Whom a batch is stored for.
#[derive(Debug, Clone, Copy)]
pub(super) enum Audience<'a> {
    /// This node owns the relay's unit: every reader of the unit gets the batch, here and on other
    /// nodes. `subscribers` are the nodes whose sessions read the relay.
    Everyone { subscribers: &'a [ClusterNodeName] },
    /// The owner on another node sent the batch for these graph nodes here, and for the sessions
    /// here as `sessions` says.
    Named {
        readers: &'a [RoutedReader],
        sessions: RoutedSessions,
    },
}

/// Which kind of recipient on another node a forwarding queue serves. Runtime readers and session
/// subscriptions on the same node use separate queues so a `BLOCKING` subscription waiting on a
/// slow client never stalls runtime readers or holds up a planned drain (`ENTITY_PAUSE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum ForwardKind {
    Readers,
    Sessions,
}

/// One forwarding queue's destination: the peer node and whether it carries runtime-reader or
/// session-subscription deliveries.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct ForwardTarget {
    pub(super) node: ClusterNodeName,
    pub(super) kind: ForwardKind,
}

impl ForwardTarget {
    pub(super) fn readers(node: ClusterNodeName) -> Self {
        Self {
            node,
            kind: ForwardKind::Readers,
        }
    }

    pub(super) fn sessions(node: ClusterNodeName) -> Self {
        Self {
            node,
            kind: ForwardKind::Sessions,
        }
    }
}

/// The other nodes and recipient kinds for which a publication found no run under way. Whoever
/// stored the batch starts one for each.
#[derive(Debug, Default)]
#[must_use = "a batch for another node waits until its run is started"]
pub(super) struct RunsToStart(pub(super) Vec<ForwardTarget>);

/// One use of a part, which keeps the part in its branch for as long as it lives.
#[derive(Debug)]
pub(in crate::runtime) struct PartUse(RelayPart);

impl PartUse {
    pub(in crate::runtime) fn part(&self) -> &RelayPart {
        &self.0
    }
}

impl Clone for PartUse {
    fn clone(&self) -> Self {
        self.0.inner().contents.lock().begin_use(&self.0)
    }
}

impl Drop for PartUse {
    fn drop(&mut self) {
        let retired = self.0.inner().contents.lock().end_use();
        let Some(retired) = retired else {
            return;
        };
        self.0.leave_branch(retired);
    }
}

/// What a part still held when its last use ended, dropped once its lock is released.
struct RetiredContents {
    _forwarding: BTreeMap<ForwardTarget, Forwarding>,
    _ingress: Option<IngressChannel>,
}

impl PartContents {
    fn begin_use(&mut self, part: &RelayPart) -> PartUse {
        self.uses = self
            .uses
            .checked_add(1)
            .assured("every use of a part is a value in memory");
        PartUse(part.clone())
    }

    /// Ends one use, and retires the part when that was the last one of a branch that ended.
    fn end_use(&mut self) -> Option<RetiredContents> {
        self.uses = self
            .uses
            .checked_sub(1)
            .assured("each use of a part ends once");
        if self.uses > 0 || self.lifetime != PartLifetime::Kept(BranchStanding::Ended) {
            return None;
        }
        self.lifetime = PartLifetime::Retired;
        // A later lifetime that looks back through this part goes on to the one before it, while
        // something still uses that one.
        RelayPart::skip_retired(&mut self.earlier);
        Some(RetiredContents {
            _forwarding: std::mem::take(&mut self.forwarding),
            _ingress: self.ingress.take(),
        })
    }

    /// How a session gets the part's batches now. Nothing waits for one that has no room once the
    /// branch or the relay no longer goes on.
    fn session_hand_over(&self) -> SessionHandOver {
        match self.ending {
            PartEnding::Running => self.lifetime.session_hand_over(),
            PartEnding::Stopping | PartEnding::Ended(_) => SessionHandOver::Offered,
        }
    }

    /// Lets every batch that is still queued for a session on another node wait for that session no
    /// longer. The channels that come back carry the deliveries that wait for one now. Once the
    /// caller ended them, each of those batches comes back to the head of its queue and is sent
    /// again as one that waits for nobody.
    fn let_go_of_sessions_elsewhere(&mut self) -> Vec<StdArc<RelayOutboundSlot>> {
        let mut waiting = Vec::new();
        for queue in self.forwarding.values_mut() {
            for batch in &mut queue.items {
                if let Recipients::Sessions(hand_over) = &mut batch.recipients {
                    *hand_over = SessionHandOver::Offered;
                }
            }
            waiting.extend(queue.to_sessions.take());
        }
        waiting
    }

    /// Remembers the sessions' shares of the batch just stored. The batches that still hold a place
    /// are the latest `taken` ones, because every reader takes them in order, so older shares
    /// have nothing left to withdraw.
    fn remember_sessions(&mut self, shares: Vec<SessionShare>, taken: usize) {
        while self.sessions.len() >= taken.max(1) {
            self.sessions.pop_front();
        }
        self.sessions.push_back(shares);
    }

    /// Gives every session of the relay on this node its share of `stored`. A session that has no
    /// room holds `place` while the branch goes on, and learns what it did not get afterwards.
    fn hand_to_sessions(
        &mut self,
        subscriptions: &RelaySubscriptions,
        hand_over: SessionHandOver,
        stored: &Arc<StoredBatch>,
        place: &Place,
        places: &Places,
    ) {
        let sessions = subscriptions.sessions();
        if sessions.is_empty() {
            return;
        }
        match hand_over {
            SessionHandOver::Awaited => {
                let mut shares = Vec::new();
                for session in sessions.values() {
                    if let Some(share) =
                        SessionInbox::hand_over(session, stored.clone(), Some(place.clone()))
                    {
                        shares.push(share);
                    }
                }
                if !shares.is_empty() {
                    self.remember_sessions(shares, places.taken());
                }
            }
            SessionHandOver::Offered => {
                for session in sessions.values() {
                    session.offer(stored.batch().for_sessions());
                }
            }
        }
    }

    /// What waits for `target`, for a path that runs once per graph change or failed delivery.
    fn queue_for(&mut self, target: ForwardTarget) -> &mut Forwarding {
        self.forwarding.entry(target).or_default()
    }

    /// Forgets the queues of nodes that neither read the branch nor subscribe to the relay any more,
    /// once nothing is on its way there. The nodes that still do keep theirs between two batches,
    /// and with it the channel their deliveries go on.
    fn forget_idle_queues(&mut self, remote: &RemoteReaders, subscribers: &[ClusterNodeName]) {
        // A subscriber and a node with a reader have at most one queue each, so with more queues than
        // that some belong to nodes that left.
        let wanted = remote
            .routes()
            .count()
            .checked_add(subscribers.len())
            .assured("each node of the cluster is a value in memory");
        if self.forwarding.len() <= wanted {
            return;
        }
        self.forwarding.retain(|target, queue| {
            queue.running
                || !queue.items.is_empty()
                || match target.kind {
                    ForwardKind::Readers => remote.reaches(&target.node),
                    ForwardKind::Sessions => subscribers.contains(&target.node),
                }
        });
    }

    fn forward(&mut self, target: ForwardTarget, batch: ForwardedBatch, runs: &mut RunsToStart) {
        let queue = match self.forwarding.get_mut(&target) {
            Some(queue) => queue,
            None => self.forwarding.entry(target.clone()).or_default(),
        };
        queue.items.push_back(batch);
        if !queue.running {
            queue.running = true;
            runs.0.push(target);
        }
    }
}

impl Forwarding {
    /// Whether a batch of `key` is still on its way. The queue has no more batches than its part
    /// has places, and the one that came back.
    fn has_batch_of(&self, key: &BranchKey) -> bool {
        if self.under_way.as_ref() == Some(key) {
            return true;
        }
        self.items
            .iter()
            .any(|batch| batch.stored.batch().key.as_ref() == Some(key))
    }

    /// Lets whoever waits for a batch of this queue look for it again.
    fn batches_left(&mut self) {
        if let Some(next_left) = self.next_left.take() {
            next_left.cancel();
        }
    }

    /// The channel `batch` goes on. A route that only gained readers keeps its channel.
    fn channel_for(
        &mut self,
        batch: &ForwardedBatch,
        unit: &RelayUnit,
    ) -> StdArc<RelayOutboundSlot> {
        match &batch.recipients {
            Recipients::Readers { route, .. } => {
                if let Some(channel) = &self.to_readers
                    && channel.route.continues(route)
                {
                    return channel.slot.clone();
                }
                let slot = route.slot();
                self.to_readers = Some(ReadersChannel {
                    route: route.clone(),
                    slot: slot.clone(),
                });
                slot
            }
            Recipients::Sessions(_) => {
                if let Some(slot) = &self.to_sessions
                    && !slot.cancellation().is_cancelled()
                {
                    return slot.clone();
                }
                let slot = StdArc::new(RelayOutboundSlot::with_route_withdrawal(
                    CancellationToken::new(),
                    unit.subscription_withdrawn(),
                ));
                self.to_sessions = Some(slot.clone());
                slot
            }
        }
    }
}

impl RelayPart {
    /// The one part of an unparametrized relay, which lives as long as the relay does here.
    pub(super) fn of_relay(unit: Arc<RelayUnit>) -> Self {
        Self::new(unit, None, BranchStanding::Held, 0, None, 0)
    }

    /// The part of a parametrized relay's unit that takes the batches of branches this node knows
    /// nothing of any more, such as one an error route held while its branch ended. It belongs to
    /// no branch and goes with its last use.
    pub(super) fn after_branches(unit: Arc<RelayUnit>) -> Self {
        Self::new(unit, None, BranchStanding::Ended, 0, None, 0)
    }

    /// Like [`Self::after_branches`], already holding its caller's initial [`PartUse`] so callers
    /// do not lock the new part's contents under an outer lock.
    pub(super) fn after_branches_used(unit: Arc<RelayUnit>) -> (Self, PartUse) {
        let part = Self::new(unit, None, BranchStanding::Ended, 0, None, 1);
        let used = PartUse(part.clone());
        (part, used)
    }

    /// The part of one lifetime of a branch, which stands with its partition as `standing` says.
    /// `earlier` is the part of the lifetime before it while something still uses that one.
    #[cfg(test)]
    pub(super) fn of_branch(
        unit: Arc<RelayUnit>,
        branch: PartBranch,
        standing: BranchStanding,
        earlier: Option<RelayPart>,
    ) -> Self {
        Self::new(unit, Some(branch), standing, 0, earlier, 0)
    }

    /// Like [`Self::of_branch`], already holding its caller's initial [`PartUse`] so installing
    /// the part in its branch never locks the new part's contents under the branch's lock.
    pub(super) fn of_branch_used(
        unit: Arc<RelayUnit>,
        branch: PartBranch,
        standing: BranchStanding,
        standing_sequence: u64,
        earlier: Option<RelayPart>,
    ) -> (Self, PartUse) {
        let part = Self::new(unit, Some(branch), standing, standing_sequence, earlier, 1);
        let used = PartUse(part.clone());
        (part, used)
    }

    fn new(
        unit: Arc<RelayUnit>,
        branch: Option<PartBranch>,
        standing: BranchStanding,
        standing_sequence: u64,
        earlier: Option<RelayPart>,
        uses: usize,
    ) -> Self {
        let inner = StdArc::new(PartInner {
            places: Places::new(unit.relay().capacity()),
            unit,
            branch,
            contents: blocking::Mutex::new(PartContents {
                uses,
                lifetime: PartLifetime::Kept(standing),
                standing_sequence,
                ending: PartEnding::Running,
                earlier,
                branch_readers: BranchReaders::default(),
                sessions: VecDeque::new(),
                forwarding: BTreeMap::new(),
                held_unplaced: VecDeque::new(),
                ingress: None,
                metrics: None,
            }),
        });
        Self(inner)
    }

    #[inline]
    fn inner(&self) -> &PartInner {
        self.0
            .downcast_ref::<PartInner>()
            .assured("RelayPart always holds PartInner")
    }

    /// Whether both handles name the same part.
    pub(super) fn same(&self, other: &Self) -> bool {
        std::ptr::eq(self.inner(), other.inner())
    }

    pub(super) fn unit(&self) -> &Arc<RelayUnit> {
        &self.inner().unit
    }

    pub(super) fn key(&self) -> Option<&BranchKey> {
        self.inner().branch.as_ref().map(|branch| &branch.key)
    }

    /// What a fence of single branches knows the branch of `batch`, a batch this part takes, by.
    pub(super) fn fingerprint_of(&self, batch: &RelayRecordBatch) -> Option<BranchKeyFingerprint> {
        match &self.inner().branch {
            Some(branch) => Some(branch.fingerprint),
            None => batch.key.as_ref().map(BranchKey::fingerprint),
        }
    }

    /// Whether a producer of `key` can keep the part for all its batches. The part for branches this
    /// node knows nothing of is shared by their keys, so their producers look for one each time.
    pub(super) fn is_dedicated_to(&self, key: &Option<BranchKey>) -> bool {
        self.inner().branch.is_some() == key.is_some()
    }

    /// Which lifetime of its branch the part belongs to.
    #[cfg(test)]
    pub(super) fn incarnation(&self) -> Option<u64> {
        self.inner()
            .branch
            .as_ref()
            .map(|branch| branch.incarnation)
    }

    /// Uses the part, unless it has already left its branch.
    pub(super) fn begin_use(&self) -> Option<PartUse> {
        let mut contents = self.inner().contents.lock();
        if contents.lifetime == PartLifetime::Retired {
            return None;
        }
        Some(contents.begin_use(self))
    }

    /// How the relay ends here, once the part takes nothing more. A sender that finds the line
    /// closed reads it.
    pub(super) fn ended(&self) -> Option<RelayEnd> {
        self.inner().contents.lock().ending.for_senders()
    }

    /// Takes a place if one is free and no other sender waits for it.
    pub(super) fn try_take_turn(&self) -> TryTake {
        self.inner().places.try_take()
    }

    /// Waits in line for a place. Dropping the wait leaves the line.
    pub(super) async fn take_turn(&self) -> Result<Reserved, PlacesClosed> {
        self.inner().places.take().await
    }

    pub(super) fn usage(&self) -> PlacesUsage {
        self.inner().places.usage()
    }

    /// Gives the part as many places as the relay's `CAPACITY` says now. Whoever puts a new part
    /// where a capacity change finds it does this afterwards.
    ///
    /// The one who made the part and a capacity change can do this at once. Reading the atomic
    /// capacity under the line's own lock applies it in one step, so the one that read the former
    /// capacity never has the last word and no outer lock is nested over the line.
    pub(super) fn adopt_capacity(&self) {
        self.inner()
            .places
            .resize_with(|| self.inner().unit.relay().capacity());
    }

    /// Stores `batch`, whose content counts in `hold`, for `audience` and gives every reader its
    /// share, all in one step. The sender keeps its own share of the acknowledgements.
    ///
    /// The caller has the batch counted in the relay's transit, as `transit`, before it tells
    /// anybody that the relay took the batch. From there each count takes the batch over before
    /// the one before it lets go: a reader's unread batches, and the transit until every other
    /// node that reads the branch took it. So no reading of the counts misses the batch.
    ///
    /// A batch that another node delivers is admitted in the same step, so `sender` can take it back
    /// until it is stored and not after. Nothing is stored once the relay ended here: nobody would
    /// read it.
    pub(super) fn publish(
        &self,
        place: Reserved,
        batch: &RelayRecordBatch,
        hold: Arc<RelayMessageHold>,
        transit: Arc<RelayTransitStay>,
        sender: Sender<'_>,
        audience: Audience<'_>,
    ) -> Result<RunsToStart, NotEntered> {
        let unit = &self.inner().unit;
        let relay = unit.relay();
        let place = place.occupy();
        let mut runs = RunsToStart::default();
        // Outlives the lock below: the last share of a stored batch ends a use of this part.
        let stored;
        let session_stored;
        {
            let mut contents = self.inner().contents.lock();
            if let Some(end) = contents.ending.for_senders() {
                return Err(NotEntered::RelayEnded(end));
            }
            if !sender.admit() {
                return Err(NotEntered::SenderGone);
            }
            // The lists are read under the lock, so a reader that is being dropped either ends its
            // inbox after this batch went in or is not in the list any more.
            let of_relay = relay.readers().load();
            let of_unit = unit.readers().load();
            let remote = match audience {
                Audience::Everyone { .. } => Some(unit.remote_readers()),
                Audience::Named { .. } => None,
            };
            let mut readers = Vec::new();
            select_local_readers(&audience, &of_relay, &of_unit, &mut readers);
            let has_remote_readers = remote.as_ref().is_some_and(|r| r.routes().next().is_some());
            let has_runtime_readers = !readers.is_empty() || has_remote_readers;
            stored = if has_runtime_readers {
                let attached = attached_reader_count(&readers, remote.as_deref());
                let mut shared = if attached == 0 {
                    batch.detached()
                } else {
                    batch.attached_for_receivers(attached)
                };
                shared.relay_hold = Some(hold.clone());
                shared.claimed = true;
                Some(StoredBatch::new(shared, Some(contents.begin_use(self))))
            } else {
                None
            };

            let hand_over = contents.session_hand_over();
            let sessions_here = match audience {
                Audience::Everyone { .. } => RoutedSessions::ReadAlong,
                Audience::Named { sessions, .. } => sessions,
            };
            let remote_subscribers = match audience {
                Audience::Everyone { subscribers } => subscribers,
                Audience::Named { .. } => &[],
            };
            let has_sessions = (matches!(sessions_here, RoutedSessions::ReadAlong)
                && !relay.subscriptions().sessions().is_empty())
                || !remote_subscribers.is_empty();
            // Sessions never keep a branch alive, so their stored copy carries no BranchHold while
            // still watching the branch's drain notice.
            session_stored = if has_sessions {
                let mut session_shared = batch.for_sessions();
                session_shared.relay_hold = Some(hold);
                session_shared.claimed = true;
                Some(StoredBatch::new(
                    session_shared,
                    Some(contents.begin_use(self)),
                ))
            } else {
                None
            };

            if let Some(stored) = &stored {
                for (node, reader) in readers {
                    self.hand_to_reader(
                        &mut contents,
                        node,
                        reader,
                        stored.clone(),
                        Some(place.clone()),
                    );
                }
            }
            if matches!(sessions_here, RoutedSessions::ReadAlong)
                && let Some(session_stored) = &session_stored
            {
                contents.hand_to_sessions(
                    relay.subscriptions(),
                    hand_over,
                    session_stored,
                    &place,
                    &self.inner().places,
                );
            }
            if let (Audience::Everyone { subscribers }, Some(remote)) = (audience, &remote) {
                forward_everyone(
                    &mut contents,
                    stored.as_ref(),
                    session_stored.as_ref(),
                    remote,
                    subscribers,
                    hand_over,
                    &transit,
                    &place,
                    &mut runs,
                );
            }
        }
        drop(stored);
        drop(session_stored);
        Ok(runs)
    }

    /// Offers `batch` to every local and remote session subscription without occupying a place in
    /// the branch. Used when a local attached runtime reader has ended so runtime consumers never
    /// see the refused batch while session observers still receive it.
    pub(super) fn offer_to_sessions(
        &self,
        batch: &RelayRecordBatch,
        hold: Arc<RelayMessageHold>,
        subscribers: &[ClusterNodeName],
    ) -> RunsToStart {
        let relay = self.inner().unit.relay();
        let sessions = relay.subscriptions().sessions();
        if sessions.is_empty() && subscribers.is_empty() {
            return RunsToStart::default();
        }
        let session_batch = batch.for_sessions();
        for session in sessions.values() {
            session.offer(session_batch.clone());
        }
        let mut runs = RunsToStart::default();
        if !subscribers.is_empty() {
            let mut session_shared = session_batch;
            session_shared.relay_hold = Some(hold);
            session_shared.claimed = true;
            let mut contents = self.inner().contents.lock();
            if contents.ending.for_senders().is_none() {
                let stored = StoredBatch::new(session_shared, Some(contents.begin_use(self)));
                for subscriber in subscribers {
                    contents.forward(
                        ForwardTarget::sessions(subscriber.clone()),
                        ForwardedBatch {
                            stored: stored.clone(),
                            recipients: Recipients::Sessions(SessionHandOver::Offered),
                            place: None,
                        },
                        &mut runs,
                    );
                }
            }
        }
        runs
    }

    /// Parks `batch` in this part's unplaced-consumer queue while the domain is stopping on this
    /// node. The batch holds one attached share (never falsely acknowledging its source) and
    /// counts toward [`StopWaitKind::RelayBatchesHeld`] without counting in transit, so upstream
    /// routes can drain cleanly during `STOP` and teardown refuses it with
    /// [`RelayRefusal::ConsumerUnplaced`] unless placement returns first.
    pub(super) fn hold_unplaced_while_stopping(
        &self,
        place: Reserved,
        batch: &RelayRecordBatch,
        hold: Arc<RelayMessageHold>,
        sender: Sender<'_>,
    ) -> Result<(), NotEntered> {
        let relay = self.inner().unit.relay();
        {
            let mut contents = self.inner().contents.lock();
            if let Some(end) = contents.ending.for_senders() {
                return Err(NotEntered::RelayEnded(end));
            }
            if !sender.admit() {
                return Err(NotEntered::SenderGone);
            }
            let mut shared = batch.attached_for_receivers(1);
            shared.relay_hold = Some(hold);
            shared.claimed = true;
            let stored = StoredBatch::new(shared, Some(contents.begin_use(self)));
            contents.held_unplaced.push_back(HeldUnplacedBatch {
                stored,
                readers: None,
                place: None,
            });
            relay.add_held_unplaced(1);
        }
        drop(place);
        Ok(())
    }

    /// Gives `reader`, the registration of the graph node `node`, its share of `stored`.
    fn hand_to_reader(
        &self,
        contents: &mut PartContents,
        node: &NodeRef,
        reader: &LocalReader,
        stored: Arc<StoredBatch>,
        place: Option<Place>,
    ) {
        let registration = &reader.registration;
        match reader.intake {
            ReaderIntake::EachBranch => {
                let branch = self.fingerprint_of(stored.batch());
                let unread = registration.share(stored, reader.mode, place, branch);
                // What still waits of the branch's earlier lifetime waits with the reader's unit. A
                // sender puts its last batch there before the next one in here, so this one goes
                // behind it.
                Self::skip_retired(&mut contents.earlier);
                let goes_behind = contents.earlier.is_some() && registration.has_of(branch);
                contents
                    .branch_readers
                    .hand_over(node, registration, unread, goes_behind);
            }
            ReaderIntake::Together => {
                registration.keep(registration.share(stored, reader.mode, place, None));
            }
        }
    }

    /// What the unread batches of the branch this part belongs to are known by.
    fn branch_fingerprint(&self) -> Option<BranchKeyFingerprint> {
        self.inner()
            .branch
            .as_ref()
            .map(|branch| branch.fingerprint)
    }

    /// Attaches a task that reads this branch for the graph node `reader`, whose `registration` the
    /// task holds. It finds what waited for the branch before it came.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a branch's task binds to its part of each relay it reads once"
        )
    )]
    pub(super) fn attach_branch_reader(
        &self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
    ) -> Arc<BranchInbox> {
        let branch = self.branch_fingerprint();
        let attached =
            self.inner()
                .contents
                .lock()
                .branch_readers
                .attach(reader, registration, branch);
        // Answering a batch may end a use of this part, so the lock is released by now.
        if let Some(former) = attached.former {
            former.give_up(former.give_back());
        }
        attached.inbox
    }

    /// Hands the task that reads this branch for the graph node `reader` what waits for the branch
    /// with the reader's unit, and says whether there is such a task.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a batch that came through an earlier lifetime of a branch is handed on once"
        )
    )]
    pub(super) fn hand_on_to_branch_reader(
        &self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
    ) -> bool {
        let branch = self.branch_fingerprint();
        self.inner()
            .contents
            .lock()
            .branch_readers
            .hand_on(reader, registration, branch)
    }

    /// Detaches a task from `inbox`. What it leaves waits with the reader's unit for the branch's
    /// next task.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a branch's task leaves its part of each relay it read once"
        )
    )]
    pub(super) fn detach_branch_reader(&self, inbox: &Arc<BranchInbox>) {
        let branch = self.branch_fingerprint();
        let left = self
            .inner()
            .contents
            .lock()
            .branch_readers
            .detach(inbox, branch);
        inbox.give_up(left);
    }

    /// Gives back what this branch has not taken for the graph node `reader`, whose `registration`
    /// ended.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the end of a reader's registration goes over its branches once"
        )
    )]
    pub(super) fn end_branch_reader(
        &self,
        reader: &NodeRef,
        registration: &Arc<ReaderRegistration>,
    ) -> Vec<UnreadBatch> {
        let ended = self
            .inner()
            .contents
            .lock()
            .branch_readers
            .remove(reader, registration);
        match ended {
            Some(inbox) => inbox.give_back(),
            None => Vec::new(),
        }
    }

    /// Keeps `wait` from ending until the tasks that read this branch took what is unread here now,
    /// or gave it up.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a coordinator's question about what the relay holds goes over its parts once"
        )
    )]
    pub(super) fn hold_up_until_read(&self, wait: &TaskTracker) {
        self.inner().contents.lock().branch_readers.hold_up(wait);
    }

    /// The metric series this branch records into while this node owns the relay's unit. A branch
    /// that ended records into the unit's series alone.
    pub(super) fn metrics(&self, runtime_metrics: &RuntimeMetrics) -> Option<RelayMetricsHandle> {
        let owned = self.inner().unit.owned_metrics()?;
        let Some(branch) = &self.inner().branch else {
            return Some(owned.unit.clone());
        };
        let mut contents = self.inner().contents.lock();
        match contents.lifetime {
            PartLifetime::Kept(BranchStanding::Ended) | PartLifetime::Retired => {
                return Some(owned.unit.clone());
            }
            PartLifetime::Kept(
                BranchStanding::Undecided | BranchStanding::Held | BranchStanding::Draining,
            ) => {}
        }
        if let Some(metrics) = &contents.metrics
            && StdArc::ptr_eq(&metrics.owned, &owned)
        {
            return Some(metrics.handle.clone());
        }
        let handle = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a branch part resolves and caches its metric series once per unit ownership lifetime",
            runtime_metrics.resolve_relay_metrics(
                &owned.domain,
                &owned.relay,
                self.inner().unit.unit(),
                owned.node.as_ref(),
                RELAY_BUFFER_DIRECTION_CONCRETE,
                Some(branch.fingerprint),
            )
        );
        contents.metrics = Some(PartMetrics {
            owned,
            handle: handle.clone(),
        });
        Some(handle)
    }

    /// Releases this part's cached per-branch metric series when this node no longer owns its relay
    /// unit, so held-memory accounting for those series drops immediately.
    pub(super) fn clear_metrics(&self) {
        self.inner().contents.lock().metrics = None;
    }

    /// The channel this branch's batches take to the owner `route` names. Every sender of the branch
    /// on this node shares it, and takes its turn on it.
    pub(super) fn ingress(&self, route: &StdArc<OwnerRoute>) -> StdArc<RelayOutboundSlot> {
        let mut contents = self.inner().contents.lock();
        if let Some(ingress) = &contents.ingress
            && ingress.route.is_same_way(route)
        {
            return ingress.slot.clone();
        }
        let slot = route.slot();
        // A sender that read the route before another one replaced it may come after a sender that
        // follows the new one. The channel it gets ends with its route, and must not take the place
        // of the one the others share.
        if self.inner().unit.is_current_route(route) {
            contents.ingress = Some(IngressChannel {
                route: route.clone(),
                slot: slot.clone(),
            });
        }
        slot
    }

    /// Whether any attached batch waits in this part's forwarding queue for `target` behind the
    /// delivery currently under way.
    pub(super) fn has_waiting_keepalive(&self, target: &ForwardTarget) -> bool {
        let contents = self.inner().contents.lock();
        let Some(queue) = contents.forwarding.get(target) else {
            return false;
        };
        queue.items.iter().any(|batch| {
            batch.recipients.mode() == AckMode::Attached && batch.stored.batch().needs_keepalive()
        })
    }

    /// Reports every attached batch waiting in this part's forwarding queue for `target` alive to
    /// its sources while an earlier batch of the same branch is still on its way.
    pub(super) fn keep_alive_waiting(&self, target: &ForwardTarget) {
        let contents = self.inner().contents.lock();
        let Some(queue) = contents.forwarding.get(target) else {
            return;
        };
        for batch in &queue.items {
            if batch.recipients.mode() == AckMode::Attached {
                for acks in &batch.stored.batch().acks {
                    acks.ack_alive();
                }
            }
        }
    }

    /// What the run for `target` does next, now that the delivery before is over. A batch it
    /// delivers leaves its place, and is the run's until the other node took it.
    pub(super) fn next_forward(&self, target: &ForwardTarget) -> NextForward {
        let (forward, place) = {
            let mut contents = self.inner().contents.lock();
            let contents = &mut *contents;
            let Some(queue) = contents.forwarding.get_mut(target) else {
                return NextForward::Nothing;
            };
            queue.under_way = None;
            queue.batches_left();
            let Some(batch) = queue.items.front() else {
                queue.running = false;
                return NextForward::Nothing;
            };
            // A sender puts its batch into the branch's earlier lifetime before the next one into
            // this, so what it sent first is found there now that this batch is here.
            Self::skip_retired(&mut contents.earlier);
            if let Some(key) = &batch.stored.batch().key
                && let Some(earlier) = &contents.earlier
                && let Some(next_left) = earlier.on_its_way(target, key)
            {
                return NextForward::After(next_left);
            }
            let under_way = match &batch.recipients {
                Recipients::Readers { route, .. } => match route.begin_delivery() {
                    Some(under_way) => Some(under_way),
                    None => {
                        queue.running = false;
                        return NextForward::Nothing;
                    }
                },
                Recipients::Sessions(_) => None,
            };
            let mut batch = queue
                .items
                .pop_front()
                .verified("the queue's head was read above under the same lock");
            queue.under_way = batch.stored.batch().key.clone();
            let slot = queue.channel_for(&batch, &self.inner().unit);
            let place = batch.place.take();
            let forward = Forward {
                batch,
                slot,
                under_way,
            };
            (forward, place)
        };
        drop(place);
        NextForward::Deliver(forward)
    }

    /// Puts a batch the other node certainly did not take back to the head of its queue.
    pub(super) fn return_forward(&self, target: &ForwardTarget, batch: ForwardedBatch) {
        let mut batch = batch;
        let end = {
            let mut contents = self.inner().contents.lock();
            match contents.ending {
                PartEnding::Ended(end) => end,
                PartEnding::Running | PartEnding::Stopping => {
                    if let Recipients::Sessions(hand_over) = &mut batch.recipients
                        && contents.session_hand_over() == SessionHandOver::Offered
                    {
                        *hand_over = SessionHandOver::Offered;
                    }
                    contents.queue_for(target.clone()).items.push_front(batch);
                    return;
                }
            }
        };
        batch.settle(end);
    }

    /// Whether this part, or one before it, still has a batch of `key` for `target`. What comes back
    /// ends when batches next leave that queue, which is when to look again.
    fn on_its_way(&self, target: &ForwardTarget, key: &BranchKey) -> Option<CancellationToken> {
        let mut contents = self.inner().contents.lock();
        if let Some(queue) = contents.forwarding.get_mut(target)
            && queue.has_batch_of(key)
        {
            let next_left = queue.next_left.get_or_insert_with(CancellationToken::new);
            return Some(next_left.clone());
        }
        Self::skip_retired(&mut contents.earlier);
        let earlier = contents.earlier.clone();
        drop(contents);
        earlier?.on_its_way(target, key)
    }

    /// Goes back from `earlier` to the first part that something still uses. A retired part keeps
    /// the one before it only while that one was in use, so the way back is short.
    fn skip_retired(earlier: &mut Option<RelayPart>) {
        while let Some(part) = earlier {
            let before = {
                let contents = part.inner().contents.lock();
                if contents.lifetime != PartLifetime::Retired {
                    return;
                }
                contents.earlier.clone()
            };
            *earlier = before;
        }
    }

    /// Moves every batch whose route was withdrawn on to where its readers run now, in the order
    /// the batches were stored. It runs while the gates are closed, so no newer batch can get
    /// ahead of one it moves. A reader the schedule runs nowhere for now refuses the batch, and the
    /// share of one that left the graph is released as done. The sessions of the node a batch was
    /// withdrawn from still get it there, while `subscribers` names that node.
    ///
    /// Nothing moved here is on its way before [`Self::take_idle_runs`] says for which nodes a run
    /// is missing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installing a graph change moves the batches of the readers it moved"
        )
    )]
    pub(super) fn reassign_forwards(
        &self,
        remote: &RemoteReaders,
        subscribers: &[ClusterNodeName],
    ) {
        let unit = &self.inner().unit;
        let by_reader = remote.by_reader();
        // Outlives the lock below: a batch without a reader left ends a use of this part.
        let mut settled = Vec::new();
        {
            let mut contents = self.inner().contents.lock();
            let of_relay = unit.relay().readers().load();
            let of_unit = unit.readers().load();
            let hand_over = contents.session_hand_over();
            let mut withdrawn = Vec::new();
            for (target, queue) in &mut contents.forwarding {
                let mut kept = VecDeque::new();
                for batch in queue.items.drain(..) {
                    if batch.is_withdrawn() {
                        withdrawn.push(WithdrawnBatch {
                            from: target.node.clone(),
                            batch,
                        });
                    } else {
                        kept.push_back(batch);
                    }
                }
                queue.items = kept;
            }
            for WithdrawnBatch { from, mut batch } in withdrawn {
                let place = batch.place.take();
                let Recipients::Readers {
                    route,
                    readers,
                    sessions,
                    transit,
                } = &batch.recipients
                else {
                    settled.push(batch);
                    continue;
                };
                let mut elsewhere = BTreeMap::<&ClusterNodeName, ReassignedReaders<'_>>::new();
                let mut here = Vec::new();
                let mut unplaced_readers = BTreeMap::new();
                let mut lost_a_reader = false;
                for (reader, mode) in readers.iter() {
                    if let Some(local) = of_unit.get(reader).or_else(|| of_relay.get(reader)) {
                        here.push((reader, local));
                    } else if let Some(route) = by_reader.get(reader) {
                        elsewhere
                            .entry(route.target())
                            .or_insert_with(|| ReassignedReaders {
                                route,
                                readers: BTreeMap::new(),
                            })
                            .readers
                            .insert(reader.clone(), *mode);
                    } else if remote.is_live_unplaced(reader)
                        && contents.ending == PartEnding::Running
                    {
                        unplaced_readers.insert(reader.clone(), *mode);
                    } else if *mode == AckMode::Attached
                        && (remote.is_unplaced(reader) || route.is_forced_withdrawal())
                    {
                        lost_a_reader = true;
                    }
                }
                let holds_unplaced_attached = unplaced_readers
                    .values()
                    .any(|mode| *mode == AckMode::Attached);
                // The batch held one share for its one delivery. Each place it goes to now takes
                // one, and so does parking it for unplaced readers or refusing it for a retired
                // unit, so the shares are matched before any of them can be answered.
                let had = usize::from(batch.recipients.mode() == AckMode::Attached);
                let mut needs = usize::from(lost_a_reader) + usize::from(holds_unplaced_attached);
                for (_, local) in &here {
                    if local.mode == AckMode::Attached {
                        needs = needs
                            .checked_add(1)
                            .assured("each registered reader is a value in memory");
                    }
                }
                for reassigned in elsewhere.values() {
                    if reassigned.is_attached() {
                        needs = needs
                            .checked_add(1)
                            .assured("each route to another node is a value in memory");
                    }
                }
                batch.stored.match_shares(had, needs);
                if lost_a_reader {
                    batch.stored.refuse_share(&RelayRefusal::ReaderEnded);
                }
                if !unplaced_readers.is_empty() {
                    contents.held_unplaced.push_back(HeldUnplacedBatch {
                        stored: batch.stored.clone(),
                        readers: Some(unplaced_readers),
                        place: place.clone(),
                    });
                    unit.relay().add_held_unplaced(1);
                }
                let waiting_sessions = *sessions == RoutedSessions::ReadAlong
                    && subscribers.contains(&from)
                    && !elsewhere.contains_key(&from);
                for (reader, local) in here {
                    self.hand_to_reader(
                        &mut contents,
                        reader,
                        local,
                        batch.stored.clone(),
                        place.clone(),
                    );
                }
                for (target, reassigned) in elsewhere {
                    // The sessions of any other node get their own delivery independently of
                    // runtime readers.
                    let sessions = if *target == from {
                        *sessions
                    } else {
                        RoutedSessions::Served
                    };
                    contents
                        .queue_for(ForwardTarget::readers(target.clone()))
                        .items
                        .push_back(ForwardedBatch {
                            stored: batch.stored.clone(),
                            recipients: Recipients::Readers {
                                route: reassigned.route.clone(),
                                readers: Arc::new(reassigned.readers),
                                sessions,
                                transit: transit.clone(),
                            },
                            place: place.clone(),
                        });
                }
                if waiting_sessions {
                    contents
                        .queue_for(ForwardTarget::sessions(from))
                        .items
                        .push_back(ForwardedBatch {
                            stored: batch.stored.clone(),
                            recipients: Recipients::Sessions(hand_over),
                            place: place.clone(),
                        });
                }
                settled.push(batch);
            }
            // The run of a queue that lost batches here ended at the first of them, so nobody else
            // tells the branch's next lifetime that they are gone.
            for queue in contents.forwarding.values_mut() {
                queue.batches_left();
            }
        }
        drop(settled);
    }

    /// Replays batches parked while an active consumer had no assigned cluster node once every
    /// consumer each batch waits for is placed or dropped, preserving FIFO order.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installing a placement or consumer drop replays batches held while unplaced"
        )
    )]
    pub(super) fn replay_held_unplaced(
        &self,
        remote: &RemoteReaders,
        subscribers: &[ClusterNodeName],
    ) -> RunsToStart {
        let unit = &self.inner().unit;
        let relay = unit.relay();
        let by_reader = remote.by_reader();
        let mut runs = RunsToStart::default();
        // Outlives the lock below: dropping a stored batch may end a use of this part.
        let mut settled = Vec::new();
        {
            let mut contents = self.inner().contents.lock();
            if contents.held_unplaced.is_empty() || matches!(contents.ending, PartEnding::Ended(_))
            {
                return runs;
            }
            let of_relay = relay.readers().load();
            let of_unit = unit.readers().load();
            let hand_over = contents.session_hand_over();
            while let Some(front) = contents.held_unplaced.front() {
                let blocked = match &front.readers {
                    None => unit.has_unplaced_readers(),
                    Some(readers) => readers.keys().any(|reader| remote.is_live_unplaced(reader)),
                };
                if blocked {
                    break;
                }
                let held = contents
                    .held_unplaced
                    .pop_front()
                    .verified("front existed above under the same lock");
                relay.remove_held_unplaced(1);
                let had = usize::from(held.is_attached());
                match held.readers {
                    None => self.replay_unplaced_everyone(
                        &mut contents,
                        &of_relay,
                        &of_unit,
                        remote,
                        subscribers,
                        hand_over,
                        had,
                        &held.stored,
                        &held.place,
                        &mut runs,
                    ),
                    Some(waiting_readers) => self.replay_unplaced_named_readers(
                        &mut contents,
                        &of_relay,
                        &of_unit,
                        remote,
                        &by_reader,
                        &waiting_readers,
                        had,
                        &held.stored,
                        &held.place,
                        &mut runs,
                    ),
                }
                settled.push(held.stored);
            }
        }
        drop(settled);
        runs
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installing a placement or consumer drop replays batches held while unplaced"
        )
    )]
    fn replay_unplaced_everyone(
        &self,
        contents: &mut PartContents,
        of_relay: &ReaderList,
        of_unit: &ReaderList,
        remote: &RemoteReaders,
        subscribers: &[ClusterNodeName],
        hand_over: SessionHandOver,
        had: usize,
        stored: &Arc<StoredBatch>,
        place: &Option<Place>,
        runs: &mut RunsToStart,
    ) {
        let unit = &self.inner().unit;
        let relay = unit.relay();
        let mut readers = Vec::new();
        readers.extend(of_relay.readers());
        readers.extend(of_unit.readers());
        let needs = attached_reader_count(&readers, Some(remote));
        stored.match_shares(had, needs);
        for (node, reader) in readers {
            self.hand_to_reader(contents, node, reader, stored.clone(), place.clone());
        }
        if let Some(place) = place {
            contents.hand_to_sessions(
                relay.subscriptions(),
                hand_over,
                stored,
                place,
                &self.inner().places,
            );
        } else {
            for session in relay.subscriptions().sessions().values() {
                session.offer(stored.batch().clone());
            }
        }
        let transit = Arc::new(RelayTransitStay::begin(unit.transit().clone()));
        for route in remote.routes() {
            contents.forward(
                ForwardTarget::readers(route.target().clone()),
                ForwardedBatch {
                    stored: stored.clone(),
                    recipients: Recipients::Readers {
                        route: route.clone(),
                        readers: route.readers().clone(),
                        sessions: RoutedSessions::Served,
                        transit: transit.clone(),
                    },
                    place: place.clone(),
                },
                runs,
            );
        }
        for subscriber in subscribers {
            contents.forward(
                ForwardTarget::sessions(subscriber.clone()),
                ForwardedBatch {
                    stored: stored.clone(),
                    recipients: Recipients::Sessions(hand_over),
                    place: place.clone(),
                },
                runs,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installing a placement or consumer drop replays batches held while unplaced"
        )
    )]
    fn replay_unplaced_named_readers(
        &self,
        contents: &mut PartContents,
        of_relay: &ReaderList,
        of_unit: &ReaderList,
        remote: &RemoteReaders,
        by_reader: &BTreeMap<&NodeRef, &Arc<RemoteRoute>>,
        waiting_readers: &BTreeMap<NodeRef, AckMode>,
        had: usize,
        stored: &Arc<StoredBatch>,
        place: &Option<Place>,
        runs: &mut RunsToStart,
    ) {
        let unit = &self.inner().unit;
        let mut elsewhere = BTreeMap::<&ClusterNodeName, ReassignedReaders<'_>>::new();
        let mut here = Vec::new();
        let mut lost_a_reader = false;
        for (reader, mode) in waiting_readers {
            if let Some(local) = of_unit.get(reader).or_else(|| of_relay.get(reader)) {
                here.push((reader, local));
            } else if let Some(&route) = by_reader.get(reader) {
                elsewhere
                    .entry(route.target())
                    .or_insert_with(|| ReassignedReaders {
                        route,
                        readers: BTreeMap::new(),
                    })
                    .readers
                    .insert(reader.clone(), *mode);
            } else if *mode == AckMode::Attached && remote.is_unplaced(reader) {
                lost_a_reader = true;
            }
        }
        let mut needs = usize::from(lost_a_reader);
        for (_, local) in &here {
            if local.mode == AckMode::Attached {
                needs = needs
                    .checked_add(1)
                    .assured("each registered reader is a value in memory");
            }
        }
        for reassigned in elsewhere.values() {
            if reassigned.is_attached() {
                needs = needs
                    .checked_add(1)
                    .assured("each route to another node is a value in memory");
            }
        }
        stored.match_shares(had, needs);
        if lost_a_reader {
            stored.refuse_share(&RelayRefusal::ReaderEnded);
        }
        for (reader, local) in here {
            self.hand_to_reader(contents, reader, local, stored.clone(), place.clone());
        }
        if !elsewhere.is_empty() {
            let transit = Arc::new(RelayTransitStay::begin(unit.transit().clone()));
            for (target, reassigned) in elsewhere {
                contents.forward(
                    ForwardTarget::readers(target.clone()),
                    ForwardedBatch {
                        stored: stored.clone(),
                        recipients: Recipients::Readers {
                            route: reassigned.route.clone(),
                            readers: Arc::new(reassigned.readers),
                            sessions: RoutedSessions::Served,
                            transit: transit.clone(),
                        },
                        place: place.clone(),
                    },
                    runs,
                );
            }
        }
    }

    /// The other nodes for which batches wait here without a run, because the one before ended at a
    /// batch whose route was withdrawn. Each has a run from now on, which the caller starts.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installing a graph change starts the deliveries of the batches it moved"
        )
    )]
    pub(super) fn take_idle_runs(&self) -> RunsToStart {
        let mut runs = RunsToStart::default();
        let mut contents = self.inner().contents.lock();
        for (target, queue) in &mut contents.forwarding {
            if !queue.running && !queue.items.is_empty() {
                queue.running = true;
                runs.0.push(target.clone());
            }
        }
        runs
    }

    /// Follows what the partition decided about the branch. What the readers have not taken is still
    /// theirs. Once the branch no longer goes on, the sessions let go of it: a session keeps what
    /// it has room for beside the relay, and learns how many rows it did not get.
    #[cfg(test)]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the partition's published decision about a branch reaches its part of the \
                      relay once"
        )
    )]
    pub(in crate::runtime) fn follow(&self, standing: BranchStanding) {
        self.follow_at(standing, u64::MAX);
    }

    /// Follows what the partition decided at decision `sequence` about the branch, ignoring any
    /// older decision that arrives out of order after the partition's lock was released.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the partition's published decision about a branch reaches its part of the \
                      relay once"
        )
    )]
    pub(in crate::runtime) fn follow_at(&self, standing: BranchStanding, sequence: u64) {
        self.follow_at_inner(standing, sequence, true);
    }

    /// Tells this earlier incarnation's part that it ended at decision `sequence`, without
    /// withdrawing the branch key's metric series (which a newer incarnation may already use).
    pub(in crate::runtime) fn end_earlier_at(&self, sequence: u64) {
        self.follow_at_inner(BranchStanding::Ended, sequence, false);
    }

    fn follow_at_inner(
        &self,
        standing: BranchStanding,
        sequence: u64,
        remove_branch_metrics: bool,
    ) {
        // Keeps the part until everything below is done with it, and retires it when nothing else
        // uses it. Dropped last, after the lock and every share below.
        let _following;
        // Dropped after the lock: a share a session let go of may end a use of this part.
        let mut let_go = Vec::new();
        let mut waiting = Vec::new();
        let metrics;
        {
            let mut contents = self.inner().contents.lock();
            if sequence < contents.standing_sequence {
                return;
            }
            match contents.lifetime {
                PartLifetime::Kept(before) if before != standing => {
                    contents.standing_sequence = sequence;
                }
                PartLifetime::Kept(_) => {
                    contents.standing_sequence = sequence;
                    return;
                }
                PartLifetime::Retired => return,
            }
            contents.lifetime = PartLifetime::Kept(standing);
            _following = contents.begin_use(self);
            metrics = match standing {
                BranchStanding::Ended => contents.metrics.take(),
                BranchStanding::Undecided | BranchStanding::Held | BranchStanding::Draining => None,
            };
            if !standing.goes_on() {
                for share in std::mem::take(&mut contents.sessions).into_iter().flatten() {
                    let_go.extend(share.offer());
                }
                waiting = contents.let_go_of_sessions_elsewhere();
            }
        }
        for slot in waiting {
            slot.cancellation().cancel();
        }
        if remove_branch_metrics
            && let (Some(branch), Some(metrics)) = (&self.inner().branch, metrics)
        {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "retires a branch's relay metric series once when a partition table decision ends \
                 the branch",
                metrics.owned.metrics.remove_relay_branch(
                    &metrics.owned.domain,
                    &metrics.owned.relay,
                    self.inner().unit.unit(),
                    metrics.owned.node.as_ref(),
                    RELAY_BUFFER_DIRECTION_CONCRETE,
                    branch.fingerprint,
                )
            );
        }
        drop::<Vec<UnreadBatch>>(let_go);
    }

    /// Takes the part out of its branch, where nothing uses it any more.
    fn leave_branch(&self, retired: RetiredContents) {
        drop(retired);
        let Some(branches) = self.inner().unit.branches() else {
            return;
        };
        match &self.inner().branch {
            Some(branch) => nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a part whose last use ended leaves its branch once",
                branches.release(&branch.key, self)
            ),
            None => branches.release_after_branches(self),
        }
    }

    /// Takes nothing more, because the domain's execution stops on this node. What the part holds
    /// still goes to its readers: those here read it before they end, and the runs deliver it to
    /// the other nodes. Only the sessions elsewhere are not waited for any longer, and learn how
    /// many rows they did not get.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the stop of a domain closes each part of its relays once"
        )
    )]
    pub(super) fn stop_taking(&self) {
        let waiting = {
            let mut contents = self.inner().contents.lock();
            match contents.ending {
                PartEnding::Running => contents.ending = PartEnding::Stopping,
                PartEnding::Stopping | PartEnding::Ended(_) => return,
            }
            contents.let_go_of_sessions_elsewhere()
        };
        // A sender the closed line sends away reads how the relay ends, so that is set before.
        self.inner().places.close();
        for slot in waiting {
            slot.cancellation().cancel();
        }
    }

    /// Ends the part, because the relay ends on this node, and answers as `end` says what it still has
    /// for other nodes and for the readers here whose branches read for themselves. What waits for
    /// any other reader here is with that reader's registration.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a relay that ends settles its parts' last batches"
        )
    )]
    pub(super) fn end(&self, end: RelayEnd) {
        let forwarding;
        let held_unplaced;
        let sessions;
        let branch_readers;
        {
            let mut contents = self.inner().contents.lock();
            contents.ending = PartEnding::Ended(end);
            contents.metrics = None;
            forwarding = std::mem::take(&mut contents.forwarding);
            held_unplaced = std::mem::take(&mut contents.held_unplaced);
            sessions = std::mem::take(&mut contents.sessions);
            branch_readers = std::mem::take(&mut contents.branch_readers);
        }
        self.inner()
            .unit
            .relay()
            .remove_held_unplaced(held_unplaced.len());
        // A sender the closed line sends away reads how the relay ended, so that is set before.
        self.inner().places.close();
        drop(sessions);
        branch_readers.end(end);
        for held in held_unplaced {
            if !held.is_attached() {
                continue;
            }
            match end {
                RelayEnd::Dropped => held.stored.batch().ack_success(),
                RelayEnd::Stopped => held.stored.refuse_share(&RelayRefusal::ConsumerUnplaced),
            }
        }
        for (_, mut queue) in forwarding {
            if let Some(slot) = queue.to_sessions.take() {
                slot.cancellation().cancel();
            }
            queue.batches_left();
            for batch in queue.items {
                batch.settle(end);
            }
        }
    }
}

/// A batch whose readers left the node it was on its way to.
struct WithdrawnBatch {
    from: ClusterNodeName,
    batch: ForwardedBatch,
}

/// The readers of a moved batch that run on one other node now.
struct ReassignedReaders<'a> {
    route: &'a Arc<RemoteRoute>,
    readers: BTreeMap<NodeRef, AckMode>,
}

fn select_local_readers<'a>(
    audience: &Audience<'a>,
    of_relay: &'a ReaderList,
    of_unit: &'a ReaderList,
    readers: &mut Vec<(&'a NodeRef, &'a LocalReader)>,
) {
    match audience {
        Audience::Everyone { .. } => {
            readers.extend(of_relay.readers());
            readers.extend(of_unit.readers());
        }
        Audience::Named { readers: named, .. } => {
            for named in *named {
                let here = of_unit
                    .get(&named.node)
                    .or_else(|| of_relay.get(&named.node));
                if let Some(reader) = here {
                    readers.push((&named.node, reader));
                }
            }
        }
    }
}

fn attached_reader_count(
    readers: &[(&NodeRef, &LocalReader)],
    remote: Option<&RemoteReaders>,
) -> usize {
    let mut attached = 0_usize;
    for (_, reader) in readers {
        if reader.mode == AckMode::Attached {
            attached = attached
                .checked_add(1)
                .assured("each registered reader is a value in memory");
        }
    }
    if let Some(remote) = remote {
        for route in remote.routes() {
            if route.mode() == AckMode::Attached {
                attached = attached
                    .checked_add(1)
                    .assured("each route to another node is a value in memory");
            }
        }
    }
    attached
}

#[allow(clippy::too_many_arguments)]
fn forward_everyone(
    contents: &mut PartContents,
    stored: Option<&Arc<StoredBatch>>,
    session_stored: Option<&Arc<StoredBatch>>,
    remote: &RemoteReaders,
    subscribers: &[ClusterNodeName],
    hand_over: SessionHandOver,
    transit: &Arc<RelayTransitStay>,
    place: &Place,
    runs: &mut RunsToStart,
) {
    if let Some(stored) = stored {
        for route in remote.routes() {
            // Sessions on a remote node always receive their own delivery without transit, so a
            // `BLOCKING` subscription waiting on a slow client never stalls runtime readers on the
            // same node or blocks a planned drain (`ENTITY_PAUSE`).
            contents.forward(
                ForwardTarget::readers(route.target().clone()),
                ForwardedBatch {
                    stored: stored.clone(),
                    recipients: Recipients::Readers {
                        route: route.clone(),
                        readers: route.readers().clone(),
                        sessions: RoutedSessions::Served,
                        transit: transit.clone(),
                    },
                    place: Some(place.clone()),
                },
                runs,
            );
        }
    }
    if let Some(session_stored) = session_stored {
        for subscriber in subscribers {
            contents.forward(
                ForwardTarget::sessions(subscriber.clone()),
                ForwardedBatch {
                    stored: session_stored.clone(),
                    recipients: Recipients::Sessions(hand_over),
                    place: Some(place.clone()),
                },
                runs,
            );
        }
    }
    contents.forget_idle_queues(remote, subscribers);
}

impl ReassignedReaders<'_> {
    fn is_attached(&self) -> bool {
        self.readers.values().any(|mode| *mode == AckMode::Attached)
    }
}

#[cfg(test)]
#[path = "relay_part_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_part_shuttle_tests.rs"]
mod shuttle_tests;
