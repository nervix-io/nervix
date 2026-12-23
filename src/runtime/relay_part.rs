//! One branch's part of a relay on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** The places a branch has in a relay with the line of senders that wait for one, the
//!   order in which every reader sees the branch's batches, the batches on their way to other
//!   nodes, the branch's channel to an owner elsewhere, and how long the part stays in its branch.
//! - **Depends on.** The relay unit's readers and routes, readers' inboxes, the relay channel's
//!   places, and the branch's container of parts.
//! - **Must not know.** How a batch is encoded and sent, which gates a sender passed, who decides
//!   that a branch exists, or placement policy.
//!
//! A batch is stored once. Each reader holds a share of its place until it took the batch, and the
//! freed place goes to the sender that has waited longest. Everything here is synchronous except the
//! wait in that line, so a sender may hold the gates' permits while it stores a batch.
//!
//! The part belongs to one lifetime of its branch. It is in use while a sender is bound to it, a
//! delivery is being handled for it or one of its batches has a reader left. When the partition
//! removed the branch, the part leaves the branch's container with its last use, so a delivery that
//! arrives late still meets the batches that went before it.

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

use nervix_interconnect::{RelayPayloadBranch, RoutedReader, RoutedSessions, SessionHandOver};
use nervix_primitives::{sync::blocking, task::TaskTrackerToken};
use nervix_relay_channel::{Place, Places, PlacesClosed, PlacesUsage, Reserved, TryTake};

use super::{
    parametrizer_partition::BranchStanding,
    relay_forwarding::ForwardedBody,
    relay_held_messages::RelayMessageHold,
    relay_readers::{SessionInbox, SessionShare, StoredBatch, UnreadBatch},
    relay_sending::{NotEntered, Sender},
    relay_transit::RelayTransitStay,
    relay_unit::{OwnedUnitMetrics, OwnerRoute, RelayUnit, RemoteReaders, RemoteRoute},
    *,
};

/// One branch's part of a relay on this node, or the one part of an unparametrized relay.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct RelayPart(Arc<PartInner>);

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
    pub(super) incarnation: u64,
}

#[derive(Debug)]
struct PartContents {
    /// The bound senders, the deliveries being handled and the stored batches that keep the part.
    uses: usize,
    lifetime: PartLifetime,
    /// How the relay ended here, once it did. Whatever comes back to the part after that is
    /// answered at once.
    ended: Option<RelayEnd>,
    /// The part of the branch's lifetime before this one, whose last batches go first.
    earlier: Option<RelayPart>,
    /// The sessions' shares of the batches that may still hold a place, oldest first.
    sessions: VecDeque<Vec<SessionShare>>,
    /// What each other node that reads this branch has yet to take.
    forwarding: BTreeMap<ClusterNodeName, Forwarding>,
    /// The branch's channel to the owner of the relay's unit elsewhere.
    ingress: Option<IngressChannel>,
    metrics: Option<PartMetrics>,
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

/// How a relay that ends on this node answers for the batches its parts still hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayEnd {
    /// The domain's execution stopped before the readers took them.
    Stopped,
    /// A drop destroyed the relay and its readers, so every share counts as done.
    Dropped,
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
    /// Ended when the queue runs empty, for the branch's next lifetime, whose batches go after.
    emptied: Option<CancellationToken>,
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
    pub(super) body: Arc<ForwardedBody>,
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
            body: Arc::new(ForwardedBody::default()),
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

/// The other nodes for which a publication found no run under way. Whoever stored the batch starts
/// one for each.
#[derive(Debug, Default)]
#[must_use = "a batch for another node waits until its run is started"]
pub(super) struct RunsToStart(pub(super) Vec<ClusterNodeName>);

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
        self.0.0.contents.lock().begin_use(&self.0)
    }
}

impl Drop for PartUse {
    fn drop(&mut self) {
        let retired = self.0.0.contents.lock().end_use();
        let Some(retired) = retired else {
            return;
        };
        self.0.leave_branch(retired);
    }
}

/// What a part still held when its last use ended, dropped once its lock is released.
struct RetiredContents {
    _earlier: Option<RelayPart>,
    _forwarding: BTreeMap<ClusterNodeName, Forwarding>,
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
        Some(RetiredContents {
            _earlier: self.earlier.take(),
            _forwarding: std::mem::take(&mut self.forwarding),
            _ingress: self.ingress.take(),
        })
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
                    self.remember_sessions(shares, places.usage().taken);
                }
            }
            SessionHandOver::Offered => {
                for session in sessions.values() {
                    session.offer(stored.batch().detached());
                }
            }
        }
    }

    /// What waits for `target`, for a path that runs once per graph change or failed delivery.
    fn queue_for(&mut self, target: &ClusterNodeName) -> &mut Forwarding {
        self.forwarding.entry(target.clone()).or_default()
    }

    fn forward(&mut self, target: &ClusterNodeName, batch: ForwardedBatch, runs: &mut RunsToStart) {
        let queue = match self.forwarding.get_mut(target) {
            Some(queue) => queue,
            None => self.forwarding.entry(target.clone()).or_default(),
        };
        queue.items.push_back(batch);
        if !queue.running {
            queue.running = true;
            runs.0.push(target.clone());
        }
    }
}

impl Forwarding {
    fn runs_empty(&mut self) {
        self.running = false;
        if let Some(emptied) = self.emptied.take() {
            emptied.cancel();
        }
    }

    /// The channel `batch` goes on. A route that only gained readers keeps its channel.
    fn channel_for(&mut self, batch: &ForwardedBatch) -> StdArc<RelayOutboundSlot> {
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
                let slot = StdArc::new(RelayOutboundSlot::with_cancellation(
                    CancellationToken::new(),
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
        Self::new(unit, None, BranchStanding::Held, None)
    }

    /// The part of one lifetime of a branch, which stands with its partition as `standing` says.
    /// `earlier` is the part of the lifetime before it while something still uses that one.
    pub(super) fn of_branch(
        unit: Arc<RelayUnit>,
        branch: PartBranch,
        standing: BranchStanding,
        earlier: Option<RelayPart>,
    ) -> Self {
        Self::new(unit, Some(branch), standing, earlier)
    }

    fn new(
        unit: Arc<RelayUnit>,
        branch: Option<PartBranch>,
        standing: BranchStanding,
        earlier: Option<RelayPart>,
    ) -> Self {
        Self(Arc::new(PartInner {
            places: Places::new(unit.relay().capacity()),
            unit,
            branch,
            contents: blocking::Mutex::new(PartContents {
                uses: 0,
                lifetime: PartLifetime::Kept(standing),
                ended: None,
                earlier,
                sessions: VecDeque::new(),
                forwarding: BTreeMap::new(),
                ingress: None,
                metrics: None,
            }),
        }))
    }

    /// Whether both handles name the same part.
    pub(super) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(super) fn unit(&self) -> &Arc<RelayUnit> {
        &self.0.unit
    }

    pub(super) fn key(&self) -> Option<&BranchKey> {
        self.0.branch.as_ref().map(|branch| &branch.key)
    }

    pub(super) fn fingerprint(&self) -> Option<BranchKeyFingerprint> {
        self.0.branch.as_ref().map(|branch| branch.fingerprint)
    }

    /// Which lifetime of its branch the part belongs to.
    pub(super) fn incarnation(&self) -> Option<u64> {
        self.0.branch.as_ref().map(|branch| branch.incarnation)
    }

    /// Uses the part, unless it has already left its branch.
    pub(super) fn begin_use(&self) -> Option<PartUse> {
        let mut contents = self.0.contents.lock();
        if contents.lifetime == PartLifetime::Retired {
            return None;
        }
        Some(contents.begin_use(self))
    }

    /// How the relay ended here, once it did. A sender that finds the line closed reads it.
    pub(super) fn ended(&self) -> Option<RelayEnd> {
        self.0.contents.lock().ended
    }

    /// How a payload names this part's branch on its way to another node.
    pub(super) fn payload_branch(&self, batch: &RelayRecordBatch) -> Option<RelayPayloadBranch> {
        let incarnation = self.incarnation()?;
        RelayPayloadBranch::new(BranchKey::to_remote_key(&batch.key), incarnation)
    }

    /// Takes a place if one is free and no other sender waits for it.
    pub(super) fn try_take_turn(&self) -> TryTake {
        self.0.places.try_take()
    }

    /// Waits in line for a place. Dropping the wait leaves the line.
    pub(super) async fn take_turn(&self) -> Result<Reserved, PlacesClosed> {
        self.0.places.take().await
    }

    pub(super) fn usage(&self) -> PlacesUsage {
        self.0.places.usage()
    }

    /// Gives the part as many places as the relay's `CAPACITY` says now. Whoever puts a new part
    /// where a capacity change finds it does this afterwards.
    pub(super) fn adopt_capacity(&self) {
        self.0.places.resize(self.0.unit.relay().capacity());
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
        let unit = &self.0.unit;
        let relay = unit.relay();
        let place = place.occupy();
        let mut runs = RunsToStart::default();
        // It outlives the lock below: the last share of a stored batch ends a use of this part.
        let stored;
        {
            let mut contents = self.0.contents.lock();
            if let Some(end) = contents.ended {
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
            match audience {
                Audience::Everyone { .. } => {
                    readers.extend(of_relay.readers());
                    readers.extend(of_unit.readers());
                }
                Audience::Named { readers: named, .. } => {
                    for reader in named {
                        let here = of_unit
                            .get(&reader.node)
                            .or_else(|| of_relay.get(&reader.node));
                        if let Some(reader) = here {
                            readers.push(reader);
                        }
                    }
                }
            }
            let mut attached = 0_usize;
            for reader in &readers {
                if reader.mode == AckMode::Attached {
                    attached = attached
                        .checked_add(1)
                        .assured("each registered reader is a value in memory");
                }
            }
            if let Some(remote) = &remote {
                for route in remote.routes() {
                    if route.mode() == AckMode::Attached {
                        attached = attached
                            .checked_add(1)
                            .assured("each route to another node is a value in memory");
                    }
                }
            }
            let mut shared = if attached == 0 {
                batch.detached()
            } else {
                batch.attached_for_receivers(attached)
            };
            shared.relay_hold = Some(hold);
            shared.claimed = true;
            stored = StoredBatch::new(shared, Some(contents.begin_use(self)));

            for reader in readers {
                reader
                    .inbox
                    .hand_over(stored.clone(), reader.mode, Some(place.clone()));
            }
            let hand_over = contents.lifetime.session_hand_over();
            let sessions_here = match audience {
                Audience::Everyone { .. } => RoutedSessions::ReadAlong,
                Audience::Named { sessions, .. } => sessions,
            };
            match sessions_here {
                RoutedSessions::ReadAlong => {
                    contents.hand_to_sessions(
                        relay.subscriptions(),
                        hand_over,
                        &stored,
                        &place,
                        &self.0.places,
                    );
                }
                RoutedSessions::Served => {}
            }
            if let (Audience::Everyone { subscribers }, Some(remote)) = (audience, &remote) {
                let body = Arc::new(ForwardedBody::default());
                for route in remote.routes() {
                    contents.forward(
                        route.target(),
                        ForwardedBatch {
                            stored: stored.clone(),
                            recipients: Recipients::Readers {
                                route: route.clone(),
                                readers: route.readers().clone(),
                                sessions: RoutedSessions::ReadAlong,
                                transit: transit.clone(),
                            },
                            body: body.clone(),
                            place: Some(place.clone()),
                        },
                        &mut runs,
                    );
                }
                for subscriber in subscribers {
                    // The sessions of a node that also reads the branch read the batch with its
                    // readers there.
                    if remote.reaches(subscriber) {
                        continue;
                    }
                    contents.forward(
                        subscriber,
                        ForwardedBatch {
                            stored: stored.clone(),
                            recipients: Recipients::Sessions(hand_over),
                            body: body.clone(),
                            place: Some(place.clone()),
                        },
                        &mut runs,
                    );
                }
            }
        }
        Ok(runs)
    }

    /// The metric series this branch records into while this node owns the relay's unit. A branch
    /// that ended records into the unit's series alone.
    pub(super) fn metrics(&self, runtime_metrics: &RuntimeMetrics) -> Option<RelayMetricsHandle> {
        let owned = self.0.unit.owned_metrics()?;
        let Some(branch) = &self.0.branch else {
            return Some(owned.unit.clone());
        };
        let mut contents = self.0.contents.lock();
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
        let handle = runtime_metrics.resolve_relay_metrics(
            &owned.domain,
            &owned.relay,
            self.0.unit.unit(),
            owned.node.as_ref(),
            RELAY_BUFFER_DIRECTION_CONCRETE,
            Some(branch.fingerprint),
        );
        contents.metrics = Some(PartMetrics {
            owned,
            handle: handle.clone(),
        });
        Some(handle)
    }

    /// The channel this branch's batches take to the owner `route` names. Every sender of the branch
    /// on this node shares it, and takes its turn on it.
    pub(super) fn ingress(&self, route: &StdArc<OwnerRoute>) -> StdArc<RelayOutboundSlot> {
        let mut contents = self.0.contents.lock();
        if let Some(ingress) = &contents.ingress
            && StdArc::ptr_eq(&ingress.route, route)
        {
            return ingress.slot.clone();
        }
        let slot = route.slot();
        contents.ingress = Some(IngressChannel {
            route: route.clone(),
            slot: slot.clone(),
        });
        slot
    }

    /// What the run for `target` delivers next. The batch leaves its place, and is the run's until
    /// the other node took it. Nothing is left for the run when the queue is empty, or when the
    /// route of the batch at its head was withdrawn: whoever withdrew it moves the batch on.
    pub(super) fn next_forward(&self, target: &ClusterNodeName) -> Option<Forward> {
        let (forward, place) = {
            let mut contents = self.0.contents.lock();
            let queue = contents.forwarding.get_mut(target)?;
            let Some(batch) = queue.items.front() else {
                queue.runs_empty();
                return None;
            };
            let under_way = match &batch.recipients {
                Recipients::Readers { route, .. } => match route.begin_delivery() {
                    Some(under_way) => Some(under_way),
                    None => {
                        queue.running = false;
                        return None;
                    }
                },
                Recipients::Sessions(_) => None,
            };
            let mut batch = queue
                .items
                .pop_front()
                .verified("the queue's head was read above under the same lock");
            let slot = queue.channel_for(&batch);
            let place = batch.place.take();
            let forward = Forward {
                batch,
                slot,
                under_way,
            };
            (forward, place)
        };
        drop(place);
        Some(forward)
    }

    /// Puts a batch the other node certainly did not take back to the head of its queue.
    pub(super) fn return_forward(&self, target: &ClusterNodeName, batch: ForwardedBatch) {
        let mut batch = batch;
        let ended = {
            let mut contents = self.0.contents.lock();
            match contents.ended {
                Some(ended) => ended,
                None => {
                    if let Recipients::Sessions(hand_over) = &mut batch.recipients
                        && contents.lifetime.session_hand_over() == SessionHandOver::Offered
                    {
                        *hand_over = SessionHandOver::Offered;
                    }
                    contents.queue_for(target).items.push_front(batch);
                    return;
                }
            }
        };
        batch.settle(ended);
    }

    /// Resolves once every batch an earlier lifetime of this branch had for `target` is there, or
    /// cannot get there any more. A run waits for it before its first delivery.
    pub(super) async fn earlier_forwards_done(&self, target: &ClusterNodeName) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let earlier = {
                let mut contents = self.0.contents.lock();
                let gone = match &contents.earlier {
                    Some(earlier) => earlier.is_retired(),
                    None => return,
                };
                if gone {
                    contents.earlier.take()
                } else {
                    contents.earlier.clone()
                }
            };
            let Some(earlier) = earlier else {
                return;
            };
            let Some(emptied) = earlier.forwards_emptied(target) else {
                return;
            };
            emptied.cancelled().await;
        }
    }

    fn is_retired(&self) -> bool {
        self.0.contents.lock().lifetime == PartLifetime::Retired
    }

    /// Ends when this part, or one before it, has nothing left for `target`; `None` when that is so
    /// already.
    fn forwards_emptied(&self, target: &ClusterNodeName) -> Option<CancellationToken> {
        let mut contents = self.0.contents.lock();
        if let Some(queue) = contents.forwarding.get_mut(target)
            && (queue.running || !queue.items.is_empty())
        {
            let emptied = queue.emptied.get_or_insert_with(CancellationToken::new);
            return Some(emptied.clone());
        }
        // This part's own runs waited for the parts before it, so only a part that never sent
        // anything there has to ask further back.
        let earlier = contents.earlier.clone();
        drop(contents);
        earlier?.forwards_emptied(target)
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
        let unit = &self.0.unit;
        let by_reader = remote.by_reader();
        // Dropped after the lock: a batch without a reader left ends a use of this part.
        let mut settled = Vec::new();
        {
            let mut contents = self.0.contents.lock();
            let of_relay = unit.relay().readers().load();
            let of_unit = unit.readers().load();
            let hand_over = contents.lifetime.session_hand_over();
            let mut withdrawn = Vec::new();
            for (target, queue) in &mut contents.forwarding {
                let mut kept = VecDeque::new();
                for batch in queue.items.drain(..) {
                    if batch.is_withdrawn() {
                        withdrawn.push(WithdrawnBatch {
                            from: target.clone(),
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
                    readers,
                    sessions,
                    transit,
                    ..
                } = &batch.recipients
                else {
                    settled.push(batch);
                    continue;
                };
                let mut elsewhere = BTreeMap::<&ClusterNodeName, ReassignedReaders<'_>>::new();
                let mut here = Vec::new();
                let mut lost_a_reader = false;
                for (reader, mode) in readers.iter() {
                    if let Some(local) = of_unit.get(reader).or_else(|| of_relay.get(reader)) {
                        here.push(local);
                    } else if let Some(route) = by_reader.get(reader) {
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
                // The batch held one share for its one delivery. Each place it goes to now takes
                // one, and so does refusing it for a reader that runs nowhere, so the shares are
                // matched before any of them can be answered.
                let had = usize::from(batch.recipients.mode() == AckMode::Attached);
                let mut needs = usize::from(lost_a_reader);
                for local in &here {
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
                let waiting_sessions = *sessions == RoutedSessions::ReadAlong
                    && subscribers.contains(&from)
                    && !elsewhere.contains_key(&from);
                for local in here {
                    local
                        .inbox
                        .hand_over(batch.stored.clone(), local.mode, place.clone());
                }
                for (target, reassigned) in elsewhere {
                    // The sessions of any other node got the batch when it was stored.
                    let sessions = if *target == from {
                        *sessions
                    } else {
                        RoutedSessions::Served
                    };
                    contents.queue_for(target).items.push_back(ForwardedBatch {
                        stored: batch.stored.clone(),
                        recipients: Recipients::Readers {
                            route: reassigned.route.clone(),
                            readers: Arc::new(reassigned.readers),
                            sessions,
                            transit: transit.clone(),
                        },
                        body: batch.body.clone(),
                        place: place.clone(),
                    });
                }
                if waiting_sessions {
                    contents.queue_for(&from).items.push_back(ForwardedBatch {
                        stored: batch.stored.clone(),
                        recipients: Recipients::Sessions(hand_over),
                        body: batch.body.clone(),
                        place: place.clone(),
                    });
                }
                settled.push(batch);
            }
            // The run of a queue that lost its last batch here ended at that batch, so nobody else
            // tells the branch's next lifetime that the queue is empty.
            for queue in contents.forwarding.values_mut() {
                if queue.items.is_empty() && !queue.running {
                    queue.runs_empty();
                }
            }
        }
        drop(settled);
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
        let mut contents = self.0.contents.lock();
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
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the partition's published decision about a branch reaches its part of the \
                      relay once"
        )
    )]
    pub(in crate::runtime) fn follow(&self, standing: BranchStanding) {
        // Keeps the part until everything below is done with it, and retires it when nothing else
        // uses it. Dropped last, after the lock and every share below.
        let _following;
        // Dropped after the lock: a share a session let go of may end a use of this part.
        let mut let_go = Vec::new();
        let mut withdrawn = Vec::new();
        let metrics;
        {
            let mut contents = self.0.contents.lock();
            match contents.lifetime {
                PartLifetime::Kept(before) if before != standing => {}
                PartLifetime::Kept(_) | PartLifetime::Retired => return,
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
                for queue in contents.forwarding.values_mut() {
                    for batch in &mut queue.items {
                        if let Recipients::Sessions(hand_over) = &mut batch.recipients {
                            *hand_over = SessionHandOver::Offered;
                        }
                    }
                    withdrawn.extend(queue.to_sessions.take());
                }
            }
        }
        // A delivery that waits for a session elsewhere is withdrawn, comes back to the head of its
        // queue and is sent again as one that waits for nobody.
        for slot in withdrawn {
            slot.cancellation().cancel();
        }
        drop(metrics);
        drop::<Vec<UnreadBatch>>(let_go);
    }

    /// Takes the part out of its branch, where nothing uses it any more.
    fn leave_branch(&self, retired: RetiredContents) {
        drop(retired);
        if let Some(branch) = &self.0.branch
            && let Some(branches) = self.0.unit.branches()
        {
            branches.release(&branch.key, self);
        }
    }

    /// Ends the part, because the relay ends on this node, and answers what it still has for other
    /// nodes as `end` says. The readers here ended before, each with what was in its inbox.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a relay that ends settles its parts' last batches"
        )
    )]
    pub(super) fn end(&self, end: RelayEnd) {
        let (forwarding, sessions) = {
            let mut contents = self.0.contents.lock();
            contents.ended = Some(end);
            (
                std::mem::take(&mut contents.forwarding),
                std::mem::take(&mut contents.sessions),
            )
        };
        // A sender the closed line sends away reads how the relay ended, so that is set before.
        self.0.places.close();
        drop(sessions);
        for (_, mut queue) in forwarding {
            if let Some(slot) = queue.to_sessions.take() {
                slot.cancellation().cancel();
            }
            queue.runs_empty();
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

impl ReassignedReaders<'_> {
    fn is_attached(&self) -> bool {
        self.readers.values().any(|mode| *mode == AckMode::Attached)
    }
}
