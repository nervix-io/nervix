//! Bounded relay protocol ownership for one authenticated peer transport.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Volatile peer-local grants, admission correlations, channel ordering and retirement.
//! - **Depends on.** The connection's retained identity, admission permits and primitive boundary.
//! - **Must not know.** Runtime graphs, branch processing, placement or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one authenticated peer transport and its process epochs",
        bound = "configured incoming capacity bounds attempts, grants and outbound correlations, \
                 and the node's total bounds the watermarks retained after them; no guard crosses \
                 await",
        reason = "the retained peer owner serializes admission identity and channel ordering \
                  transitions"
    )
)]

use ahash::{HashMap, HashMapExt as _};
use nervix_primitives::sync::blocking::Mutex;

use super::*;

/// Due reports retain weak attempt handles.
type RelayProgressReports = BTreeMap<RemoteAckRegistration, StdWeak<RelayAdmissionRecord>>;

impl TransportState {
    /// Binds `node`'s relay owner to the run with process epoch `epoch`, installing the owner on
    /// the peer's first connection, and republishes the peer runs. Only a connection binding calls
    /// it, outbound or inbound.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connection binding installs or rebinds its peer's relay owner"
        )
    )]
    pub(super) fn bind_relay_owner(
        &self,
        node: &ClusterNodeName,
        epoch: u64,
        binding_sequence: u64,
    ) -> Result<StdArc<RelayPeerOwner>, Report<TransportError>> {
        loop {
            let current = self.relay_owners.load_full();
            if self.admission_closed.is_cancelled() {
                return Err(Report::new(TransportError::RelayIndeterminate));
            }
            let member = current
                .live_nodes
                .as_ref()
                .is_none_or(|live| live.contains(node));
            if let Some(owner) = current.owners.get(node) {
                owner.bind_epoch(epoch, binding_sequence, member);
                self.peer_runs.republish(&self.relay_owners);
                return Ok(owner.clone());
            }
            if self.admission_closed.is_cancelled() {
                return Err(Report::new(TransportError::RelayIndeterminate));
            }
            let owner = StdArc::new(RelayPeerOwner::new(RelayPeerCapacity::of(&self.options)));
            assert!(
                owner.bind_epoch(epoch, binding_sequence, member),
                "a newly created owner accepts its first process binding"
            );
            let mut next = (*current).clone();
            next.owners.insert(node.clone(), owner.clone());
            let observed = self
                .relay_owners
                .compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                self.peer_runs.republish(&self.relay_owners);
                return Ok(owner);
            }
        }
    }

    /// The process epoch of `node`'s run that this transport's relay protocol is bound to, or
    /// `None` before any connection bound one and once membership removed the node.
    pub(crate) fn peer_run(&self, node: &ClusterNodeName) -> Option<u64> {
        self.peer_runs.run(node)
    }

    /// Resolves once `node`'s run is no longer the one with process epoch `epoch`: a connection
    /// bound a newer run of the node, or membership removed the node.
    pub(crate) async fn peer_run_ended(&self, node: &ClusterNodeName, epoch: u64) {
        self.peer_runs.ended(node, epoch).await;
    }

    /// Subscribes to the republications of the peer runs: each connection binding and each live
    /// membership the transport is given.
    pub(crate) fn subscribe_peer_runs(&self) -> watch::Receiver<()> {
        self.peer_runs.subscribe()
    }

    /// Applies the live membership `live` to the relay owners: activates the owners of live peers,
    /// ends and withdraws those of departed peers unless they still await membership, and
    /// republishes the peer runs. Only a membership change calls it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a membership change retires the relay owners of departed peers"
        )
    )]
    pub(super) fn retire_departed_relay_owners(&self, live: &BTreeSet<ClusterNodeName>) {
        loop {
            let current = self.relay_owners.load_full();
            let mut next = (*current).clone();
            next.live_nodes = Some(live.clone());
            for (node, owner) in current.owners.iter() {
                if live.contains(node) {
                    owner.activate();
                } else if !owner.awaiting_membership() {
                    owner.end();
                    next.owners.remove(node);
                }
            }
            let observed = self
                .relay_owners
                .compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                self.peer_runs.republish(&self.relay_owners);
                return;
            }
        }
    }

    pub(super) fn prune_ended_relay_owners(&self) {
        loop {
            let current = self.relay_owners.load_full();
            let mut next = (*current).clone();
            next.owners.retain(|_, owner| !owner.closed.is_cancelled());
            if next.owners.len() == current.owners.len() {
                return;
            }
            let observed = self
                .relay_owners
                .compare_and_swap(&current, StdArc::new(next));
            if StdArc::ptr_eq(&current, &observed) {
                return;
            }
        }
    }

    pub(super) fn retire_relay_record(
        &self,
        record: &StdArc<RelayAdmissionRecord>,
        status: RelayAdmissionStatus,
    ) {
        if let Some(owner) = record.owner.upgrade() {
            owner.retire(record, status);
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct RelayOwnersPublication {
    pub(super) owners: BTreeMap<ClusterNodeName, StdArc<RelayPeerOwner>>,
    live_nodes: Option<BTreeSet<ClusterNodeName>>,
}

/// The process epoch of the run each peer's relay protocol is bound to, republished whole when a
/// connection binds a run or membership is applied, so a reader takes no owner's lock, and the wake
/// of whoever waits for a peer's run to end or for membership to list it.
pub(super) struct PeerRuns {
    published: ArcSwap<BTreeMap<ClusterNodeName, u64>>,
    /// Wakes whoever waits for a peer's run to end or to be listed, when `published` is
    /// republished.
    changed: Notify,
    /// Announces each republication to the subscribers that follow the runs as a whole.
    announced: watch::Sender<()>,
}

impl Default for PeerRuns {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(BTreeMap::new()),
            changed: Notify::new(),
            announced: watch::channel(()).0,
        }
    }
}

impl PeerRuns {
    /// Republishes the run each relay owner of `owners` is bound to, and wakes whoever waits for a
    /// peer's run to end or to be listed. Connection binding and the application of a live
    /// membership call it, never a recurring path.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connection binding or a membership retirement republishes peer runs"
        )
    )]
    fn republish(&self, owners: &ArcSwap<RelayOwnersPublication>) {
        // A republication that raced another one computes again from the owners it then finds,
        // so the last publication always reflects the latest bindings.
        self.published.rcu(|_| {
            let owners = owners.load();
            let mut runs = BTreeMap::new();
            for (node, owner) in owners.owners.iter() {
                if let Some(epoch) = owner.bound_epoch() {
                    runs.insert(node.clone(), epoch);
                }
            }
            runs
        });
        self.changed.notify_waiters();
        self.announced.send_replace(());
    }

    /// Subscribes to the republications of the runs. The subscription starts with every
    /// republication so far seen.
    fn subscribe(&self) -> watch::Receiver<()> {
        self.announced.subscribe()
    }

    /// The process epoch of `node`'s run that the relay protocol is bound to, or `None` before any
    /// connection bound one and once membership removed the node.
    fn run(&self, node: &ClusterNodeName) -> Option<u64> {
        self.published.load().get(node).copied()
    }

    /// Resolves once `node`'s run is no longer the one with process epoch `epoch`: a connection
    /// bound a newer run of the node, or membership removed the node. The wait registers for the
    /// next republication before it reads the runs, so a republication that lands in between
    /// wakes it.
    async fn ended(&self, node: &ClusterNodeName, epoch: u64) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.run(node) != Some(epoch) {
                return;
            }
            changed.await;
        }
    }

    /// How the peer run with process epoch `epoch` stands with `owner`, the owner its connection
    /// bound, once that no longer waits for live membership to list the peer.
    ///
    /// Membership that lists the peer decides it, and so does a newer run of the peer or the end of
    /// `owner`. The wait registers for the next republication before it reads the standing, so a
    /// republication that lands in between wakes it.
    pub(super) async fn settled(&self, owner: &RelayPeerOwner, epoch: u64) -> PeerRunStanding {
        loop {
            nervix_primitives::task::consume_budget().await;
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let standing = owner.standing(epoch);
            if standing != PeerRunStanding::AwaitingMembership {
                return standing;
            }
            nervix_primitives::select! {
                biased;
                () = owner.closed.cancelled() => return PeerRunStanding::Ended,
                () = changed => {}
            }
        }
    }
}

/// Where the attempt a grant asks for stands against its channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayGrantPosition {
    /// The attempt takes the channel's next position.
    Next,
    /// The channel's batch before it is still unadmitted.
    Busy,
    /// The attempt is not the channel's next position.
    OutOfOrder,
    /// The peer has never opened this channel and cannot take its nonzero continuation.
    Unopened,
}

/// How one run of a peer stands with the relay owner its connection bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeerRunStanding {
    /// Live membership lists the peer, and this is the run its owner is bound to. Relay work of the
    /// run starts.
    Live,
    /// A connection bound the run before live membership lists the peer. Connections come first
    /// when a node starts, and when one that was frozen or cut off returns.
    AwaitingMembership,
    /// A newer run of the peer replaced it, or its owner ended. The owner keeps nothing of it.
    Ended,
}

enum RelayPeerRun {
    Starting,
    AwaitingMembership { epoch: u64, binding_sequence: u64 },
    Bound { epoch: u64, binding_sequence: u64 },
    Ended,
}

/// How much work in flight one peer's relay protocol owner may hold. The channel watermarks it
/// keeps after that work resolved are reserved in the node's total instead of counted here.
#[derive(Debug, Clone, Copy)]
pub(super) struct RelayPeerCapacity {
    /// Grants, attempts, active channels and admission records at once: the transport's incoming
    /// queue capacity.
    pub(super) attempts: usize,
}

impl RelayPeerCapacity {
    pub(super) fn of(options: &TransportOptions) -> Self {
        Self {
            attempts: options.incoming_queue_capacity,
        }
    }
}

/// What a peer asks about a relay attempt it sent.
pub(super) enum RelayControl {
    /// The attempt's status.
    Status,
    /// Cancel the attempt. `fence` is the charge of the watermark that fencing a position the
    /// owner never granted records there, or `None` when the node's total could not take
    /// it, which only a closed budget leaves.
    Cancel { fence: Option<Reservation> },
}

/// The owner's answer to a status or cancellation request.
pub(super) struct RelayControlAnswer {
    pub(super) status: RelayAdmissionStatus,
    /// The attempt the request named, which its caller retires once it sent a terminal status.
    pub(super) record: Option<StdArc<RelayAdmissionRecord>>,
    /// The cancellation recorded a fence whose retention is shorter than any the owner retained at
    /// the last sweep, so the sweep must pass sooner.
    pub(super) shortens_sweep: bool,
}

impl RelayControlAnswer {
    /// An answer naming no retained attempt and recording nothing.
    fn status(status: RelayAdmissionStatus) -> Self {
        Self {
            status,
            record: None,
            shortens_sweep: false,
        }
    }
}

pub(super) struct RelayPeerOwner {
    state: Mutex<RelayPeerProtocol>,
    capacity: usize,
    created_at: Instant,
    pub(super) closed: CancellationToken,
}

struct RelayPeerProtocol {
    /// The shortest retention this owner retained at its last sweep, or `None` when it retained
    /// nothing then. An item with a shorter retention makes the sweep pass sooner.
    sweep_basis: Option<RelayChannelRetention>,
    run: RelayPeerRun,
    // Ordered retirement makes cancellation and permit release deterministic under exploration.
    grants: BTreeMap<u64, RelayGrant>,
    attempts: BTreeMap<RelayAttemptKey, StdArc<RelayAdmissionRecord>>,
    active_channels: HashMap<RelayChannelKey, u64>,
    admissions: HashMap<RelayAdmissionKey, StdArc<RelayAdmissionRecord>>,
    watermarks: RelayChannelWatermarks,
    outbound_attempts: HashMap<OutboundRelayKey, OutboundRelayAttempt>,
    outbound_admissions: HashMap<RelayAdmissionKey, OutboundRelayKey>,
}

struct OutboundRelayAttempt {
    receiver_epoch: u64,
    last_progress: Instant,
    /// The retention of the timing the delivery captured.
    retention: RelayChannelRetention,
}

impl RelayPeerOwner {
    pub(super) fn new(capacity: RelayPeerCapacity) -> Self {
        Self {
            state: Mutex::new(RelayPeerProtocol {
                sweep_basis: None,
                run: RelayPeerRun::Starting,
                grants: BTreeMap::new(),
                attempts: BTreeMap::new(),
                active_channels: HashMap::new(),
                admissions: HashMap::new(),
                watermarks: RelayChannelWatermarks::new(),
                outbound_attempts: HashMap::new(),
                outbound_admissions: HashMap::new(),
            }),
            capacity: capacity.attempts,
            created_at: Instant::now(),
            closed: CancellationToken::new(),
        }
    }

    /// Only connection binding changes the authenticated epoch. Existing connections retain this
    /// owner and their own epoch, so requests from a preceding connection cannot reinstall it.
    pub(super) fn bind_epoch(&self, epoch: u64, binding_sequence: u64, member: bool) -> bool {
        let mut state = self.state.lock();
        match &mut state.run {
            RelayPeerRun::Ended => return false,
            RelayPeerRun::Bound {
                epoch: current,
                binding_sequence: bound,
            }
            | RelayPeerRun::AwaitingMembership {
                epoch: current,
                binding_sequence: bound,
            } if *current == epoch => {
                *bound = (*bound).max(binding_sequence);
                if member {
                    state.activate();
                }
                return true;
            }
            RelayPeerRun::Bound {
                binding_sequence: bound,
                ..
            }
            | RelayPeerRun::AwaitingMembership {
                binding_sequence: bound,
                ..
            } if binding_sequence < *bound => return false,
            RelayPeerRun::Starting
            | RelayPeerRun::Bound { .. }
            | RelayPeerRun::AwaitingMembership { .. } => {}
        }
        state.end_inbound();
        state.run = if member {
            RelayPeerRun::Bound {
                epoch,
                binding_sequence,
            }
        } else {
            RelayPeerRun::AwaitingMembership {
                epoch,
                binding_sequence,
            }
        };
        true
    }

    fn activate(&self) {
        self.state.lock().activate();
    }

    fn awaiting_membership(&self) -> bool {
        matches!(
            self.state.lock().run,
            RelayPeerRun::AwaitingMembership { .. }
        )
    }

    /// The process epoch of the peer run this owner is bound to, or `None` before any connection
    /// bound one and once membership ended the owner.
    pub(super) fn bound_epoch(&self) -> Option<u64> {
        match self.state.lock().run {
            RelayPeerRun::AwaitingMembership { epoch, .. } | RelayPeerRun::Bound { epoch, .. } => {
                Some(epoch)
            }
            RelayPeerRun::Starting | RelayPeerRun::Ended => None,
        }
    }

    pub(super) fn end(&self) {
        let mut state = self.state.lock();
        state.run = RelayPeerRun::Ended;
        self.closed.cancel();
        state.end_inbound();
        state.outbound_attempts.clear();
        state.outbound_admissions.clear();
    }

    /// How the peer run with process epoch `epoch` stands with this owner.
    pub(super) fn standing(&self, epoch: u64) -> PeerRunStanding {
        match self.state.lock().run {
            RelayPeerRun::Bound { epoch: current, .. } if current == epoch => PeerRunStanding::Live,
            RelayPeerRun::AwaitingMembership { epoch: current, .. } if current == epoch => {
                PeerRunStanding::AwaitingMembership
            }
            RelayPeerRun::Starting
            | RelayPeerRun::AwaitingMembership { .. }
            | RelayPeerRun::Bound { .. }
            | RelayPeerRun::Ended => PeerRunStanding::Ended,
        }
    }

    pub(super) fn attempt(
        &self,
        attempt: &RelayAttemptKey,
    ) -> Option<StdArc<RelayAdmissionRecord>> {
        self.state.lock().attempts.get(attempt).cloned()
    }

    /// The decided status of `attempt`, whose delivery captured `retention`, when its channel's
    /// watermark or a retired-channel floor already decides it.
    pub(super) fn retired_status(
        &self,
        attempt: &RelayAttemptKey,
        retention: RelayChannelRetention,
    ) -> Option<RelayAdmissionStatus> {
        self.state.lock().retired_status(attempt, retention)
    }

    /// Where a grant for `attempt`, whose delivery captured `retention`, stands against its
    /// channel. A grant for the position after an attempt whose outcome is decided retires that
    /// attempt and takes the position.
    pub(super) fn grant_position(
        &self,
        attempt: &RelayAttemptKey,
        retention: RelayChannelRetention,
    ) -> RelayGrantPosition {
        let mut state = self.state.lock();
        if state.channel_busy(attempt) {
            return RelayGrantPosition::Busy;
        }
        state.retire_resolved_predecessor(attempt);
        if state.can_follow(attempt, retention) {
            RelayGrantPosition::Next
        } else if state.never_opened(attempt, retention) {
            RelayGrantPosition::Unopened
        } else {
            RelayGrantPosition::OutOfOrder
        }
    }

    pub(super) fn has_admission(&self, key: &RelayAdmissionKey) -> bool {
        self.state.lock().admissions.contains_key(key)
    }

    pub(super) fn has_grant(&self, grant_id: u64) -> bool {
        self.state.lock().grants.contains_key(&grant_id)
    }

    /// Read each retained attempt once per due timer or new registration. Finished RPCs update
    /// their own next report directly; they do not cause another full peer scan.
    pub(super) fn due_progress(&self, now: Instant) -> (RelayProgressReports, Option<Instant>) {
        let state = self.state.lock();
        let mut due = BTreeMap::new();
        let mut next: Option<Instant> = None;
        for record in state.attempts.values() {
            let (report, deadline) = record.take_progress_report(now);
            if let Some(registration) = report {
                due.insert(registration, StdArc::downgrade(record));
            }
            if let Some(deadline) = deadline {
                next = Some(match next {
                    Some(next) => next.min(deadline),
                    None => deadline,
                });
            }
        }
        (due, next)
    }

    /// Take `grant` in under `grant_id`, or say why the owner issues none.
    ///
    /// The sender's run can end while its grant waits for room. The owner then keeps nothing of
    /// that run, a verdict on an earlier exchange of the same delivery included, so it answers that
    /// it can tell nothing of the delivery rather than that it cancelled it.
    pub(super) fn register(&self, grant_id: u64, mut grant: RelayGrant) -> RelayGrantRegistration {
        let mut state = self.state.lock();
        let record = &grant.admission;
        if !state.accepts_epoch(record.attempt.channel.sender_epoch) {
            record.cancel();
            return RelayGrantRegistration::Retired(RelayGrantDisposition::Retired);
        }
        if let Some(existing) = state.attempts.get(&record.attempt) {
            return RelayGrantRegistration::Existing(existing.clone());
        }
        if let Some(status) = state.retired_status(&record.attempt, record.retention()) {
            return RelayGrantRegistration::Retired(status.into());
        }
        state.retire_resolved_predecessor(&record.attempt);
        if !state.can_follow(&record.attempt, record.retention()) {
            return RelayGrantRegistration::InvalidSequence;
        }
        if state.active_channels.contains_key(&record.attempt.channel) {
            return RelayGrantRegistration::ChannelBusy;
        }
        if state.admissions.contains_key(&record.admission_key) {
            return RelayGrantRegistration::AdmissionBusy;
        }
        if state.grants.contains_key(&grant_id) || state.attempts.len() >= self.capacity {
            return RelayGrantRegistration::ChannelBusy;
        }
        let shortens_sweep = state.shortens_sweep(record.retention());
        // A channel whose watermark this owner keeps records the attempt's outcome in that
        // watermark, which already holds its charge, and keeps it until the attempt retires. The
        // charge the grant reserved for a watermark therefore joins the grant's own memory, which
        // returns with it.
        if state.watermarks.get(&record.attempt.channel).is_some()
            && let Some(note) = record.take_note()
        {
            grant.reservation = grant.reservation.merge(note).verified(
                "a grant's watermark charge was split from the grant's own arriving charge",
            );
        }
        state
            .active_channels
            .insert(record.attempt.channel.clone(), record.attempt.sequence);
        state
            .admissions
            .insert(record.admission_key.clone(), StdArc::clone(record));
        state
            .attempts
            .insert(record.attempt.clone(), StdArc::clone(record));
        state.grants.insert(grant_id, grant);
        RelayGrantRegistration::Registered { shortens_sweep }
    }

    pub(super) fn claim_grant(
        &self,
        grant_id: u64,
        sender_epoch: u64,
        receiver_epoch: u64,
        now: Instant,
    ) -> Option<RelayGrant> {
        let mut state = self.state.lock();
        if !state.accepts_epoch(sender_epoch) {
            return None;
        }
        let grant = state.grants.get(&grant_id)?;
        if grant.admission.attempt.channel.sender_epoch != sender_epoch
            || grant.admission.attempt.channel.receiver_epoch != receiver_epoch
            || now >= grant.expires_at
        {
            return None;
        }
        state.grants.remove(&grant_id)
    }

    pub(super) fn expire_grant(&self, grant_id: u64, now: Instant) {
        let mut state = self.state.lock();
        let Some(grant) = state.grants.get(&grant_id) else {
            return;
        };
        if now < grant.expires_at {
            return;
        }
        let grant = state
            .grants
            .remove(&grant_id)
            .verified("the grant was found under this owner's guard");
        let status = grant.admission.cancel();
        state.retire(&grant.admission, status);
    }

    /// Answer a status or cancellation request for `attempt`, whose delivery captured `retention`.
    ///
    /// A request about a continuation of a channel this run never opened is answered for good,
    /// without recording anything: this run holds nothing of that delivery and can never grant it.
    /// An earlier run of this node may have admitted it, so it is answered indeterminate rather than
    /// cancelled.
    pub(super) fn control(
        &self,
        attempt: &RelayAttemptKey,
        retention: RelayChannelRetention,
        control: RelayControl,
    ) -> RelayControlAnswer {
        let mut state = self.state.lock();
        if !state.accepts_epoch(attempt.channel.sender_epoch) {
            return RelayControlAnswer::status(RelayAdmissionStatus::Indeterminate);
        }
        let fence = match control {
            RelayControl::Status => None,
            RelayControl::Cancel { fence } => Some(fence),
        };
        if let Some(record) = state.attempts.get(attempt).cloned() {
            let status = match fence {
                Some(_) => {
                    let grant = record.reserved_grant_id();
                    let status = record.cancel();
                    if let Some(grant) = grant {
                        state.grants.remove(&grant);
                    }
                    status
                }
                None => record.status(),
            };
            return RelayControlAnswer {
                status,
                record: Some(record),
                shortens_sweep: false,
            };
        }
        if let Some(status) = state.retired_status(attempt, retention) {
            return RelayControlAnswer::status(status);
        }
        if state.never_opened(attempt, retention) {
            return RelayControlAnswer::status(RelayAdmissionStatus::Indeterminate);
        }
        let Some(fence) = fence else {
            return RelayControlAnswer::status(RelayAdmissionStatus::Unknown);
        };
        state.retire_resolved_predecessor(attempt);
        if state.active_channels.contains_key(&attempt.channel)
            || !state.can_follow(attempt, retention)
        {
            return RelayControlAnswer::status(RelayAdmissionStatus::Unknown);
        }
        // Fencing the position records a watermark there, so a delayed grant for it is refused.
        // Without room for that watermark's charge the fence is not recorded yet.
        let Some(note) = fence else {
            return RelayControlAnswer::status(RelayAdmissionStatus::Unknown);
        };
        let shortens_sweep = state.shortens_sweep(retention);
        state.record_watermark(
            attempt,
            RelayAdmissionStatus::Cancelled,
            retention,
            Some(note),
        );
        RelayControlAnswer {
            status: RelayAdmissionStatus::Cancelled,
            record: None,
            shortens_sweep,
        }
    }

    pub(super) fn retire(
        &self,
        record: &StdArc<RelayAdmissionRecord>,
        status: RelayAdmissionStatus,
    ) {
        self.state.lock().retire(record, status);
    }

    pub(super) fn completed_admission(
        &self,
        key: &RelayAdmissionKey,
        outcome: &RemoteAckOutcome,
    ) -> Option<StdArc<RelayAdmissionRecord>> {
        let state = self.state.lock();
        let record = state.admissions.get(key)?.clone();
        record.report_progress();
        match outcome {
            RemoteAckOutcome::NoAck(reason) => record.reject(reason.clone()),
            RemoteAckOutcome::Stopped => record.reject("domain stopped".to_string()),
            RemoteAckOutcome::Ack => record.mark_admitted(),
            RemoteAckOutcome::Alive
            | RemoteAckOutcome::Progress { .. }
            | RemoteAckOutcome::DeliveryAlive => return None,
        }
        Some(record)
    }

    /// Forget what this peer's owner retains whose own retention has passed by `now`, and end an
    /// owner still awaiting membership once `committed`, the retention the committed parameters
    /// give, has passed since it was created. Returns the shortest retention among what the owner
    /// still retains, which the sweep must honour, or `None` when it retains nothing.
    pub(super) fn sweep(
        &self,
        now: Instant,
        committed: RelayChannelRetention,
    ) -> Option<RelayChannelRetention> {
        let mut state = self.state.lock();
        if matches!(state.run, RelayPeerRun::AwaitingMembership { .. })
            && now
                .checked_duration_since(self.created_at)
                .assured("the peer sweep follows owner creation")
                >= committed.duration()
        {
            state.run = RelayPeerRun::Ended;
            self.closed.cancel();
            state.end_inbound();
            state.outbound_attempts.clear();
            state.outbound_admissions.clear();
        }
        let protocol = &mut *state;
        let attempts = &protocol.attempts;
        protocol.watermarks.expire(now, |channel| {
            RelayPeerProtocol::holds_attempt(attempts, channel)
        });
        // Terminal outcomes whose replies were lost remain available throughout reconciliation: an
        // attempt is kept for its own delivery's retention after its last progress. The sweep's
        // instant was read before it took this state, so an attempt, inbound or outbound, that
        // recorded progress since is not idle.
        let mut expired = Vec::new();
        for record in state.attempts.values() {
            let Some(idle) = now.checked_duration_since(record.last_progress()) else {
                continue;
            };
            if idle >= record.retention().duration() {
                expired.push(StdArc::clone(record));
            }
        }
        for record in expired {
            let status = record.cancel();
            state.retire(&record, status);
        }
        let mut expired_outbound = Vec::new();
        for (key, attempt) in &state.outbound_attempts {
            let Some(idle) = now.checked_duration_since(attempt.last_progress) else {
                continue;
            };
            if idle >= attempt.retention.duration() {
                expired_outbound.push(key.clone());
            }
        }
        for key in expired_outbound {
            state.retire_outbound(&key);
        }
        let shortest = state.shortest_retention();
        state.sweep_basis = shortest;
        shortest
    }

    /// Register the outbound attempt `key` of a delivery whose sender captured `timing`. Returns
    /// whether its retention is shorter than any the owner retained at the last sweep, so the sweep
    /// must pass sooner.
    pub(super) fn register_outbound(
        &self,
        key: &OutboundRelayKey,
        epoch: u64,
        admission: &RelayAdmissionKey,
        timing: nervix_models::RemoteAckTiming,
    ) -> Result<bool, Report<TransportError>> {
        let mut state = self.state.lock();
        if !state.accepts_epoch(epoch) {
            return Err(Report::new(TransportError::RelayIndeterminate));
        }
        if let Some(registered) = state.outbound_attempts.get(key) {
            if registered.receiver_epoch != epoch {
                state.retire_outbound(key);
                return Err(Report::new(TransportError::RelayIndeterminate));
            }
        } else if state.outbound_attempts.len() >= self.outbound_capacity() {
            return Err(Report::new(TransportError::PoolExhausted));
        }
        if !state.outbound_admissions.contains_key(admission)
            && state.outbound_admissions.len() >= self.outbound_capacity()
        {
            return Err(Report::new(TransportError::PoolExhausted));
        }
        if let Some(registered) = state.outbound_admissions.get(admission)
            && registered != key
        {
            return Err(Report::new(TransportError::RelayGrant(
                "relay admission acknowledgement names another delivery".to_string(),
            )));
        }
        let retention = RelayChannelRetention::captured_by(timing);
        let shortens_sweep = state.shortens_sweep(retention);
        state.outbound_attempts.insert(
            key.clone(),
            OutboundRelayAttempt {
                receiver_epoch: epoch,
                last_progress: Instant::now(),
                retention,
            },
        );
        state
            .outbound_admissions
            .insert(admission.clone(), key.clone());
        Ok(shortens_sweep)
    }

    fn outbound_capacity(&self) -> usize {
        self.capacity
            .checked_mul(2)
            .assured("one outgoing delivery and its next admission fit the configured capacity")
    }

    pub(super) fn outbound_epoch(&self, key: &OutboundRelayKey) -> Option<u64> {
        let mut state = self.state.lock();
        let attempt = state.outbound_attempts.get_mut(key)?;
        attempt.last_progress = Instant::now();
        Some(attempt.receiver_epoch)
    }

    pub(super) fn retire_outbound(&self, key: &OutboundRelayKey) {
        self.state.lock().retire_outbound(key);
    }

    pub(super) fn retire_outbound_admission(&self, key: &RelayAdmissionKey) {
        let mut state = self.state.lock();
        if let Some(delivery) = state.outbound_admissions.remove(key) {
            state.outbound_attempts.remove(&delivery);
        }
    }

    pub(super) fn snapshot(&self) -> RelayOwnerSnapshot {
        let state = self.state.lock();
        let mut oldest = Duration::ZERO;
        for entry in state.attempts.values() {
            oldest = oldest.max(entry.reserved_at.elapsed());
        }
        RelayOwnerSnapshot {
            channels: state.active_channels.len(),
            attempts: state.attempts.len(),
            grants: state.grants.len(),
            watermarks: state.watermarks.len(),
            oldest,
        }
    }
}

pub(super) struct RelayOwnerSnapshot {
    pub(super) channels: usize,
    pub(super) attempts: usize,
    pub(super) grants: usize,
    pub(super) watermarks: usize,
    pub(super) oldest: Duration,
}

impl RelayPeerProtocol {
    fn activate(&mut self) {
        if let RelayPeerRun::AwaitingMembership {
            epoch,
            binding_sequence,
        } = self.run
        {
            self.run = RelayPeerRun::Bound {
                epoch,
                binding_sequence,
            };
        }
    }

    fn accepts_epoch(&self, epoch: u64) -> bool {
        matches!(self.run, RelayPeerRun::Bound { epoch: current, .. } if current == epoch)
    }

    fn end_inbound(&mut self) {
        for entry in self.attempts.values() {
            entry.cancel();
            entry.release_capacity();
        }
        self.grants.clear();
        self.attempts.clear();
        self.active_channels.clear();
        self.admissions.clear();
        self.watermarks.clear();
    }

    fn retired_status(
        &mut self,
        attempt: &RelayAttemptKey,
        retention: RelayChannelRetention,
    ) -> Option<RelayAdmissionStatus> {
        let Some(watermark) = self.watermarks.consult(&attempt.channel, Instant::now()) else {
            // A forgotten channel answers as an earlier position of a retained one would: its
            // outcome is no longer known here, and it is never admitted again.
            if self.forgotten(&attempt.channel, retention) {
                return Some(RelayAdmissionStatus::Retired);
            }
            return None;
        };
        if attempt.sequence < watermark.sequence {
            return Some(RelayAdmissionStatus::Retired);
        }
        if attempt.sequence == watermark.sequence {
            return Some(watermark.status.clone());
        }
        None
    }

    fn can_follow(&self, attempt: &RelayAttemptKey, retention: RelayChannelRetention) -> bool {
        let Some(watermark) = self.watermarks.get(&attempt.channel) else {
            return attempt.sequence == 0 && !self.forgotten(&attempt.channel, retention);
        };
        watermark.sequence.checked_add(1) == Some(attempt.sequence)
    }

    /// Whether `attempt` continues a channel this run never opened: the owner holds neither a
    /// watermark nor an attempt of the channel, and did not forget it for a delivery that captured
    /// `retention`. Only the channel's position zero opens it, so this run can never grant `attempt`.
    fn never_opened(&self, attempt: &RelayAttemptKey, retention: RelayChannelRetention) -> bool {
        attempt.sequence != 0
            && self.watermarks.get(&attempt.channel).is_none()
            && !self.watermarks.is_forgotten(&attempt.channel, retention)
            && !Self::holds_attempt(&self.attempts, &attempt.channel)
    }

    /// Whether `attempt`'s channel still has an unadmitted batch. A channel whose batch was
    /// admitted or cancelled is no longer busy, even while that batch's attempt is retained.
    fn channel_busy(&mut self, attempt: &RelayAttemptKey) -> bool {
        let Some(sequence) = self.active_channels.get(&attempt.channel).copied() else {
            return false;
        };
        let active = RelayAttemptKey {
            channel: attempt.channel.clone(),
            sequence,
        };
        if let Some(record) = self.attempts.get(&active)
            && record.is_unadmitted()
        {
            return true;
        }
        self.active_channels.remove(&attempt.channel);
        false
    }

    /// Retire the attempt `attempt`'s channel holds at the position before it, once that attempt's
    /// outcome is decided.
    ///
    /// The receiver retires an attempt when the delivery of its terminal outcome returns, but the
    /// sender continues the channel as soon as the outcome reaches it, so a grant or a cancellation
    /// for the next position can arrive first. A sender asks for a channel's next position only
    /// once it holds the outcome of the position before, so that request proves what the returned
    /// delivery would, and the channel's watermark keeps the outcome as it would then.
    fn retire_resolved_predecessor(&mut self, attempt: &RelayAttemptKey) {
        let Some(sequence) = attempt.sequence.checked_sub(1) else {
            return;
        };
        let predecessor = RelayAttemptKey {
            channel: attempt.channel.clone(),
            sequence,
        };
        let Some(record) = self.attempts.get(&predecessor) else {
            return;
        };
        if record.is_unadmitted() {
            return;
        }
        let record = StdArc::clone(record);
        let status = record.status();
        self.retire(&record, status);
    }

    /// Whether a request about a delivery on `channel` that captured `retention` names a channel
    /// this owner forgot, or one its sender opened before such a channel kept at least as long:
    /// the owner retains neither its watermark nor an attempt on it, and it lies at or below the
    /// retired-channel floor of a retention at least `retention`.
    fn forgotten(&self, channel: &RelayChannelKey, retention: RelayChannelRetention) -> bool {
        self.watermarks.is_forgotten(channel, retention)
            && !Self::holds_attempt(&self.attempts, channel)
    }

    /// Whether `attempts` holds an attempt on `channel`, at any position. A channel holds at most
    /// one attempt at a time.
    fn holds_attempt(
        attempts: &BTreeMap<RelayAttemptKey, StdArc<RelayAdmissionRecord>>,
        channel: &RelayChannelKey,
    ) -> bool {
        let first = RelayAttemptKey {
            channel: channel.clone(),
            sequence: 0,
        };
        let last = RelayAttemptKey {
            channel: channel.clone(),
            sequence: u64::MAX,
        };
        attempts.range(first..=last).next().is_some()
    }

    /// Record `status` at `attempt`'s position, kept for `retention`. `note` is the charge its
    /// watermark takes when the channel has none yet; a channel that kept its watermark while the
    /// attempt was outstanding needs none.
    fn record_watermark(
        &mut self,
        attempt: &RelayAttemptKey,
        status: RelayAdmissionStatus,
        retention: RelayChannelRetention,
        note: Option<Reservation>,
    ) {
        self.watermarks
            .record(attempt, status, retention, note, Instant::now());
    }

    /// Retire `record` if it is still this owner's attempt, recording its outcome as its channel's
    /// watermark for the retention its sender captured.
    fn retire(&mut self, record: &StdArc<RelayAdmissionRecord>, status: RelayAdmissionStatus) {
        let Some(current) = self.attempts.get(&record.attempt) else {
            return;
        };
        if !StdArc::ptr_eq(current, record) {
            return;
        }
        let note = record.take_note();
        self.record_watermark(&record.attempt, status, record.retention(), note);
        self.attempts.remove(&record.attempt);
        if self.active_channels.get(&record.attempt.channel) == Some(&record.attempt.sequence) {
            self.active_channels.remove(&record.attempt.channel);
        }
        if let Some(current) = self.admissions.get(&record.admission_key)
            && StdArc::ptr_eq(current, record)
        {
            self.admissions.remove(&record.admission_key);
        }
        record.release_capacity();
    }

    /// The shortest retention among the attempts, outbound correlations and watermarks this owner
    /// retains, or `None` when it retains nothing.
    fn shortest_retention(&self) -> Option<RelayChannelRetention> {
        let mut shortest = self.watermarks.shortest_retention();
        let attempts = self.attempts.values().map(|record| record.retention());
        let outbound = self
            .outbound_attempts
            .values()
            .map(|attempt| attempt.retention);
        for retention in attempts.chain(outbound) {
            if let Some(current) = shortest
                && current <= retention
            {
                continue;
            }
            shortest = Some(retention);
        }
        shortest
    }

    /// Whether an item kept for `retention` needs the sweep to pass sooner than the shortest
    /// retention this owner retained at its last sweep, which it then takes as its own.
    fn shortens_sweep(&mut self, retention: RelayChannelRetention) -> bool {
        if let Some(basis) = self.sweep_basis
            && basis <= retention
        {
            return false;
        }
        self.sweep_basis = Some(retention);
        true
    }

    fn retire_outbound(&mut self, key: &OutboundRelayKey) {
        self.outbound_attempts.remove(key);
        self.outbound_admissions
            .retain(|_, delivery| delivery != key);
    }
}

impl From<RelayAdmissionStatus> for RelayGrantDisposition {
    fn from(status: RelayAdmissionStatus) -> Self {
        match status {
            RelayAdmissionStatus::Admitted => Self::Admitted,
            RelayAdmissionStatus::Rejected(reason) => Self::Rejected(reason),
            RelayAdmissionStatus::BodyInterrupted => Self::BodyInterrupted,
            RelayAdmissionStatus::OwnedElsewhere => Self::OwnedElsewhere,
            RelayAdmissionStatus::Cancelled => Self::Cancelled,
            RelayAdmissionStatus::Reserved
            | RelayAdmissionStatus::BodyReceived
            | RelayAdmissionStatus::Retired
            | RelayAdmissionStatus::Unknown
            | RelayAdmissionStatus::Indeterminate => Self::Retired,
        }
    }
}

#[cfg(all(test, not(feature = "loom")))]
#[path = "relay_owner_tests.rs"]
mod tests;
