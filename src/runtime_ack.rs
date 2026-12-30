//! The acknowledgement tree one node keeps in memory while work is outstanding.
//!
//! Layer: data plane.
//!
//! - **Owns.** The root tracker per ingestor and per domain, the wait for the roots an ingestor's
//!   tracker counted at one moment, the sets a batch fans out into, the guard that holds a message
//!   waiting on materialized state, the one-word encoding of each root's ownership-handoff tracking,
//!   and the outcome each root resolves to.
//! - **Depends on.** The standard library, `triomphe`, the primitives' timer that bounds how long a
//!   waiter lets a root stay silent, and the holds that keep a message counted in its branch, which
//!   a set carries and never reads, and which a root takes for an answer that goes to another node.
//! - **Must not know.** What is being acknowledged. It counts outstanding work, and ack state is
//!   hot-path memory that is never persisted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{num::NonZeroU32, time::Duration};

use meticulous::OptionExt as _;
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
    blocking::Mutex,
    oneshot, watch,
};
use nervix_recovery::NoReceiver as _;
use serde::{Deserialize, Serialize};

use crate::{
    runtime::branch_work::{AwaitingBranches, BranchHold, BranchHolds, BranchWork, WorkOrigin},
    runtime_drain_count::DrainCount,
};

mod client_batch;
pub(crate) mod older_roots;

use client_batch::ClientRowAck;
pub(crate) use client_batch::{ClientBatchAcks, UnresolvedClientRow};
use older_roots::{JoinedRoots, OlderRootsWaits};

const ACK_SHARES_FIT_IN_MEMORY: &str =
    "every pending ACK share has an in-memory owner, so their count fits in usize";
const ACK_ACTIVE_SHARES_FIT_IN_ENCODING: &str = "every active ACK share has an in-memory owner, \
                                                 so their count stays below the word the handoff \
                                                 encoding reserves";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AckOutcome {
    Ack,
    NoAck(String),
    /// The domain generation ended on a node holding this record, so teardown cut the record
    /// rather than a failure while the domain ran.
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AckProgress {
    Alive,
    Complete(AckOutcome),
}

/// What a wait bounded by how long a root may stay silent observed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AckWaitOutcome {
    /// The root resolved while the wait watched it.
    Resolved(AckOutcome),
    /// The root reported no progress for `silence`, which ended the wait without resolving the
    /// root.
    TimedOut { silence: Duration },
}

#[derive(Debug)]
pub struct AckCompletion {
    receiver: oneshot::Receiver<AckResolution>,
    alive_rx: watch::Receiver<AckProgressStatus>,
    /// What a confirmed root left counted when it resolved, held until this completion drops.
    confirmation: Option<AckConfirmation>,
    /// Keeps an answer for another node counted in its branch, until this completion drops.
    answer: Option<BranchHold>,
}

/// What a root delivers to its completion once it resolves.
#[derive(Debug)]
struct AckResolution {
    outcome: AckOutcome,
    /// The tracker counts a confirmed root hands to its owner. A root released as it resolves
    /// hands none.
    confirmation: Option<AckConfirmation>,
    /// The answer, counted in the branch of the message it answers. A root whose answer stays on
    /// this node counts none.
    answer: Option<BranchHold>,
}

/// The branch of a message that came from another node, which waits for its answer there. The
/// branch counts the answer from the moment there is one.
#[derive(Debug)]
struct AnsweredBranch {
    branch: BranchWork,
    origin: WorkOrigin,
}

/// When the trackers of a resolved root stop counting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrackerRelease {
    /// As the root resolves.
    AtResolution,
    /// Once the completion that observed the resolution drops, so that the root's owner confirms
    /// the outcome outside the tree, such as a source whose transport answers an acknowledgement
    /// or a received row whose outcome the node that forwarded it takes, before drains and
    /// ownership handoffs stop waiting for the root.
    AfterConfirmation,
}

/// The tracker counts of a confirmed root that resolved while its owner had yet to confirm the
/// outcome. Drains and ownership handoffs keep waiting for the root, exactly as they did before
/// it resolved, until this drops.
#[derive(Debug)]
struct AckConfirmation {
    root: Arc<AckState>,
    /// Whether the root still held an active share, which ownership handoffs wait for, as it
    /// resolved. A root that resolved while all its pending shares were parked held none.
    ownership_handoff: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AckProgressStatus {
    sequence: u64,
    parked: bool,
}

#[derive(Debug, Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "acknowledgement root",
        bound = "take one terminal sender from the root; the guard never crosses await",
        reason = "all shares retain the exact root whose completion they resolve"
    )
)]
pub struct AckHandle {
    root: Arc<AckState>,
    /// The branches that passed the message on and wait for this share's answer. They count it
    /// for as long as the share exists.
    awaited_by: Option<AwaitingBranches>,
}

/// The acknowledgement shares of one message, or of several that one answer resolves.
///
/// While the message is outside a batch, the set also keeps it counted in its branch. A batch
/// counts its rows together, so a row's set in a batch keeps no count of its own.
///
/// Every row of every batch has a set, and each consumer of a batch gets a copy of all of them. So
/// a set takes three words, one look tells what it holds, and a row in a batch whose source waits
/// for at most one answer needs nothing on the heap.
#[derive(Debug, Clone, Default)]
pub struct AckSet(AckSetParts);

/// The shares of a set and the branches that count its message, by which of them there are.
#[derive(Debug, Clone, Default)]
enum AckSetParts {
    #[default]
    Neither,
    /// One share, and no branch counts the message through this set.
    Share(AckHandle),
    /// One client row share, and no branch counts or awaits the row through this set.
    ClientRow(ClientRowAck),
    /// The message is counted, and nobody waits for its answer.
    Work(BranchHolds),
    /// A mix of shares, client rows, awaited client-row branches, or branch holds.
    Both(Box<SharesAndWork>),
}

#[derive(Debug, Clone)]
struct SharesAndWork {
    roots: Vec<AckHandle>,
    rows: Vec<ClientRowAck>,
    /// Branches waiting for the answer of `rows` when a client row leaves a branch on an attached
    /// path.
    rows_awaited_by: Vec<AwaitingBranches>,
    work: BranchHolds,
}

#[derive(Debug, Default)]
pub struct AckRootTracker {
    outstanding: DrainCount,
    ownership_handoff_outstanding: DrainCount,
    /// The confirmed roots among `outstanding` that resolved and wait for their owner to confirm
    /// the outcome outside the tree.
    confirmations: AckConfirmations,
    /// Where a wait for the roots counted at one moment registers. The tasks of the ingestor that
    /// begins the roots keep a reference of their own beside this tracker's.
    older_roots: Arc<OlderRootsWaits>,
    /// Every row that the domain's graph ever started itself, which only rises.
    new_rows: AtomicU64,
    /// The shares of the domain's roots that are parked now, each in an [`AckRequiredWait`].
    parked_shares: AtomicUsize,
}

/// Where one root counts from its beginning until it is released.
///
/// Every record begins a root, so a root holds its trackers in place, with no allocation for them.
#[derive(Debug)]
pub(crate) enum RootCounts {
    /// Nothing but the root's completion waits for it.
    Untracked,
    /// A root that begins inside the graph.
    Domain(Arc<AckRootTracker>),
    /// The root of a record an ingestor read.
    Ingestor {
        domain: Arc<AckRootTracker>,
        ingestor: Arc<AckRootTracker>,
    },
    /// The root of a record an ingestor read while a wait for its older roots was open. That wait
    /// counts the root on the ingestor's tracker.
    Joined {
        domain: Arc<AckRootTracker>,
        ingestor: Arc<JoinedRoots>,
    },
}

/// How many confirmed roots of one tracker resolved, and how many of those their owner confirmed.
///
/// Both totals only rise, so a reading tells more than how many confirmations are under way: two
/// readings that count the same resolutions had no root resolve between them.
#[derive(Debug, Default)]
struct AckConfirmations {
    resolved: AtomicU64,
    /// A stopping domain and a saving node register with it to wake as a confirmation ends.
    confirmed: DrainCount,
}

/// What one reading of a tracker's confirmed roots found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AckConfirmationReading {
    /// The roots that resolved and whose owner had yet to confirm the outcome.
    pub(crate) confirming: u64,
    /// Every root that ever resolved under the tracker and waited for its owner.
    pub(crate) resolved: u64,
}

/// Parks the acknowledgement shares of some sets for as long as it lives.
///
/// A parked share stays pending, while a drain or an ownership handoff stops waiting for it. A
/// share parks while it waits on what only further input can supply: a `REQUIRED WAIT`
/// dependency, or a window that retains its row until the window fills. Dropping the guard makes
/// the shares active again, so a holder unparks a share before it acknowledges it.
#[derive(Debug)]
pub(crate) struct AckParkGuard {
    parked: AckSet,
}

/// The wait of one message on `REQUIRED WAIT`, for a state that only another record brings.
///
/// It parks the message's shares for as long as it lives, and shows the domain that they are
/// parked, for [`AckRootTracker::holds_parked_share`].
#[derive(Debug)]
pub(crate) struct AckRequiredWait {
    parked: AckParkGuard,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckShareResolution {
    AlreadyComplete,
    Pending,
    Complete,
}

/// What one root's ownership-handoff tracking holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckHandoffState {
    /// The root still tracks shares. No active share means every share it still holds is parked,
    /// on `REQUIRED WAIT` or in a window that retains its row, which an ownership handoff does not
    /// wait for.
    Tracking { active_shares: usize },
    /// The root resolved, so nothing it tracked is outstanding and nothing may make it active
    /// again.
    Complete,
}

/// What publishing active shares did to one root's tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckHandoffPublication {
    /// The shares made an idle root active, so an ownership handoff waits for it once more.
    Activated,
    /// The shares joined a root an ownership handoff already waits for.
    Joined,
    /// The root resolved before the shares were published, so it tracks none of them.
    AlreadyComplete,
}

/// What removing one active share did to one root's tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckHandoffRemoval {
    /// The share left and active shares remain.
    Removed,
    /// The last active share left, so an ownership handoff no longer waits for this root.
    WentIdle,
    /// The root resolved, so it holds no share to remove.
    AlreadyComplete,
    /// The root tracks no active share, so the caller owned none to remove.
    NoActiveShare,
}

/// The [`AckHandoffState`] of one root, in one word.
///
/// An attachment, a wait release, and a completion race one another, so each transition is one
/// atomic operation on this word rather than a flag beside a count or a lock around both. The
/// encoding reserves the word's top value for [`AckHandoffState::Complete`] and holds the active
/// share count below it, and the reserved value never leaves this type.
#[derive(Debug)]
struct AckHandoffTracking(AtomicUsize);

#[derive(Debug)]
struct AckState {
    /// Zero records success. `REJECTED_ROOT` records a negative acknowledgement. Attaching a
    /// share reserves it here before publishing it as active below.
    pending: AtomicUsize,
    /// The pending shares that are not parked. Completing the root closes this tracking, so a
    /// racing unpark or attachment cannot reactivate it.
    ///
    /// Only a handle that owns a share removes one from this tracking. An acknowledgement resolves
    /// its share in `pending` before it removes the share here, and a share parks only while
    /// `pending` is above zero. A handle whose attachment reserved nothing finds `pending` at zero
    /// on both paths, so it cannot remove an active share that another handle still owns before
    /// the terminal transition closes this tracking.
    ///
    /// The root trackers count roots rather than shares. Publishing onto an idle root therefore
    /// reserves one tracker count before publishing the active share count, and removing the last
    /// active share publishes the idle count before releasing the tracker count. The tracker may
    /// briefly overcount either transition, but it never lets an ownership handoff miss active
    /// work.
    handoff: AckHandoffTracking,
    alive_counter: AtomicU64,
    alive_tx: watch::Sender<AckProgressStatus>,
    sender: Mutex<Option<oneshot::Sender<AckResolution>>>,
    counts: RootCounts,
    release: TrackerRelease,
    /// The branch that counts this root's answer. `None` when the answer stays on this node.
    answered: Option<AnsweredBranch>,
}

struct OwnershipHandoffTrackerReservation<'a> {
    handle: &'a AckHandle,
    release_on_drop: bool,
}

impl AckHandoffState {
    /// Whether an ownership handoff must still wait for this root.
    fn holds_active_shares(self) -> bool {
        match self {
            Self::Tracking { active_shares } => active_shares != 0,
            Self::Complete => false,
        }
    }
}

impl AckHandoffRemoval {
    /// Whether this removal took the caller's share off the active count.
    fn removed_share(self) -> bool {
        match self {
            Self::Removed | Self::WentIdle => true,
            Self::AlreadyComplete | Self::NoActiveShare => false,
        }
    }
}

impl AckHandoffTracking {
    /// The word this encoding reserves for [`AckHandoffState::Complete`].
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the packed acknowledgement handoff word reserves its maximum value for \
                      terminal state"
        )
    )]
    const COMPLETE: usize = usize::MAX;
    /// The greatest active-share count this encoding holds, directly below the reserved word.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "active acknowledgement shares occupy only values below the terminal handoff \
                      sentinel"
        )
    )]
    const MAX_ACTIVE_SHARES: usize = Self::COMPLETE - 1;

    fn tracking(active_shares: usize) -> Self {
        Self(AtomicUsize::new(Self::encode(AckHandoffState::Tracking {
            active_shares,
        })))
    }

    fn state(&self) -> AckHandoffState {
        Self::decode(self.0.load(Ordering::Acquire))
    }

    /// Publishes the `shares` the caller owns as active shares of a root that has not resolved.
    fn publish_shares(&self, shares: usize) -> AckHandoffPublication {
        debug_assert_ne!(
            shares, 0,
            "a caller publishes only shares it owns, and owning none publishes nothing"
        );
        let mut word = self.0.load(Ordering::Acquire);
        loop {
            let AckHandoffState::Tracking { active_shares } = Self::decode(word) else {
                return AckHandoffPublication::AlreadyComplete;
            };
            let published = Self::total_active_shares(active_shares, shares)
                .assured(ACK_ACTIVE_SHARES_FIT_IN_ENCODING);
            let next = Self::encode(AckHandoffState::Tracking {
                active_shares: published,
            });
            match self
                .0
                .compare_exchange_weak(word, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) if active_shares == 0 => return AckHandoffPublication::Activated,
                Ok(_) => return AckHandoffPublication::Joined,
                Err(observed) => word = observed,
            }
        }
    }

    /// Removes the one active share the caller owns.
    fn remove_share(&self) -> AckHandoffRemoval {
        let mut word = self.0.load(Ordering::Acquire);
        loop {
            let AckHandoffState::Tracking { active_shares } = Self::decode(word) else {
                return AckHandoffRemoval::AlreadyComplete;
            };
            let Some(remaining) = active_shares.checked_sub(1) else {
                debug_assert_ne!(
                    active_shares, 0,
                    "a handle removes an active ACK share only while it owns one"
                );
                return AckHandoffRemoval::NoActiveShare;
            };
            let next = Self::encode(AckHandoffState::Tracking {
                active_shares: remaining,
            });
            match self
                .0
                .compare_exchange_weak(word, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) if remaining == 0 => return AckHandoffRemoval::WentIdle,
                Ok(_) => return AckHandoffRemoval::Removed,
                Err(observed) => word = observed,
            }
        }
    }

    /// Closes tracking for good and reports the state that closing replaced.
    fn complete(&self) -> AckHandoffState {
        Self::decode(
            self.0
                .swap(Self::encode(AckHandoffState::Complete), Ordering::AcqRel),
        )
    }

    /// The total of `active_shares` and `published`, or `None` when that total would not stay
    /// below the reserved word.
    fn total_active_shares(active_shares: usize, published: usize) -> Option<usize> {
        let total = active_shares.checked_add(published)?;
        if total > Self::MAX_ACTIVE_SHARES {
            return None;
        }
        Some(total)
    }

    fn decode(word: usize) -> AckHandoffState {
        if word == Self::COMPLETE {
            return AckHandoffState::Complete;
        }
        AckHandoffState::Tracking {
            active_shares: word,
        }
    }

    fn encode(state: AckHandoffState) -> usize {
        match state {
            AckHandoffState::Tracking { active_shares } => {
                debug_assert!(
                    active_shares <= Self::MAX_ACTIVE_SHARES,
                    "an active ACK share count stays below the word the encoding reserves"
                );
                active_shares
            }
            AckHandoffState::Complete => Self::COMPLETE,
        }
    }
}

// The reserved word sits above every active-share count the encoding admits, so a count reaching
// it would read back as a completed root.
const _: () = assert!(AckHandoffTracking::MAX_ACTIVE_SHARES < AckHandoffTracking::COMPLETE);

impl AckConfirmations {
    /// Counts a root that resolves, before its owner can observe the resolution.
    fn resolve(&self) {
        self.resolved.fetch_add(1, Ordering::Release);
    }

    /// Counts the end of one confirmation, which releases the resolution before it to the reader
    /// that counts this end.
    fn confirm(&self) {
        self.confirmed.hand_on(Ordering::Release);
    }

    /// Reads both totals, the confirmed one first. A root confirmed after that read still counts
    /// as confirming, and the resolution of one confirmed before it shows in the read that follows.
    fn read(&self) -> AckConfirmationReading {
        let confirmed = self.confirmed.load_sequence(Ordering::Acquire);
        let resolved = self.resolved.load(Ordering::Acquire);
        let confirming = resolved.checked_sub(confirmed).verified(
            "a root resolves before its owner confirms it, and the confirmed total is read first, \
             so the resolved total read after it covers every root it counts",
        );
        AckConfirmationReading {
            confirming,
            resolved,
        }
    }
}

impl AckRootTracker {
    /// The roots this tracker still waits for, read by read-modify-write.
    ///
    /// A drain reads this after its side stopped new roots from being admitted, for example by
    /// publishing a quiesce, and an admission tracks its root before it reads whether it may
    /// proceed. A read-modify-write reads the newest count, and read-modify-writes of one count are
    /// totally ordered: a root tracked before this read is counted, and a root tracked after it
    /// acquires the read and observes what the drain's side published before it, so its admission
    /// is refused. A plain load could miss both: it may return a count from before an increment
    /// that preceded it, while that admission's read returns the intake still open.
    pub fn outstanding(&self) -> usize {
        self.outstanding.read()
    }

    /// The roots an ownership handoff still waits for, read by read-modify-write for the reason
    /// [`Self::outstanding`] gives.
    pub fn outstanding_for_ownership_handoff(&self) -> usize {
        self.ownership_handoff_outstanding.read()
    }

    pub(crate) fn drain_count(&self, keeps_parked_work: bool) -> &DrainCount {
        if keeps_parked_work {
            &self.ownership_handoff_outstanding
        } else {
            &self.outstanding
        }
    }

    /// The confirmed roots that resolved and whose owner is still confirming the outcome, and how
    /// many ever resolved.
    ///
    /// A root counts as confirming from the moment it resolves, before its owner observes the
    /// resolution, until the owner drops its completion. Whatever holds a root's last share counts
    /// it as work until it answered it, and lets go of that count by read-modify-write, so a
    /// reader that found that holder at rest before this reading finds the resolution in it.
    pub(crate) fn confirmations(&self) -> AckConfirmationReading {
        self.confirmations.read()
    }

    /// The count that rises as a confirmation ends, which whoever waits for the confirmations
    /// registers with.
    pub(crate) fn confirmed_count(&self) -> &DrainCount {
        &self.confirmations.confirmed
    }

    /// Every row that the domain's graph ever started itself, each with a root of its own. It only
    /// rises, so two readings that agree had no such row start between them, although its root may
    /// have resolved again.
    ///
    /// A row counts here once its root has begun. A reader takes this count before it takes the roots
    /// with [`Self::outstanding`]: a row whose root begins after that reading of the roots acquires
    /// it, so the row counts later than this. The count itself orders nothing. Whoever reads it to
    /// learn what a graph node started finds that node at rest first, which acquires what it did.
    pub(crate) fn new_rows(&self) -> u64 {
        self.new_rows.load(Ordering::Relaxed)
    }

    /// Whether a share of a root that counts in this domain is parked: some record waits on
    /// `REQUIRED WAIT` for a state that only another record brings.
    ///
    /// The count orders nothing itself. Whoever begins an [`AckRequiredWait`] lets go of the work it
    /// counted the record as only afterwards, so a reader that acquired the end of that work finds
    /// the share. The record's outcome can be known before its wait ends, when another share failed
    /// the root.
    pub(crate) fn holds_parked_share(&self) -> bool {
        self.parked_shares.load(Ordering::Relaxed) != 0
    }

    /// Where a wait for the roots this tracker counts registers, for the tasks that begin them.
    pub(crate) fn older_roots(&self) -> Arc<OlderRootsWaits> {
        self.older_roots.clone()
    }

    /// Counts a root that begins, with its own share active.
    fn begin(&self) {
        self.outstanding.add(1);
        self.ownership_handoff_outstanding.add(1);
    }

    /// Counts a root whose shares were all parked and that holds an active one again.
    fn activate(&self) {
        self.ownership_handoff_outstanding.add(1);
    }

    /// Stops counting a root that holds no active share any more.
    fn idle(&self) {
        self.release_from(&self.ownership_handoff_outstanding);
    }

    /// Stops counting a root that finished.
    fn finish(&self) {
        self.release_from(&self.outstanding);
    }

    /// Counts a share that parked.
    fn count_parked_share(&self) {
        self.parked_shares.fetch_add(1, Ordering::Relaxed);
    }

    /// Stops counting a parked share that is about to become active again.
    fn uncount_parked_share(&self) {
        self.parked_shares.fetch_sub(1, Ordering::Relaxed);
    }

    /// Counts a root that resolved and waits for its owner to confirm the outcome.
    fn begin_confirming(&self) {
        self.confirmations.resolve();
    }

    fn end_confirming(&self) {
        self.confirmations.confirm();
    }

    /// Takes one root off `count`, one of this tracker's, and wakes the drains that observe it and
    /// the wait for older roots.
    fn release_from(&self, count: &DrainCount) {
        if count.subtract_unannounced(1) {
            count.announce();
            self.older_roots.wake();
        }
    }
}

impl RootCounts {
    /// Where a root that begins now in an ingestor counts: on `domain`, and on `ingestor`, through
    /// the wait for the ingestor's older roots while one is open in `waits`, where those waits
    /// register.
    pub(crate) fn of_ingestor(
        domain: &Arc<AckRootTracker>,
        ingestor: &Arc<AckRootTracker>,
        waits: &OlderRootsWaits,
    ) -> Self {
        let domain = domain.clone();
        match waits.joining() {
            None => Self::Ingestor {
                domain,
                ingestor: ingestor.clone(),
            },
            Some(ingestor) => Self::Joined { domain, ingestor },
        }
    }

    fn is_tracked(&self) -> bool {
        !matches!(self, Self::Untracked)
    }

    /// The tracker of the domain the root counts in.
    fn domain(&self) -> Option<&AckRootTracker> {
        match self {
            Self::Untracked => None,
            Self::Domain(domain) | Self::Ingestor { domain, .. } | Self::Joined { domain, .. } => {
                Some(domain)
            }
        }
    }

    /// Counts the root as it begins, with its own share active.
    fn begin(&self) {
        self.count(AckRootTracker::begin, JoinedRoots::begin);
    }

    /// Counts the root among those an ownership handoff waits for.
    fn activate(&self) {
        self.count(AckRootTracker::activate, JoinedRoots::activate);
    }

    /// Takes the root from those an ownership handoff waits for.
    fn idle(&self) {
        self.count(AckRootTracker::idle, JoinedRoots::idle);
    }

    /// Stops counting the root as outstanding.
    fn finish(&self) {
        self.count(AckRootTracker::finish, JoinedRoots::finish);
    }

    fn begin_confirming(&self) {
        self.count(
            AckRootTracker::begin_confirming,
            JoinedRoots::begin_confirming,
        );
    }

    fn end_confirming(&self) {
        self.count(AckRootTracker::end_confirming, JoinedRoots::end_confirming);
    }

    /// Counts one step of the root everywhere it counts: `directly` on a tracker that holds it by
    /// itself, and `joined` where a wait for older roots counts it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "runs the one step of the two counters that its caller in \
                                   this type names; those local bodies remain checked")
    )]
    fn count(&self, directly: impl Fn(&AckRootTracker), joined: impl Fn(&JoinedRoots)) {
        match self {
            Self::Untracked => {}
            Self::Domain(domain) => directly(domain),
            Self::Ingestor { domain, ingestor } => {
                directly(domain);
                directly(ingestor);
            }
            Self::Joined { domain, ingestor } => {
                directly(domain);
                joined(ingestor);
            }
        }
    }
}

impl AckCompletion {
    pub(crate) fn remote_progress(&self) -> (u64, bool) {
        let status = *self.alive_rx.borrow();
        (status.sequence, status.parked)
    }

    pub async fn wait_for_progress(&mut self) -> AckProgress {
        nervix_primitives::select! {
            biased;
            result = &mut self.receiver => AckProgress::Complete(self.resolved(result)),
            changed = self.alive_rx.changed() => {
                match changed {
                    Ok(()) => AckProgress::Alive,
                    Err(_) => {
                        let result = (&mut self.receiver).await;
                        AckProgress::Complete(self.resolved(result))
                    }
                }
            }
        }
    }

    /// The outcome a root's resolution delivered. What a confirmed root left counted, and an answer
    /// for another node, stay with this completion until it drops.
    fn resolved(&mut self, result: Result<AckResolution, oneshot::error::RecvError>) -> AckOutcome {
        match result {
            Ok(resolution) => {
                self.confirmation = resolution.confirmation;
                self.answer = resolution.answer;
                resolution.outcome
            }
            Err(_) => AckOutcome::NoAck("ack completion sender dropped".to_string()),
        }
    }

    pub async fn wait(mut self) -> AckOutcome {
        loop {
            if let AckProgress::Complete(outcome) = self.wait_for_progress().await {
                return outcome;
            }
        }
    }

    /// Waits for the root's terminal outcome for as long as the root keeps reporting progress.
    ///
    /// Every progress report restarts `silence`, so this bounds how long the root may stay silent
    /// rather than how long it may take. A root silent for longer ends the wait as
    /// [`AckWaitOutcome::TimedOut`] with that bound, without resolving the root itself.
    pub async fn wait_while_alive(&mut self, silence: Duration) -> AckWaitOutcome {
        loop {
            nervix_primitives::task::consume_budget().await;
            let progress = nervix_primitives::declare_timer!(
                silence,
                "Silence bound on an acknowledgement root",
                nervix_primitives::time::timeout(silence, self.wait_for_progress())
            )
            .await;
            match progress {
                Ok(AckProgress::Alive) => {}
                Ok(AckProgress::Complete(outcome)) => return AckWaitOutcome::Resolved(outcome),
                Err(_) => return AckWaitOutcome::TimedOut { silence },
            }
        }
    }
}

impl AckHandle {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the root share count reserves its maximum value for terminal rejection"
        )
    )]
    const REJECTED_ROOT: usize = usize::MAX;

    fn pending(word: usize) -> bool {
        word != 0 && word != Self::REJECTED_ROOT
    }

    /// Whether this root belongs to a confirmed-acknowledgement source
    /// (`TrackerRelease::AfterConfirmation`, such as a `MODE ACK` broker connector) whose source
    /// task already dropped its completion on shutdown and will redeliver the record.
    pub(crate) fn is_abandoned(&self) -> bool {
        self.root.release == TrackerRelease::AfterConfirmation && self.root.alive_tx.is_closed()
    }

    pub fn root() -> (Self, AckCompletion) {
        Self::new_root(RootCounts::Untracked, TrackerRelease::AtResolution, None)
    }

    fn tracked_root(tracker: Arc<AckRootTracker>) -> (Self, AckCompletion) {
        Self::tracked_on(
            RootCounts::Domain(tracker),
            TrackerRelease::AtResolution,
            None,
        )
    }

    fn tracked_on(
        counts: RootCounts,
        release: TrackerRelease,
        answered: Option<AnsweredBranch>,
    ) -> (Self, AckCompletion) {
        counts.begin();
        Self::new_root(counts, release, answered)
    }

    fn new_root(
        counts: RootCounts,
        release: TrackerRelease,
        answered: Option<AnsweredBranch>,
    ) -> (Self, AckCompletion) {
        let (sender, receiver) = oneshot::channel();
        let (alive_tx, alive_rx) = watch::channel(AckProgressStatus {
            sequence: 0,
            parked: false,
        });
        // A tracked root starts with its own share active. An untracked root tracks no handoff
        // share at all, so it starts idle and stays idle.
        let active_shares = usize::from(counts.is_tracked());
        (
            Self {
                root: Arc::new(AckState {
                    pending: AtomicUsize::new(1),
                    handoff: AckHandoffTracking::tracking(active_shares),
                    alive_counter: AtomicU64::new(0),
                    alive_tx,
                    sender: Mutex::new(Some(sender)),
                    counts,
                    release,
                    answered,
                }),
                awaited_by: None,
            },
            AckCompletion {
                receiver,
                alive_rx,
                confirmation: None,
                answer: None,
            },
        )
    }

    fn reserve_ownership_handoff_trackers(&self) -> OwnershipHandoffTrackerReservation<'_> {
        self.root.counts.activate();
        OwnershipHandoffTrackerReservation {
            handle: self,
            release_on_drop: true,
        }
    }

    fn reserve_pending_shares(&self, shares: usize) -> bool {
        let mut current = self.root.pending.load(Ordering::Acquire);
        loop {
            if !Self::pending(current) {
                return false;
            }
            let next = current
                .checked_add(shares)
                .filter(|count| *count != Self::REJECTED_ROOT)
                .assured(ACK_SHARES_FIT_IN_MEMORY);
            match self.root.pending.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
    }

    fn resolve_pending_share(&self) -> AckShareResolution {
        let mut current = self.root.pending.load(Ordering::Acquire);
        loop {
            if !Self::pending(current) {
                return AckShareResolution::AlreadyComplete;
            }
            let next = current
                .checked_sub(1)
                .assured("a positive pending ACK share count can be decremented");
            match self.root.pending.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) if next == 0 => return AckShareResolution::Complete,
                Ok(_) => return AckShareResolution::Pending,
                Err(observed) => current = observed,
            }
        }
    }

    fn claim_completion(&self) -> bool {
        self.root
            .pending
            .try_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                Self::pending(pending).then_some(Self::REJECTED_ROOT)
            })
            .is_ok()
    }

    /// Publishes `shares` the caller reserved a tracker count for, releasing that reservation
    /// unless the shares are what an ownership handoff now waits for.
    fn publish_handoff_shares(
        &self,
        shares: usize,
        reservation: OwnershipHandoffTrackerReservation<'_>,
    ) {
        match self.root.handoff.publish_shares(shares) {
            AckHandoffPublication::Activated => {
                reservation.retain();
                self.publish_progress();
            }
            AckHandoffPublication::Joined | AckHandoffPublication::AlreadyComplete => {}
        }
    }

    /// Removes one active share, and reports whether the caller's share was the one removed.
    fn remove_handoff_share(&self) -> bool {
        let removal = self.root.handoff.remove_share();
        match removal {
            AckHandoffRemoval::WentIdle => self.root.counts.idle(),
            AckHandoffRemoval::Removed
            | AckHandoffRemoval::AlreadyComplete
            | AckHandoffRemoval::NoActiveShare => {}
        }
        if removal == AckHandoffRemoval::WentIdle {
            self.publish_progress();
        }
        removal.removed_share()
    }

    /// Closes this root's handoff tracking and delivers `outcome` to its completion. A root
    /// released as it resolves stops counting against its trackers here; a confirmed root hands
    /// its counts to its completion, which holds them until it drops.
    fn resolve_tracked(&self, outcome: AckOutcome) {
        let previous = self.root.handoff.complete();
        debug_assert_ne!(
            previous,
            AckHandoffState::Complete,
            "ACK handoff tracking must complete only once"
        );
        let held_for_ownership_handoff = previous.holds_active_shares();
        let confirmation = match self.root.release {
            TrackerRelease::AtResolution => {
                if held_for_ownership_handoff {
                    self.root.counts.idle();
                }
                self.root.counts.finish();
                None
            }
            TrackerRelease::AfterConfirmation => {
                self.root.counts.begin_confirming();
                Some(AckConfirmation {
                    root: Arc::clone(&self.root),
                    ownership_handoff: held_for_ownership_handoff,
                })
            }
        };
        self.finish_completion(outcome, confirmation);
    }

    fn park_share(&self) -> bool {
        if !self.root.counts.is_tracked() {
            return false;
        }
        // Pending shares never return from zero, so a resolved root holds no share to park,
        // including for a handle whose attachment found it already resolved.
        if self.is_resolved() {
            return false;
        }
        self.remove_handoff_share()
    }

    fn unpark_share(&self) {
        if !self.root.counts.is_tracked() {
            return;
        }
        let reservation = self.reserve_ownership_handoff_trackers();
        self.publish_handoff_shares(1, reservation);
    }

    /// Delivers `outcome` to the completion, with what a confirmed root hands it and, for an answer
    /// that goes to another node, the count of it in its branch. A completion that already dropped
    /// receives nothing, and both are released here instead.
    fn finish_completion(&self, outcome: AckOutcome, confirmation: Option<AckConfirmation>) {
        let sender = self.root.sender.lock().take();
        if let Some(sender) = sender {
            let answer = self.root.answered.as_ref().map(AnsweredBranch::count);
            sender
                .send(AckResolution {
                    outcome,
                    confirmation,
                    answer,
                })
                .means_peer_left("ack completion waiter");
        }
    }

    fn ack_success_tracked(&self) {
        match self.resolve_pending_share() {
            AckShareResolution::Complete => self.resolve_tracked(AckOutcome::Ack),
            AckShareResolution::Pending => {
                // The share was pending, so it is still active unless a concurrent terminal
                // transition closed handoff tracking, which leaves nothing to remove.
                self.remove_handoff_share();
            }
            AckShareResolution::AlreadyComplete => {}
        }
    }

    fn complete_tracked(&self, result: AckOutcome) {
        if !self.claim_completion() {
            return;
        }
        self.resolve_tracked(result);
    }

    pub fn clone_attached_for_receivers(&self, receivers: usize) -> Self {
        debug_assert!(
            receivers > 0,
            "attached clone requires at least one receiver"
        );
        if !self.root.counts.is_tracked() {
            self.reserve_pending_shares(receivers);
            return self.clone();
        }
        let reservation = self.reserve_ownership_handoff_trackers();
        if !self.reserve_pending_shares(receivers) {
            return self.clone();
        }
        self.publish_handoff_shares(receivers, reservation);
        self.clone()
    }

    /// Whether every share of this root has resolved, which is terminal.
    fn is_resolved(&self) -> bool {
        !Self::pending(self.root.pending.load(Ordering::Acquire))
    }

    pub fn ack_alive(&self) {
        if self.is_resolved() {
            return;
        }
        self.publish_progress();
    }

    fn publish_progress(&self) {
        let sequence = self.root.alive_counter.fetch_add(1, Ordering::AcqRel) + 1;
        let parked = self.root.counts.is_tracked()
            && !self.is_resolved()
            && matches!(
                self.root.handoff.state(),
                AckHandoffState::Tracking { active_shares: 0 }
            );
        self.root.alive_tx.send_if_modified(|status| {
            if sequence <= status.sequence {
                return false;
            }
            *status = AckProgressStatus { sequence, parked };
            true
        });
    }

    pub fn ack_success(&self) {
        if self.root.counts.is_tracked() {
            self.ack_success_tracked();
            return;
        }
        if self.resolve_pending_share() == AckShareResolution::Complete {
            self.finish_completion(AckOutcome::Ack, None);
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a typed reason or an iterator of \
                                   retained acknowledgement handles")
    )]
    pub fn no_ack(&self, reason: impl Into<String>) {
        self.complete(AckOutcome::NoAck(reason.into()));
    }

    pub fn stopped(&self) {
        self.complete(AckOutcome::Stopped);
    }

    fn complete(&self, result: AckOutcome) {
        if self.root.counts.is_tracked() {
            self.complete_tracked(result);
            return;
        }
        if !self.claim_completion() {
            return;
        }
        self.finish_completion(result, None);
    }
}

impl AnsweredBranch {
    /// Counts the answer in the branch, until what this returns is dropped.
    fn count(&self) -> BranchHold {
        self.branch.carry_on(self.origin)
    }
}

impl Drop for AckConfirmation {
    fn drop(&mut self) {
        let counts = &self.root.counts;
        counts.end_confirming();
        if self.ownership_handoff {
            counts.idle();
        }
        counts.finish();
    }
}

impl Drop for AckState {
    fn drop(&mut self) {
        if AckHandle::pending(self.pending.load(Ordering::Acquire)) && self.counts.is_tracked() {
            let handoff = self.handoff.state();
            self.counts.finish();
            if handoff.holds_active_shares() {
                self.counts.idle();
            }
        }
    }
}

impl OwnershipHandoffTrackerReservation<'_> {
    fn retain(mut self) {
        self.release_on_drop = false;
    }
}

impl Drop for OwnershipHandoffTrackerReservation<'_> {
    fn drop(&mut self) {
        if self.release_on_drop {
            self.handle.root.counts.idle();
        }
    }
}

impl AckParkGuard {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies iteration over acknowledgement sets for this admitted \
                      terminal obligation"
        )
    )]
    pub(crate) fn new<'a>(sets: impl IntoIterator<Item = &'a AckSet>) -> Self {
        let mut roots = Vec::new();
        let mut parked_rows = Vec::new();
        for set in sets {
            let (handles, rows) = set.parts();
            for handle in handles {
                if handle.park_share() {
                    roots.push(handle.clone());
                }
            }
            for row in rows {
                if row.park() {
                    parked_rows.push(row.clone());
                }
            }
        }
        Self {
            parked: AckSet::from_parts(roots, parked_rows),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the required wait counts the same parked shares at entry and at drop"
        )
    )]
    fn for_each_parked_domain(&self, mut visit: impl FnMut(&AckRootTracker)) {
        let (roots, rows) = self.parked.parts();
        for root in roots {
            if let Some(domain) = root.root.counts.domain() {
                visit(domain);
            }
        }
        for row in rows {
            if let Some(domain) = row.domain() {
                visit(domain);
            }
        }
    }
}

impl Drop for AckParkGuard {
    fn drop(&mut self) {
        let (handles, rows) = self.parked.parts();
        for handle in handles {
            handle.unpark_share();
        }
        for row in rows {
            row.unpark();
        }
    }
}

impl AckRequiredWait {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies iteration over the acknowledgement sets of the message \
                      that waits"
        )
    )]
    pub(crate) fn new<'a>(sets: impl IntoIterator<Item = &'a AckSet>) -> Self {
        let parked = AckParkGuard::new(sets);
        parked.for_each_parked_domain(AckRootTracker::count_parked_share);
        Self { parked }
    }
}

impl Drop for AckRequiredWait {
    /// The guard makes the shares active again right after this.
    fn drop(&mut self) {
        self.parked
            .for_each_parked_domain(AckRootTracker::uncount_parked_share);
    }
}

fn extend_awaiting(
    before: Option<AwaitingBranches>,
    hold: &BranchHold,
    latest: &mut Option<AwaitingBranches>,
) -> AwaitingBranches {
    let shared = latest
        .as_ref()
        .filter(|awaiting| awaiting.names(hold, before.as_ref()))
        .cloned();
    let awaiting = match shared {
        Some(shared) => shared,
        None => AwaitingBranches::new(hold.clone(), before),
    };
    *latest = Some(awaiting.clone());
    awaiting
}

impl AckSet {
    pub fn empty() -> Self {
        Self::default()
    }

    pub(super) fn of_handle(handle: AckHandle) -> Self {
        Self(AckSetParts::Share(handle))
    }

    fn of_client_row(row: ClientRowAck) -> Self {
        Self(AckSetParts::ClientRow(row))
    }

    fn of_parts(
        mut roots: Vec<AckHandle>,
        mut rows: Vec<ClientRowAck>,
        rows_awaited_by: Vec<AwaitingBranches>,
        work: BranchHolds,
    ) -> Self {
        let parts = match (roots.len(), rows.len(), rows_awaited_by.is_empty(), &work) {
            (0, 0, true, BranchHolds::None) => AckSetParts::Neither,
            (0, 0, true, _) => AckSetParts::Work(work),
            (1, 0, true, BranchHolds::None) => {
                AckSetParts::Share(roots.pop().assured("one root was collected"))
            }
            (0, 1, true, BranchHolds::None) => {
                AckSetParts::ClientRow(rows.pop().assured("one row was collected"))
            }
            _ => AckSetParts::Both(Box::new(SharesAndWork {
                roots,
                rows,
                rows_awaited_by,
                work,
            })),
        };
        Self(parts)
    }

    fn into_parts(
        self,
    ) -> (
        Vec<AckHandle>,
        Vec<ClientRowAck>,
        Vec<AwaitingBranches>,
        BranchHolds,
    ) {
        match self.0 {
            AckSetParts::Neither => (Vec::new(), Vec::new(), Vec::new(), BranchHolds::None),
            AckSetParts::Share(handle) => (vec![handle], Vec::new(), Vec::new(), BranchHolds::None),
            AckSetParts::ClientRow(row) => (Vec::new(), vec![row], Vec::new(), BranchHolds::None),
            AckSetParts::Work(work) => (Vec::new(), Vec::new(), Vec::new(), work),
            AckSetParts::Both(both) => {
                let SharesAndWork {
                    roots,
                    rows,
                    rows_awaited_by,
                    work,
                } = *both;
                (roots, rows, rows_awaited_by, work)
            }
        }
    }

    /// The branches that count the message this set stands for, while it is outside a batch.
    pub(crate) fn work(&self) -> &BranchHolds {
        match &self.0 {
            AckSetParts::Neither | AckSetParts::Share(_) | AckSetParts::ClientRow(_) => {
                &BranchHolds::None
            }
            AckSetParts::Work(work) => work,
            AckSetParts::Both(both) => &both.work,
        }
    }

    /// Whether the message came of what its branch accepted. One that no branch counts did too.
    pub(crate) fn origin(&self) -> WorkOrigin {
        match self.work().origin() {
            Some(origin) => origin,
            None => WorkOrigin::Accepted,
        }
    }

    /// Keep the message counted in the branch `hold` counts it in.
    pub(crate) fn hold(&mut self, hold: BranchHold) {
        let (roots, rows, rows_awaited_by, mut work) = std::mem::take(self).into_parts();
        work.add(hold);
        *self = Self::of_parts(roots, rows, rows_awaited_by, work);
    }

    pub(crate) fn take_work(&mut self) -> BranchHolds {
        let (roots, rows, rows_awaited_by, work) = std::mem::take(self).into_parts();
        *self = Self::of_parts(roots, rows, rows_awaited_by, BranchHolds::None);
        work
    }

    /// Keep the branch of `hold` counted until each of this set's shares has its answer. Messages
    /// that one branch passed on together share what `latest` keeps from one call to the next.
    pub(crate) fn await_answer_for(
        &mut self,
        hold: &BranchHold,
        latest: &mut Option<AwaitingBranches>,
    ) {
        match &mut self.0 {
            AckSetParts::Neither | AckSetParts::Work(_) => {}
            AckSetParts::Share(handle) => {
                let before = handle.awaited_by.take();
                handle.awaited_by = Some(extend_awaiting(before, hold, latest));
            }
            AckSetParts::ClientRow(_) => {
                let AckSetParts::ClientRow(row) = std::mem::take(&mut self.0) else {
                    unreachable!("matched ClientRow above");
                };
                let awaiting = extend_awaiting(None, hold, latest);
                *self = Self(AckSetParts::Both(Box::new(SharesAndWork {
                    roots: Vec::new(),
                    rows: vec![row],
                    rows_awaited_by: vec![awaiting],
                    work: BranchHolds::None,
                })));
            }
            AckSetParts::Both(both) => {
                for handle in &mut both.roots {
                    let before = handle.awaited_by.take();
                    handle.awaited_by = Some(extend_awaiting(before, hold, latest));
                }
                if !both.rows.is_empty() {
                    let before = both.rows_awaited_by.pop();
                    both.rows_awaited_by
                        .push(extend_awaiting(before, hold, latest));
                }
            }
        }
    }

    /// The message without its acknowledgement, for a consumer that answers none. It stays counted
    /// in its branch.
    pub(crate) fn detached(&self) -> Self {
        Self::of_parts(Vec::new(), Vec::new(), Vec::new(), self.work().clone())
    }

    pub fn root() -> (Self, AckCompletion) {
        let (handle, completion) = AckHandle::root();
        (Self::of_handle(handle), completion)
    }

    pub fn tracked_root(tracker: Arc<AckRootTracker>) -> (Self, AckCompletion) {
        let (handle, completion) = AckHandle::tracked_root(tracker);
        (Self::of_handle(handle), completion)
    }

    /// The acknowledgement set of a row that the graph of `tracker`'s domain starts itself, such as a
    /// window's result. It carries no share of the rows the new one was made from, and nobody waits
    /// for its outcome.
    pub(crate) fn new_row(tracker: &Arc<AckRootTracker>) -> Self {
        let (acks, _unobserved) = Self::tracked_root(Arc::clone(tracker));
        // The root begins first, so a reader that finds no trace of it takes the row for one that
        // has yet to start. A billion rows a second take over five centuries to reach the limit.
        tracker.new_rows.fetch_add(1, Ordering::Relaxed);
        acks
    }

    /// A root counted where `counts` names, which releases it as it resolves.
    pub(crate) fn tracked_roots(counts: RootCounts) -> (Self, AckCompletion) {
        let (handle, completion) =
            AckHandle::tracked_on(counts, TrackerRelease::AtResolution, None);
        (Self::of_handle(handle), completion)
    }

    /// A root counted against `tracker` for a message another node delivered here, which waits for
    /// the message's answer. `hold` counts the message in its branch on this node.
    ///
    /// Once the root resolves, its branch counts the answer, and `tracker` the root, until the
    /// completion drops, however long the answer is on its way. The owner drops the completion once
    /// the other node has the answer.
    pub(crate) fn answered_root(
        tracker: Arc<AckRootTracker>,
        hold: Option<&BranchHold>,
    ) -> (Self, AckCompletion) {
        let answered = hold.map(|hold| AnsweredBranch {
            branch: hold.branch().clone(),
            origin: hold.origin(),
        });
        let (handle, completion) = AckHandle::tracked_on(
            RootCounts::Domain(tracker),
            TrackerRelease::AfterConfirmation,
            answered,
        );
        (Self::of_handle(handle), completion)
    }

    /// A root counted where `counts` names, whose owner confirms its outcome outside the tree.
    ///
    /// Once the root resolves, its completion keeps it counted, so drains and ownership handoffs
    /// keep waiting for it as they did while it was unresolved, until the completion drops. The
    /// owner drops the completion once it has confirmed the outcome. A completion that drops before
    /// the root resolves releases the counts as the root resolves.
    pub(crate) fn confirmed_roots(counts: RootCounts) -> (Self, AckCompletion) {
        let (handle, completion) =
            AckHandle::tracked_on(counts, TrackerRelease::AfterConfirmation, None);
        (Self::of_handle(handle), completion)
    }

    pub fn is_empty(&self) -> bool {
        let (handles, rows) = self.parts();
        handles.is_empty() && rows.is_empty()
    }

    /// Whether this acknowledgement set carries tracked roots whose completions have all dropped.
    /// An empty set (`MODE NO ACK`) or a set carrying a client row is never abandoned.
    pub(crate) fn is_abandoned(&self) -> bool {
        match &self.0 {
            AckSetParts::Neither | AckSetParts::ClientRow(_) | AckSetParts::Work(_) => false,
            AckSetParts::Share(handle) => handle.is_abandoned(),
            AckSetParts::Both(both) => {
                both.rows.is_empty()
                    && !both.roots.is_empty()
                    && both.roots.iter().all(AckHandle::is_abandoned)
            }
        }
    }

    pub fn attached(&self) -> Self {
        self.attached_for_receivers(1)
    }

    /// Another share of the message for readers that keep no branch alive: the message's source
    /// waits for this share's answer, but no branch does.
    pub(crate) fn attached_for_readers(&self) -> Self {
        let mut attached = self.attached();
        attached.leave_to_readers();
        attached
    }

    /// Leaves the message to such readers: its source goes on waiting for the answer of these
    /// shares, but no branch does.
    pub(crate) fn leave_to_readers(&mut self) {
        self.take_work();
        match &mut self.0 {
            AckSetParts::Neither | AckSetParts::ClientRow(_) | AckSetParts::Work(_) => {}
            AckSetParts::Share(handle) => {
                handle.awaited_by = None;
            }
            AckSetParts::Both(both) => {
                for handle in &mut both.roots {
                    handle.awaited_by = None;
                }
                both.rows_awaited_by.clear();
            }
        }
    }

    /// Gives each row of an admitted client batch its own shares under the one tracked root.
    pub(crate) fn attach_client_batch(&self, rows: NonZeroU32) -> ClientBatchAcks {
        let ([root], []) = self.parts() else {
            unreachable!("a client batch was admitted under exactly one tracked root");
        };
        ClientBatchAcks::attach(root, rows)
    }

    /// Splits this set into `shares` sets that each resolve one share of its acknowledgement, and
    /// appends them to `sets`.
    ///
    /// The first share is this set's own and every further share is attached to it, so the
    /// acknowledgement resolves only once every share has, and a negative acknowledgement of any
    /// share resolves it negatively. Splitting into no shares leaves nothing to wait for, so this
    /// set's own share resolves here.
    pub fn split_into(self, shares: usize, sets: &mut Vec<AckSet>) {
        let Some(further_shares) = shares.checked_sub(1) else {
            self.ack_success();
            return;
        };
        if further_shares == 0 {
            sets.push(self);
            return;
        }
        let further = self.attached_for_receivers(further_shares);
        sets.push(self);
        for _ in 1..further_shares {
            sets.push(further.clone());
        }
        sets.push(further);
    }

    /// One shared attached clone delivered to `receivers` consumers, each of
    /// which resolves its own share exactly once.
    pub fn attached_for_receivers(&self, receivers: usize) -> Self {
        Self(match &self.0 {
            AckSetParts::Neither => AckSetParts::Neither,
            AckSetParts::Share(handle) => {
                AckSetParts::Share(handle.clone_attached_for_receivers(receivers))
            }
            AckSetParts::ClientRow(row) => AckSetParts::ClientRow(row.attach(receivers)),
            AckSetParts::Work(work) => AckSetParts::Work(work.clone()),
            AckSetParts::Both(both) => AckSetParts::Both(Box::new(SharesAndWork {
                roots: both
                    .roots
                    .iter()
                    .map(|handle| handle.clone_attached_for_receivers(receivers))
                    .collect(),
                rows: both.rows.iter().map(|row| row.attach(receivers)).collect(),
                rows_awaited_by: both.rows_awaited_by.clone(),
                work: both.work.clone(),
            })),
        })
    }

    #[cfg(test)]
    pub(crate) fn park_guard(&self) -> AckParkGuard {
        AckParkGuard::new([self])
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a typed reason or an iterator of \
                                   retained acknowledgement handles")
    )]
    pub fn merged<I>(sets: I) -> Self
    where
        I: IntoIterator<Item = Self>,
    {
        let mut roots = Vec::new();
        let mut rows = Vec::new();
        let mut rows_awaited_by = Vec::new();
        let mut work = BranchHolds::None;
        for set in sets {
            let (further_roots, further_rows, further_awaited, counted) = set.into_parts();
            roots.extend(further_roots);
            rows.extend(further_rows);
            rows_awaited_by.extend(further_awaited);
            work.extend(counted);
        }
        Self::of_parts(roots, rows, rows_awaited_by, work)
    }

    pub fn ack_success(&self) {
        let (handles, rows) = self.parts();
        for handle in handles {
            handle.ack_success();
        }
        for row in rows {
            row.ack_success();
        }
    }

    pub fn ack_alive(&self) {
        let (handles, rows) = self.parts();
        for handle in handles {
            handle.ack_alive();
        }
        for row in rows {
            row.ack_alive();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies a typed reason or an iterator of \
                                   retained acknowledgement handles")
    )]
    pub fn no_ack(&self, reason: impl Into<String>) {
        let (handles, rows) = self.parts();
        if !handles.is_empty() {
            let reason = reason.into();
            for handle in handles {
                handle.no_ack(reason.clone());
            }
        }
        for row in rows {
            row.no_ack();
        }
    }

    pub fn stopped(&self) {
        let (handles, rows) = self.parts();
        for handle in handles {
            handle.stopped();
        }
        for row in rows {
            row.stopped();
        }
    }

    fn parts(&self) -> (&[AckHandle], &[ClientRowAck]) {
        match &self.0 {
            AckSetParts::Neither | AckSetParts::Work(_) => (&[], &[]),
            AckSetParts::Share(root) => (std::slice::from_ref(root), &[]),
            AckSetParts::ClientRow(row) => (&[], std::slice::from_ref(row)),
            AckSetParts::Both(both) => (&both.roots, &both.rows),
        }
    }

    fn from_parts(roots: Vec<AckHandle>, rows: Vec<ClientRowAck>) -> Self {
        Self::of_parts(roots, rows, Vec::new(), BranchHolds::None)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nervix_primitives::{sync::Arc, time::timeout};

    use super::{
        AckOutcome, AckProgress, AckRequiredWait, AckRootTracker, AckSet, AckWaitOutcome,
        RootCounts,
    };

    const STOPPED_WAITING: &str = "node stopped while waiting for required materialized state";

    /// Every row of every batch has a set, so its size is part of what each row costs.
    #[test]
    fn a_set_takes_three_words() {
        assert_eq!(
            std::mem::size_of::<AckSet>(),
            3 * std::mem::size_of::<usize>()
        );
    }

    #[nervix_primitives::test]
    async fn root_completes_after_manual_ack() {
        let (acks, completion) = AckSet::root();

        acks.ack_success();

        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }

    #[nervix_primitives::test]
    async fn tracked_root_counts_until_terminal_completion() {
        let tracker = Arc::new(AckRootTracker::default());
        let (acks, completion) = AckSet::tracked_root(tracker.clone());
        let attached = acks.attached();

        assert_eq!(tracker.outstanding(), 1);
        acks.ack_success();
        assert_eq!(tracker.outstanding(), 1);
        attached.ack_success();
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        assert_eq!(tracker.outstanding(), 0);
    }

    #[nervix_primitives::test]
    async fn tracked_root_updates_domain_and_ingestor_counters_together() {
        let domain = Arc::new(AckRootTracker::default());
        let ingestor = Arc::new(AckRootTracker::default());
        let (acks, completion) = AckSet::tracked_roots(RootCounts::Ingestor {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
        });
        let attached = acks.attached();

        assert_eq!(domain.outstanding(), 1);
        assert_eq!(ingestor.outstanding(), 1);
        acks.ack_success();
        assert_eq!(domain.outstanding(), 1);
        assert_eq!(ingestor.outstanding(), 1);
        attached.ack_success();
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        assert_eq!(domain.outstanding(), 0);
        assert_eq!(ingestor.outstanding(), 0);
    }

    #[nervix_primitives::test]
    async fn required_wait_only_root_does_not_block_ownership_handoff() {
        let tracker = Arc::new(AckRootTracker::default());
        let (waiting, completion) = AckSet::tracked_root(tracker.clone());
        let active = waiting.attached();
        let required_wait = waiting.park_guard();

        assert_eq!(tracker.outstanding(), 1);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);

        active.ack_success();
        assert_eq!(tracker.outstanding(), 1);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);

        drop(required_wait);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);

        waiting.no_ack("ownership changed while waiting for required state");
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck("ownership changed while waiting for required state".to_string())
        );
        assert_eq!(tracker.outstanding(), 0);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    }

    /// One record can reach a consumer in two batches, of which the second queues behind the one that
    /// waits. So the domain tells whether a share waits, not whether every share of a root does.
    #[nervix_primitives::test]
    async fn a_domain_shows_a_parked_share_whatever_the_others_of_its_root_do() {
        let domain = Arc::new(AckRootTracker::default());
        let ingestor = Arc::new(AckRootTracker::default());
        let (first, completion) = AckSet::tracked_roots(RootCounts::Ingestor {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
        });
        let second = first.attached();
        assert!(!domain.holds_parked_share());

        let first_wait = AckRequiredWait::new([&first]);
        assert_eq!(domain.outstanding_for_ownership_handoff(), 1);
        assert!(domain.holds_parked_share());
        assert!(
            !ingestor.holds_parked_share(),
            "a share counts once, in the domain"
        );
        let second_wait = AckRequiredWait::new([&second]);
        drop(first_wait);
        assert!(domain.holds_parked_share());
        drop(second_wait);
        assert!(!domain.holds_parked_share());

        first.ack_success();
        second.ack_success();
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }

    /// Another share can fail the root while this one waits. The wait then goes on for a record whose
    /// source has the answer, and ends the count it began.
    #[test]
    fn a_share_that_waits_beyond_the_outcome_of_its_root_stays_parked_until_its_wait_ends() {
        let tracker = Arc::new(AckRootTracker::default());
        let (waiting, _completion) = AckSet::tracked_root(tracker.clone());
        let failing = waiting.attached();
        let wait = AckRequiredWait::new([&waiting]);

        failing.no_ack("emitter rejected the message");
        assert_eq!(tracker.outstanding(), 0);
        assert!(tracker.holds_parked_share());
        drop(wait);
        assert!(!tracker.holds_parked_share());

        let _wait_without_a_share = AckRequiredWait::new([&waiting]);
        assert!(
            !tracker.holds_parked_share(),
            "a root whose outcome is known has no share left to park"
        );
    }

    #[nervix_primitives::test]
    async fn a_confirmed_root_stays_counted_after_it_resolves_until_its_completion_drops() {
        let domain = Arc::new(AckRootTracker::default());
        let ingestor = Arc::new(AckRootTracker::default());
        let (acks, mut completion) = AckSet::confirmed_roots(RootCounts::Ingestor {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
        });
        let attached = acks.attached();

        for tracker in [&domain, &ingestor] {
            assert_eq!(
                tracker.confirmations().confirming,
                0,
                "an unresolved root confirms nothing yet"
            );
        }
        acks.ack_success();
        attached.ack_success();
        for tracker in [&domain, &ingestor] {
            assert_eq!(
                tracker.confirmations().confirming,
                1,
                "a root counts as confirming as it resolves, before its owner observes it"
            );
        }
        assert_eq!(
            completion.wait_for_progress().await,
            AckProgress::Complete(AckOutcome::Ack)
        );
        for tracker in [&domain, &ingestor] {
            assert_eq!(tracker.outstanding(), 1);
            assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);
            assert_eq!(tracker.confirmations().confirming, 1);
        }

        drop(completion);
        for tracker in [&domain, &ingestor] {
            assert_eq!(tracker.outstanding(), 0);
            assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
            assert_eq!(tracker.confirmations().confirming, 0);
        }
    }

    #[test]
    fn a_confirmed_root_whose_completion_dropped_first_releases_as_it_resolves() {
        let tracker = Arc::new(AckRootTracker::default());
        let (acks, completion) = AckSet::confirmed_roots(RootCounts::Domain(tracker.clone()));

        drop(completion);
        assert_eq!(tracker.outstanding(), 1);
        acks.ack_success();

        assert_eq!(tracker.outstanding(), 0);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
        assert_eq!(tracker.confirmations().confirming, 0);
    }

    #[nervix_primitives::test]
    async fn a_confirmed_root_resolved_while_parked_holds_no_ownership_handoff() {
        let tracker = Arc::new(AckRootTracker::default());
        let (waiting, mut completion) =
            AckSet::confirmed_roots(RootCounts::Domain(tracker.clone()));
        let required_wait = waiting.park_guard();
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);

        waiting.no_ack(STOPPED_WAITING);
        assert_eq!(
            completion.wait_for_progress().await,
            AckProgress::Complete(AckOutcome::NoAck(STOPPED_WAITING.to_string()))
        );
        assert_eq!(tracker.outstanding(), 1);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);

        drop(required_wait);
        drop(completion);
        assert_eq!(tracker.outstanding(), 0);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    }

    #[nervix_primitives::test]
    async fn a_root_silent_for_longer_than_its_bound_ends_the_wait_unresolved() {
        let tracker = Arc::new(AckRootTracker::default());
        let (acks, mut completion) = AckSet::confirmed_roots(RootCounts::Domain(tracker.clone()));

        let outcome = completion.wait_while_alive(Duration::from_millis(10)).await;

        assert_eq!(
            outcome,
            AckWaitOutcome::TimedOut {
                silence: Duration::from_millis(10)
            }
        );
        assert_eq!(tracker.outstanding(), 1);
        acks.ack_success();
        assert_eq!(tracker.outstanding(), 1);
        drop(completion);
        assert_eq!(tracker.outstanding(), 0);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    }

    #[test]
    fn dropping_an_unresolved_confirmed_root_releases_its_counts() {
        let tracker = Arc::new(AckRootTracker::default());
        let (acks, completion) = AckSet::confirmed_roots(RootCounts::Domain(tracker.clone()));

        drop(acks);
        drop(completion);

        assert_eq!(tracker.outstanding(), 0);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    }

    #[test]
    fn dropping_unresolved_tracked_root_releases_count() {
        let tracker = Arc::new(AckRootTracker::default());
        let (acks, completion) = AckSet::tracked_root(tracker.clone());
        assert_eq!(tracker.outstanding(), 1);

        drop(acks);
        drop(completion);

        assert_eq!(tracker.outstanding(), 0);
    }

    #[nervix_primitives::test]
    async fn split_shares_resolve_the_set_only_once_every_share_has() {
        let tracker = Arc::new(AckRootTracker::default());
        let (acks, completion) = AckSet::tracked_root(tracker.clone());
        let mut shares = Vec::new();

        acks.split_into(3, &mut shares);

        assert_eq!(shares.len(), 3);
        shares[0].ack_success();
        shares[1].ack_success();
        assert_eq!(tracker.outstanding(), 1);
        shares[2].ack_success();
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        assert_eq!(tracker.outstanding(), 0);
    }

    #[nervix_primitives::test]
    async fn a_negative_acknowledgement_of_one_split_share_resolves_the_set_negatively() {
        let (acks, completion) = AckSet::root();
        let mut shares = Vec::new();

        acks.split_into(2, &mut shares);
        shares[0].ack_success();
        shares[1].no_ack("emitter rejected the message");

        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck("emitter rejected the message".to_string())
        );
    }

    #[nervix_primitives::test]
    async fn splitting_into_no_shares_resolves_the_set() {
        let tracker = Arc::new(AckRootTracker::default());
        let (acks, completion) = AckSet::tracked_root(tracker.clone());
        let mut shares = Vec::new();

        acks.split_into(0, &mut shares);

        assert!(shares.is_empty());
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        assert_eq!(tracker.outstanding(), 0);
    }

    #[nervix_primitives::test]
    async fn attached_clone_requires_both_acks() {
        let (acks, completion) = AckSet::root();
        let derived = acks.attached();

        acks.ack_success();
        derived.ack_success();

        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }

    #[nervix_primitives::test]
    async fn merged_sets_complete_all_roots() {
        let (left, left_completion) = AckSet::root();
        let (right, right_completion) = AckSet::root();
        let merged = AckSet::merged([left.attached(), right.attached()]);

        left.ack_success();
        right.ack_success();
        merged.ack_success();

        assert_eq!(left_completion.wait().await, AckOutcome::Ack);
        assert_eq!(right_completion.wait().await, AckOutcome::Ack);
    }

    #[nervix_primitives::test]
    async fn no_ack_resolves_completion_with_error() {
        let (acks, completion) = AckSet::root();

        acks.no_ack("runtime stopped");

        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck("runtime stopped".to_string())
        );
    }

    #[nervix_primitives::test]
    async fn repeated_ack_success_is_idempotent() {
        let (acks, completion) = AckSet::root();

        acks.ack_success();
        acks.ack_success();

        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }

    #[nervix_primitives::test]
    async fn no_ack_wins_over_later_ack_success() {
        let (acks, completion) = AckSet::root();
        let derived = acks.attached();

        derived.no_ack("runtime stopped");
        acks.ack_success();

        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck("runtime stopped".to_string())
        );
    }

    #[nervix_primitives::test]
    async fn root_ack_waits_for_attached_branch() {
        let (acks, completion) = AckSet::root();
        let derived = acks.attached();
        let wait = completion.wait();
        tokio::pin!(wait);

        acks.ack_success();

        assert!(
            timeout(Duration::from_millis(10), &mut wait).await.is_err(),
            "completion must stay pending until all attached branches resolve"
        );

        derived.ack_success();

        assert_eq!(
            timeout(Duration::from_secs(1), wait)
                .await
                .expect("completion should resolve after derived ack"),
            AckOutcome::Ack
        );
    }

    #[nervix_primitives::test]
    async fn ack_alive_keeps_completion_pending_without_completing() {
        let (acks, mut completion) = AckSet::root();

        acks.ack_alive();

        assert_eq!(completion.wait_for_progress().await, AckProgress::Alive);
        assert!(
            timeout(Duration::from_millis(10), completion.wait())
                .await
                .is_err(),
            "alive progress must reset waits without resolving the ack"
        );
    }

    #[nervix_primitives::test]
    async fn ack_alive_is_transitive_through_attached_branches() {
        let (acks, mut completion) = AckSet::root();
        let derived = acks.attached();

        derived.ack_alive();

        assert_eq!(completion.wait_for_progress().await, AckProgress::Alive);
    }
}

#[cfg(all(test, feature = "loom"))]
mod loom_models;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_model_harness::shuttle::{check_dfs, check_pct};
    use nervix_primitives::{
        sync::{Arc, oneshot::error::TryRecvError},
        thread,
    };

    use super::{
        AckCompletion, AckHandle, AckHandoffState, AckOutcome, AckParkGuard, AckRequiredWait,
        AckRootTracker, AckSet, Ordering, RootCounts,
    };

    // Models with more than three tasks have too many interleavings to enumerate, so they sample
    // schedules that need up to `PCT_DEPTH` ordering constraints to fail.
    const PCT_ITERATIONS: usize = 1_000;
    const PCT_DEPTH: usize = 3;

    const JOINED: &str =
        "a modeled thread's panic fails the Shuttle execution before its joiner resumes";
    const STOPPED_WHILE_WAITING: &str =
        "node stopped while waiting for required materialized state";

    /// One acknowledgement root, observed through a handle that owns none of its shares.
    struct ObservedRoot {
        observer: AckHandle,
        completion: AckCompletion,
        /// The outcome the completion receiver delivered, once a quiescent point observed it.
        outcome: Option<AckOutcome>,
    }

    /// The trackers of one domain with two ingestors. Every root counts against the domain and
    /// against the ingestor that created it, as the runtime tracks ingested payloads.
    struct DomainTrackers {
        domain: Arc<AckRootTracker>,
        first_ingestor: Arc<AckRootTracker>,
        second_ingestor: Arc<AckRootTracker>,
    }

    impl ObservedRoot {
        /// Creates a root counted where `counts` names and returns its root share beside it.
        fn tracked(counts: RootCounts) -> (AckSet, Self) {
            let (root, completion) = AckSet::tracked_roots(counts);
            let observer = root
                .parts()
                .0
                .first()
                .assured("a root set holds the handle of the root it creates")
                .clone();
            let observed = Self {
                observer,
                completion,
                outcome: None,
            };
            (root, observed)
        }

        fn pending_shares(&self) -> usize {
            self.observer.root.pending.load(Ordering::Acquire)
        }

        fn handoff_state(&self) -> AckHandoffState {
            self.observer.root.handoff.state()
        }

        fn is_outstanding(&self) -> bool {
            !self.observer.is_resolved()
        }

        fn holds_ownership_handoff(&self) -> bool {
            self.handoff_state().holds_active_shares()
        }

        /// The outcome a quiescent point observed this root deliver.
        fn outcome(&self) -> Option<&AckOutcome> {
            self.outcome.as_ref()
        }

        /// Asserts this root where no operation on it is in flight, while `parked_shares` of its
        /// pending shares wait on `REQUIRED WAIT`.
        ///
        /// An unresolved root tracks exactly its pending shares that are not parked as active and
        /// has delivered no outcome. A resolved root won one terminal transition: it closed handoff
        /// tracking, and its receiver delivered one outcome and nothing after it.
        fn assert_quiescent(&mut self, parked_shares: usize) {
            let pending = self.pending_shares();
            let handoff = self.handoff_state();
            if !AckHandle::pending(pending) {
                assert_eq!(
                    handoff,
                    AckHandoffState::Complete,
                    "a resolved root must have closed handoff tracking"
                );
                self.observe_single_outcome();
                assert_eq!(
                    matches!(self.outcome(), Some(AckOutcome::NoAck(_))),
                    pending == AckHandle::REJECTED_ROOT,
                    "the delivered outcome must agree with the terminal root state"
                );
                return;
            }

            assert!(
                pending >= parked_shares,
                "a parked share stays pending until it is resolved, but {pending} shares are \
                 pending while {parked_shares} are parked"
            );
            let active_shares = pending
                .checked_sub(parked_shares)
                .verified("the assertion above bounds parked shares by pending shares");
            assert_eq!(
                handoff,
                AckHandoffState::Tracking { active_shares },
                "an unresolved root must track exactly its pending shares that are not parked as \
                 active"
            );
            assert!(
                matches!(
                    self.completion.receiver.try_recv(),
                    Err(TryRecvError::Empty)
                ),
                "an unresolved root must not deliver an outcome"
            );
        }

        fn observe_single_outcome(&mut self) {
            if self.outcome.is_none() {
                match self.completion.receiver.try_recv() {
                    Ok(resolution) => self.outcome = Some(resolution.outcome),
                    Err(error) => panic!(
                        "a resolved root must deliver its outcome, but its receiver reported \
                         {error:?}"
                    ),
                }
            }
            assert!(
                matches!(
                    self.completion.receiver.try_recv(),
                    Err(TryRecvError::Closed)
                ),
                "a resolved root must deliver exactly one outcome"
            );
        }
    }

    impl DomainTrackers {
        fn new() -> Self {
            Self {
                domain: Arc::new(AckRootTracker::default()),
                first_ingestor: Arc::new(AckRootTracker::default()),
                second_ingestor: Arc::new(AckRootTracker::default()),
            }
        }

        fn first_ingestor_root(&self) -> (AckSet, ObservedRoot) {
            ObservedRoot::tracked(RootCounts::Ingestor {
                domain: self.domain.clone(),
                ingestor: self.first_ingestor.clone(),
            })
        }

        fn second_ingestor_root(&self) -> (AckSet, ObservedRoot) {
            ObservedRoot::tracked(RootCounts::Ingestor {
                domain: self.domain.clone(),
                ingestor: self.second_ingestor.clone(),
            })
        }

        /// Asserts at a quiescent point that the domain counts every root and that each ingestor
        /// counts exactly the roots it created.
        fn assert_counts(
            &self,
            first_ingestor_roots: &[&ObservedRoot],
            second_ingestor_roots: &[&ObservedRoot],
        ) {
            let domain_roots = first_ingestor_roots
                .iter()
                .chain(second_ingestor_roots)
                .copied()
                .collect::<Vec<_>>();
            assert_tracker_counts(&self.domain, &domain_roots);
            assert_tracker_counts(&self.first_ingestor, first_ingestor_roots);
            assert_tracker_counts(&self.second_ingestor, second_ingestor_roots);
        }
    }

    /// Asserts at a quiescent point that `tracker` counts exactly `roots`, the roots it tracks:
    /// each unresolved root is outstanding once, and each root holding an active share holds
    /// ownership handoff once. A count released twice wraps the tracker below zero, so an
    /// undercount fails here as loudly as an overcount.
    fn assert_tracker_counts(tracker: &AckRootTracker, roots: &[&ObservedRoot]) {
        let outstanding = roots
            .iter()
            .map(|root| usize::from(root.is_outstanding()))
            .sum::<usize>();
        let ownership_handoff = roots
            .iter()
            .map(|root| usize::from(root.holds_ownership_handoff()))
            .sum::<usize>();
        assert_eq!(
            tracker.outstanding(),
            outstanding,
            "a tracker must count each unresolved root it tracks once"
        );
        assert_eq!(
            tracker.outstanding_for_ownership_handoff(),
            ownership_handoff,
            "a tracker must hold ownership handoff once for each root with an active share"
        );
    }

    #[test]
    fn concurrent_attachment_and_final_ack_leave_exact_tracking() {
        check_dfs(
            || {
                let tracker = Arc::new(AckRootTracker::default());
                let (root, mut observed) =
                    ObservedRoot::tracked(RootCounts::Domain(tracker.clone()));
                let attachment_source = root.clone();

                let attach_thread = thread::spawn(move || attachment_source.attached());
                let ack_thread = thread::spawn(move || root.ack_success());

                let attached = attach_thread.join().assured(JOINED);
                ack_thread.join().assured(JOINED);
                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);

                attached.ack_success();
                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);
                assert_eq!(observed.outcome(), Some(&AckOutcome::Ack));
            },
            None,
        );
    }

    #[test]
    fn concurrent_wait_and_active_ack_exempt_the_remaining_root() {
        check_dfs(
            || {
                let tracker = Arc::new(AckRootTracker::default());
                let (root, mut observed) =
                    ObservedRoot::tracked(RootCounts::Domain(tracker.clone()));
                let attached = root.attached();
                let waiting = root.clone();

                let wait_thread = thread::spawn(move || AckParkGuard::new([&waiting]));
                let ack_thread = thread::spawn(move || attached.ack_success());

                let required_wait = wait_thread.join().assured(JOINED);
                ack_thread.join().assured(JOINED);
                observed.assert_quiescent(1);
                assert_tracker_counts(&tracker, &[&observed]);
                assert_eq!(tracker.outstanding(), 1);
                assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);

                drop(required_wait);
                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);
                assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);

                root.no_ack("test completion");
                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);
                assert_eq!(
                    observed.outcome(),
                    Some(&AckOutcome::NoAck("test completion".to_string()))
                );
            },
            None,
        );
    }

    #[test]
    fn parked_remote_progress_survives_a_racing_heartbeat_and_resumes_once() {
        check_dfs(
            || {
                let tracker = Arc::new(AckRootTracker::default());
                let (root, completion) = AckSet::tracked_root(tracker.clone());
                let waiting = root.clone();
                let heartbeat = root.clone();

                let wait_thread = thread::spawn(move || AckParkGuard::new([&waiting]));
                let heartbeat_thread = thread::spawn(move || heartbeat.ack_alive());
                let required_wait = wait_thread.join().assured(JOINED);
                heartbeat_thread.join().assured(JOINED);

                let (park_sequence, parked) = completion.remote_progress();
                assert!(parked, "the remote owner publishes its parked cut state");
                assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);

                drop(required_wait);
                let (resume_sequence, parked) = completion.remote_progress();
                assert!(resume_sequence > park_sequence);
                assert!(!parked, "the remote owner publishes its resumed cut state");
                assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);

                root.ack_success();
                assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
            },
            None,
        );
    }

    #[test]
    fn concurrent_wait_release_and_completion_leave_no_tracking() {
        check_dfs(
            || {
                let tracker = Arc::new(AckRootTracker::default());
                let (root, mut observed) =
                    ObservedRoot::tracked(RootCounts::Domain(tracker.clone()));
                let required_wait = AckParkGuard::new([&root]);

                let release_thread = thread::spawn(move || drop(required_wait));
                let completion_thread = thread::spawn(move || root.no_ack("test completion"));

                release_thread.join().assured(JOINED);
                completion_thread.join().assured(JOINED);

                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);
                assert_eq!(
                    observed.outcome(),
                    Some(&AckOutcome::NoAck("test completion".to_string()))
                );
            },
            None,
        );
    }

    #[test]
    fn concurrent_success_and_failure_choose_one_terminal_transition() {
        check_dfs(
            || {
                let tracker = Arc::new(AckRootTracker::default());
                let (root, mut observed) =
                    ObservedRoot::tracked(RootCounts::Domain(tracker.clone()));
                let competing = root.clone();

                let ack_thread = thread::spawn(move || root.ack_success());
                let no_ack_thread = thread::spawn(move || competing.no_ack("test failure"));

                ack_thread.join().assured(JOINED);
                no_ack_thread.join().assured(JOINED);

                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);
                match observed.outcome() {
                    Some(AckOutcome::Ack) => {}
                    Some(AckOutcome::NoAck(reason)) => assert_eq!(reason, "test failure"),
                    Some(AckOutcome::Stopped) => {
                        panic!("neither ack_success nor no_ack produces Stopped")
                    }
                    None => panic!("both terminal transitions ran, so the root must be resolved"),
                }
            },
            None,
        );
    }

    /// A processor attaches an output to its active share while another share of the root, parked
    /// on `REQUIRED WAIT`, is negatively acknowledged, as a node stopping during the wait does.
    /// When the failure claims the root first, the attachment reserves no share, so acknowledging
    /// its output must not remove the active share the processor still owns.
    #[test]
    fn attachment_losing_its_reservation_to_completion_resolves_no_share() {
        check_dfs(
            || {
                let tracker = Arc::new(AckRootTracker::default());
                let (processing, mut observed) =
                    ObservedRoot::tracked(RootCounts::Domain(tracker.clone()));
                let waiting = processing.attached();
                let required_wait = AckParkGuard::new([&waiting]);

                let stopping = thread::spawn(move || waiting.no_ack(STOPPED_WHILE_WAITING));
                let processor = thread::spawn(move || {
                    let output = processing.attached();
                    output.ack_success();
                    processing.ack_success();
                });

                stopping.join().assured(JOINED);
                processor.join().assured(JOINED);
                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);

                drop(required_wait);
                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);
                assert_eq!(
                    observed.outcome(),
                    Some(&AckOutcome::NoAck(STOPPED_WHILE_WAITING.to_string()))
                );
            },
            None,
        );
    }

    /// The same race as above, where the output's consumer parks on `REQUIRED WAIT` before the
    /// processor acknowledges its own share. An attachment that reserved no share must park none.
    #[test]
    fn attachment_losing_its_reservation_to_completion_parks_no_share() {
        check_dfs(
            || {
                let tracker = Arc::new(AckRootTracker::default());
                let (processing, mut observed) =
                    ObservedRoot::tracked(RootCounts::Domain(tracker.clone()));
                let waiting = processing.attached();
                let required_wait = AckParkGuard::new([&waiting]);

                let stopping = thread::spawn(move || waiting.no_ack(STOPPED_WHILE_WAITING));
                let processor = thread::spawn(move || {
                    let output = processing.attached();
                    let output_wait = AckParkGuard::new([&output]);
                    processing.ack_success();
                    (output, output_wait)
                });

                stopping.join().assured(JOINED);
                let (output, output_wait) = processor.join().assured(JOINED);
                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);

                drop(output_wait);
                output.ack_success();
                drop(required_wait);
                observed.assert_quiescent(0);
                assert_tracker_counts(&tracker, &[&observed]);
                assert_eq!(
                    observed.outcome(),
                    Some(&AckOutcome::NoAck(STOPPED_WHILE_WAITING.to_string()))
                );
            },
            None,
        );
    }

    /// A parked share leaves `REQUIRED WAIT` while the root's only active share is acknowledged,
    /// so the root goes idle whenever the acknowledgement removes its share before the released
    /// share is published again.
    #[test]
    fn wait_release_racing_the_last_active_ack_holds_domain_and_ingestor_handoff_once() {
        check_dfs(
            || {
                let trackers = DomainTrackers::new();
                let (active, mut observed) = trackers.first_ingestor_root();
                let waiting = active.attached();
                let required_wait = AckParkGuard::new([&waiting]);

                let release = thread::spawn(move || drop(required_wait));
                let acknowledgement = thread::spawn(move || active.ack_success());

                release.join().assured(JOINED);
                acknowledgement.join().assured(JOINED);
                observed.assert_quiescent(0);
                trackers.assert_counts(&[&observed], &[]);
                assert_eq!(trackers.domain.outstanding_for_ownership_handoff(), 1);

                waiting.ack_success();
                observed.assert_quiescent(0);
                trackers.assert_counts(&[&observed], &[]);
                assert_eq!(observed.outcome(), Some(&AckOutcome::Ack));
            },
            None,
        );
    }

    /// A share is attached while the root's only active share parks on `REQUIRED WAIT`, so the
    /// root goes idle whenever the share parks before the attachment publishes.
    #[test]
    fn attachment_racing_the_last_active_share_into_wait_publishes_one_active_share() {
        check_dfs(
            || {
                let trackers = DomainTrackers::new();
                let (root, mut observed) = trackers.first_ingestor_root();
                let attachment_source = root.clone();
                let waiting = root.clone();

                let attachment = thread::spawn(move || attachment_source.attached());
                let wait = thread::spawn(move || AckParkGuard::new([&waiting]));

                let attached = attachment.join().assured(JOINED);
                let required_wait = wait.join().assured(JOINED);
                observed.assert_quiescent(1);
                trackers.assert_counts(&[&observed], &[]);
                assert_eq!(
                    trackers.first_ingestor.outstanding_for_ownership_handoff(),
                    1
                );

                drop(required_wait);
                attached.ack_success();
                root.ack_success();
                observed.assert_quiescent(0);
                trackers.assert_counts(&[&observed], &[]);
                assert_eq!(observed.outcome(), Some(&AckOutcome::Ack));
            },
            None,
        );
    }

    /// One domain ingests from two ingestors. A processor batches a message of every root and fans
    /// its output out to two consumers, one of which waits on required state. Meanwhile another
    /// message of the first payload waits on required state, and the root of the second ingestor
    /// fails while it waits, as a node stopping during the wait fails it.
    #[test]
    fn fan_out_across_ingestors_with_a_failing_root_resolves_each_root_once_with_exact_counts() {
        check_pct(
            || {
                let trackers = DomainTrackers::new();
                let (first_payload, mut first) = trackers.first_ingestor_root();
                let (second_payload, mut second) = trackers.first_ingestor_root();
                let (failing_payload, mut failing) = trackers.second_ingestor_root();

                let mut first_messages = Vec::new();
                first_payload.split_into(2, &mut first_messages);
                let waiting_message = first_messages
                    .pop()
                    .assured("splitting a payload into two shares appends two sets");
                let batched_message = first_messages
                    .pop()
                    .assured("splitting a payload into two shares appends two sets");
                let batch =
                    AckSet::merged([batched_message, second_payload, failing_payload.attached()]);

                let processor = thread::spawn(move || {
                    let output = batch.attached_for_receivers(2);
                    let waiting_consumer_share = output.clone();
                    let waiting_consumer = thread::spawn(move || {
                        let required_wait = AckParkGuard::new([&waiting_consumer_share]);
                        drop(required_wait);
                        waiting_consumer_share.ack_success();
                    });
                    let consumer = thread::spawn(move || output.ack_success());
                    batch.ack_success();
                    waiting_consumer.join().assured(JOINED);
                    consumer.join().assured(JOINED);
                });
                let waiting = thread::spawn(move || {
                    let required_wait = AckParkGuard::new([&waiting_message]);
                    drop(required_wait);
                    waiting_message.ack_success();
                });
                let stopping = thread::spawn(move || {
                    let required_wait = AckParkGuard::new([&failing_payload]);
                    failing_payload.no_ack(STOPPED_WHILE_WAITING);
                    drop(required_wait);
                });

                processor.join().assured(JOINED);
                waiting.join().assured(JOINED);
                stopping.join().assured(JOINED);

                first.assert_quiescent(0);
                second.assert_quiescent(0);
                failing.assert_quiescent(0);
                trackers.assert_counts(&[&first, &second], &[&failing]);
                assert_eq!(first.outcome(), Some(&AckOutcome::Ack));
                assert_eq!(second.outcome(), Some(&AckOutcome::Ack));
                assert_eq!(
                    failing.outcome(),
                    Some(&AckOutcome::NoAck(STOPPED_WHILE_WAITING.to_string()))
                );
            },
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    /// Three roots from two ingestors first park and fan out concurrently, then concurrently
    /// resolve, leave their wait and fail twice over.
    #[test]
    fn parked_and_fanned_out_roots_hold_exact_counts_at_every_quiescent_point() {
        check_pct(
            || {
                let trackers = DomainTrackers::new();
                let (batched_payload, mut batched) = trackers.first_ingestor_root();
                let (failing_payload, mut failing) = trackers.second_ingestor_root();
                let (fanned_payload, mut fanned) = trackers.first_ingestor_root();

                let rejected_by_emitter = failing_payload.attached();
                let rejected_by_route = failing_payload.attached();
                let batch = AckSet::merged([batched_payload, failing_payload]);
                let fan_out_source = fanned_payload.attached();

                let processor = thread::spawn(move || {
                    let output = batch.attached();
                    batch.ack_success();
                    output
                });
                let parking = thread::spawn(move || {
                    let required_wait = AckRequiredWait::new([&fanned_payload]);
                    (fanned_payload, required_wait)
                });
                let fan_out = thread::spawn(move || {
                    let consumer_share = fan_out_source.attached_for_receivers(2);
                    fan_out_source.ack_success();
                    consumer_share
                });

                let output = processor.join().assured(JOINED);
                let (parked_message, required_wait) = parking.join().assured(JOINED);
                let first_consumer_share = fan_out.join().assured(JOINED);
                let second_consumer_share = first_consumer_share.clone();
                batched.assert_quiescent(0);
                failing.assert_quiescent(0);
                fanned.assert_quiescent(1);
                trackers.assert_counts(&[&batched, &fanned], &[&failing]);
                assert!(trackers.domain.holds_parked_share());

                let output_consumer = thread::spawn(move || output.ack_success());
                let connector = thread::spawn(move || {
                    rejected_by_emitter.no_ack("emitter rejected the message")
                });
                let route = thread::spawn(move || {
                    rejected_by_route.no_ack("error route rejected the message");
                });
                let release = thread::spawn(move || {
                    drop(required_wait);
                    parked_message.ack_success();
                });
                let first_consumer = thread::spawn(move || first_consumer_share.ack_success());
                let second_consumer = thread::spawn(move || second_consumer_share.ack_success());

                output_consumer.join().assured(JOINED);
                connector.join().assured(JOINED);
                route.join().assured(JOINED);
                release.join().assured(JOINED);
                first_consumer.join().assured(JOINED);
                second_consumer.join().assured(JOINED);
                batched.assert_quiescent(0);
                failing.assert_quiescent(0);
                fanned.assert_quiescent(0);
                trackers.assert_counts(&[&batched, &fanned], &[&failing]);
                assert!(!trackers.domain.holds_parked_share());
                assert_eq!(batched.outcome(), Some(&AckOutcome::Ack));
                assert_eq!(fanned.outcome(), Some(&AckOutcome::Ack));
                match failing.outcome() {
                    Some(AckOutcome::NoAck(reason)) => assert!(
                        reason == "emitter rejected the message"
                            || reason == "error route rejected the message",
                        "the failing root must resolve with one of its two rejections, not \
                         {reason:?}"
                    ),
                    other => panic!(
                        "both rejections ran, so the failing root must resolve negatively, not \
                         {other:?}"
                    ),
                }
            },
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    /// The owner of a confirmed root takes the root's resolution, if it has arrived, and drops
    /// its completion at any point while the root resolves, as a source loop that stops during
    /// the wait does, or once it has confirmed the outcome. A resolution the owner holds keeps the
    /// root counted, and the root's counts are released exactly once, after both the resolution
    /// and the owner's drop.
    #[test]
    fn a_confirmed_root_stays_counted_until_its_owner_confirms_and_releases_once() {
        check_dfs(
            || {
                let domain = Arc::new(AckRootTracker::default());
                let ingestor = Arc::new(AckRootTracker::default());
                let (root, completion) = AckSet::confirmed_roots(RootCounts::Ingestor {
                    domain: domain.clone(),
                    ingestor: ingestor.clone(),
                });
                let share = root.attached();

                let resolving = thread::spawn(move || {
                    root.ack_success();
                    share.ack_success();
                });
                let owner = thread::spawn({
                    let domain = domain.clone();
                    move || {
                        let mut completion = completion;
                        match completion.receiver.try_recv() {
                            Ok(resolution) => {
                                assert_eq!(resolution.outcome, AckOutcome::Ack);
                                assert_eq!(
                                    domain.outstanding_for_ownership_handoff(),
                                    1,
                                    "a resolved root its owner has not confirmed stays counted"
                                );
                                assert_eq!(
                                    domain.confirmations().confirming,
                                    1,
                                    "a resolved root its owner has not confirmed is confirming"
                                );
                                drop(resolution);
                            }
                            Err(TryRecvError::Empty) => {}
                            Err(TryRecvError::Closed) => panic!(
                                "a root that has not resolved keeps its sender, and one that \
                                 resolved delivers its resolution"
                            ),
                        }
                        drop(completion);
                    }
                });

                resolving.join().assured(JOINED);
                owner.join().assured(JOINED);
                for tracker in [&domain, &ingestor] {
                    assert_eq!(tracker.outstanding(), 0);
                    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
                    assert_eq!(tracker.confirmations().confirming, 0);
                }
            },
            None,
        );
    }
}
