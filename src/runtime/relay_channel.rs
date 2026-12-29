//! Relay dispatch fencing and the contentionless relay fan-out.
//!
//! Layer: data plane.
//! - **Owns.** The dispatch gate that fences relay delivery while the runtime mutates a relay, and
//!   the fan-out that hands each batch to its selected live consumers
//!   under bounded, resizable backpressure.
//! - **Depends on.** The primitive boundary's synchronization, publication, queues, wakers and
//!   timers, and panic classification.
//! - **Must not know.** Relays, branches, batches, acknowledgements, placement, or any Model.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    collections::BTreeMap,
    fmt,
    future::poll_fn,
    num::NonZeroUsize,
    task::{Context, Poll},
};

use meticulous::OptionExt as _;
use nervix_primitives::{
    collections::{ConcurrentQueue, PopError, PushError},
    publication::{ArcSwap, Guard},
    sync::{
        Arc, AtomicWaker, Notify, StdArc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        blocking::Mutex,
    },
    time::{Instant, timeout_at},
};
use tracing::debug;

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "relay pause and quiescence generation",
        bound = "one gate state per channel; finite admitted and retained counters and the \
                 engagement deadline",
        reason = "dispatch retains the exact channel gate and its generation"
    )
)]
pub(in crate::runtime) struct RelayDispatchGate {
    /// Whether any engagement holds producers back.
    closed: AtomicBool,
    /// Whether any engagement also holds back the hand-on of what the relay already accepted: an
    /// owner's fan-out and, at the gate of one partition, a batch another node's owner routed here.
    fanout_closed: AtomicBool,
    /// Whether any engagement holds back reads of the state the relay keeps.
    state_reads_closed: AtomicBool,
    in_flight_dispatches: AtomicUsize,
    state: Mutex<RelayDispatchGateState>,
    /// Wakes every waiter when an engagement begins, is released, or expires.
    changed: Notify,
    /// Wakes fences waiting for quiescence when the in-flight dispatch count reaches zero while the
    /// gate is closed.
    ///
    /// An acquisition the closed gate rejects rolls its count back and can reach zero, so this stays
    /// apart from `changed`. Otherwise every rollback would wake the other acquisitions waiting for
    /// the gate to open, each would retry and roll back in turn, and they would keep waking one
    /// another for as long as the gate stayed closed.
    drained: Notify,
}

#[derive(Debug, Default)]
struct RelayDispatchGateState {
    generation: u64,
    engagements: BTreeMap<u64, RelayDispatchGateEngagement>,
}

#[derive(Debug)]
struct RelayDispatchGateEngagement {
    phase: RelayDispatchGateEngagementPhase,
    hold: RelayDispatchGateHold,
    reason: String,
}

/// What one engagement of a dispatch gate holds back.
///
/// What the relay already accepted is held back only by an engagement that changes the routes its
/// hand-on reads: a hold that waits for the relay to empty must let that hand-on through, so the
/// relay empties by delivering, never by refusing what it accepted.
///
/// A read of the state the relay keeps finds nothing while it is held back. A swap has parts to
/// stop that need such a read to finish what they hold, so it holds reads back apart from the
/// relay, and only while the state changes hands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RelayDispatchGateHold {
    /// Producers and reads of the relay's state wait. An owner's fan-out, a batch another node's
    /// owner routed here and a batch another node delivered to the owner here go on with the
    /// current routes.
    Producers,
    /// Producers, an owner's fan-out and, at the gate of one partition, a routed batch wait, so the
    /// routes they read can change. Reads of the relay's state go on.
    ProducersAndHandOn,
    /// Only reads of the relay's state wait, so that state can change hands.
    StateReads,
}

/// What engagements of a gate hold back, each with a flag of its own, so whatever passes the gate
/// looks at one flag alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayGatePassage {
    /// A producer's batch on its way into the relay.
    Dispatch,
    /// The hand-on of what the relay already accepted.
    HandOn,
    /// A read of the state the relay keeps.
    StateRead,
}

impl RelayDispatchGateHold {
    /// Whether an engagement with this hold keeps `passage` waiting.
    const fn holds(self, passage: RelayGatePassage) -> bool {
        match (self, passage) {
            (Self::Producers, RelayGatePassage::Dispatch | RelayGatePassage::StateRead)
            | (Self::ProducersAndHandOn, RelayGatePassage::Dispatch | RelayGatePassage::HandOn)
            | (Self::StateReads, RelayGatePassage::StateRead) => true,
            (Self::Producers, RelayGatePassage::HandOn)
            | (Self::ProducersAndHandOn, RelayGatePassage::StateRead)
            | (Self::StateReads, RelayGatePassage::Dispatch | RelayGatePassage::HandOn) => false,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum RelayDispatchGateEngagementPhase {
    Fencing { deadline: Instant },
    Leased,
}

/// Owns one dispatch-gate engagement from fence acquisition through the protected mutation.
///
/// The deadline only bounds acquisition of the fence. Once [`Self::wait_quiescent`] succeeds, the
/// gate remains closed until this lease is explicitly released or dropped, even when the original
/// fence deadline passes.
#[derive(Debug)]
pub(in crate::runtime) struct RelayDispatchGateLease {
    gate: Arc<RelayDispatchGate>,
    generation: u64,
}

/// Proof that one relay dispatch entered before the current gate engagements.
///
/// Dispatch acquisition raises the in-flight count with a read-modify-write before it inspects the
/// closed flag, while an engagement closes the gate before it reads the count, and it reads the
/// count with a read-modify-write as well. Read-modify-writes of one count are totally ordered, so
/// one side observes the other: when the dispatch's comes first the fence counts it, and when the
/// fence's comes first the dispatch's acquires it and observes the gate closed, rolls its count
/// back and waits for the engagement to end. Dropping every permit counted by the fence completes
/// it, and releases what each dispatch did under its permit to the fence.
#[derive(Debug)]
pub(in crate::runtime) struct RelayDispatchPermit<'gate> {
    gate: &'gate RelayDispatchGate,
}

/// Owned proof that one relay dispatch entered a dynamically selected gate.
///
/// Branch-scoped holds are published through an immutable gate set. An owned permit lets a
/// dispatch retain every matching gate after that set's load guard is gone, without putting a lock
/// on the dispatch path.
#[derive(Debug)]
pub(in crate::runtime) struct OwnedRelayDispatchPermit {
    gate: Arc<RelayDispatchGate>,
}

/// What one look at an engagement's fence found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayDispatchFence {
    /// The engagement was released, or reached its deadline and was cleared, before its fence
    /// completed.
    Ended,
    /// The engagement reached its deadline before every dispatch it waits for left.
    DeadlinePassed,
    /// Every dispatch that entered before the engagement has left, and the engagement holds its
    /// lease.
    Quiescent,
    /// Dispatches that entered before the engagement are still running.
    Waiting { deadline: Instant },
}

/// Whether the dispatch that just left was the last one a closed gate's fences wait for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayDispatchLeft {
    /// The gate is closed and no dispatch is left, so every fence waiting for quiescence must look
    /// again.
    Drained,
    /// The gate is open, or dispatches are still running.
    Running,
}

impl RelayDispatchGate {
    pub(in crate::runtime) fn new() -> Self {
        Self {
            closed: AtomicBool::new(false),
            fanout_closed: AtomicBool::new(false),
            state_reads_closed: AtomicBool::new(false),
            in_flight_dispatches: AtomicUsize::new(0),
            state: Mutex::new(RelayDispatchGateState::default()),
            changed: Notify::new(),
            drained: Notify::new(),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    pub(super) fn engage(&self, deadline: Instant, reason: impl Into<String>) -> u64 {
        self.engage_holding(deadline, reason, RelayDispatchGateHold::ProducersAndHandOn)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    pub(super) fn engage_holding(
        &self,
        deadline: Instant,
        reason: impl Into<String>,
        hold: RelayDispatchGateHold,
    ) -> u64 {
        let phase = RelayDispatchGateEngagementPhase::Fencing { deadline };
        self.engage_in(phase, reason, hold)
    }

    /// Engages the gate for reads of the relay's state alone. No read is counted, so there is no
    /// fence to complete: the engagement holds its lease from the start.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    pub(super) fn engage_state_reads(&self, reason: impl Into<String>) -> u64 {
        self.engage_in(
            RelayDispatchGateEngagementPhase::Leased,
            reason,
            RelayDispatchGateHold::StateReads,
        )
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    fn engage_in(
        &self,
        phase: RelayDispatchGateEngagementPhase,
        reason: impl Into<String>,
        hold: RelayDispatchGateHold,
    ) -> u64 {
        let mut state = self.state.lock();
        loop {
            state.generation = state
                .generation
                .checked_add(1)
                .assured("a relay gate cannot be engaged 2^64 times on one node");
            if !state.engagements.contains_key(&state.generation) {
                break;
            }
        }
        let generation = state.generation;
        state.engagements.insert(
            generation,
            RelayDispatchGateEngagement {
                phase,
                hold,
                reason: reason.into(),
            },
        );
        // Relaxed: the fence reads the dispatch count with a read-modify-write after these
        // stores, and a dispatch whose own read-modify-write of the count comes later acquires
        // that one, which orders these stores before the dispatch's look at either flag. No fence
        // counts a read of the relay's state: one that misses its flag reads the state as it is.
        if hold.holds(RelayGatePassage::Dispatch) {
            self.closed.store(true, Ordering::Relaxed);
        }
        if hold.holds(RelayGatePassage::HandOn) {
            self.fanout_closed.store(true, Ordering::Relaxed);
        }
        if hold.holds(RelayGatePassage::StateRead) {
            self.state_reads_closed.store(true, Ordering::Relaxed);
        }
        drop(state);
        self.changed.notify_waiters();
        generation
    }

    pub(super) fn release(&self, generation: u64) {
        let mut state = self.state.lock();
        if state.engagements.remove(&generation).is_none() {
            return;
        }
        self.reopen_unless_engaged(&state);
        drop(state);
        self.changed.notify_waiters();
    }

    /// Reopens the gate for everything no engagement holds back any more, which releases what the
    /// protected mutation changed meanwhile to whatever observes the gate open.
    fn reopen_unless_engaged(&self, state: &RelayDispatchGateState) {
        let holds_state_reads = state.holds(RelayGatePassage::StateRead);
        self.state_reads_closed
            .store(holds_state_reads, Ordering::Release);
        let holds_hand_on = state.holds(RelayGatePassage::HandOn);
        self.fanout_closed.store(holds_hand_on, Ordering::Release);
        let holds_dispatch = state.holds(RelayGatePassage::Dispatch);
        self.closed.store(holds_dispatch, Ordering::Release);
    }

    pub(in crate::runtime) async fn acquire_dispatch(&self) -> RelayDispatchPermit<'_> {
        self.acquire().await;
        RelayDispatchPermit { gate: self }
    }

    /// Admits the hand-on of a batch the relay already accepted, an owner's fan-out or, at the gate
    /// of one partition, a routed batch, unless an engagement holds hand-on back. A hold that only
    /// holds producers lets it through, so a hold waiting for the relay to empty sees it empty by
    /// delivery.
    pub(in crate::runtime) fn try_acquire_hand_on(&self) -> Option<RelayDispatchPermit<'_>> {
        if self.try_enter_hand_on() {
            Some(RelayDispatchPermit { gate: self })
        } else {
            self.clear_if_expired();
            if self.try_enter_hand_on() {
                Some(RelayDispatchPermit { gate: self })
            } else {
                None
            }
        }
    }

    /// [`Self::try_acquire_hand_on`] with an owned permit, for a hand-on that holds the permits of
    /// several gates at once.
    pub(in crate::runtime) fn try_acquire_hand_on_owned(
        gate: &Arc<Self>,
    ) -> Option<OwnedRelayDispatchPermit> {
        if !gate.try_enter_hand_on() {
            gate.clear_if_expired();
            if !gate.try_enter_hand_on() {
                return None;
            }
        }
        Some(OwnedRelayDispatchPermit { gate: gate.clone() })
    }

    /// Admits a hand-on whatever holds this gate, for an owner that whoever holds it has told to
    /// hand on what it has.
    ///
    /// The hold it passes has completed its fence, so it learns from the owner when the hand-on is
    /// done. The hand-on counts like any other for every fence that begins while it runs.
    pub(in crate::runtime) fn enter_ordered_hand_on(gate: &Arc<Self>) -> OwnedRelayDispatchPermit {
        gate.enter();
        OwnedRelayDispatchPermit { gate: gate.clone() }
    }

    /// Waits until no engagement holds hand-on back. The caller takes its permit with
    /// [`Self::try_acquire_hand_on`] once this returns.
    pub(in crate::runtime) async fn wait_hand_on_open(&self) {
        self.wait_until_open_for(RelayGatePassage::HandOn).await;
    }

    /// Waits until no engagement holds back reads of the state the relay keeps.
    pub(in crate::runtime) async fn wait_state_reads_open(&self) {
        self.wait_until_open_for(RelayGatePassage::StateRead).await;
    }

    /// Waits until no engagement holds `passage` back. It takes no permit, so a fence never waits
    /// for whoever waits here, and it waits for no engagement that holds back something else.
    async fn wait_until_open_for(&self, passage: RelayGatePassage) {
        let closed = match passage {
            RelayGatePassage::Dispatch => &self.closed,
            RelayGatePassage::HandOn => &self.fanout_closed,
            RelayGatePassage::StateRead => &self.state_reads_closed,
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            self.clear_if_expired();
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !closed.load(Ordering::Acquire) {
                return;
            }
            let deadline = self.state.lock().first_fence_deadline(passage);
            if let Some(deadline) = deadline {
                if nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    timeout_at(deadline, changed.as_mut())
                )
                .await
                .is_err()
                {
                    self.clear_if_expired();
                }
            } else {
                changed.await;
            }
        }
    }

    pub(in crate::runtime) async fn acquire_owned(gate: &Arc<Self>) -> OwnedRelayDispatchPermit {
        gate.acquire().await;
        OwnedRelayDispatchPermit { gate: gate.clone() }
    }

    async fn acquire(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.try_enter() {
                return;
            }
            self.wait_until_open_for(RelayGatePassage::Dispatch).await;
        }
    }

    /// Counts a dispatch in, unless an engagement has closed the gate.
    ///
    /// A dispatch that observes the gate open has its count read by every later fence, and one that
    /// observes it closed leaves again before it returns.
    fn try_enter(&self) -> bool {
        self.enter();
        // Acquire: a dispatch that observes the gate reopened by its last release also observes
        // what the protected mutation changed while the gate was closed.
        if !self.closed.load(Ordering::Acquire) {
            return true;
        }
        self.leave();
        false
    }

    /// Counts a hand-on in, unless an engagement holds hand-on back. The same read-modify-write
    /// of the count orders it against every fence as [`Self::try_enter`] does.
    fn try_enter_hand_on(&self) -> bool {
        self.enter();
        // Acquire: a hand-on that observes the flag cleared by the last release also observes
        // what the protected mutation changed while hand-on was held.
        if !self.fanout_closed.load(Ordering::Acquire) {
            return true;
        }
        self.leave();
        false
    }

    /// Whether an ownership or lifecycle operation currently holds this relay's producers back.
    pub(in crate::runtime) fn is_engaged(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Whether an engagement currently holds back reads of the state this relay keeps.
    pub(in crate::runtime) fn holds_state_reads(&self) -> bool {
        // Acquire: a read that observes the flag cleared by the last release also observes what the
        // protected mutation changed while reads were held.
        self.state_reads_closed.load(Ordering::Acquire)
    }

    /// Waits for all dispatch permits acquired before `generation` was engaged to be dropped.
    ///
    /// `false` means this engagement was released or reached its deadline before the fence
    /// completed. Callers must not tear down relay consumers when the fence did not complete.
    async fn wait_quiescent(&self, generation: u64) -> bool {
        loop {
            nervix_primitives::task::consume_budget().await;
            self.clear_if_expired();
            let changed = self.changed.notified();
            let drained = self.drained.notified();
            tokio::pin!(changed);
            tokio::pin!(drained);
            changed.as_mut().enable();
            drained.as_mut().enable();
            let deadline = match self.poll_quiescence(generation) {
                RelayDispatchFence::Ended => return false,
                RelayDispatchFence::DeadlinePassed => {
                    self.clear_if_expired();
                    return false;
                }
                RelayDispatchFence::Quiescent => return true,
                RelayDispatchFence::Waiting { deadline } => deadline,
            };
            let woken = async {
                nervix_primitives::select! {
                    () = changed.as_mut() => {}
                    () = drained.as_mut() => {}
                }
            };
            if nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout_at(deadline, woken)
            )
            .await
            .is_err()
            {
                self.clear_if_expired();
            }
        }
    }

    /// Looks once at the dispatches the fence of `generation` waits for, and takes the lease when
    /// none is left.
    ///
    /// The count is read with a read-modify-write, which reads the newest value of the count. A
    /// dispatch whose count comes earlier is counted here, and one whose count comes later acquires
    /// this read and observes the gate closed. A plain load could miss both: it may return a count
    /// from before an increment that preceded it, while that dispatch's own load of the flag returns
    /// the gate still open. Reading the count also acquires every dispatch that left, so what a
    /// dispatch did under its permit happens before the lease.
    fn poll_quiescence(&self, generation: u64) -> RelayDispatchFence {
        let mut state = self.state.lock();
        let in_flight_dispatches = self.in_flight_dispatches.fetch_add(0, Ordering::AcqRel);
        let Some(engagement) = state.engagements.get_mut(&generation) else {
            return RelayDispatchFence::Ended;
        };
        match engagement.phase {
            RelayDispatchGateEngagementPhase::Leased => RelayDispatchFence::Quiescent,
            RelayDispatchGateEngagementPhase::Fencing { deadline } => {
                if Instant::now() >= deadline {
                    return RelayDispatchFence::DeadlinePassed;
                }
                if in_flight_dispatches == 0 {
                    engagement.phase = RelayDispatchGateEngagementPhase::Leased;
                    return RelayDispatchFence::Quiescent;
                }
                RelayDispatchFence::Waiting { deadline }
            }
        }
    }

    pub(in crate::runtime) fn is_closed(&self) -> bool {
        self.clear_if_expired();
        self.closed.load(Ordering::Acquire)
    }

    /// Waits until no engagement holds producers back.
    pub(in crate::runtime) async fn wait_open(&self) {
        self.wait_until_open_for(RelayGatePassage::Dispatch).await;
    }

    pub(in crate::runtime) async fn wait_closed(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.is_closed() {
                return;
            }
            let changed = self.changed.notified();
            if self.is_closed() {
                return;
            }
            changed.await;
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn reason(&self) -> Option<String> {
        self.clear_if_expired();
        self.state
            .lock()
            .engagements
            .last_key_value()
            .map(|(_, engagement)| engagement)
            .map(|engagement| engagement.reason.clone())
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::runtime) fn in_flight_dispatches(&self) -> usize {
        self.in_flight_dispatches.load(Ordering::Acquire)
    }

    /// Raises the in-flight count with a read-modify-write, which a fence's later read of the count
    /// observes, and which acquires a fence's earlier read.
    fn enter(&self) {
        self.in_flight_dispatches
            .fetch_add(1, Ordering::AcqRel)
            .checked_add(1)
            .assured("a process cannot hold usize::MAX live relay dispatch permits");
    }

    /// Lowers the in-flight count, and wakes the fences waiting for quiescence when it was the
    /// last dispatch a closed gate waited for.
    fn leave(&self) {
        if self.release_dispatch() == RelayDispatchLeft::Drained {
            self.drained.notify_waiters();
        }
    }

    /// Lowers the in-flight count and reports whether the fences waiting for it must look again.
    ///
    /// The read-modify-write releases what the dispatch did to the fence that reads the count
    /// after it. When a fence read the count before it, this one acquires that read and therefore
    /// observes the gate the fence closed, so a fence that saw this dispatch still running is
    /// always woken once it leaves.
    fn release_dispatch(&self) -> RelayDispatchLeft {
        let remaining = self
            .in_flight_dispatches
            .fetch_sub(1, Ordering::AcqRel)
            .checked_sub(1)
            .verified("this permit or rolled-back acquisition raised the count");
        // Relaxed: the read-modify-write above already orders a fence's closing store before this
        // load whenever that fence's read of the count came first.
        if remaining == 0 && self.closed.load(Ordering::Relaxed) {
            return RelayDispatchLeft::Drained;
        }
        RelayDispatchLeft::Running
    }

    fn clear_if_expired(&self) {
        if !self.closed.load(Ordering::Acquire) {
            return;
        }
        let now = Instant::now();
        let mut state = self.state.lock();
        let mut expired = Vec::new();
        for (generation, engagement) in &state.engagements {
            let Some(deadline) = engagement.fence_deadline() else {
                continue;
            };
            if now >= deadline {
                expired.push((*generation, engagement.reason.clone()));
            }
        }
        if expired.is_empty() {
            return;
        }
        for (generation, _) in &expired {
            state.engagements.remove(generation);
        }
        self.reopen_unless_engaged(&state);
        drop(state);
        for (_, reason) in expired {
            debug!(reason, "relay dispatch gate fence deadline expired");
        }
        self.changed.notify_waiters();
    }
}

impl RelayDispatchGateState {
    /// Whether an engagement holds `passage` back.
    fn holds(&self, passage: RelayGatePassage) -> bool {
        self.engagements
            .values()
            .any(|engagement| engagement.hold.holds(passage))
    }

    /// When the first of the engagements that hold `passage` back gives up its fence, if one of
    /// them still waits for its fence.
    fn first_fence_deadline(&self, passage: RelayGatePassage) -> Option<Instant> {
        self.engagements
            .values()
            .filter(|engagement| engagement.hold.holds(passage))
            .filter_map(RelayDispatchGateEngagement::fence_deadline)
            .min()
    }
}

impl RelayDispatchGateEngagement {
    fn fence_deadline(&self) -> Option<Instant> {
        match self.phase {
            RelayDispatchGateEngagementPhase::Fencing { deadline } => Some(deadline),
            RelayDispatchGateEngagementPhase::Leased => None,
        }
    }
}

impl RelayDispatchGateLease {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    pub(in crate::runtime) fn engage(
        gate: Arc<RelayDispatchGate>,
        deadline: Instant,
        reason: impl Into<String>,
    ) -> Self {
        let generation = gate.engage(deadline, reason);
        Self { gate, generation }
    }

    /// Engages `gate` for a hold that waits for the relay to empty: producers wait, and what the
    /// relay already accepted goes on to its consumers with the current routes.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    pub(in crate::runtime) fn engage_producers(
        gate: Arc<RelayDispatchGate>,
        deadline: Instant,
        reason: impl Into<String>,
    ) -> Self {
        let generation = gate.engage_holding(deadline, reason, RelayDispatchGateHold::Producers);
        Self { gate, generation }
    }

    /// Engages `gate` for reads of the state its relay keeps, and for nothing else: while the lease
    /// lasts such a read finds nothing. The lease has no fence to wait for.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    pub(in crate::runtime) fn engage_state_reads(
        gate: Arc<RelayDispatchGate>,
        reason: impl Into<String>,
    ) -> Self {
        let generation = gate.engage_state_reads(reason);
        Self { gate, generation }
    }

    pub(in crate::runtime) async fn wait_quiescent(&mut self) -> bool {
        self.gate.wait_quiescent(self.generation).await
    }
}

impl Drop for RelayDispatchGateLease {
    fn drop(&mut self) {
        self.gate.release(self.generation);
    }
}

impl Default for RelayDispatchGate {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for RelayDispatchPermit<'_> {
    fn drop(&mut self) {
        self.gate.leave();
    }
}

impl Drop for OwnedRelayDispatchPermit {
    fn drop(&mut self) {
        self.gate.leave();
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod gate_tests {
    use std::time::Duration;

    use nervix_primitives::{sync::Arc, time::Instant};

    use super::{RelayDispatchGate, RelayDispatchGateLease};

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    fn engage(
        gate: &Arc<RelayDispatchGate>,
        deadline: Instant,
        reason: &str,
    ) -> RelayDispatchGateLease {
        RelayDispatchGateLease::engage(gate.clone(), deadline, reason)
    }

    #[nervix_primitives::test]
    async fn relay_dispatch_gate_releases_waiters_explicitly() {
        let gate = Arc::new(RelayDispatchGate::new());
        let lease = engage(&gate, Instant::now() + Duration::from_secs(1), "node swap");
        assert!(gate.is_closed());
        assert_eq!(gate.reason().as_deref(), Some("node swap"));

        drop(lease);
        gate.wait_open().await;
        assert!(!gate.is_closed());
    }

    #[nervix_primitives::test]
    async fn relay_dispatch_gate_self_clears_at_its_deadline() {
        let gate = Arc::new(RelayDispatchGate::new());
        let _lease = engage(
            &gate,
            Instant::now() + Duration::from_millis(10),
            "leader may fail",
        );

        gate.wait_open().await;
        assert!(!gate.is_closed());
    }

    #[nervix_primitives::test]
    async fn stale_gate_hold_cannot_release_a_new_engagement() {
        let gate = Arc::new(RelayDispatchGate::new());
        let stale = engage(&gate, Instant::now() + Duration::from_secs(1), "first");
        let current = engage(&gate, Instant::now() + Duration::from_secs(1), "second");

        drop(stale);
        assert!(gate.is_closed());
        assert_eq!(gate.reason().as_deref(), Some("second"));
        drop(current);
        assert!(!gate.is_closed());
    }

    #[nervix_primitives::test]
    async fn expired_engagement_does_not_report_a_completed_fence() {
        let gate = Arc::new(RelayDispatchGate::new());
        let _permit = gate.acquire_dispatch().await;
        let mut lease = engage(
            &gate,
            Instant::now() + Duration::from_millis(10),
            "graceful entity stop",
        );

        assert!(!lease.wait_quiescent().await);
        assert!(!gate.is_closed());
    }

    #[nervix_primitives::test]
    async fn a_swaps_hold_lets_reads_of_the_relays_state_go_on_until_it_holds_them_too() {
        let gate = Arc::new(RelayDispatchGate::new());
        let mut swap = engage(&gate, Instant::now() + Duration::from_secs(1), "node swap");
        assert!(swap.wait_quiescent().await);
        assert!(gate.is_engaged());
        assert!(!gate.holds_state_reads());

        let mut state_change = RelayDispatchGateLease::engage_state_reads(gate.clone(), "swap");
        assert!(
            state_change.wait_quiescent().await,
            "a hold of reads alone waits for nothing"
        );
        assert!(gate.holds_state_reads());

        drop(state_change);
        gate.wait_state_reads_open().await;
        assert!(!gate.holds_state_reads());
        assert!(gate.is_engaged(), "the swap still holds producers");
    }

    #[nervix_primitives::test]
    async fn a_hold_of_reads_alone_holds_back_nothing_that_dispatches() {
        let gate = Arc::new(RelayDispatchGate::new());
        let swap = engage(&gate, Instant::now() + Duration::from_secs(1), "node swap");
        let _state_change = RelayDispatchGateLease::engage_state_reads(gate.clone(), "swap");
        let dispatch = nervix_primitives::task::spawn({
            let gate = gate.clone();
            async move {
                let _permit = gate.acquire_dispatch().await;
            }
        });
        nervix_primitives::task::yield_now().await;
        assert!(!dispatch.is_finished(), "the swap holds producers");

        drop(swap);
        nervix_primitives::time::timeout(Duration::from_secs(1), dispatch)
            .await
            .expect("the hold that is left should not keep a dispatch waiting")
            .expect("dispatch task should join");
        gate.wait_open().await;
        gate.wait_hand_on_open().await;
        assert!(gate.try_acquire_hand_on().is_some());
        assert!(!gate.is_engaged());
        assert!(gate.holds_state_reads());
    }

    #[nervix_primitives::test]
    async fn a_hold_of_producers_holds_reads_of_the_relays_state_until_its_fence_expires() {
        let gate = Arc::new(RelayDispatchGate::new());
        let _permit = gate.acquire_dispatch().await;
        let _drain = RelayDispatchGateLease::engage_producers(
            gate.clone(),
            Instant::now() + Duration::from_millis(10),
            "coordinated drain",
        );
        assert!(gate.holds_state_reads());

        gate.wait_state_reads_open().await;
        assert!(!gate.holds_state_reads());
        assert!(!gate.is_engaged());
    }

    #[nervix_primitives::test]
    async fn acquired_gate_lease_outlives_its_fence_deadline() {
        let gate = Arc::new(RelayDispatchGate::new());
        let deadline = Instant::now() + Duration::from_millis(10);
        let mut lease = engage(&gate, deadline, "slow node swap");
        assert!(lease.wait_quiescent().await);

        nervix_primitives::time::sleep_until(deadline + Duration::from_millis(10)).await;
        assert!(gate.is_closed());

        let dispatch = nervix_primitives::task::spawn({
            let gate = gate.clone();
            async move {
                let _permit = gate.acquire_dispatch().await;
            }
        });
        nervix_primitives::task::yield_now().await;
        assert!(
            !dispatch.is_finished(),
            "the acquisition deadline must not reopen an owned gate lease"
        );

        drop(lease);
        nervix_primitives::time::timeout(Duration::from_secs(1), dispatch)
            .await
            .expect("dropping the gate lease should admit dispatch")
            .expect("dispatch task should join");
    }
}

/// Hands every batch published into one relay to each of its live consumers.
///
/// Each consumer owns a lock-free queue and an admission count, so a publisher delivering a batch
/// and a consumer taking one meet only on atomics, and publishers into the same relay never
/// serialize on a shared lock. Capacity bounds each consumer's admitted backlog: a publisher waits
/// until every consumer has room, which is the backpressure of one shared queue that keeps a batch
/// until its slowest consumer takes it. A capacity change applies to admission alone, so shrinking
/// capacity below a consumer's backlog keeps every buffered batch and holds publishers until that
/// backlog drains below the new bound.
pub(crate) struct RelayBroadcast<T> {
    fanout: Arc<RelayFanout<T>>,
}

/// One opaque audience in a fan-out. Product identities stay with the caller that owns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::runtime) struct RelayAudienceId(usize);

pub(in crate::runtime) struct RelayAudience<T> {
    fanout: Arc<RelayFanout<T>>,
    id: RelayAudienceId,
}

#[derive(Debug, thiserror::Error)]
#[error("the relay fan-out exhausted its audience identity space")]
pub(in crate::runtime) struct RelayAudienceExhausted;

/// One publication of the registrations, including their audience projections.
/// An ordinary fan-out allocates no audience map. Counts and delivery select the same snapshot.
pub(in crate::runtime) struct RelayConsumerSet<T> {
    global: Vec<Arc<RelayConsumerQueue<T>>>,
    audiences: Option<Box<RelayAudiences<T>>>,
}

struct RelayAudiences<T> {
    next_id: usize,
    groups: BTreeMap<RelayAudienceId, RelayAudienceConsumers<T>>,
}

struct RelayAudienceConsumers<T> {
    dedicated: Vec<Arc<RelayConsumerQueue<T>>>,
    publication: Vec<Arc<RelayConsumerQueue<T>>>,
}

impl<T> Clone for RelayAudienceConsumers<T> {
    fn clone(&self) -> Self {
        Self {
            dedicated: self.dedicated.clone(),
            publication: self.publication.clone(),
        }
    }
}

impl<T> Clone for RelayAudiences<T> {
    fn clone(&self) -> Self {
        Self {
            next_id: self.next_id,
            groups: self.groups.clone(),
        }
    }
}

impl<T> Clone for RelayConsumerSet<T> {
    fn clone(&self) -> Self {
        Self {
            global: self.global.clone(),
            audiences: self.audiences.clone(),
        }
    }
}

impl<T> RelayConsumerSet<T> {
    fn all(&self) -> impl Iterator<Item = &Arc<RelayConsumerQueue<T>>> {
        let groups = self
            .audiences
            .iter()
            .flat_map(|audiences| audiences.groups.values());
        let dedicated = groups.flat_map(|group| group.dedicated.iter());
        self.global.iter().chain(dedicated)
    }

    fn with_receiver(
        &self,
        consumer: &Arc<RelayConsumerQueue<T>>,
        audience: Option<RelayAudienceId>,
    ) -> Self {
        if audience.is_none() && self.audiences.is_none() {
            let capacity = self
                .global
                .len()
                .checked_add(1)
                .assured("a live receiver occupies memory before it can register");
            let mut global = Vec::with_capacity(capacity);
            global.extend(self.global.iter().cloned());
            global.push(consumer.clone());
            return Self {
                global,
                audiences: None,
            };
        }
        let mut next = self.clone();
        if let Some(audience) = audience {
            let group = next
                .audiences
                .as_mut()
                .assured("an audience is published before it registers")
                .groups
                .get_mut(&audience)
                .assured("an audience remains registered for its fan-out lifetime");
            group.dedicated.push(consumer.clone());
            group.publication.push(consumer.clone());
        } else {
            next.global.push(consumer.clone());
            if let Some(audiences) = &mut next.audiences {
                for group in audiences.groups.values_mut() {
                    group.publication.push(consumer.clone());
                }
            }
        }
        next
    }

    fn without_receiver(&self, consumer: &Arc<RelayConsumerQueue<T>>) -> Self {
        if self.audiences.is_none() {
            let mut global = Vec::with_capacity(self.global.len());
            global.extend(
                self.global
                    .iter()
                    .filter(|registered| !Arc::ptr_eq(registered, consumer))
                    .cloned(),
            );
            return Self {
                global,
                audiences: None,
            };
        }
        let mut next = self.clone();
        next.global
            .retain(|registered| !Arc::ptr_eq(registered, consumer));
        if let Some(audiences) = &mut next.audiences {
            for group in audiences.groups.values_mut() {
                group
                    .dedicated
                    .retain(|registered| !Arc::ptr_eq(registered, consumer));
                group
                    .publication
                    .retain(|registered| !Arc::ptr_eq(registered, consumer));
            }
        }
        next
    }

    fn with_audience(
        &self,
    ) -> error_stack::Result<(Self, RelayAudienceId), RelayAudienceExhausted> {
        let mut next = self.clone();
        let audiences = next.audiences.get_or_insert_with(|| {
            Box::new(RelayAudiences {
                next_id: 0,
                groups: BTreeMap::new(),
            })
        });
        let id = RelayAudienceId(audiences.next_id);
        audiences.next_id = audiences
            .next_id
            .checked_add(1)
            .ok_or_else(|| error_stack::Report::new(RelayAudienceExhausted))?;
        audiences.groups.insert(
            id,
            RelayAudienceConsumers {
                dedicated: Vec::new(),
                publication: self.global.clone(),
            },
        );
        Ok((next, id))
    }
}

#[derive(Clone, Copy)]
pub(in crate::runtime) struct AllRelayConsumers;

/// Which consumers a turn on a [`RelayFanout`] orders against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RelayTurnScope {
    /// Global consumers only (an unpartitioned relay or whole-relay broadcast).
    All,
    /// Global consumers plus one fixed partition audience.
    Audience(RelayAudienceId),
}

impl RelayTurnScope {
    /// Whether a publication in `self` delivers to a consumer belonging to `consumer_audience`.
    const fn includes(self, consumer_audience: Option<RelayAudienceId>) -> bool {
        match (self, consumer_audience) {
            // Every publication delivers to global consumers.
            (_, None) => true,
            (Self::Audience(turn_audience), Some(audience)) => turn_audience.0 == audience.0,
            (Self::All, Some(_)) => false,
        }
    }
}

#[derive(Debug, Default)]
struct FanoutTurns {
    next_ticket: u64,
    /// Active turns in ascending ticket order, from before transport admission is acknowledged
    /// (or the start of a local publication) until the batch has been pushed into every selected
    /// consumer's queue or the turn is dropped.
    active: BTreeMap<u64, RelayTurnScope>,
}

/// A publisher's place in line at a relay fan-out, taken before the receiving node confirms
/// transport admission and held until the batch has been pushed into every selected consumer's
/// queue. Dropping it early removes the turn and wakes later publishers.
pub(in crate::runtime) struct RelayTurn<T> {
    fanout: Arc<RelayFanout<T>>,
    ticket: u64,
}

impl<T> fmt::Debug for RelayTurn<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RelayTurn")
            .field("ticket", &self.ticket)
            .finish_non_exhaustive()
    }
}

impl<T> Drop for RelayTurn<T> {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every confirmed routed batch releases its turn once delivery finishes or \
                      cancels"
        )
    )]
    fn drop(&mut self) {
        self.fanout.release_turn(self.ticket);
    }
}

struct BorrowedRelayTurn<'fanout, T> {
    fanout: &'fanout RelayFanout<T>,
    ticket: u64,
}

impl<T> Drop for BorrowedRelayTurn<'_, T> {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every local relay publication releases its turn once delivery finishes or \
                      cancels"
        )
    )]
    fn drop(&mut self) {
        self.fanout.release_turn(self.ticket);
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "selection borrows one immutable registration projection without synchronization \
                  or lifecycle work"
    )
)]
pub(in crate::runtime) trait RelayConsumerSelection<T>: Copy {
    fn select(self, registrations: &RelayConsumerSet<T>) -> &[Arc<RelayConsumerQueue<T>>];
    fn turn_scope(self) -> RelayTurnScope;
}

impl<T> RelayConsumerSelection<T> for AllRelayConsumers {
    fn select(self, registrations: &RelayConsumerSet<T>) -> &[Arc<RelayConsumerQueue<T>>] {
        &registrations.global
    }

    fn turn_scope(self) -> RelayTurnScope {
        RelayTurnScope::All
    }
}

impl<T> RelayConsumerSelection<T> for RelayAudienceId {
    fn select(self, registrations: &RelayConsumerSet<T>) -> &[Arc<RelayConsumerQueue<T>>] {
        let audiences = registrations
            .audiences
            .as_ref()
            .assured("an audience was installed before use");
        &audiences
            .groups
            .get(&self)
            .assured("an audience remains installed until its fan-out ends")
            .publication
    }

    fn turn_scope(self) -> RelayTurnScope {
        RelayTurnScope::Audience(self)
    }
}

struct RelayFanout<T> {
    /// The live consumers in registration order.
    ///
    /// A publisher reserves admission in this order, so it holds a later consumer's reservation
    /// only while it holds every earlier one. Two publishers into one relay therefore never each
    /// hold a reservation that the other is waiting for.
    consumers: ArcSwap<RelayConsumerSet<T>>,
    /// The admitted backlog each consumer may hold. It changes only together with a notification,
    /// so a publisher that enables its wait before reading it cannot miss a change.
    capacity: AtomicUsize,
    /// Publishers waiting in [`Self::admit`].
    ///
    /// `Notify::notify_waiters` takes the waiter-list lock on every call, so a consumer notifies
    /// only while this count shows a waiting publisher. A waiting publisher raises this count
    /// before it reads a consumer's admission count, and a consumer lowers its admission count
    /// before it reads this one. Both reach the admission count by read-modify-write, and those
    /// are totally ordered: when the consumer's comes first the publisher reads the freed room and
    /// is admitted, and when the publisher's comes first the consumer's acquires it and reads this
    /// count raised, so it wakes the publisher.
    waiting_publishers: AtomicUsize,
    /// Wakes waiting publishers when a consumer frees admission, capacity changes, a turn ends,
    /// or a consumer leaves.
    admission: Notify,
    /// Active delivery turns in confirmation order. Always a leaf lock: never held across an
    /// await and never nested with another lock or notification call.
    turns: Mutex<FanoutTurns>,
}

/// One consumer's share of a relay fan-out.
pub(in crate::runtime) struct RelayConsumerQueue<T> {
    /// Batches delivered to this consumer and not yet taken.
    batches: ConcurrentQueue<T>,
    /// Batches admitted to this consumer and not yet taken, including any that a publisher has
    /// reserved and not yet delivered. Publishers gate on this count instead of the queue length,
    /// so two publishers cannot both claim one free slot.
    admitted: AtomicUsize,
    /// The waker of this consumer's only receiver, since a [`RelayReceiver`] cannot be cloned.
    delivered: AtomicWaker,
    /// Set before the queue closes when its consumer left the fan-out because a drop destroyed
    /// it: a publisher that can no longer deliver here then releases this consumer's share of the
    /// batch as done, and the batches delivered before the close go back to the departing
    /// consumer, which releases them.
    released_on_departure: AtomicBool,
    /// Which fixed audience owns this consumer, or `None` for a common consumer.
    audience: Option<RelayAudienceId>,
}

/// The consumers one publication selected that left the fan-out releasing their share as done, as
/// a drop does, without taking the batch: the publisher resolves one share of every message for
/// each of them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct RelayDepartures {
    pub(in crate::runtime) released: usize,
}

impl RelayDepartures {
    fn count(&mut self, outcome: RelayDeliveryOutcome) {
        if let RelayDeliveryOutcome::ReleasedOnDeparture = outcome {
            self.released = self
                .released
                .checked_add(1)
                .assured("a publication selects fewer consumers than usize::MAX");
        }
    }
}

/// What handing a batch to one consumer did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayDeliveryOutcome {
    Delivered,
    /// The consumer left the fan-out; the batch it did not take is dropped.
    Left,
    /// The consumer left the fan-out releasing its share as done, which the publisher resolves.
    ReleasedOnDeparture,
}

/// Counts one publisher as waiting for admission until its wait returns or is cancelled.
pub(super) struct RelayAdmissionWait<'fanout, T> {
    fanout: &'fanout RelayFanout<T>,
}

/// Admissions reserved before a publisher can deliver to every selected consumer. Cancelling
/// that publisher returns them, including room a sibling audience needs in a common queue.
struct RelayPendingAdmissions<'a, T> {
    fanout: &'a RelayFanout<T>,
    consumers: Vec<&'a Arc<RelayConsumerQueue<T>>>,
}

/// Whether the admission a consumer returned frees room a publisher waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayAdmissionFreed {
    /// A publisher waits for room, so the consumer wakes the waiting publishers.
    PublisherWaiting,
    NobodyWaiting,
}

/// One consumer of a relay fan-out.
///
/// Dropping it leaves the fan-out, and the batches it has not taken are dropped with its queue.
pub(crate) struct RelayReceiver<T> {
    consumer: Arc<RelayConsumerQueue<T>>,
    fanout: Arc<RelayFanout<T>>,
}

/// The backlog of one consumer of a relay, for a drain that waits for this consumer and for no
/// other reader of the same relay. It keeps the consumer's queue, so whoever holds it lets it go
/// before the consumer leaves the fan-out.
pub(in crate::runtime) struct RelayConsumerBacklog<T> {
    consumer: Arc<RelayConsumerQueue<T>>,
}

impl<T> RelayConsumerBacklog<T> {
    /// The batches admitted to the consumer and not yet taken by it.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.consumer.admitted.load(Ordering::Acquire)
    }
}

impl<T> std::fmt::Debug for RelayConsumerBacklog<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RelayConsumerBacklog")
            .field("batches", &self.len())
            .finish()
    }
}

/// What [`RelayReceiver::try_recv`] found without waiting.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::runtime) enum RelayTryRecv<T> {
    /// The oldest batch delivered to the receiver and not yet taken.
    Batch(T),
    /// Nothing is queued, and the fan-out can still deliver more.
    Empty,
    /// The fan-out is gone, and every batch it delivered has been taken.
    Closed,
}

/// A batch returned to its publisher because no consumer was left to take it.
pub(in crate::runtime) struct RelayFanoutClosed<T> {
    pub(in crate::runtime) batch: T,
}

/// Why [`RelayPublication::try_broadcast_with`] delivered nothing.
pub(in crate::runtime) enum RelayTryBroadcast<T> {
    /// A consumer the publication counted, and that still takes batches, holds its whole capacity
    /// now, so the publisher built no batch and waits for room before it tries again.
    Full,
    /// No consumer was left to take the batch the publisher built.
    Closed(RelayFanoutClosed<T>),
}

/// One publication into a relay fan-out: the consumers registered when it began, which it both
/// counts and delivers to. A consumer that registers later receives later publications only, so
/// whatever a publisher prepares for each counted consumer matches the deliveries.
pub(in crate::runtime) struct RelayPublication<'fanout, T, Selection = AllRelayConsumers> {
    fanout: &'fanout RelayFanout<T>,
    consumers: Guard<StdArc<RelayConsumerSet<T>>>,
    selection: Selection,
}

impl<T> RelayBroadcast<T> {
    pub(crate) fn with_capacity(capacity: NonZeroUsize) -> Self {
        Self {
            fanout: Arc::new(RelayFanout {
                consumers: ArcSwap::from_pointee(RelayConsumerSet {
                    global: Vec::new(),
                    audiences: None,
                }),
                capacity: AtomicUsize::new(capacity.get()),
                waiting_publishers: AtomicUsize::new(0),
                admission: Notify::new(),
                turns: Mutex::new(FanoutTurns::default()),
            }),
        }
    }

    /// Takes a turn for a future whole-relay publication before transport admission is confirmed.
    pub(in crate::runtime) fn take_turn(&self) -> RelayTurn<T> {
        RelayFanout::take_owned_turn(&self.fanout, RelayTurnScope::All)
    }

    /// Adds a consumer that receives every batch whose publishing begins after this call.
    pub(crate) fn new_receiver(&self) -> RelayReceiver<T> {
        let consumer = Arc::new(RelayConsumerQueue::new(None));
        self.fanout.register(&consumer, None);
        RelayReceiver {
            consumer,
            fanout: self.fanout.clone(),
        }
    }

    /// Creates a fixed audience. Its publications include the common consumers and its own
    /// consumers, each once. Common consumers keep one queue across all audiences.
    pub(in crate::runtime) fn new_audience(
        &self,
    ) -> error_stack::Result<RelayAudience<T>, RelayAudienceExhausted> {
        loop {
            let observed = self.fanout.consumers.load_full();
            let (next, id) = observed.with_audience()?;
            let published = self
                .fanout
                .consumers
                .compare_and_swap(&observed, StdArc::new(next));
            if StdArc::ptr_eq(&published, &observed) {
                return Ok(RelayAudience {
                    fanout: self.fanout.clone(),
                    id,
                });
            }
        }
    }

    pub(crate) fn receiver_count(&self) -> usize {
        self.fanout.consumers.load().global.len()
    }

    /// The maximum backlog among the common and dedicated consumers, visiting each queue once.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the closed immutable registration iterator visits only this module's queue \
                      handles; its callbacks do not run operator code"
        )
    )]
    pub(in crate::runtime) fn len(&self) -> usize {
        let mut backlog = 0;
        for consumer in self.fanout.consumers.load().all() {
            backlog = backlog.max(consumer.admitted.load(Ordering::Acquire));
        }
        backlog
    }

    pub(in crate::runtime) fn capacity(&self) -> usize {
        self.fanout.capacity.load(Ordering::Acquire)
    }

    /// A drain watches the room consumers return through the same signal as waiting publishers.
    pub(super) fn observe_releases(&self) -> RelayAdmissionWait<'_, T> {
        RelayAdmissionWait::begin(&self.fanout)
    }

    #[cfg(test)]
    pub(crate) fn waiting_publishers(&self) -> usize {
        self.fanout.waiting_publishers.load(Ordering::Relaxed)
    }

    /// Changes the admitted backlog each consumer may hold.
    ///
    /// Buffered batches are kept. A smaller capacity holds publishers until every consumer's
    /// backlog drains below it, and a larger one admits waiting publishers at once.
    pub(in crate::runtime) fn set_capacity(&self, capacity: NonZeroUsize) {
        // Every capacity mutation participates in the lifetime handshake: a resize between an
        // audience registration and shutdown must carry that registration through to the ending.
        self.fanout.capacity.swap(capacity.get(), Ordering::AcqRel);
        self.fanout.admission.notify_waiters();
    }

    /// Ends delivery to every consumer registered so far.
    ///
    /// Each of them takes the batches already delivered to it and then observes that nothing more
    /// will come, exactly as if the fan-out had been dropped. A publisher skips a closed consumer,
    /// including one it is already waiting on, so a consumer that never drains its backlog cannot
    /// hold the fan-out. A consumer registered afterwards receives every batch whose publishing
    /// begins after it registers, as any consumer does.
    pub(in crate::runtime) fn close_receivers(&self) {
        for consumer in self.fanout.consumers.load().all() {
            consumer.batches.close();
            consumer.delivered.wake();
        }
        self.fanout.admission.notify_waiters();
    }
}

impl<T> RelayAudience<T> {
    /// Queued or reserved batches belonging only to this audience. Common consumers have their
    /// own lifecycle and cannot keep an unrelated partition's handoff waiting.
    pub(in crate::runtime) fn dedicated_len(&self) -> usize {
        let registrations = self.fanout.consumers.load();
        let audiences = registrations
            .audiences
            .as_ref()
            .verified("the audience was published");
        audiences
            .groups
            .get(&self.id)
            .verified("the audience remains published")
            .dedicated
            .iter()
            .map(|consumer| consumer.admitted.load(Ordering::Acquire))
            .max()
            .unwrap_or(0)
    }

    pub(in crate::runtime) fn new_receiver(&self) -> RelayReceiver<T> {
        let consumer = Arc::new(RelayConsumerQueue::new(Some(self.id)));
        self.fanout.register(&consumer, Some(self.id));
        if !self.fanout.audience_registration_is_live() {
            consumer.batches.close();
        }
        RelayReceiver {
            consumer,
            fanout: self.fanout.clone(),
        }
    }

    /// Takes a turn for a future publication to this audience before transport admission is
    /// confirmed.
    pub(in crate::runtime) fn take_turn(&self) -> RelayTurn<T> {
        RelayFanout::take_owned_turn(&self.fanout, RelayTurnScope::Audience(self.id))
    }

    pub(in crate::runtime) fn publication(&self) -> RelayPublication<'_, T, RelayAudienceId> {
        RelayPublication {
            fanout: &self.fanout,
            consumers: self.fanout.consumers.load(),
            selection: self.id,
        }
    }
}

impl<T> Clone for RelayAudience<T> {
    fn clone(&self) -> Self {
        Self {
            fanout: self.fanout.clone(),
            id: self.id,
        }
    }
}

impl<T> fmt::Debug for RelayAudience<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RelayAudience")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<T> RelayBroadcast<T> {
    /// Begins one publication into the consumers registered now.
    pub(in crate::runtime) fn publication(&self) -> RelayPublication<'_, T> {
        RelayPublication {
            fanout: &self.fanout,
            consumers: self.fanout.consumers.load(),
            selection: AllRelayConsumers,
        }
    }
}

impl<T: Clone> RelayBroadcast<T> {
    /// Delivers `batch` to every consumer registered when publishing begins.
    pub(in crate::runtime) async fn broadcast(
        &self,
        batch: T,
    ) -> Result<RelayDepartures, RelayFanoutClosed<T>> {
        self.publication().broadcast(batch).await
    }
}

impl<T, Selection: RelayConsumerSelection<T>> RelayPublication<'_, T, Selection> {
    /// How many consumers this publication delivers to.
    pub(in crate::runtime) fn receivers(&self) -> usize {
        self.selection.select(&self.consumers).len()
    }

    /// Waits until every consumer this publication counted can take one more batch, and keeps none
    /// of that room once it returns. A consumer that has left, or leaves meanwhile, no longer
    /// counts, as [`Self::try_broadcast_with`] skips it.
    ///
    /// A publisher that must not wait for room while it holds something a consumer's progress can
    /// depend on, such as a relay dispatch permit a fence counts, waits here first and then delivers
    /// with [`Self::try_broadcast_with`] once it holds it. Another publisher can take the room seen
    /// here first; the delivery then finds the consumer full, and its publisher waits here again.
    pub(in crate::runtime) async fn wait_for_room(self) {
        let Self {
            fanout,
            consumers,
            selection,
        } = self;
        let capacity = fanout.capacity.load(Ordering::Acquire);
        let mut first_full = None;
        for (index, consumer) in selection.select(&consumers).iter().enumerate() {
            if !consumer.has_room(capacity) {
                first_full = Some(index);
                break;
            }
        }
        let Some(first_full) = first_full else {
            return;
        };
        // The wait reserves room in registration order, as a publication that waits does, so every
        // consumer that frees room wakes it. Once each consumer it waited for had room, dropping
        // the reservations gives that room back and wakes the publishers waiting for it.
        let consumers = Guard::into_inner(consumers);
        let remaining = &selection.select(&consumers)[first_full..];
        let mut reserved = RelayPendingAdmissions {
            fanout,
            consumers: Vec::with_capacity(remaining.len()),
        };
        for consumer in remaining {
            if fanout.admit(consumer).await {
                reserved.consumers.push(consumer);
            }
        }
        drop(reserved);
    }
}

impl<T: Clone, Selection: RelayConsumerSelection<T>> RelayPublication<'_, T, Selection> {
    /// Delivers the batch `build` makes to every consumer this publication counted when each of
    /// them can take it now, and never waits.
    ///
    /// A consumer that has left is skipped, as [`Self::broadcast`] skips it. When a consumer that
    /// still takes batches is at capacity, it gives back the room it reserved on the others, builds
    /// nothing and answers [`RelayTryBroadcast::Full`]. Otherwise it answers as
    /// [`Self::broadcast`] does: the batch comes back only when no consumer is left to take it, and
    /// the answer counts the consumers that left releasing their share as done.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the batch it delivers; local callback \
                                   bodies remain analyzed")
    )]
    pub(in crate::runtime) fn try_broadcast_with(
        self,
        build: impl FnOnce() -> T,
    ) -> Result<RelayDepartures, RelayTryBroadcast<T>> {
        let Self {
            fanout,
            consumers,
            selection,
        } = self;
        let selected = selection.select(&consumers);
        let capacity = fanout.capacity.load(Ordering::Acquire);
        let mut first_full = None;
        for (index, consumer) in selected.iter().enumerate() {
            if fanout.has_pending_turn(consumer.audience) || !consumer.try_admit(capacity) {
                first_full = Some(index);
                break;
            }
        }
        let Some(first_full) = first_full else {
            return RelayConsumerQueue::deliver_each(
                selected.iter(),
                build(),
                RelayDepartures::default(),
            )
            .map_err(|batch| RelayTryBroadcast::Closed(RelayFanoutClosed { batch }));
        };

        // A consumer could not take the batch now. One that has left is skipped, as a waiting
        // publication skips it, so only a consumer that still takes batches holds the attempt
        // back; returning then drops the reservations, which gives their room back and wakes the
        // publishers waiting for it.
        let (reserved, remaining) = selected.split_at(first_full);
        let mut admitted = RelayPendingAdmissions {
            fanout,
            consumers: reserved.iter().collect(),
        };
        let mut departures = RelayDepartures::default();
        for consumer in remaining {
            if consumer.batches.is_closed() {
                departures.count(consumer.departure());
                continue;
            }
            if fanout.has_pending_turn(consumer.audience) || !consumer.try_admit(capacity) {
                return Err(RelayTryBroadcast::Full);
            }
            admitted.consumers.push(consumer);
        }
        RelayConsumerQueue::deliver_each(
            std::mem::take(&mut admitted.consumers),
            build(),
            departures,
        )
        .map_err(|batch| RelayTryBroadcast::Closed(RelayFanoutClosed { batch }))
    }

    /// Delivers `batch` to every consumer this publication counted, as [`Self::broadcast_with`]
    /// does.
    pub(in crate::runtime) fn broadcast(
        self,
        batch: T,
    ) -> impl Future<Output = Result<RelayDepartures, RelayFanoutClosed<T>>> {
        self.broadcast_with(|| batch)
    }

    /// Delivers the batch `build` makes to every consumer this publication counted.
    ///
    /// Waits while any of those consumers is at capacity. A consumer that leaves during the wait is
    /// skipped, and the batch comes back only when no consumer is left to take it. The answer
    /// counts the consumers that left releasing their share as done without taking the batch,
    /// whose shares the caller resolves.
    ///
    /// The batch is built once the wait is over. A publisher that gives the wait up has built
    /// nothing, delivered nothing, and given back the room it had reserved.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the batch it delivers; local callback \
                                   bodies remain analyzed")
    )]
    pub(in crate::runtime) async fn broadcast_with(
        self,
        build: impl FnOnce() -> T,
    ) -> Result<RelayDepartures, RelayFanoutClosed<T>> {
        self.broadcast_with_turn(None, build).await
    }

    /// Delivers the batch `build` makes to every consumer this publication counted, honouring a
    /// pre-acquired [`RelayTurn`] (taken before transport admission was acknowledged) or taking a
    /// new turn for the duration of this publication.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the batch it delivers; local callback \
                                   bodies remain analyzed")
    )]
    pub(in crate::runtime) async fn broadcast_with_turn(
        self,
        turn: Option<&RelayTurn<T>>,
        build: impl FnOnce() -> T,
    ) -> Result<RelayDepartures, RelayFanoutClosed<T>> {
        let Self {
            fanout,
            consumers,
            selection,
        } = self;
        let selected = selection.select(&consumers);
        if selected.is_empty() {
            return Err(RelayFanoutClosed { batch: build() });
        }
        let local_turn;
        let ticket = match turn {
            Some(pre_acquired) => {
                debug_assert!(
                    std::ptr::eq(Arc::as_ptr(&pre_acquired.fanout), fanout),
                    "a relay turn must belong to the fan-out being published to"
                );
                pre_acquired.ticket
            }
            None => {
                local_turn = fanout.take_borrowed_turn(selection.turn_scope());
                local_turn.ticket
            }
        };
        let capacity = fanout.capacity.load(Ordering::Acquire);
        let mut first_full = None;
        for (index, consumer) in selected.iter().enumerate() {
            if !fanout.is_turn_at_front(ticket, consumer.audience) || !consumer.try_admit(capacity)
            {
                first_full = Some(index);
                break;
            }
        }
        let Some(first_full) = first_full else {
            return RelayConsumerQueue::deliver_each(
                selected.iter(),
                build(),
                RelayDepartures::default(),
            )
            .map_err(|batch| RelayFanoutClosed { batch });
        };

        // A consumer is at capacity or an earlier turn is still ahead, so the consumer list is held
        // by reference count rather than through the short-lived load guard. Admissions already
        // reserved stay held while the remaining consumers are admitted in registration order.
        let consumers = Guard::into_inner(consumers);
        let (reserved, remaining) = selection.select(&consumers).split_at(first_full);
        let mut admitted = RelayPendingAdmissions {
            fanout,
            consumers: reserved.iter().collect(),
        };
        let mut departures = RelayDepartures::default();
        for consumer in remaining {
            if fanout.admit_with_turn(consumer, ticket).await {
                admitted.consumers.push(consumer);
            } else {
                departures.count(consumer.departure());
            }
        }
        RelayConsumerQueue::deliver_each(
            std::mem::take(&mut admitted.consumers),
            build(),
            departures,
        )
        .map_err(|batch| RelayFanoutClosed { batch })
    }
}

#[cfg(test)]
impl<T: Clone> RelayBroadcast<T> {
    /// Publishes `batch` as a relay does, for tests outside the runtime. `false` means no
    /// consumer was left to take it.
    pub(crate) async fn publish_for_test(&self, batch: T) -> bool {
        self.broadcast(batch).await.is_ok()
    }
}

/// One batch taken from a consumer queue together with the caller's handoff guard and whether a
/// publisher is waiting on the freed room.
struct TakenBatch<T, G> {
    batch: T,
    guard: G,
    freed: RelayAdmissionFreed,
}

impl<T> RelayFanout<T> {
    /// Meets the parent's ending after publishing an audience's receiver. If this read-modify-write
    /// comes first, the ending acquires the registration; otherwise this read acquires the ending
    /// and the caller closes its own queue. Resizing keeps that release sequence intact.
    fn audience_registration_is_live(&self) -> bool {
        self.capacity.fetch_add(0, Ordering::AcqRel) != 0
    }

    fn allocate_turn(&self, scope: RelayTurnScope) -> u64 {
        let mut turns = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "bounded leaf mutex assigns one monotonic turn ticket and inserts it; never nested \
             and never held across an await",
            self.turns.lock(),
        );
        let ticket = turns.next_ticket;
        turns.next_ticket = ticket
            .checked_add(1)
            .assured("a relay fan-out cannot issue 2^64 turns on one node");
        turns.active.insert(ticket, scope);
        ticket
    }

    fn take_owned_turn(fanout: &Arc<Self>, scope: RelayTurnScope) -> RelayTurn<T> {
        let ticket = fanout.allocate_turn(scope);
        RelayTurn {
            fanout: Arc::clone(fanout),
            ticket,
        }
    }

    fn take_borrowed_turn(&self, scope: RelayTurnScope) -> BorrowedRelayTurn<'_, T> {
        let ticket = self.allocate_turn(scope);
        BorrowedRelayTurn {
            fanout: self,
            ticket,
        }
    }

    fn release_turn(&self, ticket: u64) {
        let wake = {
            let mut turns = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "bounded leaf mutex removes one finished turn before notifying waiters; never \
                 nested and never held across an await",
                self.turns.lock(),
            );
            let removed = turns.active.remove(&ticket).is_some();
            removed && !turns.active.is_empty()
        };
        if wake {
            self.admission.notify_waiters();
        }
    }

    fn is_turn_at_front(&self, ticket: u64, consumer_audience: Option<RelayAudienceId>) -> bool {
        let turns = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "bounded leaf mutex checks whether any earlier active turn shares this consumer's \
             audience; never nested and never held across an await",
            self.turns.lock(),
        );
        !turns
            .active
            .range(..ticket)
            .any(|(_, scope)| scope.includes(consumer_audience))
    }

    fn has_pending_turn(&self, consumer_audience: Option<RelayAudienceId>) -> bool {
        let turns = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "bounded leaf mutex checks whether any active turn targets this consumer's audience \
             before fast-path admission; never nested and never held across an await",
            self.turns.lock(),
        );
        turns
            .active
            .values()
            .any(|scope| scope.includes(consumer_audience))
    }

    /// Reserves one admission on `consumer`, waiting while it is at capacity.
    ///
    /// Returns `false` once the consumer has left the fan-out. The wait keeps every admission the
    /// publisher already reserved on earlier consumers.
    async fn admit(&self, consumer: &RelayConsumerQueue<T>) -> bool {
        let wait = RelayAdmissionWait::begin(self);
        loop {
            nervix_primitives::task::consume_budget().await;
            let admission = self.admission.notified();
            tokio::pin!(admission);
            admission.as_mut().enable();
            if consumer.batches.is_closed() {
                return false;
            }
            if consumer.try_admit_while_waiting(&wait, self.capacity.load(Ordering::Acquire)) {
                return true;
            }
            admission.await;
        }
    }

    /// Reserves one admission on `consumer` once `ticket` is at the front of the turn order for
    /// `consumer` and `consumer` has capacity.
    ///
    /// Returns `false` once the consumer has left the fan-out. Because `admission.enable()` runs
    /// before inspecting `self.turns`, any earlier turn that finishes afterwards acquires
    /// `self.turns` after this check and calls `self.admission.notify_waiters()`, so this waiter
    /// cannot miss its turn.
    async fn admit_with_turn(&self, consumer: &RelayConsumerQueue<T>, ticket: u64) -> bool {
        let wait = RelayAdmissionWait::begin(self);
        loop {
            nervix_primitives::task::consume_budget().await;
            let admission = self.admission.notified();
            tokio::pin!(admission);
            admission.as_mut().enable();
            if consumer.batches.is_closed() {
                return false;
            }
            if self.is_turn_at_front(ticket, consumer.audience)
                && consumer.try_admit_while_waiting(&wait, self.capacity.load(Ordering::Acquire))
            {
                return true;
            }
            admission.await;
        }
    }

    /// Takes the oldest batch delivered to `consumer`, runs `on_take` before returning its
    /// admission so quiesce accounting overlaps the dequeue without pulsing on an empty queue, and
    /// reports whether a publisher waits for the room it freed.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the quiesce handoff guard taken on a \
                                   popped batch; local callback bodies remain checked")
    )]
    fn take_from_with<G>(
        &self,
        consumer: &RelayConsumerQueue<T>,
        on_take: impl FnOnce() -> G,
    ) -> Result<TakenBatch<T, G>, PopError> {
        let (batch, guard) = consumer.take_with(on_take)?;
        // Relaxed: returning the admission was a read-modify-write, which acquires the read of a
        // publisher that raised this count before it.
        let freed = if self.waiting_publishers.load(Ordering::Relaxed) > 0 {
            RelayAdmissionFreed::PublisherWaiting
        } else {
            RelayAdmissionFreed::NobodyWaiting
        };
        Ok(TakenBatch {
            batch,
            guard,
            freed,
        })
    }

    fn register(&self, consumer: &Arc<RelayConsumerQueue<T>>, audience: Option<RelayAudienceId>) {
        self.consumers
            .rcu(|consumers| consumers.with_receiver(consumer, audience));
    }

    fn deregister(&self, consumer: &Arc<RelayConsumerQueue<T>>) {
        // Copy-on-write rebuilds the whole list on every change, so finding the leaving consumer
        // is part of that copy rather than a separate lookup.
        self.consumers
            .rcu(|consumers| consumers.without_receiver(consumer));
    }
}

impl<T> RelayConsumerQueue<T> {
    fn new(audience: Option<RelayAudienceId>) -> Self {
        Self {
            batches: ConcurrentQueue::unbounded(),
            admitted: AtomicUsize::new(0),
            delivered: AtomicWaker::new(),
            released_on_departure: AtomicBool::new(false),
            audience,
        }
    }

    /// Reserves one admission, or reports that this consumer already holds `capacity`.
    fn try_admit(&self, capacity: usize) -> bool {
        self.admit_from(self.admitted.load(Ordering::Acquire), capacity)
    }

    /// Whether this consumer has left, or held less than `capacity` when it was read. It reserves
    /// nothing and decides nothing alone: a publisher that sees room here still reserves it, and one
    /// that sees none waits through [`RelayFanout::admit`].
    fn has_room(&self, capacity: usize) -> bool {
        self.batches.is_closed() || self.admitted.load(Ordering::Acquire) < capacity
    }

    /// Reserves one admission for a publisher whose wait has raised the waiting count, or reports
    /// that this consumer already holds `capacity`.
    ///
    /// The admission count is first read with a read-modify-write, which reads its newest value.
    /// A consumer that returned an admission before it is seen here, and one that returns an
    /// admission after it acquires it and reads the waiting count `wait` raised, so it wakes this
    /// publisher. A plain load could miss both: it may return a count from before a consumer's
    /// release that preceded it, while that consumer's read of the waiting count returns none.
    fn try_admit_while_waiting(&self, _wait: &RelayAdmissionWait<'_, T>, capacity: usize) -> bool {
        let admitted = self.admitted.fetch_add(0, Ordering::AcqRel);
        self.admit_from(admitted, capacity)
    }

    /// Raises the admission count from the value last read, unless that value already holds
    /// `capacity`.
    fn admit_from(&self, mut admitted: usize, capacity: usize) -> bool {
        loop {
            if admitted >= capacity {
                return false;
            }
            let raised = admitted
                .checked_add(1)
                .verified("the comparison above holds the count below the capacity");
            match self.admitted.compare_exchange_weak(
                admitted,
                raised,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(current) => admitted = current,
            }
        }
    }

    /// Hands one admitted batch to this consumer and wakes its receiver.
    fn deliver(&self, batch: T) -> RelayDeliveryOutcome {
        match self.batches.push(batch) {
            Ok(()) => {
                self.delivered.wake();
                RelayDeliveryOutcome::Delivered
            }
            // The queue is unbounded, so a push fails only once the receiver has left. The
            // rejected batch is dropped here, and its admission is returned.
            Err(PushError::Closed(_) | PushError::Full(_)) => {
                self.release_admission();
                self.departure()
            }
        }
    }

    /// How this consumer left the fan-out, once its queue is closed. Acquire: the departing
    /// consumer set the flag before it closed the queue, and the closed queue the caller observed
    /// publishes that store.
    fn departure(&self) -> RelayDeliveryOutcome {
        if self.released_on_departure.load(Ordering::Acquire) {
            RelayDeliveryOutcome::ReleasedOnDeparture
        } else {
            RelayDeliveryOutcome::Left
        }
    }

    /// Takes the oldest delivered batch, runs `on_take` while its admission is still counted, and
    /// then returns that admission. An empty or closed queue never invokes `on_take`.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the quiesce handoff guard taken on a \
                                   popped batch; local callback bodies remain checked")
    )]
    fn take_with<G>(&self, on_take: impl FnOnce() -> G) -> Result<(T, G), PopError> {
        let batch = self.batches.pop()?;
        let guard = on_take();
        self.release_admission();
        Ok((batch, guard))
    }

    /// Returns one admission. The read-modify-write releases the consumer's progress to a drain
    /// that reads the count after it, and acquires the read of a publisher whose wait raised the
    /// waiting count before it.
    fn release_admission(&self) {
        self.admitted
            .fetch_sub(1, Ordering::AcqRel)
            .checked_sub(1)
            .verified("every release follows the admission that raised the count");
    }
}

impl<T: Clone> RelayConsumerQueue<T> {
    /// Delivers `batch` to each admitted consumer, cloning it for every consumer but the last.
    ///
    /// Returns the batch when there is no consumer to deliver it to.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    fn deliver_each<'consumer>(
        consumers: impl IntoIterator<Item = &'consumer Arc<Self>>,
        batch: T,
        mut departures: RelayDepartures,
    ) -> Result<RelayDepartures, T>
    where
        T: 'consumer,
    {
        let mut consumers = consumers.into_iter();
        let Some(mut current) = consumers.next() else {
            if departures.released > 0 {
                return Ok(departures);
            }
            return Err(batch);
        };
        for next in consumers {
            departures.count(current.deliver(batch.clone()));
            current = next;
        }
        departures.count(current.deliver(batch));
        Ok(departures)
    }
}

impl<'fanout, T> RelayAdmissionWait<'fanout, T> {
    pub(super) fn signal(&self) -> &Notify {
        &self.fanout.admission
    }

    /// Publish the drain's registration to consumers that return admission after this read,
    /// and acquire any returns that completed earlier so the following count loads see them.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the published registration iterator visits only relay queues")
    )]
    pub(super) fn synchronize(&self) {
        for consumer in self.fanout.consumers.load().all() {
            consumer.admitted.fetch_add(0, Ordering::AcqRel);
        }
    }

    /// Counts one publisher as waiting. Relaxed: the publisher's read-modify-write of a consumer's
    /// admission count, which follows in program order, releases the raised count to every
    /// consumer whose return of an admission comes after it.
    fn begin(fanout: &'fanout RelayFanout<T>) -> Self {
        fanout
            .waiting_publishers
            .fetch_add(1, Ordering::Relaxed)
            .checked_add(1)
            .assured("a node cannot hold usize::MAX publishers waiting on one relay");
        Self { fanout }
    }
}

impl<T> Drop for RelayAdmissionWait<'_, T> {
    fn drop(&mut self) {
        self.fanout
            .waiting_publishers
            .fetch_sub(1, Ordering::Relaxed)
            .checked_sub(1)
            .verified("this wait raised the count when it began");
    }
}

impl<T> Drop for RelayPendingAdmissions<'_, T> {
    fn drop(&mut self) {
        for consumer in &self.consumers {
            consumer.release_admission();
        }
        // Returning an admission uses the same read-modify-write as a receiver taking a batch.
        // It acquires an earlier waiting publisher's raised count; a publisher that comes later
        // observes the returned room in its own read-modify-write before deciding to sleep.
        if !self.consumers.is_empty() && self.fanout.waiting_publishers.load(Ordering::Relaxed) > 0
        {
            self.fanout.admission.notify_waiters();
        }
    }
}

impl<T> Drop for RelayBroadcast<T> {
    fn drop(&mut self) {
        // Acquire a retained audience's preceding registration; a later registration acquires
        // this ending swap and closes its own queue. No retained audience can reopen delivery.
        self.fanout.capacity.swap(0, Ordering::AcqRel);
        // Each receiver takes what was already delivered and then observes the ending.
        for consumer in self.fanout.consumers.load().all() {
            consumer.batches.close();
            consumer.delivered.wake();
        }
        self.fanout.admission.notify_waiters();
    }
}

impl<T> fmt::Debug for RelayBroadcast<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RelayBroadcast")
            .field("capacity", &self.capacity())
            .field("receiver_count", &self.receiver_count())
            .field("len", &self.len())
            .finish()
    }
}

impl<T> RelayReceiver<T> {
    /// Waits for the next batch, or returns `None` once the fan-out is gone and drained.
    pub(crate) async fn recv(&mut self) -> Option<T> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    pub(in crate::runtime) fn try_recv(&mut self) -> RelayTryRecv<T> {
        match self.try_recv_with(|| ()) {
            RelayTryRecv::Batch((batch, ())) => RelayTryRecv::Batch(batch),
            RelayTryRecv::Empty => RelayTryRecv::Empty,
            RelayTryRecv::Closed => RelayTryRecv::Closed,
        }
    }

    /// Tries to take the oldest batch, invoking `on_take` only when a batch is popped and before
    /// its relay admission is released.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the quiesce handoff guard taken on a \
                                   popped batch; local callback bodies remain checked")
    )]
    pub(in crate::runtime) fn try_recv_with<G>(
        &mut self,
        on_take: impl FnOnce() -> G,
    ) -> RelayTryRecv<(T, G)> {
        match self.take_with(on_take) {
            Ok(taken) => RelayTryRecv::Batch(taken),
            Err(PopError::Empty) => RelayTryRecv::Empty,
            Err(PopError::Closed) => RelayTryRecv::Closed,
        }
    }

    pub(in crate::runtime) fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        match self.poll_recv_with(cx, || ()) {
            Poll::Ready(Some((batch, ()))) => Poll::Ready(Some(batch)),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    /// Polls for the oldest batch, invoking `on_take` only when a batch is popped and before its
    /// relay admission is released.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the quiesce handoff guard taken on a \
                                   popped batch; local callback bodies remain checked")
    )]
    pub(in crate::runtime) fn poll_recv_with<G>(
        &mut self,
        cx: &mut Context<'_>,
        mut on_take: impl FnMut() -> G,
    ) -> Poll<Option<(T, G)>> {
        match self.take_with(&mut on_take) {
            Ok(taken) => return Poll::Ready(Some(taken)),
            Err(PopError::Closed) => return Poll::Ready(None),
            Err(PopError::Empty) => {}
        }
        self.consumer.delivered.register(cx.waker());
        // A delivery that landed after the attempt above and before the registration woke no
        // one, so look again now that the waker is registered.
        match self.take_with(on_take) {
            Ok(taken) => Poll::Ready(Some(taken)),
            Err(PopError::Closed) => Poll::Ready(None),
            Err(PopError::Empty) => Poll::Pending,
        }
    }

    /// Batches delivered to this receiver and not yet taken.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.consumer.batches.len()
    }

    /// This consumer's backlog, for the drain of the graph node that reads it.
    pub(in crate::runtime) fn backlog(&self) -> RelayConsumerBacklog<T> {
        RelayConsumerBacklog {
            consumer: self.consumer.clone(),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the quiesce handoff guard taken on a \
                                   popped batch; local callback bodies remain checked")
    )]
    fn take_with<G>(&self, on_take: impl FnOnce() -> G) -> Result<(T, G), PopError> {
        let taken = self.fanout.take_from_with(&self.consumer, on_take)?;
        if taken.freed == RelayAdmissionFreed::PublisherWaiting {
            self.fanout.admission.notify_waiters();
        }
        Ok((taken.batch, taken.guard))
    }
}

impl<T> RelayReceiver<T> {
    /// Leaves the fan-out as the drop that destroys this consumer does, and answers the batches
    /// delivered here that it has not taken, whose shares the caller releases as done. A
    /// publisher that selected this consumer and can no longer deliver to it releases its share
    /// as done instead, so each share is resolved once: by whichever side holds the batch when
    /// the queue closes.
    pub(in crate::runtime) fn depart_releasing(&mut self) -> Vec<T> {
        // Release: the flag is visible to every publisher that observes the queue closed below.
        self.consumer
            .released_on_departure
            .store(true, Ordering::Release);
        self.fanout.deregister(&self.consumer);
        self.consumer.batches.close();
        self.fanout.admission.notify_waiters();
        let mut delivered = Vec::new();
        while let Ok((batch, ())) = self.take_with(|| ()) {
            delivered.push(batch);
        }
        delivered
    }
}

impl<T> Drop for RelayReceiver<T> {
    fn drop(&mut self) {
        // Leave the consumer list before closing the queue, so a publisher that loads the list
        // afterwards never admits to this receiver. A publisher still holding the earlier list
        // finds the queue closed, and a waiting one is woken to notice.
        self.fanout.deregister(&self.consumer);
        self.consumer.batches.close();
        self.fanout.admission.notify_waiters();
    }
}

impl<T> fmt::Debug for RelayReceiver<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RelayReceiver")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for RelayFanoutClosed<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RelayFanoutClosed")
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Display for RelayFanoutClosed<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("no relay consumer is left to take the batch")
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroUsize;

    use meticulous::ResultExt as _;

    use super::{RelayBroadcast, RelayDepartures, RelayTryBroadcast, RelayTryRecv};

    #[nervix_primitives::test]
    async fn a_consumer_that_departs_releasing_takes_back_what_was_delivered_to_it() {
        let channel = RelayBroadcast::with_capacity(capacity(2));
        let mut departing = channel.new_receiver();
        let mut staying = channel.new_receiver();
        let delivered = channel
            .broadcast(1)
            .await
            .assured("both consumers have room");
        assert_eq!(delivered, RelayDepartures::default());

        assert_eq!(departing.depart_releasing(), vec![1]);
        assert_eq!(staying.try_recv(), RelayTryRecv::Batch(1));
        // A publication after the departure selects only the consumer that stays.
        let after = channel
            .broadcast(2)
            .await
            .assured("the staying consumer has room");
        assert_eq!(after, RelayDepartures::default());
        assert_eq!(staying.try_recv(), RelayTryRecv::Batch(2));
        assert_eq!(departing.try_recv(), RelayTryRecv::Closed);
    }

    #[nervix_primitives::test]
    async fn a_publication_that_selected_a_released_consumer_reports_its_departure() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let mut departing = channel.new_receiver();
        let mut staying = channel.new_receiver();
        channel
            .broadcast(0)
            .await
            .assured("both consumers have room");
        assert_eq!(staying.try_recv(), RelayTryRecv::Batch(0));

        // The departing consumer is at capacity, so the publication waits for its room.
        let publication = channel.broadcast(1);
        tokio::pin!(publication);
        assert!(futures_util::poll!(publication.as_mut()).is_pending());
        assert_eq!(departing.depart_releasing(), vec![0]);
        let delivered = publication.await.assured("the staying consumer has room");
        assert_eq!(delivered, RelayDepartures { released: 1 });
        assert_eq!(staying.try_recv(), RelayTryRecv::Batch(1));
    }

    #[nervix_primitives::test]
    async fn a_consumer_that_leaves_without_releasing_reports_no_departure() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let leaving = channel.new_receiver();
        let mut staying = channel.new_receiver();
        channel
            .broadcast(0)
            .await
            .assured("both consumers have room");
        assert_eq!(staying.try_recv(), RelayTryRecv::Batch(0));
        let publication = channel.broadcast(1);
        tokio::pin!(publication);
        assert!(futures_util::poll!(publication.as_mut()).is_pending());
        drop(leaving);
        let delivered = publication.await.assured("the staying consumer has room");
        assert_eq!(delivered, RelayDepartures::default());
        assert_eq!(staying.try_recv(), RelayTryRecv::Batch(1));
    }

    #[nervix_primitives::test]
    async fn audiences_isolate_dedicated_consumers_and_share_one_common_queue() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let first = channel
            .new_audience()
            .assured("two audiences fit in memory");
        let second = channel
            .new_audience()
            .assured("two audiences fit in memory");
        let mut common = channel.new_receiver();
        let mut left = first.new_receiver();
        let mut right = second.new_receiver();
        first
            .publication()
            .broadcast(11)
            .await
            .assured("all selected queues are empty");
        assert_eq!(left.recv().await, Some(11));
        assert_eq!(right.try_recv(), RelayTryRecv::Empty);

        let publication = second.publication();
        assert_eq!(publication.receivers(), 2);
        let blocked = publication.broadcast(22);
        tokio::pin!(blocked);
        assert!(
            futures_util::poll!(blocked.as_mut()).is_pending(),
            "the common reader retains its one-slot bound across audiences"
        );
        assert_eq!(common.recv().await, Some(11));
        blocked.await.assured("the common reader returned its slot");
        assert_eq!(right.recv().await, Some(22));
        assert_eq!(common.recv().await, Some(22));
        assert_eq!(left.try_recv(), RelayTryRecv::Empty);
    }

    #[nervix_primitives::test]
    async fn an_audience_counts_and_delivers_the_same_registration_snapshot() {
        let channel = RelayBroadcast::with_capacity(capacity(2));
        let audience = channel
            .new_audience()
            .assured("one audience fits in memory");
        let mut first = audience.new_receiver();
        let publication = audience.publication();
        let mut joined = audience.new_receiver();
        let mut common = channel.new_receiver();
        assert_eq!(publication.receivers(), 1);
        publication
            .broadcast(7)
            .await
            .assured("the original receiver has room");
        assert_eq!(first.recv().await, Some(7));
        assert_eq!(joined.try_recv(), RelayTryRecv::Empty);
        assert_eq!(common.try_recv(), RelayTryRecv::Empty);
        assert_eq!(audience.publication().receivers(), 3);
    }

    #[nervix_primitives::test]
    async fn cancelling_a_blocked_audience_returns_its_common_queue_reservation() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let first = channel
            .new_audience()
            .assured("two audiences fit in memory");
        let second = channel
            .new_audience()
            .assured("two audiences fit in memory");
        let mut common = channel.new_receiver();
        let _blocked_consumer = first.new_receiver();
        let _ready_consumer = second.new_receiver();
        first
            .publication()
            .broadcast(1)
            .await
            .assured("the queues start empty");
        assert_eq!(common.recv().await, Some(1));
        {
            let pending = first.publication().broadcast(2);
            tokio::pin!(pending);
            assert!(futures_util::poll!(pending.as_mut()).is_pending());
        }
        assert_eq!(common.try_recv(), RelayTryRecv::Empty);
        let next = second.publication().broadcast(3);
        tokio::pin!(next);
        assert!(
            futures_util::poll!(next.as_mut()).is_ready(),
            "cancellation must return the reservation for the undelivered batch"
        );
        assert_eq!(common.recv().await, Some(3));
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn shuttle_cancelling_a_partial_audience_admission_wakes_a_sibling_publisher() {
        nervix_model_harness::shuttle::check_dfs(
            || {
                shuttle::future::block_on(async {
                    let channel = RelayBroadcast::with_capacity(capacity(1));
                    let left = channel
                        .new_audience()
                        .assured("two audiences fit in memory");
                    let right = channel
                        .new_audience()
                        .assured("two audiences fit in memory");
                    let mut common = channel.new_receiver();
                    let _left_consumer = left.new_receiver();
                    let _right_consumer = right.new_receiver();
                    left.publication()
                        .broadcast(1)
                        .await
                        .assured("the queues start empty");
                    assert_eq!(common.recv().await, Some(1));
                    let mut held = Box::pin(left.publication().broadcast(2));
                    assert!(futures_util::poll!(held.as_mut()).is_pending());
                    let (started, observed) = nervix_primitives::sync::oneshot::channel();
                    let sibling = nervix_primitives::task::spawn(async move {
                        started
                            .send(())
                            .assured("the cancellation observes the sibling's attempt");
                        right.publication().broadcast(3).await
                    });
                    observed
                        .await
                        .assured("the sibling starts before the partial admission ends");
                    drop(held);
                    sibling
                        .await
                        .assured("the sibling task completes")
                        .assured("released admission reaches the sibling");
                    assert_eq!(common.recv().await, Some(3));
                });
            },
            Some(128),
        );
    }

    #[cfg(feature = "shuttle")]
    #[test]
    fn shuttle_an_audience_registering_during_parent_shutdown_observes_the_ending() {
        nervix_model_harness::shuttle::check_dfs(
            || {
                shuttle::future::block_on(async {
                    let channel = RelayBroadcast::<u8>::with_capacity(capacity(1));
                    let audience = channel
                        .new_audience()
                        .assured("one audience fits in memory");
                    let closing = nervix_primitives::task::spawn(async move {
                        channel.set_capacity(capacity(2));
                        drop(channel);
                    });
                    let registering = nervix_primitives::task::spawn(async move {
                        let mut receiver = audience.new_receiver();
                        receiver.recv().await
                    });
                    closing.await.assured("the parent ends its lifetime");
                    assert_eq!(
                        registering
                            .await
                            .assured("the new receiver observes the ending"),
                        None
                    );
                });
            },
            Some(128),
        );
    }

    #[nervix_primitives::test]
    async fn a_retained_audience_cannot_reopen_an_ended_publisher() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let audience = channel
            .new_audience()
            .assured("one audience fits in memory");
        let mut queued = audience.new_receiver();
        audience
            .publication()
            .broadcast(9)
            .await
            .assured("the receiver has room");
        drop(channel);
        assert_eq!(queued.recv().await, Some(9));
        assert_eq!(queued.recv().await, None);
        let mut late = audience.new_receiver();
        assert_eq!(late.recv().await, None);
        assert!(audience.publication().broadcast(10).await.is_err());
    }

    fn capacity(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).expect("test capacities are nonzero")
    }

    #[nervix_primitives::test]
    async fn every_consumer_receives_each_batch_in_publish_order() {
        let channel = RelayBroadcast::with_capacity(capacity(3));
        let mut first = channel.new_receiver();
        let mut second = channel.new_receiver();
        assert_eq!(channel.receiver_count(), 2);

        for value in 1..=3 {
            channel
                .broadcast(value)
                .await
                .expect("both consumers have room");
        }
        assert_eq!(channel.len(), 3);

        for expected in 1..=3 {
            assert_eq!(first.recv().await, Some(expected));
        }
        assert_eq!(
            channel.len(),
            3,
            "the fan-out holds every batch the slower consumer has not taken"
        );
        for expected in 1..=3 {
            assert_eq!(second.recv().await, Some(expected));
        }
        assert_eq!(channel.len(), 0);
    }

    #[nervix_primitives::test]
    async fn a_receiver_only_receives_batches_published_after_it_joins() {
        let channel = RelayBroadcast::with_capacity(capacity(2));
        let mut early = channel.new_receiver();
        channel
            .broadcast(1)
            .await
            .expect("the early consumer has room");
        let mut late = channel.new_receiver();
        channel
            .broadcast(2)
            .await
            .expect("both consumers have room");

        assert_eq!(early.recv().await, Some(1));
        assert_eq!(early.recv().await, Some(2));
        assert_eq!(late.recv().await, Some(2));
        assert_eq!(late.try_recv(), RelayTryRecv::Empty);
    }

    #[nervix_primitives::test]
    async fn publishing_without_consumers_returns_the_batch() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let returned = channel
            .broadcast(7)
            .await
            .expect_err("no consumer can take the batch");
        assert_eq!(returned.batch, 7);

        drop(channel.new_receiver());
        assert_eq!(channel.receiver_count(), 0);
        let returned = channel
            .broadcast(8)
            .await
            .expect_err("the only consumer has left");
        assert_eq!(returned.batch, 8);
    }

    /// Whoever builds a batch for a publication attaches acknowledgement shares to it, so one that
    /// is given up while it waits must not have built it, and leaves the room it had to others.
    #[nervix_primitives::test]
    async fn a_publication_given_up_while_it_waits_for_room_builds_nothing_and_keeps_no_room() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let mut full = channel.new_receiver();
        let mut empty = channel.new_receiver();
        channel
            .broadcast(1)
            .await
            .assured("both consumers have room");
        assert_eq!(empty.try_recv(), RelayTryRecv::Batch(1));

        let mut built = false;
        {
            let publication = channel.publication().broadcast_with(|| {
                built = true;
                2
            });
            tokio::pin!(publication);
            assert!(futures_util::poll!(publication.as_mut()).is_pending());
        }
        assert!(
            !built,
            "the batch is built only once every consumer has room"
        );

        assert_eq!(full.try_recv(), RelayTryRecv::Batch(1));
        channel
            .broadcast(3)
            .await
            .assured("both consumers have their room again");
        assert_eq!(full.try_recv(), RelayTryRecv::Batch(3));
        assert_eq!(empty.try_recv(), RelayTryRecv::Batch(3));
    }

    #[nervix_primitives::test]
    async fn dropping_the_fanout_closes_receivers_after_they_drain() {
        let channel = RelayBroadcast::with_capacity(capacity(2));
        let mut receiver = channel.new_receiver();
        channel.broadcast(1).await.expect("the consumer has room");
        drop(channel);

        assert_eq!(receiver.recv().await, Some(1));
        assert_eq!(receiver.recv().await, None);
        assert_eq!(receiver.try_recv(), RelayTryRecv::Closed);
    }

    #[nervix_primitives::test]
    async fn closing_receivers_ends_them_after_they_drain_and_releases_their_publisher() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let mut closed = channel.new_receiver();
        channel.broadcast(1).await.expect("the consumer has room");

        // The consumer is at capacity, so this publisher waits on it until it is closed.
        let publishing = channel.broadcast(2);
        tokio::pin!(publishing);
        assert!(
            futures_util::poll!(publishing.as_mut()).is_pending(),
            "a full consumer holds its publisher"
        );
        channel.close_receivers();
        let returned = publishing
            .await
            .expect_err("the only consumer was closed, so none is left to take the batch");
        assert_eq!(returned.batch, 2);

        assert_eq!(closed.recv().await, Some(1));
        assert_eq!(closed.recv().await, None);

        let mut joined_later = channel.new_receiver();
        channel
            .broadcast(3)
            .await
            .expect("a consumer registered after the close has room");
        assert_eq!(joined_later.recv().await, Some(3));
        assert_eq!(closed.try_recv(), RelayTryRecv::Closed);
    }

    #[nervix_primitives::test]
    async fn waiting_for_room_keeps_none_of_the_room_it_waited_for() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let mut receiver = channel.new_receiver();
        channel.broadcast(1).await.expect("the consumer has room");

        let waiting = channel.publication().wait_for_room();
        tokio::pin!(waiting);
        assert!(
            futures_util::poll!(waiting.as_mut()).is_pending(),
            "a consumer at capacity holds the wait"
        );
        assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(1));
        waiting.await;
        assert_eq!(channel.len(), 0, "the wait gave back the room it found");

        let delivered = match channel.publication().try_broadcast_with(|| 2) {
            Ok(departures) => departures,
            Err(RelayTryBroadcast::Full) => panic!("the wait kept the room it found"),
            Err(RelayTryBroadcast::Closed(_)) => panic!("the consumer is still registered"),
        };
        assert_eq!(delivered, RelayDepartures::default());
        assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(2));
    }

    #[nervix_primitives::test]
    async fn an_attempt_that_finds_a_consumer_full_builds_nothing_and_gives_its_room_back() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let mut first = channel.new_receiver();
        let mut second = channel.new_receiver();
        channel
            .broadcast(1)
            .await
            .expect("both consumers have room");
        assert_eq!(first.try_recv(), RelayTryRecv::Batch(1));

        // The first consumer has room again and the second is still at capacity.
        let mut built = false;
        let attempt = channel.publication().try_broadcast_with(|| {
            built = true;
            2
        });
        assert!(
            matches!(attempt, Err(RelayTryBroadcast::Full)),
            "a consumer at capacity holds the attempt back"
        );
        assert!(!built, "an attempt that delivered nothing built a batch");
        assert_eq!(first.try_recv(), RelayTryRecv::Empty);

        // The attempt gave back the room it reserved on the first consumer, so once the second
        // takes its batch the next attempt reaches both.
        assert_eq!(second.try_recv(), RelayTryRecv::Batch(1));
        let delivered = match channel.publication().try_broadcast_with(|| 3) {
            Ok(departures) => departures,
            Err(RelayTryBroadcast::Full) => panic!("the earlier attempt kept the room it reserved"),
            Err(RelayTryBroadcast::Closed(_)) => panic!("both consumers are still registered"),
        };
        assert_eq!(delivered, RelayDepartures::default());
        assert_eq!(first.try_recv(), RelayTryRecv::Batch(3));
        assert_eq!(second.try_recv(), RelayTryRecv::Batch(3));
    }

    #[nervix_primitives::test]
    async fn an_attempt_that_never_waits_skips_a_closed_consumer_as_a_waiting_publication_does() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let mut closed = channel.new_receiver();
        channel.broadcast(1).await.expect("the consumer has room");
        // The closed consumer keeps the batch it has not taken, so it stays at capacity.
        channel.close_receivers();

        let waiting = channel.publication().wait_for_room();
        tokio::pin!(waiting);
        assert!(
            futures_util::poll!(waiting.as_mut()).is_ready(),
            "a closed consumer's backlog holds the wait"
        );
        match channel.publication().try_broadcast_with(|| 2) {
            Err(RelayTryBroadcast::Closed(returned)) => assert_eq!(returned.batch, 2),
            Err(RelayTryBroadcast::Full) => {
                panic!("a closed consumer at capacity held the attempt back")
            }
            Ok(_) => panic!("no open consumer was registered to take the batch"),
        }

        // A consumer registered afterwards takes the next batch, beside the closed one.
        let mut joined_later = channel.new_receiver();
        match channel.publication().try_broadcast_with(|| 3) {
            Ok(departures) => assert_eq!(departures, RelayDepartures::default()),
            Err(RelayTryBroadcast::Full) => {
                panic!("a closed consumer at capacity held the attempt back")
            }
            Err(RelayTryBroadcast::Closed(_)) => {
                panic!("the consumer registered after the close was left out")
            }
        }
        assert_eq!(joined_later.try_recv(), RelayTryRecv::Batch(3));
        assert_eq!(closed.recv().await, Some(1));
        assert_eq!(closed.recv().await, None);
    }

    #[nervix_primitives::test]
    async fn shrinking_capacity_preserves_buffered_batches() {
        let channel = RelayBroadcast::with_capacity(capacity(3));
        let mut receiver = channel.new_receiver();
        for value in 1..=3 {
            channel
                .broadcast(value)
                .await
                .expect("the consumer has room");
        }

        channel.set_capacity(capacity(1));
        assert_eq!(channel.capacity(), 1);
        assert_eq!(channel.len(), 3);

        for expected in 1..=3 {
            assert_eq!(receiver.recv().await, Some(expected));
        }
        assert_eq!(channel.len(), 0);
    }

    #[nervix_primitives::test]
    async fn pre_acquired_turns_deliver_in_turn_order_while_consumer_is_full_or_open() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let mut receiver = channel.new_receiver();

        // Fill the single slot with batch 0.
        channel.broadcast(0).await.assured("consumer has room");

        // Take two turns before either publication reaches the queue (as two owners confirmed
        // before and after a relay move do).
        let first_turn = channel.take_turn();
        let second_turn = channel.take_turn();

        // Free the slot, then poll the later turn first: it must wait for the earlier turn even
        // though the consumer now has room.
        assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(0));
        let third_pub = channel.broadcast(3);
        tokio::pin!(third_pub);
        {
            let second_pub = channel
                .publication()
                .broadcast_with_turn(Some(&second_turn), || 2);
            tokio::pin!(second_pub);
            assert!(
                futures_util::poll!(second_pub.as_mut()).is_pending(),
                "a later turn must wait for an earlier turn even when the queue has room"
            );

            // An unconfirmed local broadcast racing behind both turns also waits.
            assert!(futures_util::poll!(third_pub.as_mut()).is_pending());

            // Deliver the earlier turn and release it.
            channel
                .publication()
                .broadcast_with_turn(Some(&first_turn), || 1)
                .await
                .assured("the first turn enters the free slot");
            drop(first_turn);

            assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(1));
            second_pub
                .await
                .assured("the second turn enters once the first finishes and room opens");
        }
        drop(second_turn);

        assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(2));
        third_pub
            .await
            .assured("the local broadcast enters after both earlier turns");
        assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(3));
    }

    #[nervix_primitives::test]
    async fn dropping_an_earlier_turn_wakes_and_admits_the_next_turn() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let mut receiver = channel.new_receiver();

        let abandoned = channel.take_turn();
        let follower = channel.take_turn();
        {
            let delivery = channel
                .publication()
                .broadcast_with_turn(Some(&follower), || 42);
            tokio::pin!(delivery);
            assert!(futures_util::poll!(delivery.as_mut()).is_pending());

            drop(abandoned);
            delivery
                .await
                .assured("dropping the earlier turn unblocks the follower");
        }
        drop(follower);
        assert_eq!(receiver.try_recv(), RelayTryRecv::Batch(42));
    }

    #[nervix_primitives::test]
    async fn audience_turns_do_not_block_unrelated_audiences_on_dedicated_consumers() {
        let channel = RelayBroadcast::with_capacity(capacity(1));
        let audience_a = channel.new_audience().assured("first audience");
        let audience_b = channel.new_audience().assured("second audience");
        let mut dedicated_a = audience_a.new_receiver();
        let mut dedicated_b = audience_b.new_receiver();

        let held_a = audience_a.take_turn();
        let turn_b = audience_b.take_turn();
        audience_b
            .publication()
            .broadcast_with_turn(Some(&turn_b), || 200)
            .await
            .assured("audience B is not blocked by an active turn on unrelated audience A");
        drop(turn_b);
        assert_eq!(dedicated_b.try_recv(), RelayTryRecv::Batch(200));

        audience_a
            .publication()
            .broadcast_with_turn(Some(&held_a), || 100)
            .await
            .assured("audience A delivers when ready");
        drop(held_a);
        assert_eq!(dedicated_a.try_recv(), RelayTryRecv::Batch(100));
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_channel_shuttle_tests.rs"]
mod shuttle_tests;

/// A fence deadline that no Loom model reaches.
///
/// An engagement's deadline is the runtime's real time, which is outside every model, so a model
/// engages far enough ahead that the deadline never decides the fence it explores.
#[cfg(all(test, feature = "loom"))]
fn deadline_no_model_reaches() -> Instant {
    Instant::now()
        .checked_add(std::time::Duration::from_secs(24 * 60 * 60))
        .assured("a day from now is representable on every supported clock")
}

#[cfg(all(test, feature = "loom"))]
#[path = "relay_channel_loom_models.rs"]
mod loom_models;
