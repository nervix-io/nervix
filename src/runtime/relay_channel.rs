//! Relay dispatch fencing.
//!
//! Layer: data plane.
//! - **Owns.** The dispatch gate that holds senders back while the runtime changes a relay, the
//!   permits a fence waits for, and the engagements that keep the gate closed or hold reads of the
//!   relay's state back.
//! - **Depends on.** The primitive boundary's synchronization and timers, and panic classification.
//! - **Must not know.** Relays, branches, batches, acknowledgements, placement, or any Model.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use meticulous::OptionExt as _;
use nervix_primitives::{
    sync::{
        Arc, Notify,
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
    /// Whether any engagement holds dispatches back.
    closed: AtomicBool,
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
/// A read of the state the relay keeps finds nothing while it is held back. A swap has parts to
/// stop that need such a read to finish what they hold, so it holds reads back apart from the
/// relay, and only while the state changes hands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RelayDispatchGateHold {
    /// Dispatches and reads of the relay's state wait.
    Producers,
    /// Only dispatches wait; reads of the relay's state go on.
    DispatchOnly,
    /// Only reads of the relay's state wait, so that state can change hands.
    StateReads,
}

/// What engagements of a gate hold back, each with a flag of its own, so whatever passes the gate
/// looks at one flag alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayGatePassage {
    /// A batch on its way through the gate.
    Dispatch,
    /// A read of the state the relay keeps.
    StateRead,
}

impl RelayDispatchGateHold {
    /// Whether an engagement with this hold keeps `passage` waiting.
    const fn holds(self, passage: RelayGatePassage) -> bool {
        match (self, passage) {
            (Self::Producers, RelayGatePassage::Dispatch | RelayGatePassage::StateRead)
            | (Self::DispatchOnly, RelayGatePassage::Dispatch)
            | (Self::StateReads, RelayGatePassage::StateRead) => true,
            (Self::DispatchOnly, RelayGatePassage::StateRead)
            | (Self::StateReads, RelayGatePassage::Dispatch) => false,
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
        self.engage_holding(deadline, reason, RelayDispatchGateHold::DispatchOnly)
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
        // Relaxed: the fence reads the dispatch count with a read-modify-write after these stores,
        // and a dispatch whose own read-modify-write of the count comes later acquires that one,
        // which orders these stores before the dispatch's look at the flag. No fence counts a read
        // of the relay's state: one that misses its flag reads the state as it is.
        if hold.holds(RelayGatePassage::Dispatch) {
            self.closed.store(true, Ordering::Relaxed);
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
        let holds_dispatch = state.holds(RelayGatePassage::Dispatch);
        self.closed.store(holds_dispatch, Ordering::Release);
    }

    /// Admits a dispatch once nothing holds the gate closed, as a sender passes it: it tries the
    /// gate, and waits without a permit while the gate is closed.
    #[cfg(test)]
    pub(in crate::runtime) async fn acquire_dispatch(&self) -> RelayDispatchPermit<'_> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(permit) = self.try_acquire_dispatch() {
                return permit;
            }
            self.wait_open().await;
        }
    }

    /// Admits a dispatch unless the gate is closed, and never waits. A dispatch that passes several
    /// gates gives back the permits it has when one of them is closed, and waits there with
    /// [`Self::wait_open`], which no fence waits for.
    pub(in crate::runtime) fn try_acquire_dispatch(&self) -> Option<RelayDispatchPermit<'_>> {
        if !self.try_enter() {
            self.clear_if_expired();
            if !self.try_enter() {
                return None;
            }
        }
        Some(RelayDispatchPermit { gate: self })
    }

    /// [`Self::try_acquire_dispatch`] with an owned permit, for a gate that is found in a set the
    /// dispatch does not keep.
    pub(in crate::runtime) fn try_acquire_owned(
        gate: &Arc<Self>,
    ) -> Option<OwnedRelayDispatchPermit> {
        if !gate.try_enter() {
            gate.clear_if_expired();
            if !gate.try_enter() {
                return None;
            }
        }
        Some(OwnedRelayDispatchPermit { gate: gate.clone() })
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

    /// Whether an ownership or lifecycle operation currently holds this relay's dispatches back.
    #[cfg(test)]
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

    /// Waits until no engagement holds dispatches back.
    pub(in crate::runtime) async fn wait_open(&self) {
        self.wait_until_open_for(RelayGatePassage::Dispatch).await;
    }

    /// Waits until no engagement holds back reads of the state the relay keeps.
    pub(in crate::runtime) async fn wait_state_reads_open(&self) {
        self.wait_until_open_for(RelayGatePassage::StateRead).await;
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

    /// Waits until no engagement holds `passage` back. It takes no permit, so a fence never waits
    /// for whoever waits here, and it waits for no engagement that holds back something else.
    async fn wait_until_open_for(&self, passage: RelayGatePassage) {
        let closed = match passage {
            RelayGatePassage::Dispatch => &self.closed,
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

    /// Engages `gate` for a hold that waits for the relay to empty: dispatches and reads of the
    /// relay's state wait.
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

    /// Engages `gate` for dispatches only: reads of the relay's materialized state stay open so
    /// swapped parts can finish reading state before it changes hands.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the gate reason or a delivery callback; local callback \
                      bodies remain analyzed"
        )
    )]
    pub(in crate::runtime) fn engage_dispatch_only(
        gate: Arc<RelayDispatchGate>,
        deadline: Instant,
        reason: impl Into<String>,
    ) -> Self {
        let generation = gate.engage_holding(deadline, reason, RelayDispatchGateHold::DispatchOnly);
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
