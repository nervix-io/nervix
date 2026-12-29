//! Generation-aware domain force-flush coordination.
//!
//! Publishing a watch value alone cannot prove that a node observed or completed a flush. This
//! coordinator records one obligation per live participant before publishing the generation. A
//! participant receives an explicit completion token and clears the obligation only after its
//! node-specific flush attempt finishes. Retained buffers remain visible through quiesce counters
//! and drive another generation after retry; the control token does not own retry policy. Dropping
//! the participant clears its outstanding obligation, while dropping an unhandled completion
//! makes the same generation deliverable again.
//!
//! A generation asks every participant of the domain, or only those of the units a drain names. Each
//! named participant is asked on its own: one that is still flushing flushes once more when it
//! finishes, and neither it nor a participant the drain does not name holds up the others.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "force-flush registration resolves retained participants; the generation \
                  protocol and ACK tracking declare narrower contracts"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_primitives::sync::{Arc, atomic::AtomicU8, blocking::Mutex, watch};

use super::*;
use crate::runtime_ack::older_roots::OlderRootsWaits;

#[derive(Debug)]
struct ForceFlushParticipantState {
    /// Also retained by the participant that polls, independently of the coordinator borrow.
    readiness: Arc<ForceFlushReadiness>,
    counters: Option<Arc<NodeQuiesceCounters>>,
    pending_generation: Option<u64>,
    claimed_generation: Option<u64>,
    /// The participant's unit held for the flush it owes, so the work the flush moves may go on
    /// into the Quiesce Extra; present exactly while an obligation is pending.
    quiesce: Option<nervix_execution::QuiesceEngagement>,
    /// Whether a drain of its unit asked for a flush while this participant was finishing the one it
    /// owes, which can have passed by what the unit took in since. It owes another once it finishes.
    flushes_again: bool,
    /// The newest generation requested as this participant began the flush it is finishing. That
    /// flush covers what the participant held when any generation up to it was requested.
    began_through: u64,
    /// The newest generation covered by a flush this participant finished.
    flushed_through: u64,
}

/// An independent polling hint. The coordinator mutex remains the authority for generation and
/// claim data; this atomic publishes no other location. Watch registration supplies wakeups.
/// The private byte encoding is idle=0, available=1, closed=2.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a running source publishes its flush readiness and tracks admitted \
                  acknowledgement roots"
    )
)]
struct ForceFlushReadiness(AtomicU8);

#[derive(Clone, Copy)]
enum ForceFlushAvailability {
    Idle,
    Available,
    Closed,
}

impl ForceFlushAvailability {
    fn encoding(self) -> u8 {
        match self {
            Self::Idle => 0,
            Self::Available => 1,
            Self::Closed => 2,
        }
    }
}

impl ForceFlushReadiness {
    fn new(state: ForceFlushAvailability) -> Self {
        Self(AtomicU8::new(state.encoding()))
    }
    fn publish(&self, state: ForceFlushAvailability) {
        self.0.store(state.encoding(), Ordering::Relaxed);
    }
    fn pending(&self) -> Result<bool, ()> {
        match self.0.load(Ordering::Relaxed) {
            0 => Ok(false),
            1 => Ok(true),
            2 => Err(()),
            _ => unreachable!("only this owner writes its three readiness encodings"),
        }
    }
}

#[derive(Debug)]
struct DomainForceFlushState {
    generation: u64,
    /// The newest generation that asked every participant, until none owes it.
    active_generation: Option<u64>,
    next_participant: u64,
    sender: Option<watch::Sender<u64>>,
    /// Drains registered for each participant's completion, which only then is announced.
    completion_observers: usize,
    /// Participant-ID order keeps publication reproducible across executions and model replays.
    participants: BTreeMap<u64, ForceFlushParticipantState>,
}

impl ForceFlushParticipantState {
    /// Records that the participant owes the flush of `generation`, which takes the place of any it
    /// owed before.
    fn owe(&mut self, generation: u64) {
        if self.pending_generation.is_none()
            && let Some(counters) = &self.counters
        {
            counters.begin_force_flush_obligation();
            self.quiesce = Some(counters.engage_quiesce());
        }
        self.pending_generation = Some(generation);
        self.claimed_generation = None;
        self.flushes_again = false;
        self.readiness.publish(ForceFlushAvailability::Available);
    }
}

impl DomainForceFlushState {
    fn next_generation(&mut self) -> u64 {
        self.generation = self
            .generation
            .checked_add(1)
            .assured("a domain cannot run 2^64 force flushes");
        self.generation
    }

    /// Wakes every participant to look at what it owes, once `generation` is recorded.
    fn publish(&self, generation: u64) {
        if let Some(sender) = &self.sender {
            sender.send_replace(generation);
        }
    }
}

/// A flush asked of the participants of some units, by the participants asked.
///
/// It is finished once each of them has finished a flush that began after the request, or has ended.
/// A participant can owe a newer flush by then, so its obligation alone does not tell.
#[derive(Debug)]
pub(super) struct UnitFlush {
    asked: Vec<u64>,
    generation: u64,
}

/// Coordinates force-flush generations for one runtime domain.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "domain flush generation and participant identity",
        bound = "one active request generation and one claimed obligation per participant",
        reason = "the participant retains the generation protocol instead of looking it up for \
                  every flush"
    )
)]
pub(super) struct DomainForceFlush {
    state: Mutex<DomainForceFlushState>,
    completed: Notify,
    #[cfg(test)]
    completion_lock_acquisitions: AtomicUsize,
}

impl DomainForceFlush {
    pub(super) fn new() -> Arc<Self> {
        let (sender, _) = watch::channel(0_u64);
        Arc::new(Self {
            completed: Notify::new(),
            #[cfg(test)]
            completion_lock_acquisitions: AtomicUsize::new(0),
            state: Mutex::new(DomainForceFlushState {
                generation: 0,
                active_generation: None,
                next_participant: 0,
                sender: Some(sender),
                completion_observers: 0,
                participants: BTreeMap::new(),
            }),
        })
    }

    pub(super) fn subscribe(
        coordinator: &Arc<Self>,
        counters: Option<Arc<NodeQuiesceCounters>>,
    ) -> DomainForceFlushParticipant {
        let mut state = coordinator.state.lock();
        state.next_participant = state
            .next_participant
            .checked_add(1)
            .assured("a domain cannot register 2^64 force-flush participants");
        let participant = state.next_participant;
        let pending_generation = state.active_generation;
        let readiness = Arc::new(ForceFlushReadiness::new(if state.sender.is_none() {
            ForceFlushAvailability::Closed
        } else if pending_generation.is_some() {
            ForceFlushAvailability::Available
        } else {
            ForceFlushAvailability::Idle
        }));
        let mut quiesce = None;
        if pending_generation.is_some()
            && let Some(counters) = &counters
        {
            counters.begin_force_flush_obligation();
            quiesce = Some(counters.engage_quiesce());
        }
        state.participants.insert(
            participant,
            ForceFlushParticipantState {
                readiness: readiness.clone(),
                counters,
                pending_generation,
                claimed_generation: None,
                quiesce,
                flushes_again: false,
                began_through: 0,
                flushed_through: 0,
            },
        );
        let receiver = if let Some(sender) = &state.sender {
            sender.subscribe()
        } else {
            let (sender, receiver) = watch::channel(state.generation);
            drop(sender);
            receiver
        };
        DomainForceFlushParticipant {
            readiness,
            coordinator: coordinator.clone(),
            participant,
            receiver,
        }
    }

    /// Requests a new generation and records every obligation before publishing it.
    pub(super) fn request(&self) -> u64 {
        self.request_inner(false).0
    }

    /// Requests a generation for a drain when every participant finished the previous one, and
    /// answers whether this call started one.
    pub(super) fn request_for_drain(&self) -> bool {
        self.request_inner(true).1
    }

    /// Has every participant of the units `units` counts flush what it holds now, for a drain of those
    /// units.
    ///
    /// No other participant is asked, so its buffers keep their cadence. A named participant that has
    /// not begun the flush it owes covers this one with it, and one that is flushing flushes once more
    /// when it finishes. None waits for another: an emitter whose destination is down keeps its own
    /// flush open and no one else's.
    ///
    /// Returns the flush, for a caller that waits until everyone it asked has finished it.
    pub(super) fn request_for_units(&self, units: &[Arc<NodeQuiesceCounters>]) -> UnitFlush {
        let units = units.iter().map(Arc::as_ptr).collect::<BTreeSet<_>>();
        let mut state = self.state.lock();
        // A generation of its own, also when nobody is idle: only a flush that begins from here on
        // covers it.
        let generation = state.next_generation();
        let mut asked = Vec::new();
        if state.sender.is_none() {
            return UnitFlush { asked, generation };
        }
        let mut idle = Vec::new();
        for (identity, participant) in &mut state.participants {
            let Some(counters) = &participant.counters else {
                continue;
            };
            if !units.contains(&Arc::as_ptr(counters)) {
                continue;
            }
            asked.push(*identity);
            if participant.pending_generation.is_none() {
                idle.push(*identity);
            } else if participant.claimed_generation.is_some() {
                participant.flushes_again = true;
            }
        }
        if idle.is_empty() {
            return UnitFlush { asked, generation };
        }
        for identity in idle {
            state
                .participants
                .get_mut(&identity)
                .verified("the same locked state named this participant above")
                .owe(generation);
        }
        state.publish(generation);
        UnitFlush { asked, generation }
    }

    /// Has every participant of the units `units` counts flush what it holds now, and resolves once
    /// each of them has finished a flush that began after this call, or has ended.
    ///
    /// The units keep taking rows in meanwhile, and none of those holds this up.
    pub(super) async fn flush_units(&self, units: &[Arc<NodeQuiesceCounters>]) {
        // Registered before the request, so every completion after it is announced.
        let completions = self.observe_completions();
        let flush = self.request_for_units(units);
        loop {
            nervix_primitives::task::consume_budget().await;
            let completed = completions.signal().notified();
            if self.has_finished(&flush) {
                return;
            }
            completed.await;
        }
    }

    /// Whether every participant `flush` asked has finished a flush that began after the request, or
    /// has ended.
    fn has_finished(&self, flush: &UnitFlush) -> bool {
        let state = self.state.lock();
        if state.sender.is_none() {
            return true;
        }
        for identity in &flush.asked {
            if let Some(participant) = state.participants.get(identity)
                && participant.flushed_through < flush.generation
            {
                return false;
            }
        }
        true
    }

    /// Registers a drain for every participant's completion until the observer drops.
    pub(super) fn observe_completions(&self) -> ForceFlushCompletionObserver<'_> {
        self.state.lock().completion_observers += 1;
        ForceFlushCompletionObserver(self)
    }

    fn publish_completion(&self, state: &DomainForceFlushState) {
        if state.completion_observers != 0 {
            self.completed.notify_waiters();
        }
    }

    fn request_inner(&self, only_if_idle: bool) -> (u64, bool) {
        let mut state = self.state.lock();
        if state.sender.is_none() {
            return (state.generation, false);
        }
        if only_if_idle && let Some(generation) = state.active_generation {
            return (generation, false);
        }
        let generation = state.next_generation();
        state.active_generation = Some(generation);
        for participant in state.participants.values_mut() {
            participant.owe(generation);
        }
        if state.participants.is_empty() {
            state.active_generation = None;
        }
        state.publish(generation);
        (generation, true)
    }

    #[cfg(test)]
    pub(super) fn pending(&self) -> usize {
        self.state
            .lock()
            .participants
            .values()
            .filter(|participant| participant.pending_generation.is_some())
            .count()
    }

    pub(super) fn close(&self) {
        let sender = {
            let mut state = self.state.lock();
            for participant in state.participants.values_mut() {
                Self::clear_participant_pending(participant);
                participant
                    .readiness
                    .publish(ForceFlushAvailability::Closed);
            }
            state.active_generation = None;
            self.publish_completion(&state);
            state.sender.take()
        };
        drop(sender);
    }

    fn completion(
        coordinator: &Arc<Self>,
        participant: u64,
    ) -> Result<Option<DomainForceFlushCompletion>, ()> {
        #[cfg(test)]
        coordinator
            .completion_lock_acquisitions
            .fetch_add(1, Ordering::Relaxed);
        let mut state = coordinator.state.lock();
        if state.sender.is_none() {
            return Err(());
        }
        let requested = state.generation;
        let Some(participant_state) = state.participants.get_mut(&participant) else {
            return Err(());
        };
        let Some(generation) = participant_state.pending_generation else {
            return Ok(None);
        };
        if participant_state.claimed_generation == Some(generation) {
            return Ok(None);
        }
        participant_state.claimed_generation = Some(generation);
        participant_state.began_through = requested;
        participant_state
            .readiness
            .publish(ForceFlushAvailability::Idle);
        Ok(Some(DomainForceFlushCompletion {
            coordinator: coordinator.clone(),
            participant,
            generation,
            completed: false,
        }))
    }

    fn complete(&self, identity: u64, generation: u64) -> bool {
        let mut state = self.state.lock();
        let Some(participant) = state.participants.get_mut(&identity) else {
            return false;
        };
        if participant.pending_generation != Some(generation) {
            return false;
        }
        if participant.claimed_generation != Some(generation) {
            return false;
        }
        let flushes_again = participant.flushes_again;
        participant.flushed_through = participant.began_through;
        Self::clear_participant_pending(participant);
        Self::settle_if_finished(&mut state);
        if flushes_again {
            let generation = state.next_generation();
            state
                .participants
                .get_mut(&identity)
                .verified("the same locked state completed this participant's flush above")
                .owe(generation);
            state.publish(generation);
        }
        self.publish_completion(&state);
        true
    }

    fn release_claim(&self, participant: u64, generation: u64) {
        let mut state = self.state.lock();
        if let Some(participant) = state.participants.get_mut(&participant)
            && participant.pending_generation == Some(generation)
            && participant.claimed_generation == Some(generation)
        {
            participant.claimed_generation = None;
            participant
                .readiness
                .publish(ForceFlushAvailability::Available);
        }
    }

    fn unregister(&self, participant: u64) {
        let mut state = self.state.lock();
        if let Some(mut participant) = state.participants.remove(&participant) {
            let had_obligation = participant.pending_generation.is_some();
            Self::clear_participant_pending(&mut participant);
            Self::settle_if_finished(&mut state);
            if had_obligation {
                self.publish_completion(&state);
            }
        }
    }

    /// Ends the domain's generation once no participant owes it. One that finished it and owes a
    /// newer flush of its own unit does not hold it open, however long that unit keeps taking rows in.
    fn settle_if_finished(state: &mut DomainForceFlushState) {
        let Some(active) = state.active_generation else {
            return;
        };
        for participant in state.participants.values() {
            if let Some(owed) = participant.pending_generation
                && owed <= active
            {
                return;
            }
        }
        state.active_generation = None;
    }

    fn clear_participant_pending(participant: &mut ForceFlushParticipantState) {
        participant.readiness.publish(ForceFlushAvailability::Idle);
        participant.claimed_generation = None;
        participant.flushes_again = false;
        if participant.pending_generation.take().is_some()
            && let Some(counters) = &participant.counters
        {
            let held = counters.complete_force_flush_obligation();
            debug_assert!(held > 0, "force-flush obligation count underflow");
        }
        participant.quiesce = None;
    }
}

pub(super) struct ForceFlushCompletionObserver<'a>(&'a DomainForceFlush);

impl ForceFlushCompletionObserver<'_> {
    /// A selected unit's flush can finish while another unit in the domain is still working.
    /// Wake the drain for that completion as well as for the end of the whole generation.
    pub(super) fn signal(&self) -> &Notify {
        &self.0.completed
    }
}

impl Drop for ForceFlushCompletionObserver<'_> {
    fn drop(&mut self) {
        self.0.state.lock().completion_observers -= 1;
    }
}

/// One live task participating in domain force flushes.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "domain flush generation and participant identity",
        bound = "one claimed obligation per participant and generation",
        reason = "completion and claim release act on the exact retained flush participant"
    )
)]
pub(super) struct DomainForceFlushParticipant {
    readiness: Arc<ForceFlushReadiness>,
    coordinator: Arc<DomainForceFlush>,
    participant: u64,
    receiver: watch::Receiver<u64>,
}

impl DomainForceFlushParticipant {
    pub(super) fn pending_completion(&mut self) -> Result<Option<DomainForceFlushCompletion>, ()> {
        if !self.readiness.pending()? {
            return Ok(None);
        }
        let completion = DomainForceFlush::completion(&self.coordinator, self.participant)?;
        if completion.is_some() {
            self.receiver.borrow_and_update();
        }
        Ok(completion)
    }

    /// Waits until this participant owes a flush. A generation that asks other participants alone
    /// wakes it too, and it waits on.
    pub(super) async fn changed(&mut self) -> Result<DomainForceFlushCompletion, ()> {
        if let Some(completion) = self.pending_completion()? {
            return Ok(completion);
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            self.receiver.changed().await.map_err(|_| ())?;
            if let Some(completion) = self.pending_completion()? {
                return Ok(completion);
            }
        }
    }
}

impl Drop for DomainForceFlushParticipant {
    fn drop(&mut self) {
        self.coordinator.unregister(self.participant);
    }
}

/// Proof that a specific participant owes work for one force-flush generation.
#[derive(Debug)]
pub(super) struct DomainForceFlushCompletion {
    coordinator: Arc<DomainForceFlush>,
    participant: u64,
    generation: u64,
    completed: bool,
}

impl DomainForceFlushCompletion {
    /// Marks this obligation complete after the node-specific flush attempt finishes.
    pub(super) fn complete(mut self) -> bool {
        self.completed = self.coordinator.complete(self.participant, self.generation);
        self.completed
    }

    #[cfg(test)]
    pub(super) fn generation(&self) -> u64 {
        self.generation
    }
}

impl Drop for DomainForceFlushCompletion {
    fn drop(&mut self) {
        if !self.completed {
            self.coordinator
                .release_claim(self.participant, self.generation);
        }
    }
}

/// The two independently owned counters every ingestor-created ACK root updates.
///
/// An ingestor resolves this pair once and holds it, so cloning it is three refcount bumps and
/// never a lookup in the shared in-flight maps.
#[derive(Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a running source publishes its flush readiness and tracks admitted \
                  acknowledgement roots"
    )
)]
pub(in crate::runtime) struct IngestorAckRootTrackers {
    domain: Arc<AckRootTracker>,
    ingestor: Arc<AckRootTracker>,
    /// The ingestor tracker's own registration of waits for its older roots, held here too because
    /// every root reads it, away from the counts that every root writes.
    older_roots: Arc<OlderRootsWaits>,
}

impl IngestorAckRootTrackers {
    fn new(domain: Arc<AckRootTracker>, ingestor: Arc<AckRootTracker>) -> Self {
        let older_roots = ingestor.older_roots();
        Self {
            domain,
            ingestor,
            older_roots,
        }
    }

    /// Where a root that begins now counts.
    fn counts(&self) -> RootCounts {
        RootCounts::of_ingestor(&self.domain, &self.ingestor, &self.older_roots)
    }

    pub(in crate::runtime) fn tracked_root(&self) -> (AckSet, AckCompletion) {
        AckSet::tracked_roots(self.counts())
    }

    /// A root of a message whose source confirms it on its transport. The root keeps counting
    /// against both trackers after it resolves, until its completion drops.
    pub(in crate::runtime) fn confirmed_root(&self) -> (AckSet, AckCompletion) {
        AckSet::confirmed_roots(self.counts())
    }

    /// Trackers of one ingestor that no runtime shares, for tests and benchmarks of its roots.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(in crate::runtime) fn detached() -> Self {
        Self::new(
            Arc::new(AckRootTracker::default()),
            Arc::new(AckRootTracker::default()),
        )
    }

    /// The roots of this ingestor a drain still waits for.
    #[cfg(test)]
    pub(in crate::runtime) fn ingestor_outstanding(&self) -> usize {
        self.ingestor.outstanding()
    }

    /// The roots of this ingestor an ownership handoff's drain still waits for.
    #[cfg(test)]
    pub(in crate::runtime) fn ingestor_outstanding_for_ownership_handoff(&self) -> usize {
        self.ingestor.outstanding_for_ownership_handoff()
    }

    /// The roots of this ingestor's domain a node's shutdown drain still waits for.
    #[cfg(test)]
    pub(in crate::runtime) fn domain_outstanding_for_ownership_handoff(&self) -> usize {
        self.domain.outstanding_for_ownership_handoff()
    }
}

impl Runtime {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "domain construction and source startup retain this domain's ACK drain \
                      tracker before processing records"
        )
    )]
    pub(super) fn domain_ack_root_tracker(&self, domain: &DomainName) -> Arc<AckRootTracker> {
        self.inner
            .in_flight_by_domain
            .entry(domain.clone())
            .or_insert_with(|| Arc::new(AckRootTracker::default()))
            .clone()
    }

    pub(in crate::runtime) fn ingestor_ack_root_trackers(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) -> IngestorAckRootTrackers {
        let domain_tracker = match self.inner.in_flight_by_domain.get(domain) {
            Some(tracker) => tracker.value().clone(),
            None => self
                .inner
                .in_flight_by_domain
                .entry(domain.clone())
                .or_insert_with(|| Arc::new(AckRootTracker::default()))
                .clone(),
        };
        let ingestor_entity = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            unit,
        );
        let ingestor_tracker = match self.inner.in_flight_by_ingestor.get(&ingestor_entity) {
            Some(tracker) => tracker.value().clone(),
            None => self
                .inner
                .in_flight_by_ingestor
                .entry(ingestor_entity)
                .or_insert_with(|| Arc::new(AckRootTracker::default()))
                .clone(),
        };
        IngestorAckRootTrackers::new(domain_tracker, ingestor_tracker)
    }

    pub(in crate::runtime) fn domain_outstanding_work(&self, domain: &DomainName) -> usize {
        match self.inner.in_flight_by_domain.get(domain) {
            Some(tracker) => tracker.outstanding(),
            None => 0,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs or retires the exact retained task or branch \
                      lifetime"
        )
    )]
    pub(in crate::runtime) fn force_flush_participant(
        &self,
        domain: &DomainName,
        counters: Arc<NodeQuiesceCounters>,
    ) -> DomainForceFlushParticipant {
        DomainForceFlush::subscribe(&self.domain_flushes(domain), Some(counters))
    }

    /// The flushes of `domain`, which everyone who holds rows of it here takes part in, also
    /// whoever starts to later.
    pub(in crate::runtime) fn domain_flushes(&self, domain: &DomainName) -> Arc<DomainForceFlush> {
        self.inner
            .force_flush_by_domain
            .entry(domain.clone())
            .or_insert_with(DomainForceFlush::new)
            .clone()
    }

    pub(crate) fn force_flush_domain(&self, domain: &DomainName) -> u64 {
        self.domain_flushes(domain).request()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    #[test]
    fn idle_and_claimed_force_flush_polls_do_not_acquire_the_coordinator() {
        let coordinator = DomainForceFlush::new();
        let mut participant = DomainForceFlush::subscribe(&coordinator, None);
        for _ in 0..100 {
            assert!(
                participant
                    .pending_completion()
                    .assured("participant remains open")
                    .is_none()
            );
        }
        assert_eq!(
            coordinator
                .completion_lock_acquisitions
                .load(Ordering::Relaxed),
            0
        );
        coordinator.request();
        let completion = participant
            .pending_completion()
            .assured("participant remains open")
            .assured("the requested generation has an obligation");
        for _ in 0..100 {
            assert!(
                participant
                    .pending_completion()
                    .assured("participant remains open")
                    .is_none()
            );
        }
        assert_eq!(
            coordinator
                .completion_lock_acquisitions
                .load(Ordering::Relaxed),
            1
        );
        drop(completion);
        let redelivery = participant
            .pending_completion()
            .assured("participant remains open")
            .assured("dropping a claim makes its obligation available again");
        assert!(redelivery.complete());
        assert!(
            participant
                .pending_completion()
                .assured("participant remains open")
                .is_none()
        );
        assert_eq!(
            coordinator
                .completion_lock_acquisitions
                .load(Ordering::Relaxed),
            2
        );
        coordinator.close();
        assert!(participant.pending_completion().is_err());
        assert_eq!(
            coordinator
                .completion_lock_acquisitions
                .load(Ordering::Relaxed),
            2
        );
    }

    fn counters() -> Arc<NodeQuiesceCounters> {
        Arc::new(NodeQuiesceCounters::default())
    }

    #[test]
    fn request_records_all_obligations_before_delivery() {
        let coordinator = DomainForceFlush::new();
        let counters = counters();
        let mut first = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
        let mut second = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));

        let generation = coordinator.request();
        assert_eq!(coordinator.pending(), 2);
        assert_eq!(counters.force_flush_obligations(), 2);
        assert_eq!(
            first
                .pending_completion()
                .expect("participant must remain open")
                .expect("first completion must be ready")
                .generation(),
            generation
        );
        assert_eq!(
            second
                .pending_completion()
                .expect("participant must remain open")
                .expect("second completion must be ready")
                .generation(),
            generation
        );
        assert_eq!(coordinator.pending(), 2, "delivery is not completion");
    }

    /// The completion `participant` owes now.
    fn owed(participant: &mut DomainForceFlushParticipant) -> Option<DomainForceFlushCompletion> {
        participant
            .pending_completion()
            .assured("the coordinator stays open while the test holds it")
    }

    #[test]
    fn a_flush_of_named_units_asks_their_participants_alone() {
        let coordinator = DomainForceFlush::new();
        let (named, beside) = (counters(), counters());
        let mut first = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let mut second = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let mut other = DomainForceFlush::subscribe(&coordinator, Some(beside.clone()));
        let mut uncounted = DomainForceFlush::subscribe(&coordinator, None);

        coordinator.request_for_units(std::slice::from_ref(&named));

        assert_eq!(named.force_flush_obligations(), 2);
        assert_eq!(beside.force_flush_obligations(), 0);
        assert!(
            owed(&mut other).is_none(),
            "the other unit keeps its cadence"
        );
        assert!(owed(&mut uncounted).is_none());
        for participant in [&mut first, &mut second] {
            let flush = owed(participant).assured("both owe the named unit's flush");
            assert!(flush.complete());
            assert!(
                owed(participant).is_none(),
                "one request asks for one flush"
            );
        }
        assert_eq!(named.force_flush_obligations(), 0);
    }

    /// What a unit takes in while one of its participants is flushing can have passed that flush by.
    #[test]
    fn a_participant_asked_while_it_flushes_flushes_once_more_when_it_finishes() {
        let coordinator = DomainForceFlush::new();
        let named = counters();
        let mut participant = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let units = std::slice::from_ref(&named);
        coordinator.request_for_units(units);
        coordinator.request_for_units(units);
        let flushing = owed(&mut participant).assured("the requests ask for one flush");
        assert!(flushing.complete());
        assert!(
            owed(&mut participant).is_none(),
            "a flush that had not begun covers every request before it"
        );

        coordinator.request_for_units(units);
        let flushing = owed(&mut participant).assured("the request asks for a flush");
        coordinator.request_for_units(units);
        coordinator.request_for_units(units);
        assert!(
            owed(&mut participant).is_none(),
            "the flush under way goes on"
        );
        assert!(flushing.complete());

        let again = owed(&mut participant).assured("the flush under way may have missed a row");
        assert_eq!(named.force_flush_obligations(), 1);
        assert!(again.complete());
        assert!(owed(&mut participant).is_none());
        assert_eq!(named.force_flush_obligations(), 0);
    }

    /// An emitter whose destination is down, or a unit a move froze, keeps its flush open for as long
    /// as that lasts, and with it the domain's generation.
    #[test]
    fn a_flush_of_named_units_waits_for_no_participant_that_cannot_finish_its_own() {
        let coordinator = DomainForceFlush::new();
        let (collecting, unavailable) = (counters(), counters());
        let mut collector = DomainForceFlush::subscribe(&coordinator, Some(collecting.clone()));
        let mut emitter = DomainForceFlush::subscribe(&coordinator, Some(unavailable.clone()));
        coordinator.request();
        let retrying = owed(&mut emitter).assured("the domain's generation asks everyone");
        let flush = owed(&mut collector).assured("the domain's generation asks everyone");
        assert!(flush.complete());
        assert!(!coordinator.request_for_drain(), "one still owes its flush");

        let units = [collecting.clone(), unavailable.clone()];
        for _ in 0..2 {
            coordinator.request_for_units(&units);
            let flush = owed(&mut collector).assured("the collector is asked on its own");
            assert!(flush.complete());
        }

        coordinator.request_for_units(&units);
        assert!(retrying.complete(), "the emitter still owes the same flush");
        assert_eq!(collecting.force_flush_obligations(), 1);
        assert_eq!(unavailable.force_flush_obligations(), 1);
        assert!(
            coordinator.request_for_drain(),
            "the domain's generation ends although both units owe a newer flush of their own"
        );
    }

    #[test]
    fn a_domain_generation_takes_the_place_of_a_flush_of_named_units() {
        let coordinator = DomainForceFlush::new();
        let named = counters();
        let mut participant = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        coordinator.request_for_units(std::slice::from_ref(&named));
        let replaced = owed(&mut participant).assured("the named unit owes its flush");
        coordinator.request_for_units(std::slice::from_ref(&named));

        let generation = coordinator.request();

        assert!(!replaced.complete(), "a newer generation asks for more");
        assert_eq!(named.force_flush_obligations(), 1);
        let completion = owed(&mut participant).assured("the newer generation is owed");
        assert_eq!(completion.generation(), generation);
        assert!(completion.complete());
        assert!(
            owed(&mut participant).is_none(),
            "the domain's generation covers what the units' drain asked for"
        );
        assert_eq!(named.force_flush_obligations(), 0);
    }

    #[test]
    fn a_flush_of_units_without_a_participant_starts_nothing() {
        let coordinator = DomainForceFlush::new();
        let (named, beside) = (counters(), counters());
        let mut other = DomainForceFlush::subscribe(&coordinator, Some(beside));

        coordinator.request_for_units(std::slice::from_ref(&named));
        coordinator.request_for_units(&[]);
        assert!(owed(&mut other).is_none());

        let participant = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        coordinator.close();
        coordinator.request_for_units(std::slice::from_ref(&named));
        assert_eq!(named.force_flush_obligations(), 0);
        drop(participant);
    }

    /// Every participant waits on one watch, so a flush that asks others wakes this one as well.
    #[nervix_primitives::test]
    async fn a_participant_waits_on_through_a_flush_that_asks_others_alone() {
        let coordinator = DomainForceFlush::new();
        let (named, beside) = (counters(), counters());
        let _named = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let mut other = DomainForceFlush::subscribe(&coordinator, Some(beside));
        let mut waiting = std::pin::pin!(other.changed());
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());

        coordinator.request_for_units(&[named]);
        assert!(
            futures_util::poll!(waiting.as_mut()).is_pending(),
            "a flush of other units is none of this participant's"
        );

        let generation = coordinator.request();
        let completion = waiting
            .await
            .assured("the coordinator stays open while the test holds it");
        assert_eq!(completion.generation(), generation);
    }

    /// A caller that waits for what a unit held needs a flush that began after it asked. The one
    /// under way may have passed the newest of those rows by.
    #[nervix_primitives::test]
    async fn a_flush_waited_for_is_one_that_begins_after_the_request() {
        let coordinator = DomainForceFlush::new();
        let (named, beside) = (counters(), counters());
        let mut participant = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let mut other = DomainForceFlush::subscribe(&coordinator, Some(beside));
        coordinator.request();
        let under_way = owed(&mut participant).assured("the domain's generation asks everyone");
        let _unfinished = owed(&mut other).assured("the domain's generation asks everyone");
        let units = std::slice::from_ref(&named);
        let mut waiting = std::pin::pin!(coordinator.flush_units(units));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());

        assert!(under_way.complete());
        assert!(
            futures_util::poll!(waiting.as_mut()).is_pending(),
            "the flush under way began before the request"
        );

        let asked = owed(&mut participant).assured("the request asks for a flush of its own");
        coordinator.request_for_units(units);
        assert!(asked.complete());
        waiting.await;
        assert_eq!(
            named.force_flush_obligations(),
            1,
            "a request made after the wait is still owed and does not hold it up"
        );
    }

    /// A flush of the whole domain takes the place of the one a unit owes, and of its claim. What the
    /// unit then flushes covers the wait as well.
    #[nervix_primitives::test]
    async fn a_domain_generation_in_between_covers_a_flush_waited_for() {
        let coordinator = DomainForceFlush::new();
        let named = counters();
        let mut participant = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let units = std::slice::from_ref(&named);
        coordinator.request_for_units(units);
        let under_way = owed(&mut participant).assured("the request asks for a flush");
        let mut waiting = std::pin::pin!(coordinator.flush_units(units));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());

        coordinator.request();
        assert!(!under_way.complete(), "a newer generation asks for more");
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());

        let flush = owed(&mut participant).assured("the newer generation is owed");
        assert!(flush.complete());
        waiting.await;
    }

    /// A participant that ended holds nothing any more, and neither does a domain that stopped.
    #[nervix_primitives::test]
    async fn a_flush_waited_for_ends_with_the_participants_it_asked() {
        let coordinator = DomainForceFlush::new();
        let named = counters();
        let units = std::slice::from_ref(&named);
        coordinator.flush_units(units).await;

        let mut first = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let second = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let mut waiting = std::pin::pin!(coordinator.flush_units(units));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        let _not_asked = DomainForceFlush::subscribe(&coordinator, Some(named.clone()));
        let flush = owed(&mut first).assured("the request asks both");
        assert!(flush.complete());
        assert!(
            futures_util::poll!(waiting.as_mut()).is_pending(),
            "the other participant still owes its flush"
        );
        drop(second);
        waiting.await;

        let mut waiting = std::pin::pin!(coordinator.flush_units(units));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        coordinator.close();
        waiting.await;
    }

    #[test]
    fn a_drain_request_does_not_supersede_in_flight_work() {
        let coordinator = DomainForceFlush::new();
        let mut participant = DomainForceFlush::subscribe(&coordinator, None);
        assert!(
            coordinator.request_for_drain(),
            "an idle domain starts a generation"
        );
        assert!(
            !coordinator.request_for_drain(),
            "a drain leaves the generation in flight alone"
        );

        let first = participant
            .pending_completion()
            .expect("participant must remain open")
            .expect("completion must be ready");
        let first_generation = first.generation();
        assert!(first.complete());
        assert!(
            coordinator.request_for_drain(),
            "once every participant completed, a drain starts the next generation"
        );
        let second = participant
            .pending_completion()
            .expect("participant must remain open")
            .expect("completion must be ready");
        assert_ne!(second.generation(), first_generation);
    }

    #[test]
    fn request_without_participants_completes_immediately() {
        let coordinator = DomainForceFlush::new();

        assert!(coordinator.request_for_drain());
        assert!(
            coordinator.request_for_drain(),
            "a generation no participant owes completes as it starts"
        );
        assert_eq!(coordinator.pending(), 0);
    }

    #[test]
    fn participant_has_no_completion_until_requested_and_cannot_double_claim() {
        let coordinator = DomainForceFlush::new();
        let mut participant = DomainForceFlush::subscribe(&coordinator, None);
        assert!(
            participant
                .pending_completion()
                .expect("participant must remain open")
                .is_none()
        );

        coordinator.request();
        let completion = participant
            .pending_completion()
            .expect("participant must remain open")
            .expect("completion must be ready");
        assert!(
            participant
                .pending_completion()
                .expect("participant must remain open")
                .is_none(),
            "one generation cannot be claimed twice"
        );
        assert!(completion.complete());
    }

    #[test]
    fn generations_start_at_one_and_never_repeat() {
        let coordinator = DomainForceFlush::new();

        assert_eq!(coordinator.request(), 1);
        assert_eq!(coordinator.request(), 2);
        assert_eq!(coordinator.request(), 3);
    }

    #[test]
    fn unknown_and_unclaimed_completions_cannot_succeed() {
        let coordinator = DomainForceFlush::new();
        let participant = DomainForceFlush::subscribe(&coordinator, None);
        let generation = coordinator.request();

        assert!(DomainForceFlush::completion(&coordinator, u64::MAX).is_err());
        assert!(!coordinator.complete(participant.participant, generation));
    }

    #[test]
    fn completion_cannot_succeed_after_participant_unregisters() {
        let coordinator = DomainForceFlush::new();
        let mut participant = DomainForceFlush::subscribe(&coordinator, None);
        coordinator.request();
        let completion = participant
            .pending_completion()
            .expect("participant must remain open")
            .expect("completion must be ready");

        drop(participant);

        assert!(!completion.complete());
    }

    #[nervix_primitives::test]
    async fn changed_returns_an_already_pending_generation_immediately() {
        let coordinator = DomainForceFlush::new();
        let mut participant = DomainForceFlush::subscribe(&coordinator, None);
        let generation = coordinator.request();

        let completion = participant
            .changed()
            .await
            .expect("pending generation must be returned immediately");
        assert_eq!(completion.generation(), generation);
        assert!(completion.complete());
    }

    #[nervix_primitives::test]
    async fn closed_coordinator_rejects_requests_and_new_participants() {
        let coordinator = DomainForceFlush::new();
        coordinator.close();

        assert_eq!(coordinator.request(), 0);
        let mut participant = DomainForceFlush::subscribe(&coordinator, None);
        assert!(participant.changed().await.is_err());
    }

    #[nervix_primitives::test]
    async fn close_clears_obligations_and_wakes_participants() {
        let coordinator = DomainForceFlush::new();
        let counters = counters();
        let mut participant = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
        coordinator.request();
        coordinator.close();

        assert_eq!(coordinator.pending(), 0);
        assert_eq!(counters.force_flush_obligations(), 0);
        assert!(participant.changed().await.is_err());
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests {
    use std::{future::Future, task::Poll};

    use nervix_model_harness::shuttle::{check_dfs, check_pct, check_random};

    use super::*;

    const DFS_ITERATIONS: usize = 1_000;
    const PCT_DEPTH: usize = 3;
    const PCT_ITERATIONS: usize = 200;
    const PCT_PARTICIPANTS: usize = 4;
    const RANDOM_ITERATIONS: usize = 200;

    fn counters() -> Arc<NodeQuiesceCounters> {
        Arc::new(NodeQuiesceCounters::default())
    }

    async fn announce_after_first_pending<F>(
        future: F,
        pending: nervix_primitives::sync::oneshot::Sender<()>,
    ) -> F::Output
    where
        F: Future,
    {
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|context| match future.as_mut().poll(context) {
            Poll::Ready(_) => panic!("changed must wait before a generation is published"),
            Poll::Pending => Poll::Ready(()),
        })
        .await;
        pending
            .send(())
            .assured("the publisher waits for changed to become pending");
        future.await
    }

    fn every_obligation_resolves_invariant() {
        shuttle::future::block_on(async {
            let coordinator = DomainForceFlush::new();
            let counters = counters();
            let mut first = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let mut second = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let (second_claimed, second_is_claimed) = nervix_primitives::sync::oneshot::channel();
            let (release_second, second_is_released) = nervix_primitives::sync::oneshot::channel();

            let first_task = nervix_primitives::task::spawn(async move {
                let completion = first
                    .changed()
                    .await
                    .assured("the coordinator remains open until both participants finish");
                let generation = completion.generation();
                assert!(completion.complete());
                generation
            });
            let second_task = nervix_primitives::task::spawn(async move {
                let completion = second
                    .changed()
                    .await
                    .assured("the coordinator remains open until both participants finish");
                let generation = completion.generation();
                drop(completion);

                let redelivery = second
                    .changed()
                    .await
                    .assured("dropping the claim leaves its obligation live");
                assert_eq!(redelivery.generation(), generation);
                second_claimed
                    .send(())
                    .assured("the observer waits for the held second obligation");
                second_is_released
                    .await
                    .assured("the observer releases the second obligation before joining");
                assert!(redelivery.complete());
                generation
            });

            let generation = coordinator.request();
            let first_generation = first_task
                .await
                .assured("the first participant completes without panicking");
            assert_eq!(first_generation, generation);
            second_is_claimed
                .await
                .assured("the second participant reports its redelivered obligation");

            assert_eq!(coordinator.pending(), 1);
            assert_eq!(counters.force_flush_obligations(), 1);
            assert!(
                !coordinator.request_for_drain(),
                "a drain leaves the redelivered generation alone"
            );

            release_second
                .send(())
                .assured("the second participant remains blocked on its release");
            let second_generation = second_task
                .await
                .assured("the second participant completes without panicking");
            assert_eq!(second_generation, generation);
            assert_eq!(coordinator.pending(), 0);
            assert_eq!(counters.force_flush_obligations(), 0);
            assert!(
                coordinator.request_for_drain(),
                "once every obligation resolved, a drain starts the next generation"
            );
        });
    }

    #[test]
    fn shuttle_two_participant_generation_waits_for_every_obligation() {
        check_dfs(every_obligation_resolves_invariant, Some(DFS_ITERATIONS));
    }

    fn stale_completions_invariant() {
        shuttle::future::block_on(async {
            let coordinator = DomainForceFlush::new();
            let counters = counters();
            let mut first = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let mut second = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let (first_claimed, first_is_claimed) = nervix_primitives::sync::oneshot::channel();
            let (second_claimed, second_is_claimed) = nervix_primitives::sync::oneshot::channel();
            let (publish_to_first, first_publication) = nervix_primitives::sync::oneshot::channel();
            let (publish_to_second, second_publication) =
                nervix_primitives::sync::oneshot::channel();

            let first_task = nervix_primitives::task::spawn(async move {
                let stale = first
                    .changed()
                    .await
                    .assured("the first generation is published before the coordinator closes");
                let stale_generation = stale.generation();
                first_claimed
                    .send(stale_generation)
                    .assured("the observer waits for the first participant's claim");
                let current_generation = first_publication
                    .await
                    .assured("the observer publishes the newer generation before joining");
                assert!(!stale.complete());

                let current = first
                    .changed()
                    .await
                    .assured("the newer generation remains available after the stale completion");
                assert_eq!(current.generation(), current_generation);
                assert!(current.complete());
            });
            let second_task = nervix_primitives::task::spawn(async move {
                let stale = second
                    .changed()
                    .await
                    .assured("the first generation is published before the coordinator closes");
                let stale_generation = stale.generation();
                second_claimed
                    .send(stale_generation)
                    .assured("the observer waits for the second participant's claim");
                let current_generation = second_publication
                    .await
                    .assured("the observer publishes the newer generation before joining");
                assert!(!stale.complete());

                let current = second
                    .changed()
                    .await
                    .assured("the newer generation remains available after the stale completion");
                assert_eq!(current.generation(), current_generation);
                assert!(current.complete());
            });

            let stale_generation = coordinator.request();
            assert_eq!(
                first_is_claimed
                    .await
                    .assured("the first participant claims the published generation"),
                stale_generation
            );
            assert_eq!(
                second_is_claimed
                    .await
                    .assured("the second participant claims the published generation"),
                stale_generation
            );

            let current_generation = coordinator.request();
            assert_eq!(coordinator.pending(), 2);
            assert_eq!(counters.force_flush_obligations(), 2);
            publish_to_first
                .send(current_generation)
                .assured("the first participant waits for the newer publication");
            publish_to_second
                .send(current_generation)
                .assured("the second participant waits for the newer publication");

            first_task
                .await
                .assured("the first participant completes without panicking");
            second_task
                .await
                .assured("the second participant completes without panicking");
            assert_eq!(coordinator.pending(), 0);
            assert_eq!(counters.force_flush_obligations(), 0);
        });
    }

    #[test]
    fn shuttle_stale_completions_never_clear_a_newer_generation() {
        check_dfs(stale_completions_invariant, Some(DFS_ITERATIONS));
    }

    fn waiting_participant_invariant() {
        shuttle::future::block_on(async {
            let coordinator = DomainForceFlush::new();
            let counters = counters();
            let mut participant = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let (waiting_started, is_waiting) = nervix_primitives::sync::oneshot::channel();
            let waiting = nervix_primitives::task::spawn(async move {
                let completion =
                    announce_after_first_pending(participant.changed(), waiting_started)
                        .await
                        .assured("the publication wakes the live participant");
                let generation = completion.generation();
                assert!(completion.complete());
                generation
            });
            is_waiting
                .await
                .assured("changed reports after its first pending poll");
            let publisher = {
                let coordinator = coordinator.clone();
                nervix_primitives::task::spawn(async move { coordinator.request() })
            };

            let generation = publisher
                .await
                .assured("the publication task does not panic");
            let observed_generation = waiting
                .await
                .assured("the waiting participant does not deadlock or panic");
            assert_eq!(observed_generation, generation);
            assert_eq!(coordinator.pending(), 0);
            assert_eq!(counters.force_flush_obligations(), 0);
        });
    }

    #[test]
    fn shuttle_published_generation_wakes_a_waiting_participant() {
        check_random(waiting_participant_invariant, RANDOM_ITERATIONS);
    }

    /// Rows a unit takes in, each before a drain asks for the unit's flush.
    const TAKEN_IN: usize = 3;

    /// A request for a unit's flush is covered by a flush that begins after it, wherever it falls
    /// against the flush under way, so a row the unit took in before the request is always flushed.
    fn unit_requests_invariant() {
        shuttle::future::block_on(async {
            let coordinator = DomainForceFlush::new();
            let counters = counters();
            let mut participant = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let taken_in = Arc::new(AtomicUsize::new(0));
            let draining = {
                let taken_in = taken_in.clone();
                nervix_primitives::task::spawn(async move {
                    for _ in 0..TAKEN_IN {
                        nervix_primitives::task::consume_budget().await;
                        taken_in.fetch_add(1, Ordering::AcqRel);
                        coordinator.request_for_units(std::slice::from_ref(&counters));
                        nervix_primitives::task::yield_now().await;
                    }
                    coordinator
                })
            };

            let mut flushed = 0;
            while flushed < TAKEN_IN {
                nervix_primitives::task::consume_budget().await;
                // A request no later flush covers leaves this wait without an end.
                let flush = participant
                    .changed()
                    .await
                    .assured("the draining task keeps the coordinator open until it is joined");
                flushed = taken_in.load(Ordering::Acquire);
                nervix_primitives::task::yield_now().await;
                assert!(flush.complete(), "no generation of the domain replaces it");
            }
            drop(draining.await.assured("the draining task does not panic"));
        });
    }

    #[test]
    fn shuttle_a_request_for_a_unit_is_covered_by_a_flush_that_begins_after_it() {
        check_random(unit_requests_invariant, RANDOM_ITERATIONS);
        check_pct(unit_requests_invariant, PCT_ITERATIONS, PCT_DEPTH);
    }

    fn participant_lifecycle_invariant() {
        shuttle::future::block_on(async {
            let coordinator = DomainForceFlush::new();
            let counters = counters();
            let mut anchor = DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let initial_generation = coordinator.request();
            let anchor_completion = anchor
                .pending_completion()
                .assured("the anchor remains open while participants subscribe")
                .assured("the active generation gives the anchor an obligation");
            let (subscribed, mut subscriptions) =
                nervix_primitives::sync::mpsc::channel(PCT_PARTICIPANTS);
            let mut releases = Vec::with_capacity(PCT_PARTICIPANTS);
            let mut participants = Vec::with_capacity(PCT_PARTICIPANTS);

            for index in 0..PCT_PARTICIPANTS {
                nervix_primitives::task::consume_budget().await;
                let coordinator = coordinator.clone();
                let counters = counters.clone();
                let subscribed = subscribed.clone();
                let (release, released) = nervix_primitives::sync::oneshot::channel();
                releases.push(release);
                participants.push(nervix_primitives::task::spawn(async move {
                    let mut participant = DomainForceFlush::subscribe(&coordinator, Some(counters));
                    subscribed
                        .send(())
                        .await
                        .assured("the observer receives every subscription");
                    released
                        .await
                        .assured("the observer releases every subscribed participant");

                    match index {
                        0 => {
                            if let Ok(completion) = participant.changed().await {
                                completion.complete();
                            }
                        }
                        1 => {
                            let Ok(completion) = participant.changed().await else {
                                return;
                            };
                            drop(completion);
                            match participant.pending_completion() {
                                Ok(Some(redelivery)) => {
                                    redelivery.complete();
                                }
                                Ok(None) => {
                                    panic!("a dropped claim must remain available while open")
                                }
                                Err(()) => {}
                            }
                        }
                        2 => drop(participant),
                        3 => {
                            if let Ok(completion) = participant.changed().await {
                                drop(participant);
                                assert!(!completion.complete());
                            }
                        }
                        _ => panic!("the model creates exactly four participant roles"),
                    }
                }));
            }
            drop(subscribed);

            for _ in 0..PCT_PARTICIPANTS {
                nervix_primitives::task::consume_budget().await;
                subscriptions
                    .recv()
                    .await
                    .assured("every participant reports after subscribing");
            }
            assert_eq!(coordinator.pending(), PCT_PARTICIPANTS + 1);
            assert_eq!(counters.force_flush_obligations(), PCT_PARTICIPANTS + 1);

            let request = {
                let coordinator = coordinator.clone();
                nervix_primitives::task::spawn(async move { coordinator.request() })
            };
            let idle_request = {
                let coordinator = coordinator.clone();
                nervix_primitives::task::spawn(async move { coordinator.request_for_drain() })
            };
            let anchor_task = nervix_primitives::task::spawn(async move {
                let completed = anchor_completion.complete();
                drop(anchor);
                completed
            });

            for release in releases {
                nervix_primitives::task::consume_budget().await;
                release
                    .send(())
                    .assured("the participant remains blocked until lifecycle operations start");
            }
            for participant in participants {
                nervix_primitives::task::consume_budget().await;
                participant
                    .await
                    .assured("the participant lifecycle task does not panic");
            }
            request
                .await
                .assured("the force-flush request task does not panic");
            idle_request
                .await
                .assured("the idle force-flush request task does not panic");
            anchor_task
                .await
                .assured("the anchor lifecycle task does not panic");

            assert_eq!(coordinator.pending(), 0);
            assert_eq!(counters.force_flush_obligations(), 0);

            let mut first_closing =
                DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let mut second_closing =
                DomainForceFlush::subscribe(&coordinator, Some(counters.clone()));
            let first_waiter = nervix_primitives::task::spawn(async move {
                if let Ok(completion) = first_closing.changed().await {
                    completion.complete();
                }
            });
            let second_waiter = nervix_primitives::task::spawn(async move {
                if let Ok(completion) = second_closing.changed().await {
                    drop(completion);
                }
            });
            let closing_request = {
                let coordinator = coordinator.clone();
                nervix_primitives::task::spawn(async move { coordinator.request() })
            };
            let closing_idle_request = {
                let coordinator = coordinator.clone();
                nervix_primitives::task::spawn(async move { coordinator.request_for_drain() })
            };
            let close = {
                let coordinator = coordinator.clone();
                nervix_primitives::task::spawn(async move { coordinator.close() })
            };

            first_waiter
                .await
                .assured("the first close waiter does not deadlock or panic");
            second_waiter
                .await
                .assured("the second close waiter does not deadlock or panic");
            closing_request
                .await
                .assured("the request racing with close does not panic");
            closing_idle_request
                .await
                .assured("the idle request racing with close does not panic");
            close
                .await
                .assured("the coordinator close task does not panic");

            assert!(coordinator.request() >= initial_generation);
            assert_eq!(coordinator.pending(), 0);
            assert_eq!(counters.force_flush_obligations(), 0);
        });
    }

    #[test]
    fn shuttle_participant_lifecycle_balances_obligations_through_close() {
        check_pct(participant_lifecycle_invariant, PCT_ITERATIONS, PCT_DEPTH);
    }
}
