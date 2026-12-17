//! The domain clocks a client follows across exchange replacements, their observed states and
//! ticks, and the arithmetic a participant in a domain's time runs against the latest clock.
//!
//! - **Owns.** The domains the client asked to follow, their latest clock and accepted tick,
//!   which attachments wait to be restored on a new exchange and why an attempt to restore one
//!   failed, whether a restoration attaches a clock now or waits for a detach of it, the pending
//!   clock events coalesced per domain, and the helper that projects an attached clock.
//! - **Depends on.** The vocabulary's clock models and arithmetic, and the wire contract's clock
//!   replies and frames.
//! - **Must not know.** How a request is transported, how an exchange routes its frames, or relay
//!   subscriptions.
//!
//! The exchange reader applies every clock reply and frame here before it routes a later frame, so
//! the frames of an attachment always find it. A caller that reads no events never holds the
//! reader up: pending events are coalesced per domain, so they are bounded by the domains the
//! client follows. The newest state and tick of a domain replace older unread ones, and an
//! interruption or an end replaces the observations before it.
//!
//! A restoration attach and a detach of the same clock are ordered here, because a session serves
//! them in the order it receives them and an attach it receives after the detach would attach the
//! clock again. A detach registers its release of the clock before it is sent, and no restoration
//! decides to attach the clock while a release is registered. A restoration attach decided before
//! the release is sent first: the detach waits for it, and so reaches its session behind it.

use std::{fmt, num::NonZeroUsize, time::Duration};

use ahash::HashMap;
use error_stack::{Report, ResultExt as _};
use indexmap::IndexMap;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    DomainClockAttachDisposition, DomainClockAttachOutcome, DomainClockAttachRefusal,
    DomainClockAttachmentEndReason, DomainClockAttachmentEnded, DomainClockDetachDisposition,
    DomainClockDetachOutcome, DomainClockObserved, DomainClockTicked, RequestRejection,
};
use nervix_models::{
    DomainAdmissionWindow, DomainClockObservation, DomainClockObservedState,
    DomainClockTickObservation, DomainName, PacedDomainClock, Timestamp,
};
use nervix_primitives::sync::{Arc, blocking::Mutex, watch};
use nervix_recovery::Discarded as _;
use thiserror::Error;

use crate::restoration::RestorationWait;

/// What a caller reads about the domain clocks the client follows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainClockEvent {
    /// The serving node's installation of the clock changed, or the attachment was restored on a
    /// new session and reported the clock again.
    Observed(DomainClockObserved),
    /// The newest tick accepted by the serving node for an installed paced generation.
    Ticked(DomainClockTicked),
    /// The server ended the attachment. Nothing more follows about it unless the client attaches
    /// to the domain's clock again.
    Ended(DomainClockAttachmentEnded),
    /// The session holding the attachment ended. The client attaches to the clock again on its
    /// next session, and the clock that attachment reports follows as an observation; changes in
    /// between are not reported.
    Interrupted(DomainClockInterruption),
    /// The current session refused to attach the interrupted clock again for now. The attachment
    /// stays interrupted, and the client tries again on that session later. A session that no
    /// longer has the domain ends the attachment instead, as [`Self::Ended`]. An attach the
    /// session leaves unanswered past the request timeout is not reported here: it ends that
    /// session, and the next session attaches the clock again.
    RestorationFailed(DomainClockRestorationFailure),
}

impl DomainClockEvent {
    /// The domain the event concerns.
    pub fn domain(&self) -> &DomainName {
        match self {
            Self::Observed(observed) => &observed.domain,
            Self::Ticked(ticked) => &ticked.domain,
            Self::Ended(ended) => &ended.domain,
            Self::Interrupted(interrupted) => &interrupted.domain,
            Self::RestorationFailed(failure) => &failure.domain,
        }
    }
}

/// A gap in a followed clock's delivery after the session holding its attachment ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainClockInterruption {
    pub domain: DomainName,
}

/// Why an attempt to attach an interrupted clock again attached nothing, when a later attempt may
/// attach it. A session that no longer has the domain ends the attachment instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DomainClockRestorationCause {
    /// The session holds a transaction, which refuses every session-local request until it ends.
    InTransaction,
    /// The session rejected the request without serving it.
    Rejected(RequestRejection),
    /// The client could not send the request, or could not use its reply.
    Failed,
}

impl From<DomainClockAttachRefusal> for DomainClockRestorationCause {
    fn from(refusal: DomainClockAttachRefusal) -> Self {
        match refusal {
            DomainClockAttachRefusal::InTransaction => Self::InTransaction,
        }
    }
}

impl fmt::Display for DomainClockRestorationCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InTransaction => formatter.write_str("the session holds a transaction"),
            Self::Rejected(_) => formatter.write_str("the session rejected the request"),
            Self::Failed => formatter.write_str("the client could not complete the attempt"),
        }
    }
}

/// An attempt to attach an interrupted clock again that the current session refused for now. The
/// client tries again once what `wait` names happens, for as long as it follows the clock and the
/// session stays open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainClockRestorationFailure {
    pub domain: DomainName,
    /// Why the attempt attached nothing.
    pub cause: DomainClockRestorationCause,
    /// The server's message, or how the attempt failed in the client.
    pub message: String,
    /// What the client waits for before its next attempt. A clock's attach is never announced, so
    /// it is never [`RestorationWait::Announcement`].
    pub wait: RestorationWait,
}

/// Why an attached clock cannot answer a question about logical time.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DomainClockReadError {
    #[error("domain '{domain}' clock generation {generation} is stopped")]
    Stopped { domain: DomainName, generation: u64 },
    #[error("domain '{domain}' clock generation {generation} is not installed on the serving node")]
    Uninstalled { domain: DomainName, generation: u64 },
    #[error("domain '{domain}' clock arithmetic leaves the supported range")]
    Arithmetic { domain: DomainName },
}

/// The latest clock the client observed for one attached domain, and the arithmetic a participant
/// in the domain's time runs against it.
///
/// It projects the committed mapping the way every node of the cluster does, so the answers hold
/// for the caller's own UTC. A host whose UTC is not disciplined like the cluster's projects a
/// different logical time by the same offset, multiplied by the rate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachedDomainClock {
    domain: DomainName,
    clock: DomainClockObservation,
    tick: Option<DomainClockTickObservation>,
}

impl AttachedDomainClock {
    pub fn domain(&self) -> &DomainName {
        &self.domain
    }

    /// The clock as the serving node last reported it installed.
    pub fn clock(&self) -> &DomainClockObservation {
        &self.clock
    }

    /// The latest accepted tick, if this node has one for the installed generation.
    pub fn latest_tick(&self) -> Option<&DomainClockTickObservation> {
        self.tick.as_ref()
    }

    /// The logical boundary of the latest accepted tick.
    pub fn frontier(&self) -> Option<Timestamp> {
        self.tick.as_ref().map(|tick| tick.logical_boundary)
    }

    /// The domain's logical time at the UTC instant `utc`. An unpaced domain reads UTC itself.
    pub fn logical_time_at(
        &self,
        utc: Timestamp,
    ) -> error_stack::Result<Timestamp, DomainClockReadError> {
        match self.readable()? {
            ReadableClock::Unpaced => Ok(utc),
            ReadableClock::Paced(paced) => paced.mapping.logical_time_at(utc).change_context(
                DomainClockReadError::Arithmetic {
                    domain: self.domain.clone(),
                },
            ),
        }
    }

    /// How long after the UTC instant `utc` the domain's logical time reaches `target`: zero once
    /// it has. The duration is rounded up, so waiting it never arrives early.
    pub fn wall_duration_until(
        &self,
        utc: Timestamp,
        target: Timestamp,
    ) -> error_stack::Result<Duration, DomainClockReadError> {
        match self.readable()? {
            ReadableClock::Unpaced => Ok(target.duration_since(utc).unwrap_or(Duration::ZERO)),
            ReadableClock::Paced(paced) => {
                let now = self.logical_time_at(utc)?;
                paced
                    .mapping
                    .wall_duration_until(now, target)
                    .change_context(DomainClockReadError::Arithmetic {
                        domain: self.domain.clone(),
                    })
            }
        }
    }

    /// The event timestamps a `TIMESTAMP AT` ingestor of the domain admits at the UTC instant
    /// `utc`, reconstructed the way the ingestor reconstructs them. `None` for an unpaced domain,
    /// whose ingestors admit every timestamp.
    pub fn admission_window(
        &self,
        utc: Timestamp,
    ) -> error_stack::Result<Option<DomainAdmissionWindow>, DomainClockReadError> {
        match self.readable()? {
            ReadableClock::Unpaced => Ok(None),
            ReadableClock::Paced(paced) => {
                let now = self.logical_time_at(utc)?;
                let window = DomainAdmissionWindow::reached(
                    paced.mapping.logical_start(),
                    now,
                    paced.period,
                    paced.skew,
                )
                .assured("a projection never precedes the logical origin of its mapping");
                Ok(Some(window))
            }
        }
    }

    /// The clock's time source, or why a stopped or uninstalled clock cannot be read.
    fn readable(&self) -> error_stack::Result<ReadableClock<'_>, DomainClockReadError> {
        let domain = self.domain.clone();
        let generation = self.clock.generation;
        match &self.clock.state {
            DomainClockObservedState::Unpaced => Ok(ReadableClock::Unpaced),
            DomainClockObservedState::Paced(paced) => Ok(ReadableClock::Paced(paced)),
            DomainClockObservedState::Stopped => Err(Report::new(DomainClockReadError::Stopped {
                domain,
                generation,
            })),
            DomainClockObservedState::Uninstalled => {
                Err(Report::new(DomainClockReadError::Uninstalled {
                    domain,
                    generation,
                }))
            }
        }
    }
}

/// The time source of a clock that can be read.
enum ReadableClock<'clock> {
    Unpaced,
    Paced(&'clock PacedDomainClock),
}

/// One domain clock the client follows.
struct FollowedClock {
    /// The clock the attachment last reported.
    clock: DomainClockObservation,
    tick: Option<DomainClockTickObservation>,
    /// The exchange the attachment is held on.
    generation: Arc<()>,
    /// The exchange holding the attachment ended, and the attachment waits to be restored.
    interrupted: bool,
}

impl FollowedClock {
    /// Takes `clock` as the clock the attachment reports. The newest tick belongs to its
    /// generation, so it stays only while the clock keeps that generation paced.
    fn observe(&mut self, clock: DomainClockObservation) {
        let same_generation = self.clock.generation == clock.generation;
        let paced = matches!(clock.state, DomainClockObservedState::Paced(_));
        if !same_generation || !paced {
            self.tick = None;
        }
        self.clock = clock;
    }
}

/// How many guards of one kind each domain holds. A domain that holds none is absent.
#[derive(Default)]
struct GuardCounts {
    counts: HashMap<DomainName, NonZeroUsize>,
}

impl GuardCounts {
    fn holds(&self, domain: &DomainName) -> bool {
        self.counts.contains_key(domain)
    }

    fn add(&mut self, domain: &DomainName) {
        let Some(count) = self.counts.get_mut(domain) else {
            self.counts
                .insert(domain.clone(), NonZeroUsize::MIN)
                .discarded("the domain held no guard of this kind");
            return;
        };
        *count = count
            .checked_add(1)
            .assured("each count is one live guard, and guards are far fewer than usize::MAX");
    }

    fn remove(&mut self, domain: &DomainName) {
        let count = self
            .counts
            .get_mut(domain)
            .assured("a guard removes the count it added when it was made, once");
        let remaining = count
            .get()
            .checked_sub(1)
            .assured("a nonzero count is at least one");
        match NonZeroUsize::new(remaining) {
            Some(remaining) => *count = remaining,
            None => {
                self.counts
                    .remove(domain)
                    .discarded("the count removed is the one that reached zero above");
            }
        }
    }
}

/// What a caller has not read yet about one domain's clock, in the order it happened.
#[derive(Default)]
struct PendingClockEvents {
    /// The end of an attachment, before anything about a later attachment to the same clock.
    ended: Option<DomainClockAttachmentEndReason>,
    interrupted: bool,
    /// The newest failed attempt to attach the interrupted clock again, before the observation
    /// that a later attempt reports.
    restoration_failed: Option<DomainClockRestorationFailure>,
    /// The newest observation.
    observed: Option<DomainClockObservation>,
    /// The newest tick of the pending observation's generation, taken after that observation.
    tick: Option<DomainClockTickObservation>,
}

impl PendingClockEvents {
    /// Takes the earliest pending event about `domain`.
    fn take(&mut self, domain: &DomainName) -> Option<DomainClockEvent> {
        if let Some(reason) = self.ended.take() {
            return Some(DomainClockEvent::Ended(DomainClockAttachmentEnded {
                domain: domain.clone(),
                reason,
            }));
        }
        if self.interrupted {
            self.interrupted = false;
            return Some(DomainClockEvent::Interrupted(DomainClockInterruption {
                domain: domain.clone(),
            }));
        }
        if let Some(failure) = self.restoration_failed.take() {
            return Some(DomainClockEvent::RestorationFailed(failure));
        }
        if let Some(clock) = self.observed.take() {
            return Some(DomainClockEvent::Observed(DomainClockObserved {
                domain: domain.clone(),
                clock,
            }));
        }
        let tick = self.tick.take()?;
        Some(DomainClockEvent::Ticked(DomainClockTicked {
            domain: domain.clone(),
            tick,
        }))
    }

    fn is_empty(&self) -> bool {
        self.ended.is_none()
            && !self.interrupted
            && self.restoration_failed.is_none()
            && self.observed.is_none()
            && self.tick.is_none()
    }
}

#[derive(Default)]
struct State {
    followed: IndexMap<DomainName, FollowedClock>,
    /// Domains with events the caller has not read, in the order their first pending event
    /// happened.
    pending: IndexMap<DomainName, PendingClockEvents>,
    /// The detaches in flight, by the domain whose clock they release. No restoration attaches a
    /// clock while a detach of it is in flight.
    releases: GuardCounts,
    /// The restoration attaches decided and not sent yet, by domain. A detach waits for them
    /// before it is sent.
    attempts: GuardCounts,
}

impl State {
    fn pending(&mut self, domain: &DomainName) -> &mut PendingClockEvents {
        self.pending.entry(domain.clone()).or_default()
    }

    /// Takes the earliest event a caller has not read.
    fn take_event(&mut self) -> Option<DomainClockEvent> {
        let (domain, pending) = self.pending.get_index_mut(0)?;
        let domain = domain.clone();
        let event = pending.take(&domain);
        if pending.is_empty() {
            self.pending
                .shift_remove_index(0)
                .discarded("the entry removed is the one the event was just taken from");
        }
        event
    }

    /// Whether any followed clock waits to be restored on a new exchange.
    fn awaits_restoration(&self) -> bool {
        self.followed.values().any(|followed| followed.interrupted)
    }
}

struct Inner {
    state: Mutex<State>,
    changed: watch::Sender<()>,
}

/// Shared by the client and its exchange readers. An exchange generation fences the frames of an
/// ended exchange from the attachment restored on the next one.
#[derive(Clone)]
pub(crate) struct DomainClockAttachments {
    inner: Arc<Inner>,
}

/// Which followed clocks a restoration attaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClockRestorationScope {
    /// Every followed clock: a new exchange moves the attachments the previous one holds and
    /// restores the interrupted ones.
    Followed,
    /// Only a clock that waits to be attached again because the exchange holding it ended.
    Interrupted,
}

/// What a caller waiting for clock events does next.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ClockReadStep {
    /// Return the earliest event the caller has not read.
    Report(DomainClockEvent),
    /// Nothing is unread, and a followed clock waits to be attached again on a new exchange.
    Restore,
    /// Nothing is unread and nothing waits to be restored: wait for the next change.
    Wait,
}

/// What a restoration does next about one followed clock.
pub(crate) enum ClockRestorationStep {
    /// Send the attach. The attempt is dropped once the attach is on its exchange.
    Attach(ClockRestorationAttempt),
    /// A detach of the clock is in flight: decide again once it has ended.
    AwaitRelease,
    /// Nothing to attach: the client no longer follows the clock, or the clock needs no attach.
    Done,
}

/// A restoration attach of one clock, decided while no detach of the clock was in flight. A
/// detach of the clock waits until the attempt is dropped, which its sender does once the attach
/// is on its exchange, so the detach reaches that exchange's session behind the attach.
pub(crate) struct ClockRestorationAttempt {
    clocks: DomainClockAttachments,
    domain: DomainName,
}

impl Drop for ClockRestorationAttempt {
    fn drop(&mut self) {
        self.clocks.attempt_ended(&self.domain);
    }
}

/// A detach of one clock that the caller is sending. While it lives, no restoration decides to
/// attach the clock again; it is dropped once the detach has its answer or has failed.
pub(crate) struct ClockRelease {
    clocks: DomainClockAttachments,
    domain: DomainName,
}

impl ClockRelease {
    /// Waits until every restoration attach of the clock decided before this release was
    /// registered is on its exchange. A detach sent afterwards follows each of them on the
    /// exchange the client then uses, or finds the exchange that received one ended.
    pub(crate) async fn settled(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut changed = self.clocks.watch();
            if !self.clocks.attempted(&self.domain) {
                return;
            }
            changed
                .changed()
                .await
                .assured("the attachments hold the sender of their own notifications");
        }
    }
}

impl Drop for ClockRelease {
    fn drop(&mut self) {
        self.clocks.release_ended(&self.domain);
    }
}

impl DomainClockAttachments {
    pub(crate) fn new() -> Self {
        let (changed, _) = watch::channel(());
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::default()),
                changed,
            }),
        }
    }

    pub(crate) fn watch(&self) -> watch::Receiver<()> {
        self.inner.changed.subscribe()
    }

    /// The latest clock of a followed domain.
    pub(crate) fn latest(&self, domain: &DomainName) -> Option<AttachedDomainClock> {
        let state = self.inner.state.lock();
        let followed = state.followed.get(domain)?;
        Some(AttachedDomainClock {
            domain: domain.clone(),
            clock: followed.clock.clone(),
            tick: followed.tick.clone(),
        })
    }

    /// Whether any followed clock waits to be restored on a new exchange.
    pub(crate) fn awaits_restoration(&self) -> bool {
        self.inner.state.lock().awaits_restoration()
    }

    /// Whether the clock of `domain` still waits to be attached again: the client follows it, and
    /// no attach restored it.
    pub(crate) fn awaits_attach(&self, domain: &DomainName) -> bool {
        let state = self.inner.state.lock();
        match state.followed.get(domain) {
            Some(followed) => followed.interrupted,
            None => false,
        }
    }

    /// Decides whether a restoration sends the attach of the clock of `domain` within `scope`.
    ///
    /// The decision and the attempt it returns are taken together, so a detach of the clock either
    /// registered its release first, and the restoration waits for it, or waits for this attempt.
    pub(crate) fn restoration_step(
        &self,
        domain: &DomainName,
        scope: ClockRestorationScope,
    ) -> ClockRestorationStep {
        let mut state = self.inner.state.lock();
        let Some(followed) = state.followed.get(domain) else {
            return ClockRestorationStep::Done;
        };
        let needs_attach = match scope {
            ClockRestorationScope::Followed => true,
            ClockRestorationScope::Interrupted => followed.interrupted,
        };
        if !needs_attach {
            return ClockRestorationStep::Done;
        }
        if state.releases.holds(domain) {
            return ClockRestorationStep::AwaitRelease;
        }
        state.attempts.add(domain);
        drop(state);
        ClockRestorationStep::Attach(ClockRestorationAttempt {
            clocks: self.clone(),
            domain: domain.clone(),
        })
    }

    /// Registers a detach of the clock of `domain` that the caller is about to send. Until the
    /// release is dropped, no restoration decides to attach the clock.
    pub(crate) fn release(&self, domain: &DomainName) -> ClockRelease {
        self.inner.state.lock().releases.add(domain);
        ClockRelease {
            clocks: self.clone(),
            domain: domain.clone(),
        }
    }

    /// Whether a restoration attach of the clock of `domain` was decided and is not sent yet.
    fn attempted(&self, domain: &DomainName) -> bool {
        self.inner.state.lock().attempts.holds(domain)
    }

    /// Ends a restoration attempt and wakes a detach that waits for it.
    fn attempt_ended(&self, domain: &DomainName) {
        self.inner.state.lock().attempts.remove(domain);
        self.inner.changed.send_replace(());
    }

    /// Ends a release and wakes a restoration that waits for it.
    fn release_ended(&self, domain: &DomainName) {
        self.inner.state.lock().releases.remove(domain);
        self.inner.changed.send_replace(());
    }

    /// Wakes a caller waiting for clock events once the exchange that was restoring a clock takes
    /// no more requests while its reader goes on, as a restoration that outlives the request
    /// timeout leaves it. The caller then finds the session closed and opens another, which
    /// attaches the clock again; an exchange whose reader ended woke it already.
    pub(crate) fn restoration_abandoned(&self) {
        if !self.awaits_restoration() {
            return;
        }
        self.inner.changed.send_replace(());
    }

    /// Every followed domain, in the order the client attached to its clock.
    pub(crate) fn followed_domains(&self) -> Vec<DomainName> {
        let state = self.inner.state.lock();
        state.followed.keys().cloned().collect()
    }

    /// Every followed domain whose clock waits to be attached again, in the order the client
    /// attached to it.
    pub(crate) fn interrupted_domains(&self) -> Vec<DomainName> {
        let state = self.inner.state.lock();
        let mut interrupted = Vec::new();
        for (domain, followed) in &state.followed {
            if followed.interrupted {
                interrupted.push(domain.clone());
            }
        }
        interrupted
    }

    /// Takes the earliest event a caller has not read, for a test that reads the events without
    /// the restoration decision [`Self::read_step`] takes with them.
    #[cfg(test)]
    pub(crate) fn take_event(&self) -> Option<DomainClockEvent> {
        self.inner.state.lock().take_event()
    }

    /// Decides what a caller waiting for clock events does next: return the earliest unread
    /// event, restore a clock that waits to be attached again, or wait for the next change.
    ///
    /// An unread event comes first, under the same lock that finds a clock waiting to be
    /// restored. A session that ends while the caller decides marks its clocks interrupted and
    /// queues their interruption under that lock too, so the caller returns the interruption
    /// before it opens another session, which it could not do while no server can be reached.
    pub(crate) fn read_step(&self) -> ClockReadStep {
        let mut state = self.inner.state.lock();
        if let Some(event) = state.take_event() {
            return ClockReadStep::Report(event);
        }
        if state.awaits_restoration() {
            return ClockReadStep::Restore;
        }
        ClockReadStep::Wait
    }

    /// Applies an attach reply the exchange of `generation` received.
    ///
    /// The reader calls this before the reply reaches its waiter and before it routes any later
    /// frame, and the server queues an attachment's frames only after its reply, so every frame of
    /// the attachment finds it here. A reply for a clock the client already follows moves the
    /// attachment to a new exchange. It reports the clock as an observation when the attachment
    /// was interrupted or the clock changed, because no caller waits for that reply. An attachment
    /// moved while its previous exchange still held it, as a redirect moves it, keeps the newest
    /// tick of a clock that stays paced in the same generation, so the clock a caller reads is
    /// never older than a tick event it already took. A reply that the session already follows the
    /// clock moves an interrupted attachment to that session too, whose later frames report the
    /// clock.
    pub(crate) fn apply_attach(&self, outcome: &DomainClockAttachOutcome, generation: &Arc<()>) {
        let mut state = self.inner.state.lock();
        match &outcome.disposition {
            DomainClockAttachDisposition::Attached { domain, clock } => {
                let Some(followed) = state.followed.get_mut(domain) else {
                    state.followed.insert(
                        domain.clone(),
                        FollowedClock {
                            clock: clock.clone(),
                            tick: None,
                            generation: generation.clone(),
                            interrupted: false,
                        },
                    );
                    return;
                };
                let reported = followed.interrupted || followed.clock != *clock;
                followed.observe(clock.clone());
                followed.generation = generation.clone();
                followed.interrupted = false;
                if !reported {
                    return;
                }
                let pending = state.pending(domain);
                pending.tick = None;
                pending.observed = Some(clock.clone());
            }
            DomainClockAttachDisposition::DomainNotFound(domain) => {
                // A followed clock is attached again only when the client moves to a new
                // exchange; its domain no longer exists on the new exchange's node.
                if state.followed.shift_remove(domain).is_none() {
                    return;
                }
                let pending = state.pending(domain);
                *pending = PendingClockEvents::default();
                pending.ended = Some(DomainClockAttachmentEndReason::DomainRemoved);
            }
            DomainClockAttachDisposition::AlreadyAttached(domain) => {
                let Some(followed) = state.followed.get_mut(domain) else {
                    return;
                };
                if !followed.interrupted {
                    return;
                }
                followed.generation = generation.clone();
                followed.interrupted = false;
            }
            DomainClockAttachDisposition::Refused(_) => return,
        }
        drop(state);
        self.inner.changed.send_replace(());
    }

    /// Reports that an attempt to attach the clock of `domain` again failed, which the client
    /// repeats once what `wait` names happens. `false` once the clock no longer waits to be attached
    /// again: the client stopped following it, or another attach restored it.
    pub(crate) fn restoration_failed(
        &self,
        domain: &DomainName,
        cause: DomainClockRestorationCause,
        message: String,
        wait: RestorationWait,
    ) -> bool {
        let mut state = self.inner.state.lock();
        let awaiting = match state.followed.get(domain) {
            Some(followed) => followed.interrupted,
            None => false,
        };
        if !awaiting {
            return false;
        }
        state.pending(domain).restoration_failed = Some(DomainClockRestorationFailure {
            domain: domain.clone(),
            cause,
            message,
            wait,
        });
        drop(state);
        self.inner.changed.send_replace(());
        true
    }

    /// Applies a detach reply: the client no longer follows the domain's clock.
    pub(crate) fn apply_detach(&self, outcome: &DomainClockDetachOutcome) {
        let domain = match &outcome.disposition {
            DomainClockDetachDisposition::Detached(domain)
            | DomainClockDetachDisposition::NotAttached(domain) => domain,
            DomainClockDetachDisposition::Failed => return,
        };
        let mut state = self.inner.state.lock();
        let removed = state.followed.shift_remove(domain);
        if removed.is_none() {
            return;
        }
        state.pending.shift_remove(domain);
        drop(state);
        self.inner.changed.send_replace(());
    }

    /// Applies a clock frame the exchange of `generation` received.
    pub(crate) fn apply_observed(&self, observed: DomainClockObserved, generation: &Arc<()>) {
        let mut state = self.inner.state.lock();
        let Some(followed) = state.followed.get_mut(&observed.domain) else {
            return;
        };
        if !Arc::ptr_eq(&followed.generation, generation) || followed.interrupted {
            return;
        }
        followed.observe(observed.clock.clone());
        let pending = state.pending(&observed.domain);
        pending.tick = None;
        pending.observed = Some(observed.clock);
        drop(state);
        self.inner.changed.send_replace(());
    }

    /// Applies newer progress from the exchange holding this attachment. A slow event reader
    /// keeps one tick per domain; the observation of its generation is read first.
    pub(crate) fn apply_ticked(&self, ticked: DomainClockTicked, generation: &Arc<()>) {
        let mut state = self.inner.state.lock();
        let Some(followed) = state.followed.get_mut(&ticked.domain) else {
            return;
        };
        if !Arc::ptr_eq(&followed.generation, generation)
            || followed.interrupted
            || followed.clock.generation != ticked.tick.generation
            || !matches!(followed.clock.state, DomainClockObservedState::Paced(_))
            || followed
                .tick
                .as_ref()
                .is_some_and(|latest| latest.tick_id >= ticked.tick.tick_id)
        {
            return;
        }
        followed.tick = Some(ticked.tick.clone());
        state.pending(&ticked.domain).tick = Some(ticked.tick);
        drop(state);
        self.inner.changed.send_replace(());
    }

    /// Applies the end of an attachment the exchange of `generation` received.
    pub(crate) fn apply_ended(&self, ended: DomainClockAttachmentEnded, generation: &Arc<()>) {
        let mut state = self.inner.state.lock();
        let held = match state.followed.get(&ended.domain) {
            Some(followed) => Arc::ptr_eq(&followed.generation, generation),
            None => false,
        };
        if !held {
            return;
        }
        state.followed.shift_remove(&ended.domain);
        let pending = state.pending(&ended.domain);
        *pending = PendingClockEvents::default();
        pending.ended = Some(ended.reason);
        drop(state);
        self.inner.changed.send_replace(());
    }

    /// Interrupts every attachment the exchange of `generation` held, when that exchange ends.
    ///
    /// Whenever any attachment still waits to be restored afterwards, the caller waiting for
    /// clock events is woken to reopen the session. That includes an attachment the ended exchange
    /// was restoring whose reply never arrived: it is still held by an earlier exchange, so this
    /// end interrupts nothing new, and only the wake tells the caller that the session it waited
    /// on is gone.
    pub(crate) fn exchange_ended(&self, generation: &Arc<()>) {
        let mut state = self.inner.state.lock();
        let mut interrupted = Vec::new();
        for (domain, followed) in &mut state.followed {
            if Arc::ptr_eq(&followed.generation, generation) && !followed.interrupted {
                followed.interrupted = true;
                followed.tick = None;
                interrupted.push(domain.clone());
            }
        }
        for domain in interrupted {
            let pending = state.pending(&domain);
            pending.observed = None;
            pending.restoration_failed = None;
            pending.tick = None;
            pending.interrupted = true;
        }
        // Bounded by the domains the client follows.
        let awaiting_restoration = state.awaits_restoration();
        drop(state);
        if !awaiting_restoration {
            return;
        }
        self.inner.changed.send_replace(());
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use nervix_models::{DomainClockPeriod, DomainClockSkew, DomainClockState, DomainTimeRate};

    use super::*;

    fn domain(name: &str) -> DomainName {
        DomainName::parse(name).assured("the test domain name is valid")
    }

    fn paced(generation: u64, rate: f64) -> DomainClockObservation {
        DomainClockObservation {
            generation,
            state: DomainClockObservedState::Paced(PacedDomainClock {
                period: DomainClockPeriod::from_nanos(
                    NonZeroU64::new(1_000).assured("a positive period"),
                ),
                skew: DomainClockSkew::from_nanos(100),
                mapping: DomainClockState::new(
                    Timestamp::from_unix_nanos(10_000),
                    Timestamp::from_unix_nanos(1_000_000),
                    DomainTimeRate::try_from(rate).assured("a positive finite rate"),
                ),
            }),
        }
    }

    fn state(generation: u64, state: DomainClockObservedState) -> DomainClockObservation {
        DomainClockObservation { generation, state }
    }

    fn attached(domain_name: &str, clock: DomainClockObservation) -> AttachedDomainClock {
        AttachedDomainClock {
            domain: domain(domain_name),
            clock,
            tick: None,
        }
    }

    #[test]
    fn a_paced_clock_projects_utc_waits_and_admits_the_way_the_ingestor_does() {
        let clock = attached("sim", paced(3, 2.0));
        assert_eq!(clock.domain(), &domain("sim"));
        assert_eq!(clock.clock().generation, 3);
        // Before the anchor the domain sits at its logical origin.
        assert_eq!(
            clock
                .logical_time_at(Timestamp::from_unix_nanos(0))
                .assured("the projection is in range"),
            Timestamp::from_unix_nanos(1_000_000)
        );
        // 500 ns after the anchor at rate 2 is 1000 logical nanoseconds after the origin.
        assert_eq!(
            clock
                .logical_time_at(Timestamp::from_unix_nanos(10_500))
                .assured("the projection is in range"),
            Timestamp::from_unix_nanos(1_001_000)
        );
        assert_eq!(
            clock
                .wall_duration_until(
                    Timestamp::from_unix_nanos(10_500),
                    Timestamp::from_unix_nanos(1_002_001),
                )
                .assured("the wait is in range"),
            Duration::from_nanos(501),
            "a wait of 1001 logical nanoseconds at rate 2 rounds up to 501"
        );
        assert_eq!(
            clock
                .wall_duration_until(
                    Timestamp::from_unix_nanos(10_500),
                    Timestamp::from_unix_nanos(1_000_000),
                )
                .assured("the wait is in range"),
            Duration::ZERO
        );
        let window = clock
            .admission_window(Timestamp::from_unix_nanos(10_750))
            .assured("the window is in range")
            .assured("a paced clock has an admission window");
        assert_eq!(
            window.earliest_center(),
            Timestamp::from_unix_nanos(1_000_000)
        );
        assert_eq!(
            window.latest_center(),
            Timestamp::from_unix_nanos(1_001_000)
        );
        assert!(window.contains(Timestamp::from_unix_nanos(1_001_100)));
        assert!(!window.contains(Timestamp::from_unix_nanos(1_001_101)));
    }

    #[test]
    fn an_unpaced_clock_reads_utc_and_admits_every_timestamp() {
        let clock = attached("live", state(1, DomainClockObservedState::Unpaced));
        let now = Timestamp::from_unix_nanos(42);
        assert_eq!(clock.logical_time_at(now).assured("UTC is read as is"), now);
        assert_eq!(
            clock
                .wall_duration_until(now, Timestamp::from_unix_nanos(50))
                .assured("the wait is in range"),
            Duration::from_nanos(8)
        );
        assert_eq!(
            clock
                .wall_duration_until(now, Timestamp::from_unix_nanos(40))
                .assured("the wait is in range"),
            Duration::ZERO
        );
        assert!(
            clock
                .admission_window(now)
                .assured("an unpaced clock is readable")
                .is_none()
        );
    }

    #[test]
    fn a_stopped_or_uninstalled_clock_cannot_be_read() {
        let now = Timestamp::from_unix_nanos(0);
        let stopped = attached("sim", state(2, DomainClockObservedState::Stopped));
        let expected = DomainClockReadError::Stopped {
            domain: domain("sim"),
            generation: 2,
        };
        let error = stopped.logical_time_at(now).expect_err("a stopped clock");
        assert_eq!(error.current_context(), &expected);
        let error = stopped
            .wall_duration_until(now, now)
            .expect_err("a stopped clock");
        assert_eq!(error.current_context(), &expected);
        let uninstalled = attached("sim", state(3, DomainClockObservedState::Uninstalled));
        let error = uninstalled
            .admission_window(now)
            .expect_err("an uninstalled clock");
        assert_eq!(
            error.current_context(),
            &DomainClockReadError::Uninstalled {
                domain: domain("sim"),
                generation: 3,
            }
        );
    }

    #[test]
    fn a_projection_past_the_timestamp_range_is_an_arithmetic_error() {
        let mut observation = paced(1, 1.0);
        if let DomainClockObservedState::Paced(clock) = &mut observation.state {
            clock.mapping = DomainClockState::new(
                Timestamp::from_unix_nanos(0),
                Timestamp::from_unix_nanos(i64::MAX),
                DomainTimeRate::ONE,
            );
        }
        let clock = attached("sim", observation);
        let error = clock
            .logical_time_at(Timestamp::from_unix_nanos(1))
            .expect_err("one nanosecond past the maximum origin");
        assert_eq!(
            error.current_context(),
            &DomainClockReadError::Arithmetic {
                domain: domain("sim"),
            }
        );
    }

    fn attach_reply(domain_name: &str, clock: DomainClockObservation) -> DomainClockAttachOutcome {
        DomainClockAttachOutcome {
            disposition: DomainClockAttachDisposition::Attached {
                domain: domain(domain_name),
                clock,
            },
            message: String::new(),
        }
    }

    fn observed(domain_name: &str, clock: DomainClockObservation) -> DomainClockObserved {
        DomainClockObserved {
            domain: domain(domain_name),
            clock,
        }
    }

    fn ticked(domain_name: &str, generation: u64, tick_id: u64) -> DomainClockTicked {
        DomainClockTicked {
            domain: domain(domain_name),
            tick: DomainClockTickObservation {
                generation,
                tick_id,
                logical_boundary: Timestamp::from_unix_nanos(
                    i64::try_from(tick_id).assured("fixture ids fit in timestamps"),
                ),
                authority_utc: Timestamp::from_unix_nanos(5_000),
                serving_logical: Timestamp::from_unix_nanos(6_000),
            },
        }
    }

    #[test]
    fn ticks_coalesce_per_domain_and_follow_their_generations_state() {
        let clocks = DomainClockAttachments::new();
        let exchange = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &exchange);
        clocks.apply_ticked(ticked("sim", 1, 1), &exchange);
        clocks.apply_ticked(ticked("sim", 1, 3), &exchange);
        clocks.apply_ticked(ticked("sim", 1, 2), &exchange);
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Ticked(ticked("sim", 1, 3)))
        );
        let helper = clocks
            .latest(&domain("sim"))
            .assured("the clock is followed");
        assert_eq!(helper.latest_tick(), Some(&ticked("sim", 1, 3).tick));
        assert_eq!(helper.frontier(), Some(Timestamp::from_unix_nanos(3)));

        clocks.apply_ticked(ticked("sim", 1, 4), &exchange);
        clocks.apply_observed(observed("sim", paced(2, 1.0)), &exchange);
        clocks.apply_ticked(ticked("sim", 1, 5), &exchange);
        clocks.apply_ticked(ticked("sim", 2, 1), &exchange);
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Observed(observed("sim", paced(2, 1.0))))
        );
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Ticked(ticked("sim", 2, 1)))
        );
        assert!(clocks.take_event().is_none());
    }

    #[test]
    fn events_are_coalesced_per_domain_and_follow_the_attachment() {
        let clocks = DomainClockAttachments::new();
        let generation = Arc::new(());
        clocks.apply_observed(observed("sim", paced(1, 1.0)), &generation);
        assert!(
            clocks.take_event().is_none(),
            "a frame about a clock the client does not follow is dropped"
        );

        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &generation);
        assert!(
            clocks.take_event().is_none(),
            "the caller of an attachment reads its reply, not an event"
        );
        assert_eq!(clocks.followed_domains(), [domain("sim")]);
        clocks.apply_attach(
            &attach_reply("live", state(1, DomainClockObservedState::Unpaced)),
            &generation,
        );
        clocks.apply_observed(
            observed("sim", state(1, DomainClockObservedState::Stopped)),
            &generation,
        );
        clocks.apply_observed(
            observed("live", state(1, DomainClockObservedState::Stopped)),
            &generation,
        );
        clocks.apply_observed(observed("sim", paced(2, 3.0)), &generation);
        let other_generation = Arc::new(());
        clocks.apply_observed(observed("sim", paced(9, 9.0)), &other_generation);

        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Observed(observed("sim", paced(2, 3.0)))),
            "the newest clock replaces one the caller has not read"
        );
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Observed(observed(
                "live",
                state(1, DomainClockObservedState::Stopped)
            )))
        );
        assert!(clocks.take_event().is_none());
        assert_eq!(
            clocks.latest(&domain("sim")),
            Some(attached("sim", paced(2, 3.0)))
        );

        clocks.apply_detach(&DomainClockDetachOutcome {
            disposition: DomainClockDetachDisposition::Detached(domain("live")),
            message: String::new(),
        });
        assert_eq!(clocks.latest(&domain("live")), None);
        clocks.apply_observed(
            observed("live", state(2, DomainClockObservedState::Unpaced)),
            &generation,
        );
        assert!(clocks.take_event().is_none(), "nothing follows a detach");

        clocks.apply_ticked(ticked("sim", 2, 1), &generation);
        clocks.apply_detach(&DomainClockDetachOutcome {
            disposition: DomainClockDetachDisposition::Detached(domain("sim")),
            message: String::new(),
        });
        assert!(
            clocks.take_event().is_none(),
            "an unread tick is withdrawn by detach"
        );
        clocks.apply_attach(&attach_reply("sim", paced(2, 3.0)), &generation);

        clocks.apply_observed(observed("sim", paced(3, 1.0)), &generation);
        clocks.apply_ended(
            DomainClockAttachmentEnded {
                domain: domain("sim"),
                reason: DomainClockAttachmentEndReason::DomainRemoved,
            },
            &generation,
        );
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Ended(DomainClockAttachmentEnded {
                domain: domain("sim"),
                reason: DomainClockAttachmentEndReason::DomainRemoved,
            })),
            "an end replaces the observations before it"
        );
        assert!(clocks.take_event().is_none());
        assert!(clocks.followed_domains().is_empty());
    }

    #[test]
    fn a_read_returns_an_unread_interruption_before_it_restores() {
        let clocks = DomainClockAttachments::new();
        let lost = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 2.0)), &lost);
        assert_eq!(
            clocks.read_step(),
            ClockReadStep::Wait,
            "a held attachment leaves nothing to read or restore"
        );
        clocks.exchange_ended(&lost);
        assert_eq!(
            clocks.read_step(),
            ClockReadStep::Report(DomainClockEvent::Interrupted(DomainClockInterruption {
                domain: domain("sim"),
            })),
            "the interruption is read before the clock is restored"
        );
        assert_eq!(
            clocks.read_step(),
            ClockReadStep::Restore,
            "once its interruption is read, the clock waits to be attached again"
        );
        let restored = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 2.0)), &restored);
        assert_eq!(
            clocks.read_step(),
            ClockReadStep::Report(DomainClockEvent::Observed(observed("sim", paced(1, 2.0)))),
            "the restored attachment reports the clock it found"
        );
        assert_eq!(
            clocks.read_step(),
            ClockReadStep::Wait,
            "a restored attachment leaves nothing to read or restore"
        );
    }

    #[test]
    fn an_ended_exchange_interrupts_its_attachments_until_a_new_exchange_attaches_them() {
        let clocks = DomainClockAttachments::new();
        let first = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &first);
        clocks.apply_attach(&attach_reply("gone", paced(1, 1.0)), &first);
        clocks.apply_attach(&attach_reply("same", paced(1, 1.0)), &first);
        clocks.apply_ticked(ticked("sim", 1, 1), &first);
        assert!(
            clocks
                .latest(&domain("sim"))
                .is_some_and(|clock| clock.frontier().is_some())
        );
        clocks.apply_observed(observed("sim", paced(2, 1.0)), &first);
        clocks.exchange_ended(&first);
        clocks.exchange_ended(&first);
        assert!(clocks.awaits_restoration());
        assert_eq!(
            clocks
                .latest(&domain("sim"))
                .and_then(|clock| clock.frontier()),
            None
        );

        let second = Arc::new(());
        clocks.apply_observed(observed("sim", paced(5, 1.0)), &second);
        clocks.apply_attach(&attach_reply("sim", paced(3, 1.0)), &second);
        clocks.apply_attach(
            &DomainClockAttachOutcome {
                disposition: DomainClockAttachDisposition::DomainNotFound(domain("gone")),
                message: String::new(),
            },
            &second,
        );
        clocks.apply_attach(&attach_reply("same", paced(1, 1.0)), &second);
        assert!(!clocks.awaits_restoration());

        let mut events = Vec::new();
        while let Some(event) = clocks.take_event() {
            events.push(event);
        }
        assert_eq!(
            events,
            [
                DomainClockEvent::Interrupted(DomainClockInterruption {
                    domain: domain("sim")
                }),
                DomainClockEvent::Observed(observed("sim", paced(3, 1.0))),
                DomainClockEvent::Ended(DomainClockAttachmentEnded {
                    domain: domain("gone"),
                    reason: DomainClockAttachmentEndReason::DomainRemoved,
                }),
                DomainClockEvent::Interrupted(DomainClockInterruption {
                    domain: domain("same")
                }),
                DomainClockEvent::Observed(observed("same", paced(1, 1.0))),
            ],
            "the interruption replaces the unread observation, and the restored attachment \
             reports its clock again"
        );
        assert_eq!(clocks.followed_domains(), [domain("sim"), domain("same")]);

        let third = Arc::new(());
        clocks.apply_attach(&attach_reply("same", paced(1, 1.0)), &third);
        assert!(
            clocks.take_event().is_none(),
            "an attachment moved while its clock did not change reports nothing"
        );
        clocks.apply_attach(&attach_reply("same", paced(2, 1.0)), &third);
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Observed(observed("same", paced(2, 1.0))))
        );
        clocks.apply_attach(
            &DomainClockAttachOutcome {
                disposition: DomainClockAttachDisposition::Refused(
                    DomainClockAttachRefusal::InTransaction,
                ),
                message: String::new(),
            },
            &third,
        );
        clocks.apply_detach(&DomainClockDetachOutcome {
            disposition: DomainClockDetachDisposition::Failed,
            message: String::new(),
        });
        assert_eq!(clocks.followed_domains(), [domain("sim"), domain("same")]);
        assert_eq!(
            DomainClockEvent::Interrupted(DomainClockInterruption {
                domain: domain("sim")
            })
            .domain(),
            &domain("sim")
        );
    }

    fn already_attached(domain_name: &str) -> DomainClockAttachOutcome {
        DomainClockAttachOutcome {
            disposition: DomainClockAttachDisposition::AlreadyAttached(domain(domain_name)),
            message: String::new(),
        }
    }

    #[test]
    fn a_session_that_already_follows_an_interrupted_clock_takes_over_its_attachment() {
        let clocks = DomainClockAttachments::new();
        let first = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &first);
        clocks.apply_attach(&attach_reply("held", paced(1, 1.0)), &first);
        let second = Arc::new(());
        clocks.apply_attach(&already_attached("held"), &second);
        clocks.apply_observed(observed("held", paced(2, 1.0)), &second);
        assert!(
            clocks.take_event().is_none(),
            "an attachment still held by its exchange is not moved by another session's reply"
        );

        clocks.exchange_ended(&first);
        assert_eq!(
            clocks.interrupted_domains(),
            [domain("sim"), domain("held")]
        );
        clocks.apply_attach(&already_attached("sim"), &second);
        assert!(matches!(
            clocks.restoration_step(&domain("sim"), ClockRestorationScope::Interrupted),
            ClockRestorationStep::Done
        ));
        assert!(matches!(
            clocks.restoration_step(&domain("held"), ClockRestorationScope::Interrupted),
            ClockRestorationStep::Attach(_)
        ));
        assert!(matches!(
            clocks.restoration_step(&domain("unknown"), ClockRestorationScope::Interrupted),
            ClockRestorationStep::Done
        ));
        clocks.apply_observed(observed("sim", paced(2, 1.0)), &second);
        let mut events = Vec::new();
        while let Some(event) = clocks.take_event() {
            events.push(event);
        }
        assert_eq!(
            events,
            [
                DomainClockEvent::Interrupted(DomainClockInterruption {
                    domain: domain("sim")
                }),
                DomainClockEvent::Observed(observed("sim", paced(2, 1.0))),
                DomainClockEvent::Interrupted(DomainClockInterruption {
                    domain: domain("held")
                }),
            ],
            "frames of the session that already follows the clock reach the caller"
        );
        assert_eq!(
            clocks.latest(&domain("sim")),
            Some(attached("sim", paced(2, 1.0)))
        );
    }

    #[test]
    fn a_failed_restoration_is_reported_between_the_gap_and_the_restored_clock() {
        let clocks = DomainClockAttachments::new();
        let first = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &first);
        assert!(
            !clocks.restoration_failed(
                &domain("sim"),
                DomainClockRestorationCause::InTransaction,
                "held".to_string(),
                RestorationWait::TransactionEnd
            ),
            "an attachment its exchange still holds needs no restoration"
        );
        assert!(!clocks.restoration_failed(
            &domain("unknown"),
            DomainClockRestorationCause::InTransaction,
            "not followed".to_string(),
            RestorationWait::TransactionEnd
        ));
        clocks.exchange_ended(&first);
        let failure = |message: &str| DomainClockRestorationFailure {
            domain: domain("sim"),
            cause: DomainClockRestorationCause::InTransaction,
            message: message.to_string(),
            wait: RestorationWait::TransactionEnd,
        };
        assert!(clocks.restoration_failed(
            &domain("sim"),
            DomainClockRestorationCause::InTransaction,
            "refused".to_string(),
            RestorationWait::TransactionEnd
        ));
        assert!(clocks.restoration_failed(
            &domain("sim"),
            DomainClockRestorationCause::InTransaction,
            "refused again".to_string(),
            RestorationWait::TransactionEnd
        ));
        let second = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(2, 1.0)), &second);
        assert!(
            !clocks.restoration_failed(
                &domain("sim"),
                DomainClockRestorationCause::InTransaction,
                "late".to_string(),
                RestorationWait::TransactionEnd
            ),
            "a restored attachment reports no later failure"
        );
        let mut events = Vec::new();
        while let Some(event) = clocks.take_event() {
            events.push(event);
        }
        assert_eq!(
            events,
            [
                DomainClockEvent::Interrupted(DomainClockInterruption {
                    domain: domain("sim")
                }),
                DomainClockEvent::RestorationFailed(failure("refused again")),
                DomainClockEvent::Observed(observed("sim", paced(2, 1.0))),
            ],
            "the newest failure replaces an unread one and precedes the restored clock"
        );
        assert_eq!(
            DomainClockEvent::RestorationFailed(failure("refused")).domain(),
            &domain("sim")
        );

        clocks.exchange_ended(&second);
        assert!(clocks.restoration_failed(
            &domain("sim"),
            DomainClockRestorationCause::InTransaction,
            "refused".to_string(),
            RestorationWait::TransactionEnd
        ));
        let third = Arc::new(());
        clocks.exchange_ended(&third);
        clocks.apply_attach(
            &DomainClockAttachOutcome {
                disposition: DomainClockAttachDisposition::DomainNotFound(domain("sim")),
                message: String::new(),
            },
            &third,
        );
        let mut events = Vec::new();
        while let Some(event) = clocks.take_event() {
            events.push(event);
        }
        assert_eq!(
            events,
            [DomainClockEvent::Ended(DomainClockAttachmentEnded {
                domain: domain("sim"),
                reason: DomainClockAttachmentEndReason::DomainRemoved,
            })],
            "an end replaces the gap and the failure before it"
        );
    }

    #[test]
    fn an_exchange_that_ends_before_restoring_an_attachment_wakes_the_waiting_caller() {
        let clocks = DomainClockAttachments::new();
        let first = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &first);
        let mut changed = clocks.watch();
        clocks.exchange_ended(&first);
        assert!(
            changed
                .has_changed()
                .assured("the registry holds its sender"),
            "an interrupted attachment wakes the caller"
        );
        drop(changed.borrow_and_update());
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Interrupted(DomainClockInterruption {
                domain: domain("sim")
            }))
        );

        // The second exchange ends before the reply that would restore the attachment arrives.
        let second = Arc::new(());
        clocks.exchange_ended(&second);
        assert!(
            changed
                .has_changed()
                .assured("the registry holds its sender"),
            "a caller waiting on the ended exchange reopens the session"
        );
        assert!(clocks.awaits_restoration());
        assert!(
            clocks.take_event().is_none(),
            "the interruption was reported once"
        );

        drop(changed.borrow_and_update());
        let third = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &third);
        assert!(!clocks.awaits_restoration());
        assert!(
            clocks.take_event().is_some(),
            "the restored clock is reported"
        );
        let unrelated = Arc::new(());
        drop(changed.borrow_and_update());
        clocks.exchange_ended(&unrelated);
        assert!(
            !changed
                .has_changed()
                .assured("the registry holds its sender"),
            "an exchange that held nothing wakes no one while nothing awaits restoration"
        );
    }

    #[test]
    fn an_attachment_moved_while_its_exchange_holds_it_keeps_the_tick_of_an_unchanged_clock() {
        let clocks = DomainClockAttachments::new();
        let first = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &first);
        clocks.apply_ticked(ticked("sim", 1, 5), &first);

        // A redirect's new exchange attaches the clock while the first exchange still holds it.
        let second = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &second);
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Ticked(ticked("sim", 1, 5))),
            "the unread tick stays unread, and an unchanged clock is not reported"
        );
        let moved = clocks
            .latest(&domain("sim"))
            .assured("the moved clock is followed");
        assert_eq!(moved.latest_tick(), Some(&ticked("sim", 1, 5).tick));
        clocks.apply_ticked(ticked("sim", 1, 5), &second);
        clocks.apply_ticked(ticked("sim", 1, 8), &first);
        assert!(
            clocks.take_event().is_none(),
            "a repeated tick and a frame of the previous exchange report nothing"
        );
        clocks.exchange_ended(&first);
        assert!(
            !clocks.awaits_restoration(),
            "the end of the previous exchange interrupts nothing it no longer holds"
        );

        // A move that finds another generation reports it without the old generation's tick.
        let third = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(2, 1.0)), &third);
        assert_eq!(
            clocks.take_event(),
            Some(DomainClockEvent::Observed(observed("sim", paced(2, 1.0))))
        );
        let moved = clocks
            .latest(&domain("sim"))
            .assured("the moved clock is followed");
        assert_eq!(moved.latest_tick(), None);
    }

    /// The attempt a restoration step takes, which a restoration that sends the attach holds.
    fn attempt(step: ClockRestorationStep) -> ClockRestorationAttempt {
        let ClockRestorationStep::Attach(attempt) = step else {
            panic!("the restoration attaches the clock");
        };
        attempt
    }

    #[nervix_primitives::test]
    async fn a_detach_waits_for_the_attaches_decided_before_it_and_holds_off_later_ones() {
        let clocks = DomainClockAttachments::new();
        let first = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &first);
        assert!(matches!(
            clocks.restoration_step(&domain("sim"), ClockRestorationScope::Interrupted),
            ClockRestorationStep::Done
        ));
        let moving =
            attempt(clocks.restoration_step(&domain("sim"), ClockRestorationScope::Followed));

        // A detach registered after the attach was decided waits until the attach is sent.
        let release = clocks.release(&domain("sim"));
        let settling = nervix_primitives::task::spawn(async move {
            release.settled().await;
            release
        });
        nervix_primitives::task::yield_now().await;
        assert!(
            !settling.is_finished(),
            "the detach waits for the attach decided before it"
        );
        drop(moving);
        let release = settling
            .await
            .assured("the settling task only waits for the attempt");

        // While the detach is in flight, no restoration attaches the clock.
        clocks.exchange_ended(&first);
        for scope in [
            ClockRestorationScope::Followed,
            ClockRestorationScope::Interrupted,
        ] {
            assert!(matches!(
                clocks.restoration_step(&domain("sim"), scope),
                ClockRestorationStep::AwaitRelease
            ));
        }
        let second = clocks.release(&domain("sim"));
        let changed = clocks.watch();
        drop(release);
        assert!(
            changed
                .has_changed()
                .assured("the registry holds its sender"),
            "a restoration waiting for a detach is woken when it ends"
        );
        assert!(
            matches!(
                clocks.restoration_step(&domain("sim"), ClockRestorationScope::Interrupted),
                ClockRestorationStep::AwaitRelease
            ),
            "another detach of the clock is still in flight"
        );
        drop(second);
        let restoring =
            attempt(clocks.restoration_step(&domain("sim"), ClockRestorationScope::Interrupted));
        drop(restoring);

        // A detach answered not attached ends following, which leaves nothing to restore.
        let release = clocks.release(&domain("sim"));
        release.settled().await;
        clocks.apply_detach(&DomainClockDetachOutcome {
            disposition: DomainClockDetachDisposition::NotAttached(domain("sim")),
            message: String::new(),
        });
        drop(release);
        for scope in [
            ClockRestorationScope::Followed,
            ClockRestorationScope::Interrupted,
        ] {
            assert!(matches!(
                clocks.restoration_step(&domain("sim"), scope),
                ClockRestorationStep::Done
            ));
        }
    }

    #[test]
    fn an_abandoned_restoration_wakes_a_caller_only_while_a_clock_waits_to_be_restored() {
        let clocks = DomainClockAttachments::new();
        let first = Arc::new(());
        clocks.apply_attach(&attach_reply("sim", paced(1, 1.0)), &first);
        let mut changed = clocks.watch();
        clocks.restoration_abandoned();
        assert!(
            !changed
                .has_changed()
                .assured("the registry holds its sender"),
            "nothing waits to be restored while the exchange holds the clock"
        );
        clocks.exchange_ended(&first);
        drop(changed.borrow_and_update());
        clocks.restoration_abandoned();
        assert!(
            changed
                .has_changed()
                .assured("the registry holds its sender"),
            "a caller waiting for the restoration is woken"
        );
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests {
    use nervix_model_harness::shuttle::check_random_and_pct;
    use nervix_primitives::sync::{mpsc, oneshot};

    use super::*;

    fn domain() -> DomainName {
        DomainName::parse("sim").assured("a literal domain name")
    }

    fn attached() -> DomainClockAttachOutcome {
        DomainClockAttachOutcome {
            disposition: DomainClockAttachDisposition::Attached {
                domain: domain(),
                clock: DomainClockObservation {
                    generation: 1,
                    state: DomainClockObservedState::Unpaced,
                },
            },
            message: String::new(),
        }
    }

    /// What the client sends its session about the clock.
    #[derive(Debug)]
    enum ClockRequest {
        Attach,
        /// A detach, whose sender waits for its answer.
        Detach(oneshot::Sender<()>),
    }

    /// A detach races the restoration of its interrupted clock, which decides whether to attach
    /// the clock and sends the attach it decided on. The session serves both in the order it
    /// receives them, holding at most one attachment as the ordered lane does, and the client
    /// applies each reply before the next request is served. Whatever the order, the session
    /// holds no attachment of the clock once the detach is answered, and the client does not
    /// follow it.
    #[test]
    fn shuttle_a_detach_racing_a_restoration_leaves_no_attachment_of_its_clock() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let clocks = DomainClockAttachments::new();
                let ended = Arc::new(());
                clocks.apply_attach(&attached(), &ended);
                clocks.exchange_ended(&ended);
                let (requests, mut received) = mpsc::channel(2);
                let restoring = {
                    let clocks = clocks.clone();
                    let requests = requests.clone();
                    nervix_primitives::task::spawn(async move {
                        loop {
                            nervix_primitives::task::consume_budget().await;
                            let mut changed = clocks.watch();
                            let step = clocks
                                .restoration_step(&domain(), ClockRestorationScope::Interrupted);
                            match step {
                                ClockRestorationStep::Attach(attempt) => {
                                    // The production restoration registers the request's waiter
                                    // and encodes its frame between deciding and sending, while
                                    // the caller's detach goes on.
                                    nervix_primitives::task::yield_now().await;
                                    requests
                                        .send(ClockRequest::Attach)
                                        .await
                                        .assured("the session serves until both sides finish");
                                    drop(attempt);
                                    return;
                                }
                                ClockRestorationStep::AwaitRelease => {
                                    changed.changed().await.assured(
                                        "the attachments hold the sender of their notifications",
                                    );
                                }
                                ClockRestorationStep::Done => return,
                            }
                        }
                    })
                };
                let detaching = {
                    let clocks = clocks.clone();
                    nervix_primitives::task::spawn(async move {
                        let release = clocks.release(&domain());
                        release.settled().await;
                        let (answer, answered) = oneshot::channel();
                        requests
                            .send(ClockRequest::Detach(answer))
                            .await
                            .assured("the session serves until both sides finish");
                        answered.await.assured("the session answers the detach");
                        drop(release);
                    })
                };
                let serving = {
                    let clocks = clocks.clone();
                    nervix_primitives::task::spawn(async move {
                        let session = Arc::new(());
                        let mut holds = false;
                        while let Some(request) = received.recv().await {
                            nervix_primitives::task::consume_budget().await;
                            match request {
                                ClockRequest::Attach => {
                                    let outcome = if holds {
                                        DomainClockAttachOutcome {
                                            disposition:
                                                DomainClockAttachDisposition::AlreadyAttached(
                                                    domain(),
                                                ),
                                            message: String::new(),
                                        }
                                    } else {
                                        attached()
                                    };
                                    holds = true;
                                    clocks.apply_attach(&outcome, &session);
                                }
                                ClockRequest::Detach(answer) => {
                                    let disposition = if holds {
                                        DomainClockDetachDisposition::Detached(domain())
                                    } else {
                                        DomainClockDetachDisposition::NotAttached(domain())
                                    };
                                    holds = false;
                                    clocks.apply_detach(&DomainClockDetachOutcome {
                                        disposition,
                                        message: String::new(),
                                    });
                                    answer.send(()).assured("the detach waits for its answer");
                                }
                            }
                        }
                        holds
                    })
                };
                restoring
                    .await
                    .assured("the restoration only decides and sends its attach");
                detaching
                    .await
                    .assured("the detach only waits for its turn and its answer");
                let holds = serving
                    .await
                    .assured("the session only serves what it receives");
                assert!(
                    !holds,
                    "the session holds an attachment of a clock the client released"
                );
                assert!(
                    clocks.latest(&domain()).is_none(),
                    "the client follows a clock it released"
                );
            });
        });
    }

    /// The session holding an attachment ends while a caller waiting for clock events decides
    /// what to do next. The caller reads the interruption: it finds it unread, or finds nothing
    /// and is woken by the end. It never decides to restore the clock while the interruption is
    /// still unread, because the restoration reopens a session first and would hold the
    /// interruption back for as long as no server can be reached.
    #[test]
    fn shuttle_a_reader_racing_the_end_of_its_session_reads_the_interruption_before_restoring() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let clocks = DomainClockAttachments::new();
                let session = Arc::new(());
                clocks.apply_attach(&attached(), &session);
                let ending = {
                    let clocks = clocks.clone();
                    let session = session.clone();
                    nervix_primitives::task::spawn(async move {
                        clocks.exchange_ended(&session);
                    })
                };
                let reading = {
                    let clocks = clocks.clone();
                    nervix_primitives::task::spawn(async move {
                        loop {
                            nervix_primitives::task::consume_budget().await;
                            let mut changed = clocks.watch();
                            match clocks.read_step() {
                                ClockReadStep::Report(event) => return Some(event),
                                ClockReadStep::Restore => return None,
                                ClockReadStep::Wait => {
                                    changed.changed().await.assured(
                                        "the attachments hold the sender of their notifications",
                                    );
                                }
                            }
                        }
                    })
                };
                ending
                    .await
                    .assured("the end only interrupts the session's attachments");
                let read = reading
                    .await
                    .assured("the reader only decides and waits for a change");
                assert_eq!(
                    read,
                    Some(DomainClockEvent::Interrupted(DomainClockInterruption {
                        domain: domain(),
                    })),
                    "the reader decided to restore the clock before it read the interruption"
                );
            });
        });
    }
}
