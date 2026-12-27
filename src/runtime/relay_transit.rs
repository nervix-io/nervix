//! The batches a relay holds on this node between admitting them and handing them on.
//!
//! Layer: data plane.
//!
//! - **Owns.** The admitted and handed-on totals of one relay on this node, the totals of the
//!   deliveries this node makes to the relay's owner elsewhere, the guards that move a batch
//!   through them, the parts of batches that got through ahead of their rest, and the admission
//!   sequence a drain compares across its reads.
//! - **Depends on.** The primitive boundary's atomics and shared ownership.
//! - **Must not know.** Relay channels, consumers, branches, routing, or why a drain reads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch a relay admits on this node moves through its retained transit"
    )
)]

use super::*;
use crate::runtime_drain_count::DrainCount;

/// The batches one relay admitted on this node, and the batches it handed on.
///
/// Both totals only rise, and the relay holds their difference: a batch counts from the moment its
/// publisher or a routed delivery admits it until the relay has handed it to its consumers here and
/// elsewhere, or refused it. Neither total can wrap: a relay admitting a billion batches a second
/// takes more than five centuries to reach `u64::MAX`.
///
/// The admitted total is also the relay's admission sequence on this node. A drain reads it before
/// and after everything else it reads, so a batch that entered the relay while the drain read
/// changes it, however its move between the relay and a node's counts interleaved with those reads.
#[derive(Debug, Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch a relay admits on this node moves through its retained transit"
    )
)]
pub(super) struct RelayTransit {
    admitted: AtomicU64,
    handed_on: DrainCount,
    /// Batches handed off into deferred lost-owner delivery during a forced-recovery swap, and
    /// those of them that finished draining to their replacement owner (or settled on teardown).
    /// They count in `admitted` / `handed_on` so `STOP` and drains wait for them, while a swap's
    /// downstream-progress check does not mistake its own deferred batches for a stuck relay.
    deferred_begun: AtomicU64,
    deferred_ended: AtomicU64,
    /// The deliveries this node began to the relay's owner on another node, and those of them that
    /// ended. Nothing the relay holds here is in them, and no drain reads them.
    sends_begun: AtomicU64,
    sends_ended: AtomicU64,
    /// The parts that got through ahead of the rest of their batch: handed on by the relay's owner
    /// here, or taken by its owner on another node. The batch itself counts above until its last
    /// row is through, so no drain reads this.
    parts_through: AtomicU64,
    /// A partition also contributes to its relay's whole-node admission sequence. The parent
    /// outlives every partition counter and never points back to one of them.
    parent: Option<Arc<RelayTransit>>,
}

/// How far a relay was on this node at one moment. Every total in it only rises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RelayStanding {
    admitted: u64,
    handed_on: u64,
    deferred_begun: u64,
    deferred_ended: u64,
    sends_begun: u64,
    sends_ended: u64,
    parts_through: u64,
}

impl RelayStanding {
    /// Whether batches wait in the relay (excluding batches deferred for a forced-recovery swap
    /// whose replacement owner has not been published yet), or on their way to its owner on
    /// another node.
    pub(super) fn has_batches_waiting(self) -> bool {
        let held = self.admitted.checked_sub(self.handed_on).verified(
            "every batch is admitted before it is handed on, and handed_on is read before admitted",
        );
        let deferred = self
            .deferred_begun
            .checked_sub(self.deferred_ended)
            .verified(
                "every deferred batch begins before it ends, and deferred_ended is read before \
                 deferred_begun",
            );
        held > deferred || self.sends_begun > self.sends_ended
    }

    /// Whether a batch, or a part of one, got through the relay, was handed off to deferred swap
    /// delivery, or ended its send to its owner on another node since `before` was read.
    pub(super) fn let_a_batch_through_since(self, before: Self) -> bool {
        self.handed_on != before.handed_on
            || self.sends_ended != before.sends_ended
            || self.deferred_begun != before.deferred_begun
            || self.parts_through != before.parts_through
    }
}

impl RelayTransit {
    pub(super) fn within(parent: Arc<Self>) -> Self {
        Self {
            parent: Some(parent),
            ..Self::default()
        }
    }

    fn admit(&self) {
        if let Some(parent) = &self.parent {
            parent.admit();
        }
        self.admitted.fetch_add(1, Ordering::Release);
    }

    fn begin_deferred(&self) {
        if let Some(parent) = &self.parent {
            parent.begin_deferred();
        }
        self.deferred_begun.fetch_add(1, Ordering::Release);
    }

    fn end_deferred(&self) {
        self.deferred_ended.fetch_add(1, Ordering::Release);
        if let Some(parent) = &self.parent {
            parent.end_deferred();
        }
    }

    /// Releases what the relay did with the batch before handing it on, such as admitting it to a
    /// consumer, to the drain that reads the handed-on total.
    fn hand_on(&self) {
        self.handed_on.hand_on(Ordering::Release);
        if let Some(parent) = &self.parent {
            parent.hand_on();
        }
    }

    /// Counts a part of a batch the relay's owner here handed on ahead of the rest of that batch,
    /// which the relay still holds.
    pub(super) fn hand_on_part(&self) {
        self.parts_through.fetch_add(1, Ordering::Release);
        if let Some(parent) = &self.parent {
            parent.hand_on_part();
        }
    }

    /// The batches the relay holds now.
    ///
    /// The handed-on total is read first. A batch the relay handed on after that read is still
    /// counted, and one it handed on before has already reached what the relay hands it to.
    pub(super) fn held(&self) -> usize {
        let (admitted, handed_on) = self.drain_progress();
        let held = admitted.checked_sub(handed_on).verified(
            "every batch is admitted before it is handed on, and the handed-on total is read \
             first, so the admitted total read after it covers every batch it counts",
        );
        held.arch_into()
    }

    /// How many batches entered the relay on this node so far.
    pub(super) fn admissions(&self) -> u64 {
        self.admitted.load(Ordering::Acquire)
    }

    /// Admission and hand-on are independent progress even when the retained total is unchanged.
    pub(super) fn drain_progress(&self) -> (u64, u64) {
        let handed_on = self.handed_on.load_sequence(Ordering::Acquire);
        (self.admissions(), handed_on)
    }

    pub(super) fn drain_count(&self) -> &DrainCount {
        &self.handed_on
    }

    /// How far the relay is on this node now. What left it is read first, so what waits is never
    /// missed.
    pub(super) fn standing(&self) -> RelayStanding {
        let parts_through = self.parts_through.load(Ordering::Acquire);
        let sends_ended = self.sends_ended.load(Ordering::Acquire);
        let sends_begun = self.sends_begun.load(Ordering::Acquire);
        let deferred_ended = self.deferred_ended.load(Ordering::Acquire);
        let (admitted, handed_on) = self.drain_progress();
        let deferred_begun = self.deferred_begun.load(Ordering::Acquire);
        RelayStanding {
            admitted,
            handed_on,
            deferred_begun,
            deferred_ended,
            sends_begun,
            sends_ended,
            parts_through,
        }
    }

    /// Resolves once the relay handed on as many batches as it had taken in when this wait began,
    /// although it keeps taking more in.
    ///
    /// The totals cover every partition of the relay, so a newer batch of one can stand in for an
    /// older batch of another. A relay that is stuck gets no further than what it handed on.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a coordinator's question about what the relay holds registers with its \
                      transit"
        )
    )]
    pub(super) async fn hands_on_what_it_holds(&self) {
        let handed_on = self.handed_on.observe();
        let taken_in = self.admissions();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Registered before the total is read, so a batch handed on after the reading ends this
            // wait.
            let progressed = handed_on.signal().notified();
            handed_on.synchronize();
            if self.handed_on.load_sequence(Ordering::Acquire) >= taken_in {
                return;
            }
            progressed.await;
        }
    }
}

/// A batch a publisher admitted to the relay's owner buffer. Unless the owner buffer accepted it,
/// dropping the admission hands the refused batch on.
pub(super) struct RelayOwnerAdmission {
    transit: Arc<RelayTransit>,
    accepted: bool,
}

impl RelayOwnerAdmission {
    pub(super) fn new(transit: Arc<RelayTransit>) -> Self {
        transit.admit();
        Self {
            transit,
            accepted: false,
        }
    }

    /// The owner buffer holds the batch, and the owner task hands it on once it has fanned it out.
    pub(super) fn accept(mut self) {
        self.accepted = true;
    }
}

impl Drop for RelayOwnerAdmission {
    fn drop(&mut self) {
        if !self.accepted {
            self.transit.hand_on();
        }
    }
}

/// A batch the relay's owner task took from its owner buffer, handed on once it is dropped.
pub(super) struct RelayOwnerBatchCompletion {
    transit: Arc<RelayTransit>,
}

impl RelayOwnerBatchCompletion {
    pub(super) fn new(transit: Arc<RelayTransit>) -> Self {
        Self { transit }
    }
}

impl Drop for RelayOwnerBatchCompletion {
    fn drop(&mut self) {
        self.transit.hand_on();
    }
}

/// A batch another node handed to this relay here: routed to the relay's consumers here, or
/// delivered to the relay's owner here. The relay holds it from before this node reports its
/// admission, which ends the sender's count of it, until it is dropped: once the batch reached
/// those consumers or the owner's buffer, moved on to the relay's owner elsewhere, or was refused.
pub(super) struct RelayReceivedAdmission<'a> {
    transit: &'a RelayTransit,
}

impl<'a> RelayReceivedAdmission<'a> {
    pub(super) fn new(transit: &'a RelayTransit) -> Self {
        transit.admit();
        Self { transit }
    }
}

impl Drop for RelayReceivedAdmission<'_> {
    fn drop(&mut self) {
        self.transit.hand_on();
    }
}

/// A batch on its way from this node to the relay's owner on another node, from before its delivery
/// passes the relay's gates here until that delivery ends.
pub(super) struct RelayOwnerSend<'a> {
    transit: &'a RelayTransit,
}

impl<'a> RelayOwnerSend<'a> {
    pub(super) fn begin(transit: &'a RelayTransit) -> Self {
        transit.sends_begun.fetch_add(1, Ordering::Release);
        Self { transit }
    }

    /// Counts a part of the batch the relay's owner took while the rest is still on its way there.
    pub(super) fn part_ended(&self) {
        self.transit.parts_through.fetch_add(1, Ordering::Release);
    }
}

impl Drop for RelayOwnerSend<'_> {
    fn drop(&mut self) {
        self.transit.sends_ended.fetch_add(1, Ordering::Release);
    }
}

/// A batch held in deferred lost-owner handoff on this node until the swap publishes the relay's
/// replacement owner and that owner admits it (or teardown settles it).
///
/// It counts in `admitted` / `handed_on` so `STOP` and domain drains wait for it, while
/// `deferred_begun` / `deferred_ended` prevent the current swap's own downstream-progress monitor
/// from mistaking it for a stuck relay.
#[derive(Debug)]
pub(super) struct RelayDeferredAdmission {
    transit: Arc<RelayTransit>,
}

impl RelayDeferredAdmission {
    pub(super) fn new(transit: Arc<RelayTransit>) -> Self {
        // Record `deferred_begun` before `admitted` so any standing reader that observes the
        // admission also observes that it is deferred.
        transit.begin_deferred();
        transit.admit();
        Self { transit }
    }
}

impl Drop for RelayDeferredAdmission {
    fn drop(&mut self) {
        // Record `handed_on` before `deferred_ended` so any standing reader that observes
        // `deferred_ended` also observes `handed_on`.
        self.transit.hand_on();
        self.transit.end_deferred();
    }
}

/// The admission sequence of each relay of one domain on this node, read in one pass.
#[derive(Debug, Default)]
pub(super) struct RelayAdmissions {
    relays: BTreeMap<DomainNodeRef, RelayAdmissionReading>,
}

#[derive(Debug)]
struct RelayAdmissionReading {
    /// Kept so that a relay replaced between two readings is told apart from its replacement,
    /// even when the replacement reached the same sequence.
    transit: Arc<RelayTransit>,
    admissions: u64,
}

impl RelayAdmissions {
    /// Records the admission sequence of `relay` as it reads now.
    pub(super) fn record(&mut self, relay: DomainNodeRef, transit: Arc<RelayTransit>) {
        let admissions = transit.admissions();
        self.relays.insert(
            relay,
            RelayAdmissionReading {
                transit,
                admissions,
            },
        );
    }

    /// The relays that admitted a batch between `earlier` and this reading, as
    /// [`relays_admitting_since`](Self::relays_admitting_since) counts them.
    pub(super) fn relays_admitted_since(&self, earlier: &Self) -> Vec<DomainNodeRef> {
        let mut admitted = Vec::new();
        for (relay, reading) in &self.relays {
            let unchanged = match earlier.relays.get(relay) {
                Some(before) => {
                    Arc::ptr_eq(&before.transit, &reading.transit)
                        && before.admissions == reading.admissions
                }
                None => false,
            };
            if !unchanged {
                admitted.push(relay.clone());
            }
        }
        for relay in earlier.relays.keys() {
            if !self.relays.contains_key(relay) {
                admitted.push(relay.clone());
            }
        }
        admitted
    }

    /// Every admission this reading counted, as one witness of movement: two readings that differ
    /// here saw a batch enter a relay between them. The sum wraps, because it is compared for
    /// equality only.
    pub(super) fn total(&self) -> u64 {
        let mut total = 0_u64;
        for reading in self.relays.values() {
            total = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "the total is a movement witness compared only for equality, so it wraps",
                total.wrapping_add(reading.admissions)
            );
        }
        total
    }

    /// How many relays admitted a batch between `earlier` and this reading. A relay only one of
    /// the readings saw, or one replaced in between, counts as a relay that admitted.
    pub(super) fn relays_admitting_since(&self, earlier: &Self) -> usize {
        let mut admitting = 0_usize;
        for (relay, reading) in &self.relays {
            let unchanged = match earlier.relays.get(relay) {
                Some(before) => {
                    Arc::ptr_eq(&before.transit, &reading.transit)
                        && before.admissions == reading.admissions
                }
                None => false,
            };
            if !unchanged {
                admitting = admitting
                    .checked_add(1)
                    .assured("the count is bounded by the relays this reading holds");
            }
        }
        for relay in earlier.relays.keys() {
            if !self.relays.contains_key(relay) {
                admitting = admitting
                    .checked_add(1)
                    .assured("the count is bounded by the relays both readings hold");
            }
        }
        admitting
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    /// A batch that comes in changes what waits, and lets nothing through.
    #[test]
    fn a_relay_shows_whether_batches_wait_in_it_and_whether_one_got_through() {
        let transit = Arc::new(RelayTransit::default());
        let idle = transit.standing();
        assert!(!idle.has_batches_waiting());

        RelayOwnerAdmission::new(transit.clone()).accept();
        RelayOwnerAdmission::new(transit.clone()).accept();
        let full = transit.standing();
        assert!(full.has_batches_waiting());
        assert!(!full.let_a_batch_through_since(idle));

        drop(RelayOwnerBatchCompletion::new(transit.clone()));
        let halfway = transit.standing();
        assert!(halfway.has_batches_waiting());
        assert!(halfway.let_a_batch_through_since(full));

        drop(RelayOwnerBatchCompletion::new(transit.clone()));
        let empty = transit.standing();
        assert!(!empty.has_batches_waiting());
        assert!(empty.let_a_batch_through_since(halfway));
        assert!(!transit.standing().let_a_batch_through_since(empty));
    }

    /// The relay itself holds nothing of such a batch, so no drain waits for it here.
    #[test]
    fn a_delivery_to_the_owner_elsewhere_waits_until_it_ends() {
        let transit = Arc::new(RelayTransit::default());
        let idle = transit.standing();
        let first = RelayOwnerSend::begin(&transit);
        let second = RelayOwnerSend::begin(&transit);
        assert_eq!(transit.held(), 0);
        let both = transit.standing();
        assert!(both.has_batches_waiting());
        assert!(!both.let_a_batch_through_since(idle));

        drop(first);
        let one = transit.standing();
        assert!(one.has_batches_waiting());
        assert!(one.let_a_batch_through_since(both));

        drop(second);
        assert!(!transit.standing().has_batches_waiting());
    }

    /// A deferred swap-handoff batch counts in `held()` for `STOP` and drains, while not making
    /// the current swap's downstream progress check treat the relay as stuck.
    #[test]
    fn a_deferred_handoff_batch_counts_as_held_without_looking_stuck_to_a_swap() {
        let parent = Arc::new(RelayTransit::default());
        let child = Arc::new(RelayTransit::within(parent.clone()));
        let before = parent.standing();
        assert_eq!(parent.held(), 0);
        assert!(!before.has_batches_waiting());

        let deferred = RelayDeferredAdmission::new(child.clone());
        assert_eq!(child.held(), 1);
        assert_eq!(parent.held(), 1);
        let during = parent.standing();
        assert!(!during.has_batches_waiting());
        assert!(during.let_a_batch_through_since(before));

        drop(deferred);
        assert_eq!(child.held(), 0);
        assert_eq!(parent.held(), 0);
        assert!(!parent.standing().has_batches_waiting());
    }

    /// A drain goes on waiting for all of the batch, and a partition's part shows in its relay too.
    #[test]
    fn a_part_the_owner_here_handed_on_shows_while_the_rest_of_its_batch_waits() {
        let relay = Arc::new(RelayTransit::default());
        let partition = Arc::new(RelayTransit::within(relay.clone()));
        RelayOwnerAdmission::new(partition.clone()).accept();
        let transits = [&relay, &partition];
        let before = transits.map(|transit| transit.standing());

        partition.hand_on_part();
        for (transit, before) in transits.into_iter().zip(before) {
            let now = transit.standing();
            assert!(now.let_a_batch_through_since(before));
            assert!(now.has_batches_waiting());
            assert_eq!(transit.held(), 1);
            assert!(!transit.standing().let_a_batch_through_since(now));
        }
    }

    #[test]
    fn a_part_the_owner_elsewhere_took_shows_while_the_rest_is_on_its_way() {
        let transit = Arc::new(RelayTransit::default());
        let send = RelayOwnerSend::begin(&transit);
        let before = transit.standing();

        send.part_ended();
        let now = transit.standing();
        assert!(now.let_a_batch_through_since(before));
        assert!(now.has_batches_waiting());

        drop(send);
        assert!(transit.standing().let_a_batch_through_since(now));
        assert!(!transit.standing().has_batches_waiting());
    }
}
