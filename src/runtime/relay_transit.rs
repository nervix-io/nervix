//! The batches a relay holds on this node between admitting them and handing them on.
//!
//! Layer: data plane.
//!
//! - **Owns.** The admitted and handed-on totals of one relay on this node, the guards that move a
//!   batch through them, and the admission sequence a drain compares across its reads.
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
    /// A partition also contributes to its relay's whole-node admission sequence. The parent
    /// outlives every partition counter and never points back to one of them.
    parent: Option<Arc<RelayTransit>>,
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

    /// Releases what the relay did with the batch before handing it on, such as admitting it to a
    /// consumer, to the drain that reads the handed-on total.
    fn hand_on(&self) {
        self.handed_on.hand_on(Ordering::Release);
        if let Some(parent) = &self.parent {
            parent.hand_on();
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

/// A batch another node routed to this relay's consumers here. The relay holds it until it is
/// dropped, once the batch reached those consumers or was refused.
pub(super) struct RelayRoutedAdmission<'a> {
    transit: &'a RelayTransit,
}

impl<'a> RelayRoutedAdmission<'a> {
    pub(super) fn new(transit: &'a RelayTransit) -> Self {
        transit.admit();
        Self { transit }
    }
}

impl Drop for RelayRoutedAdmission<'_> {
    fn drop(&mut self) {
        self.transit.hand_on();
    }
}

/// The admission sequence of each relay of one domain on this node, read in one pass: of a whole
/// relay, or of single units of a partitioned relay when a drain reads only the units it selects.
#[derive(Debug, Default)]
pub(super) struct RelayAdmissions {
    relays: BTreeMap<DomainNodeRef, RelayAdmissionReading>,
    units: BTreeMap<DomainNodeUnitRef, RelayAdmissionReading>,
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

    /// Records the admission sequence of one unit of a partitioned relay as it reads now.
    pub(super) fn record_unit(&mut self, unit: DomainNodeUnitRef, transit: Arc<RelayTransit>) {
        let admissions = transit.admissions();
        self.units.insert(
            unit,
            RelayAdmissionReading {
                transit,
                admissions,
            },
        );
    }

    /// The relays that admitted a batch between `earlier` and this reading, as
    /// [`relays_admitting_since`](Self::relays_admitting_since) counts them. A relay whose units
    /// were read on their own is named once for each of those units that admitted one.
    pub(super) fn relays_admitted_since(&self, earlier: &Self) -> Vec<DomainNodeRef> {
        let mut admitted = Vec::new();
        for relay in RelayAdmissionReading::changed_since(&self.relays, &earlier.relays) {
            admitted.push(relay.clone());
        }
        for unit in RelayAdmissionReading::changed_since(&self.units, &earlier.units) {
            admitted.push(unit.entity.clone());
        }
        admitted
    }

    /// Every admission this reading counted, as one witness of movement: two readings that differ
    /// here saw a batch enter a relay between them. The sum wraps, because it is compared for
    /// equality only.
    pub(super) fn total(&self) -> u64 {
        let mut total = 0_u64;
        for reading in self.relays.values().chain(self.units.values()) {
            total = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "the total is a movement witness compared only for equality, so it wraps",
                total.wrapping_add(reading.admissions)
            );
        }
        total
    }

    /// How many relays admitted a batch between `earlier` and this reading. A relay only one of
    /// the readings saw, or one replaced in between, counts as a relay that admitted, and each unit
    /// of a partitioned relay read on its own counts as a relay of its own.
    pub(super) fn relays_admitting_since(&self, earlier: &Self) -> usize {
        let relays = RelayAdmissionReading::changed_since(&self.relays, &earlier.relays).len();
        let units = RelayAdmissionReading::changed_since(&self.units, &earlier.units).len();
        relays
            .checked_add(units)
            .assured("the count is bounded by the relays and units both readings hold")
    }
}

impl RelayAdmissionReading {
    /// The keys whose reading in `now` differs from the one in `earlier`: a key only one of them
    /// read, one whose transit was replaced in between, or one whose transit admitted a batch.
    fn changed_since<'a, K: Ord>(
        now: &'a BTreeMap<K, Self>,
        earlier: &'a BTreeMap<K, Self>,
    ) -> Vec<&'a K> {
        let mut changed = Vec::new();
        for (key, reading) in now {
            let unchanged = match earlier.get(key) {
                Some(before) => {
                    Arc::ptr_eq(&before.transit, &reading.transit)
                        && before.admissions == reading.admissions
                }
                None => false,
            };
            if !unchanged {
                changed.push(key);
            }
        }
        for key in earlier.keys() {
            if !now.contains_key(key) {
                changed.push(key);
            }
        }
        changed
    }
}
